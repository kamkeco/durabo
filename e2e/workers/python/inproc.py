"""The in-process testing worker (Python round 15, item 2): ``ripresa.testing.worker`` on the test's own
loop, with a virtual clock. Prints one JSON line per scenario.

inproc.py flow    a workflow with a step, a week's sleep, a child and a message, drained to its
                  result with auto_advance
inproc.py stuck   a sync handler that can't be interrupted, past its short real lease's local
                  deadline: the test gets StuckHandler, and the process doesn't end with 70
"""

from __future__ import annotations

import asyncio
import json
import logging
import sys
import threading
import time
from typing import Any

import ripresa
from ripresa import testing

flow_app = ripresa.App()
stuck_app = ripresa.App()
release = threading.Event()


@flow_app.task("ip_child", queue="ip")
async def ip_child(ctx: ripresa.Context, p: dict[str, Any]) -> int:
    await ctx.send(p["parent"], "go", {"from": "child"})
    return int(p["n"]) * 2


@flow_app.task("ip_flow", queue="ip")
async def ip_flow(ctx: ripresa.Context, p: dict[str, Any]) -> dict[str, Any]:
    one = await ctx.step("one", lambda: 1)
    await ctx.sleep(7 * 86_400)
    kid = await ctx.spawn(ip_child, {"n": 21, "parent": str(ctx.task_id)})
    done = await ctx.wait_all([kid])
    got = await ctx.receive("go", timeout=86_400)
    child = done.children[0] if isinstance(done, ripresa.AllDone) else None
    value = got.value if isinstance(got, ripresa.Received) else repr(got)
    result = child.result if isinstance(child, ripresa.ChildSucceeded) else None
    return {"one": one, "child": result, "message": value}


@stuck_app.task("ip_stuck", queue="ip-stuck")
def ip_stuck(ctx: ripresa.SyncContext, p: dict[str, Any]) -> str:
    release.wait(20.0)  # a sync handler can't be interrupted: it ignores the abort
    return "late"


async def flow() -> dict[str, Any]:
    clock = testing.VirtualClock()
    async with testing.worker(flow_app, queues=["ip"], clock=clock, lease=10.0) as w:
        start, wall = time.perf_counter(), clock.wall
        ref = await ip_flow.enqueue({})
        await w.drain(auto_advance=True)
        await w.until(ref, "succeeded")
        result = await ref.result()
        moved = (clock.wall - wall).total_seconds()
        return {"result": result, "moved_s": moved, "wall": time.perf_counter() - start}


async def stuck() -> dict[str, Any]:
    clock = testing.VirtualClock()
    out: dict[str, Any] = {"stuck": False}
    try:
        async with testing.worker(stuck_app, queues=["ip-stuck"], clock=clock, lease=3.0) as w:
            ref = await ip_stuck.enqueue({})
            # Every renewal's answer lost (a fault point), so real time passes the abort (2 s) and the
            # local lease deadline (2.85 s): the lease timers are real whatever the clock (Python round
            # 18), and the clock can't move while the attempt runs.
            testing.arm("renew.answer_lost", "raise", times=1_000)
            await w.until(ref, "running")
            await w.drain(timeout=15.0)
    except testing.StuckHandler as exc:
        out = {"stuck": True, "message": str(exc)}
    finally:
        release.set()
    return out


if __name__ == "__main__":
    ripresa.enable_logging(logging.INFO)
    scenario = sys.argv[1]
    got = asyncio.run(flow() if scenario == "flow" else stuck())
    print(json.dumps({"scenario": scenario, **got}, default=str), flush=True)
