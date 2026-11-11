"""Virtual time (Python round 15, item 1; round 18): one app on ``ripresa.testing.VirtualClock`` and a
worker in this process, on a test install. Each scenario waits until its task is parked (no attempt
runs), then moves the clock and measures the wall time until the outcome; prints one JSON line per
scenario. Lease expiry and renewal aren't here: since round 18 a VirtualClock moves only the
engine's time, never while a lease is held, and the SDK's lease timers are real (they're tested with
short real leases: work.e2e.ts, fencing.e2e.ts, virtual-clock-leases.e2e.ts).

virtual_time.py   runs: sleep_day, receive_timeout, deadline, schedule
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import Any

import psycopg
import ripresa
from ripresa import testing

clock = testing.VirtualClock()
app = ripresa.App(owner="vt-owner")
testing.install_clock(app, clock)


@app.task("vt_sleep", queue="vt")
async def vt_sleep(ctx: ripresa.Context, p: dict[str, Any]) -> str:
    await ctx.sleep(86_400)  # a day
    return "woke"


@app.task("vt_receive", queue="vt")
async def vt_receive(ctx: ripresa.Context, p: dict[str, Any]) -> str:
    got = await ctx.receive("never", timeout=3_600)
    return f"timed out: {got!r}"


@app.task("vt_idle", queue="vt-nobody")
async def vt_idle(ctx: ripresa.Context, p: dict[str, Any]) -> str:
    return "never runs"


@app.task("vt_tick", queue="vt")
async def vt_tick(ctx: ripresa.Context, p: dict[str, Any]) -> str:
    return "fired"


vt_tick.schedule("vt-hourly", every=3_600, payload={})


async def until(
    db: psycopg.AsyncConnection[Any], sql: str, args: tuple[Any, ...], ok: Any, within: float = 20.0
) -> Any:
    deadline = time.monotonic() + within
    while True:
        row = await (await db.execute(sql, args)).fetchone()
        value = row[0] if row else None
        if (ok(value) if callable(ok) else value == ok) or time.monotonic() > deadline:
            return value
        await asyncio.sleep(0.01)


STATE = "select state from ripresa_test.tasks where id = %s"


async def parked_then(
    db: psycopg.AsyncConnection[Any], task_id: Any, parked: str, seconds: float, done: str
) -> dict[str, Any]:
    before = await until(db, STATE, (task_id,), parked)
    await asyncio.sleep(0.3)  # nothing moves on its own while the clock stands still
    still = await until(db, STATE, (task_id,), parked, within=0)
    start = time.perf_counter()
    await clock.advance(seconds)
    after = await until(db, STATE, (task_id,), done)
    return {"parked": before, "still": still, "state": after, "wall": time.perf_counter() - start}


async def main() -> None:
    worker = app.worker(queues=["vt"], concurrency=4, lease=6.0, poll_interval=0.05, handle_signals=False)
    runner = asyncio.ensure_future(worker.run())
    out: dict[str, Any] = {}
    async with await psycopg.AsyncConnection.connect(app.dsn, autocommit=True) as db:
        ref = await vt_sleep.enqueue({})
        out["sleep_day"] = await parked_then(db, ref.task_id, "scheduled", 86_401, "succeeded")
        out["sleep_day"]["result"] = await asyncio.wait_for(app.result(ref.task_id), 10.0)

        ref = await vt_receive.enqueue({})
        out["receive_timeout"] = await parked_then(db, ref.task_id, "waiting", 3_601, "succeeded")
        out["receive_timeout"]["result"] = await asyncio.wait_for(app.result(ref.task_id), 10.0)

        ref = await vt_idle.enqueue({}, deadlines=ripresa.Deadlines(start=600))
        out["deadline"] = await parked_then(db, ref.task_id, "ready", 601, "failed")

        count = "select count(*) from ripresa_test.tasks where task = 'vt_tick' and state = 'succeeded'"
        await asyncio.sleep(0.3)
        fired = await until(db, count, (), lambda n: True)
        start = time.perf_counter()
        await clock.advance(3_601)
        now_fired = await until(db, count, (), lambda n: n > fired)
        out["schedule"] = {"before": fired, "after": now_fired, "wall": time.perf_counter() - start}

    worker.stop()
    await asyncio.wait_for(runner, 30.0)
    for name, result in out.items():
        print(json.dumps({"scenario": name, **result}, default=str), flush=True)


if __name__ == "__main__":
    ripresa.enable_logging(logging.INFO)
    asyncio.run(main())
