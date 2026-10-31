"""Durations in seconds on the wire (Python round 12, item 6), as e2e/tests/sdk-python/durations.e2e.ts
drives it: every API in seconds sends whole milliseconds, a fraction rounded up on the decimal the
caller wrote (2.007 s is 2007 ms, though 2.007 * 1000 is 2007.0000000000002 in binary floating
point; 0.0015 s is 2 ms).

Runs a worker in this process with a 2.007 s lease on queue ``dur``, and records what the engine calls
are sent (``psycopg.AsyncCursor.execute``): the claims' lease, the producer's enqueue delays, and a
task's sleeps, receive timeout, spawn delay and retry delay. A step's timeout, which runs in the
process, shows in its ``StepTimeout``. Prints one JSON object.

RIPRESA_DSN names the database.
"""

from __future__ import annotations

import asyncio
import json
import os
from typing import Any

import psycopg
import ripresa
from psycopg.types.json import Jsonb
from ripresa import Context

SEEN: dict[str, Any] = {"lease_ms": set(), "sleeps": {}, "receive_ms": None, "spawn": None, "enqueue": []}
app = ripresa.App(os.environ["RIPRESA_DSN"])
_execute = psycopg.AsyncCursor.execute


async def _traced(self: Any, query: Any, params: Any = None, **kwargs: Any) -> Any:
    text = str(query)
    values = list(params) if isinstance(params, (tuple, list)) else []
    if "ripresa_v1.claim(" in text:
        SEEN["lease_ms"].add(values[-1])
    elif "ripresa_v1.sleep(" in text:
        SEEN["sleeps"][values[4]] = values[-1]
    elif "ripresa_v1.receive(" in text:
        SEEN["receive_ms"] = values[-1]
    elif "ripresa_v1.spawn(" in text:
        SEEN["spawn"] = next(v.obj for v in reversed(values) if isinstance(v, Jsonb))
    elif "ripresa_v1.enqueue_many(" in text:
        SEEN["enqueue"].extend(item["options"].get("delay_ms") for item in values[0].obj)
    return await _execute(self, query, params, **kwargs)


psycopg.AsyncCursor.execute = _traced  # type: ignore[method-assign]


@app.task("dur_child", queue="dur_nobody")
async def dur_child(ctx: Context, p: dict[str, Any]) -> int:
    return 0


@app.task("dur_probe", queue="dur")
async def dur_probe(ctx: Context, p: dict[str, Any]) -> str:
    await ctx.sleep(0.0015, name="tiny")
    await ctx.sleep(2.007, name="odd")
    await ctx.receive("nothing", timeout=2.011)
    await ctx.spawn(dur_child, {}, delay=16.1, retry=ripresa.RetryPolicy.fixed(32.2))

    async def slow() -> None:
        await asyncio.sleep(1)

    try:
        await ctx.step("slow", slow, timeout=0.0015)
    except ripresa.StepTimeout as exc:
        return str(exc)
    return "no timeout"


async def main() -> dict[str, Any]:
    await dur_child.enqueue({}, delay=16.1)
    await dur_child.enqueue({}, delay=0.0015)
    ref = await dur_probe.enqueue({})
    worker = app.worker(queues=["dur"], lease=2.007, poll_interval=0.1, handle_signals=False)
    running = asyncio.ensure_future(worker.run())
    try:
        step = await ref.result(timeout=60)
    finally:
        worker.stop()
        await running
        await app.close()
    return {**SEEN, "lease_ms": sorted(SEEN["lease_ms"]), "step": step}


if __name__ == "__main__":
    print(json.dumps(asyncio.run(main())), flush=True)
