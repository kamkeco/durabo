"""Durations in seconds on the wire (Python round 12, item 6), as e2e/tests/sdk-python/durations.e2e.ts
drives it: every API in seconds sends whole milliseconds, a fraction rounded up on the decimal the
caller wrote (2.007 s is 2007 ms, though 2.007 * 1000 is 2007.0000000000002 in binary floating
point; 0.0015 s is 2 ms).

Runs a worker in this process with a 2.007 s lease on queue ``dur``, and records what the engine calls
are sent (``psycopg.AsyncCursor.execute``): the claims' lease, the producer's enqueue delays, and a
task's sleeps, receive timeout, spawn delay and retry delay. A step's timeout, which runs in the
process, shows in its ``StepTimeout``. Prints one JSON object.

``durations.py contexts`` (PY12-S3: durations never depend on the application's decimal context)
runs one ``dur_probe`` per decimal context, each setting its own in its handler: the default one,
and precision 2 with each rounding mode. Every other public duration (an item's delay, its four
deadlines and its retry policy, a fixed retry policy, a worker's lease and a real enqueue's delay) is
converted under those contexts and under each rounding mode at the default precision. Prints, by
context name, what each sent.

RIPRESA_DSN names the database.
"""

from __future__ import annotations

import asyncio
import decimal
import json
import os
import sys
from typing import Any

import psycopg
import ripresa
from psycopg.types.json import Jsonb
from ripresa import Context

SEEN: dict[str, Any] = {"lease_ms": set(), "sleeps": {}, "receive_ms": None, "spawn": None, "enqueue": []}
BY_TASK: dict[str, dict[str, Any]] = {}  # contexts: what each dur_probe task sent, by its id
app = ripresa.App(os.environ["RIPRESA_DSN"])
_execute = psycopg.AsyncCursor.execute
ROUNDINGS = [
    decimal.ROUND_CEILING,
    decimal.ROUND_DOWN,
    decimal.ROUND_FLOOR,
    decimal.ROUND_HALF_DOWN,
    decimal.ROUND_HALF_EVEN,
    decimal.ROUND_HALF_UP,
    decimal.ROUND_UP,
    decimal.ROUND_05UP,
]
# The handlers' contexts: None is the default one.
HANDLER_CONTEXTS: dict[str, decimal.Context | None] = {
    "default": None,
    **{f"prec2-{mode}": decimal.Context(prec=2, rounding=mode) for mode in ROUNDINGS},
}
LOCAL_CONTEXTS: dict[str, decimal.Context | None] = {
    **HANDLER_CONTEXTS,
    **{f"prec28-{mode}": decimal.Context(prec=28, rounding=mode) for mode in ROUNDINGS},
}


def _seen(values: list[Any]) -> dict[str, Any]:
    """Where a task's call goes: its own record in ``contexts`` mode (its fence comes first)."""
    if len(sys.argv) > 1 and values:
        return BY_TASK.setdefault(str(values[0]), {"sleeps": {}})
    return SEEN


async def _traced(self: Any, query: Any, params: Any = None, **kwargs: Any) -> Any:
    text = str(query)
    values = list(params) if isinstance(params, (tuple, list)) else []
    if "ripresa_v1.claim(" in text:
        SEEN["lease_ms"].add(values[-1])
    elif "ripresa_v1.sleep(" in text:
        _seen(values)["sleeps"][values[4]] = values[-1]
    elif "ripresa_v1.receive(" in text:
        _seen(values)["receive_ms"] = values[-1]
    elif "ripresa_v1.spawn(" in text:
        _seen(values)["spawn"] = next(v.obj for v in reversed(values) if isinstance(v, Jsonb))
    elif "ripresa_v1.enqueue_many(" in text:
        SEEN["enqueue"].extend(item["options"].get("delay_ms") for item in values[0].obj)
    return await _execute(self, query, params, **kwargs)


psycopg.AsyncCursor.execute = _traced  # type: ignore[method-assign]


@app.task("dur_child", queue="dur_nobody")
async def dur_child(ctx: Context, p: dict[str, Any]) -> int:
    return 0


@app.task("dur_probe", queue="dur")
async def dur_probe(ctx: Context, p: dict[str, Any]) -> str:
    mine = HANDLER_CONTEXTS.get(str(p.get("context", "default")))
    if mine is not None:
        decimal.setcontext(mine.copy())  # this task's own: what an application's handler may do
    await ctx.sleep(0.0015, name="tiny")
    await ctx.sleep(2.007, name="odd")
    await ctx.receive("nothing", timeout=2.011)
    await ctx.spawn(dur_child, {}, delay=16.1, retry=ripresa.RetryPolicy.fixed(32.2))

    async def slow() -> None:
        await asyncio.sleep(1)

    try:
        await ctx.step("slow", slow, timeout=0.0123 if "context" in p else 0.0015)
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


async def local(name: str) -> dict[str, Any]:
    """The producer's and the worker's own durations, converted under the current context."""
    deadlines = ripresa.Deadlines(start=2.007, run=2.011, total=16.1, progress=32.2)
    retry = ripresa.RetryPolicy.exponential(2.007, max_delay=16.1)
    before = len(SEEN["enqueue"])
    await dur_child.enqueue({}, delay=16.1, deadlines=deadlines)
    return {
        "item": dur_child.item({}, delay=16.1, deadlines=deadlines, retry=retry).options,
        "fixed": ripresa.RetryPolicy.fixed(32.2).to_json(),
        "lease_ms": app.worker(queues=["dur"], lease=2.007, handle_signals=False).lease_ms,
        "enqueued": SEEN["enqueue"][before:],
    }


async def contexts() -> dict[str, Any]:
    out: dict[str, Any] = {"local": {}, "handlers": {}}
    for name, context in LOCAL_CONTEXTS.items():
        if context is None:
            out["local"][name] = await local(name)
            continue
        with decimal.localcontext(context):
            out["local"][name] = await local(name)
    refs = {name: await dur_probe.enqueue({"context": name}) for name in HANDLER_CONTEXTS}
    worker = app.worker(queues=["dur"], concurrency=len(refs), lease=2.007, poll_interval=0.1, handle_signals=False)
    running = asyncio.ensure_future(worker.run())
    try:
        for name, ref in refs.items():
            step = await ref.result(timeout=60)
            out["handlers"][name] = {**BY_TASK.get(str(ref.task_id), {}), "step": step}
    finally:
        worker.stop()
        await running
        await app.close()
    return out


if __name__ == "__main__":
    print(json.dumps(asyncio.run(contexts() if len(sys.argv) > 1 else main())), flush=True)
