"""Wake-ups (E07): the listener's tests (e2e/tests/sdk-python/wake.e2e.ts) run workers on queues
they choose by shard, so ``wake_job`` serves any queue a test enqueues it on (a claim takes a task
by its name and version, whatever its queue)."""

from __future__ import annotations

import asyncio
import time
from typing import Any

from ripresa import Context

from tasks import app, fx


@app.task("wake_job", queue="wake")
async def wake_job(ctx: Context, p: dict[str, Any]) -> int:
    """Records its start, as its first line, then sleeps ``sleep`` seconds (none by default) and
    returns: a long one keeps its slot busy."""
    fx(ctx, "start", fenced=False)
    if p.get("sleep"):
        await asyncio.sleep(float(p["sleep"]))
    return ctx.epoch


@app.task("wake_awaits", queue="wake")
async def wake_awaits(ctx: Context, p: dict[str, Any]) -> int:
    """Awaits 50 ms at a time for ``secs`` seconds, then records ``awaits`` with how late each
    await returned (ms) and the worker process's CPU time over the loop, in cores
    (``time.process_time``, every thread of the process): a claim loop that never yields holds the
    awaits back and burns a core."""
    fx(ctx, "start", fenced=False)
    step, secs = 0.05, float(p.get("secs", 3.0))
    cpu, began = time.process_time(), time.monotonic()
    late: list[float] = []
    while time.monotonic() - began < secs:
        before = time.monotonic()
        await asyncio.sleep(step)
        late.append(round((time.monotonic() - before - step) * 1000, 1))
    cores = (time.process_time() - cpu) / (time.monotonic() - began)
    fx(ctx, "awaits", detail={"late_ms": late, "cores": round(cores, 4)}, fenced=False)
    return ctx.epoch
