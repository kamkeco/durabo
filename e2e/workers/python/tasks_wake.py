"""Wake-ups (E07): the listener's tests (e2e/tests/sdk-python/wake.e2e.ts) run workers on queues
they choose by shard, so ``wake_job`` serves any queue a test enqueues it on (a claim takes a task
by its name and version, whatever its queue)."""

from __future__ import annotations

from typing import Any

from ripresa import Context

from tasks import app, fx


@app.task("wake_job", queue="wake")
async def wake_job(ctx: Context, p: dict[str, Any]) -> int:
    """Records its start, as its first line, and returns."""
    fx(ctx, "start", fenced=False)
    return ctx.epoch
