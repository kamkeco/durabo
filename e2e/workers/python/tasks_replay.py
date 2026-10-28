"""Replay tasks for the re-review's regressions: the order durable calls take their sequence numbers
in, ``ctx.race``, exact failures and stored values. They register on the app of ``tasks.py`` and
record effects the same way; ``worker.py`` imports this module.
"""

from __future__ import annotations

import asyncio
import functools
from typing import Any

from ripresa import Context

from tasks import app, fx


def _named(ctx: Context, name: str) -> str:
    fx(ctx, name, "done")
    return name


def _fails() -> str:
    raise ValueError("caught")


@app.task("completed_any_order", queue="flow")
async def completed_any_order(ctx: Context, p: dict[str, Any]) -> list[str]:
    """Steps awaited through asyncio.as_completed, which schedules their coroutines in any order,
    after a caught failure and before a sleep. Each step takes its number when ``ctx.step`` is
    called, so the replay after the sleep agrees with the first run whatever runs first."""
    try:
        await ctx.step("fails", _fails)
    except ValueError:
        pass
    calls = [ctx.step(name, functools.partial(_named, ctx, name)) for name in "abcdefgh"]
    got = [await call for call in asyncio.as_completed(calls)]
    await ctx.sleep(float(p.get("secs", 0.2)))
    return sorted(got)
