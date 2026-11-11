"""A virtual clock never moves backward (PY16-B1, Python round 17), nor while an attempt runs (round
18): on a test install, an ordinary worker with a 6 s lease, its async handler held on an event.
Astra's ``reverse`` scenario (rv_py16_probe.py) set a used clock 100 s back, then claimed a task and
advanced: the engine reaped a lease whose handler still ran and both epochs acted. Now ``set`` to an
earlier instant raises ``ValueError``, before any use, while the worker holds a lease and after, and
moves nothing; a forward move while the lease is held raises ``testing.AttemptRunning``; between
attempts every ``advance`` and forward ``set`` moves the engine's instant as asked.

virtual_clock_jump.py   prints one JSON line
"""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
import ripresa
from ripresa import testing
from ripresa._clock import sync_fake_now

START = datetime.now(UTC).replace(microsecond=0)
clock = testing.VirtualClock(START)
app = ripresa.App()
testing.install_clock(app, clock)
entered, release = asyncio.Event(), asyncio.Event()
aborted: list[int] = []

LEASE = (
    "select t.state, t.epoch, l.expires_at > ripresa.now(), extract(epoch from l.expires_at - ripresa.now())::float8"
    " from ripresa_test.tasks t left join ripresa.leases l on l.task_id = t.id where t.id = %s"
)


@app.task("jump", queue="jump")
async def jump(ctx: ripresa.Context, p: dict[str, Any]) -> str:
    entered.set()
    try:
        await release.wait()
    except asyncio.CancelledError:
        aborted.append(ctx.epoch)
        raise
    return f"epoch {ctx.epoch}"


async def lease(db: psycopg.AsyncConnection[Any], task_id: Any) -> list[Any]:
    await sync_fake_now(clock, db)
    row = await (await db.execute(LEASE, (task_id,))).fetchone()
    return list(row) if row else []


async def back(seconds: float) -> dict[str, Any]:
    """``set`` ``seconds`` before the clock's instant: what it raised, and whether anything moved."""
    wall, gen = clock.wall, clock.generation
    try:
        await clock.set(wall - timedelta(seconds=seconds))
        raised = None
    except ValueError as exc:
        raised = str(exc)
    return {"raised": raised, "moved": [clock.wall != wall, clock.generation != gen]}


async def main() -> None:
    out: dict[str, Any] = {"before_use": await back(1.0)}
    await clock.set(START)  # the same instant: not backward, allowed
    await clock.set(START + timedelta(seconds=10))
    out["forward_set"] = (clock.wall - START).total_seconds()
    worker = app.worker(queues=["jump"], lease=6.0, poll_interval=0.05, handle_signals=False)
    runner = asyncio.ensure_future(worker.run())
    try:
        async with await psycopg.AsyncConnection.connect(app.dsn, autocommit=True) as db:
            ref = await jump.enqueue({})
            await asyncio.wait_for(entered.wait(), 20.0)
            out["while_held"] = await back(100.0)  # Astra's reverse scenario can't be built
            wall, gen = clock.wall, clock.generation
            try:
                await clock.advance(2.1)
                out["forward_while_held"] = None
            except testing.AttemptRunning as exc:
                out["forward_while_held"] = str(exc)
            out["forward_moved"] = [clock.wall != wall, clock.generation != gen]
            out["held"] = {"aborted": list(aborted), "engine": await lease(db, ref.task_id)}
            release.set()
            out["result"] = await asyncio.wait_for(app.result(ref.task_id), 20.0)
            out["aborted"] = aborted
            wall, gen = clock.wall, clock.generation
            moves: list[float] = []
            for _ in range(4):  # between attempts: each move lands as asked
                await clock.advance(2.1)
                moves.append((clock.wall - wall).total_seconds())
            await clock.set(clock.wall + timedelta(seconds=0.5))
            moves.append((clock.wall - wall).total_seconds())
            out["moves"] = moves
            out["generations"] = clock.generation - gen
            out["after_use"] = await back(1.0)
    finally:
        release.set()
        worker.stop()
        await asyncio.wait_for(runner, 30.0)
        await app.close()
    print(json.dumps(out, default=str), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
