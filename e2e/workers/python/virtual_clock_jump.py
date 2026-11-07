"""A virtual clock never moves backward (PY16-B1, Python round 17): on a test install, an ordinary
worker with a 6 s lease, its async handler held on an event. Astra's ``reverse`` scenario
(rv_py16_probe.py) set a used clock 100 s back, then claimed a task and advanced: the engine's time
moved while monotonic time waited for the old high-water mark, so the engine reaped a lease whose
handler still ran and both epochs acted. Now ``set`` to an earlier instant raises ``ValueError``,
before any use and while the worker holds a lease, and moves nothing; every ``advance`` and forward
``set`` moves wall and monotonic time by the same amount, and the lease renews as it should.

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
    " from ripresa.tasks t left join ripresa.leases l on l.task_id = t.id where t.id = %s"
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


def back(seconds: float) -> dict[str, Any]:
    """``set`` ``seconds`` before the clock's instant: what it raised, and whether anything moved."""
    wall, mono, gen = clock.wall, clock.now(), clock.generation
    try:
        clock.set(wall - timedelta(seconds=seconds))
        raised = None
    except ValueError as exc:
        raised = str(exc)
    return {"raised": raised, "moved": [clock.wall != wall, clock.now() != mono, clock.generation != gen]}


async def main() -> None:
    out: dict[str, Any] = {"before_use": back(1.0)}
    clock.set(START)  # the same instant: not backward, allowed
    clock.set(START + timedelta(seconds=10))
    out["forward_set"] = (clock.wall - START).total_seconds()
    worker = app.worker(queues=["jump"], lease=6.0, poll_interval=0.05, handle_signals=False)
    runner = asyncio.ensure_future(worker.run())
    try:
        async with await psycopg.AsyncConnection.connect(app.dsn, autocommit=True) as db:
            ref = await jump.enqueue({})
            await asyncio.wait_for(entered.wait(), 20.0)
            wall, mono = clock.wall, clock.now()
            out["while_held"] = back(100.0)  # Astra's reverse scenario can't be built
            await asyncio.sleep(1.0)  # real time: the watchdog looks every few hundred ms
            out["held"] = {"aborted": list(aborted), "engine": await lease(db, ref.task_id)}
            moves: list[list[float]] = []
            for _ in range(4):  # 8.4 s in all, past the 6 s lease: renewed all the way
                clock.advance(2.1)
                moves.append([(clock.wall - wall).total_seconds(), clock.now() - mono])
                renewed = None
                for _ in range(500):
                    renewed = await lease(db, ref.task_id)
                    if renewed and renewed[3] is not None and renewed[3] > 5.0:
                        break
                    await asyncio.sleep(0.01)
            clock.set(clock.wall + timedelta(seconds=0.5))
            moves.append([(clock.wall - wall).total_seconds(), clock.now() - mono])
            out["moves"] = moves
            out["renewed"] = await lease(db, ref.task_id)
            release.set()
            out["result"] = await asyncio.wait_for(app.result(ref.task_id), 20.0)
            out["aborted"] = aborted
    finally:
        release.set()
        worker.stop()
        await asyncio.wait_for(runner, 30.0)
        await app.close()
    print(json.dumps(out, default=str), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
