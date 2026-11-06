"""A round trip of a virtual clock's wall time keeps the lease (PY15-B2, Python round 16): on a test
install, an ordinary worker with a 6 s lease, its async handler held on an event. Astra's probe
(rv_py15_jump_probe.py) set the clock 100 s back and then to where it was: monotonic time counted the
return as 100 s elapsed, so the worker abandoned a lease the engine still held with all 6 s left. Now
monotonic time moves only past the wall clock's high-water mark: neither ``set`` back nor ``advance``
back moves it, the handler keeps running, the engine's lease stays, and the task ends in epoch 1.

virtual_clock_jump.py   prints one JSON line
"""

from __future__ import annotations

import asyncio
import json
from datetime import timedelta
from typing import Any

import psycopg
import ripresa
from ripresa import testing
from ripresa._clock import sync_fake_now

clock = testing.VirtualClock()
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


async def main() -> None:
    worker = app.worker(queues=["jump"], lease=6.0, poll_interval=0.05, handle_signals=False)
    runner = asyncio.ensure_future(worker.run())
    out: dict[str, Any] = {}
    try:
        async with await psycopg.AsyncConnection.connect(app.dsn, autocommit=True) as db:
            ref = await jump.enqueue({})
            await asyncio.wait_for(entered.wait(), 20.0)
            wall, mono = clock.wall, clock.now()
            clock.set(wall - timedelta(seconds=100))
            clock.set(wall)  # Astra's round trip
            await asyncio.sleep(1.5)  # real time: the watchdog looks every few hundred ms
            out["set_round_trip"] = {"mono_delta": clock.now() - mono, "aborted": list(aborted)}
            out["set_round_trip"]["engine"] = await lease(db, ref.task_id)
            clock.set(wall - timedelta(seconds=100))
            clock.advance(100)  # back up to the mark with advance
            await asyncio.sleep(1.5)
            out["advance_round_trip"] = {"mono_delta": clock.now() - mono, "aborted": list(aborted)}
            out["advance_round_trip"]["engine"] = await lease(db, ref.task_id)
            clock.advance(2.1)  # past the mark: a renewal is due, as on a clock that never went back
            renewed = None
            for _ in range(500):
                renewed = await lease(db, ref.task_id)
                if renewed and renewed[3] is not None and renewed[3] > 5.0:
                    break
                await asyncio.sleep(0.01)
            out["renewed"] = {"mono_delta": clock.now() - mono, "engine": renewed}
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
