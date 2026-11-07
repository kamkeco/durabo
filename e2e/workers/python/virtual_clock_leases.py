"""A virtual clock's leases are real time (Python round 18, the coordinator's decision after PY17-B1).

The SDK's lease timers (the renewal cadence, the local lease deadline, the watchdog) run on real
monotonic time whatever the App's clock; the VirtualClock moves only the engine's time.

virtual_clock_leases.py running   Astra's rv_py17_probe.py ``running``: a worker on a 6 s lease and
                                  both producer pools kept across a normal reinstall of the database
                                  (production), without moving the clock; the handler is held for 7 s
                                  of real time, then a tick, then released. The worker's first
                                  renewal opens its connection after the reinstall, and that
                                  connection's sync refuses the production install
virtual_clock_leases.py warm      the same, but a first task ran before the reinstall, so the
                                  renewal connection is open and synced already and never asks
                                  again while the clock stands still: it renews against the
                                  production engine, both in real time

Prints one JSON line.
"""

from __future__ import annotations

import asyncio
import json
import sys
import uuid
from typing import Any

import psycopg
import ripresa
from ripresa import testing

clock = testing.VirtualClock()
app = ripresa.App()
testing.install_clock(app, clock)
entered = asyncio.Event()
release = asyncio.Event()
effects: list[list[Any]] = []  # [task id, epoch, the engine's state of the task when the effect ran]
aborted: list[int] = []

_STATE = "select t.state, t.epoch, i.test_install from ripresa.tasks t, ripresa.installation i where t.id = %s"
_TICK = "select * from ripresa_v1.tick(null, 100)"


@app.task("lease_job", queue="leases")
async def lease_job(ctx: ripresa.Context, p: dict[str, Any]) -> int:
    if p.get("warm"):
        await asyncio.sleep(1.0)  # real time: a renewal (every 2 s, the first at once) opens its connection
        return ctx.epoch
    entered.set()
    try:
        await release.wait()
    except asyncio.CancelledError:
        aborted.append(ctx.epoch)
        raise
    with psycopg.connect(app.dsn, autocommit=True) as db:  # the external effect, and what the engine says then
        row = db.execute(_STATE, (ctx.task_id,)).fetchone()
    effects.append([str(ctx.task_id), ctx.epoch, list(row) if row else None])
    return ctx.epoch


def engine(task_id: Any, tick: bool = False) -> list[Any] | None:
    with psycopg.connect(app.dsn, autocommit=True) as db:
        if tick:
            db.execute(_TICK)
        row = db.execute(_STATE, (task_id,)).fetchone()
    return list(row) if row else None


async def running(warm: bool = False) -> dict[str, Any]:
    await app.info(uuid.uuid4())  # opens the async producer pool
    app.sync.info(uuid.uuid4())  # and the sync one
    worker = app.worker(queues=["leases"], lease=6.0, concurrency=1, poll_interval=0.05, handle_signals=False)
    runner = asyncio.ensure_future(worker.run())
    out: dict[str, Any] = {}
    try:
        if warm:  # a lease held for a while: the renewal connection opens and syncs on the test install
            first = await lease_job.enqueue({"warm": True})
            out["warm"] = await asyncio.wait_for(app.result(first.task_id), 30.0)
        await asyncio.sleep(1.0)
        with psycopg.connect(app.dsn, autocommit=True) as db:
            db.execute("drop schema ripresa_v1 cascade")
            db.execute("drop schema ripresa cascade")
        normal = ripresa.App(app.dsn)  # an ordinary reinstall: a production install
        await normal.migrate()
        await normal.close()
        refs = []
        for name, call in (("sync", lambda: lease_job.sync.enqueue({})), ("async", lambda: lease_job.enqueue({}))):
            try:
                result = call()
                refs.append(await result if asyncio.iscoroutine(result) else result)
                out[f"{name}_enqueue"] = "accepted"
            except ripresa.RipresaError as exc:
                out[f"{name}_enqueue"] = str(exc)
        # A worker that stopped first (its listener reconnected while no installation was there, say)
        # claims nothing: that is the guard too.
        await asyncio.wait({runner, asyncio.ensure_future(entered.wait())}, timeout=30.0, return_when="FIRST_COMPLETED")
        out["claimed"] = entered.is_set()
        if entered.is_set():
            held = next(ref for ref in refs if engine(ref.task_id)[0] == "running")  # type: ignore[index]
            await asyncio.sleep(7.0)  # real time, past the 6 s lease
            out["after_7s"] = engine(held.task_id, tick=True)
            out["aborted_before_release"] = list(aborted)
        release.set()
        await asyncio.sleep(0.5)
        if warm:
            for ref in refs:
                out.setdefault("results", []).append(await asyncio.wait_for(app.result(ref.task_id), 30.0))
    finally:
        release.set()
        worker.stop()
        try:
            await asyncio.wait_for(runner, 30.0)
            out["worker_end"] = None
        except ripresa.RipresaError as exc:
            out["worker_end"] = type(exc).__name__
    out["effects"] = effects
    out["aborted"] = aborted
    return out


async def warm() -> dict[str, Any]:
    return await running(warm=True)


MODES = {"running": running, "warm": warm}


async def main(mode: str) -> None:
    try:
        out = await MODES[mode]()
    finally:
        await app.close()
        app.sync.close()
    print(json.dumps(out, default=str), flush=True)


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
