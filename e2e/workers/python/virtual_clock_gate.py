"""A virtual clock against a production install (PY15-B1, Python round 16): every call of an App on
``testing.VirtualClock`` that would set ``ripresa.fake_now`` raises ``RipresaError`` before anything
else, and its worker claims nothing; on a test install the same App works. Astra's probe
(rv_py15_clock_probe.py): an ordinary worker on a 3 s lease, its async handler held for 4 s of real
time while the engine's clock ran on, so the engine reclaimed the lease and both epochs acted.

virtual_clock_gate.py production   the test turned the installation's test_install off first
virtual_clock_gate.py test         the test install as the fixture made it
virtual_clock_gate.py replacement  verified on the test install, then the database reinstalled
                                   normally under the same App (PY16-B2, Astra's rv_py16_probe.py)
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
real = ripresa.App()  # the same database on the real clock, which never asks
epochs: list[int] = []


@app.task("gate_job", queue="gate")
async def gate_job(ctx: ripresa.Context, p: dict[str, Any]) -> int:
    epochs.append(ctx.epoch)  # the user-code effect that ran in both epochs before the fix
    await asyncio.sleep(4.0 if p.get("hold") else 0)  # real time: past a 3 s lease of the engine's
    return ctx.epoch


real_job = real.task("gate_job", queue="gate")(gate_job.fn)


async def refused(call: Any) -> str | None:
    """The RipresaError ``call`` raised, or None when it didn't raise one."""
    try:
        result = call()
        if asyncio.iscoroutine(result):
            await result
    except ripresa.RipresaError as exc:
        return str(exc)
    return None


async def production() -> dict[str, Any]:
    ref = await real_job.enqueue({"hold": True})  # a real-clock App still enqueues
    out: dict[str, Any] = {
        "enqueue": await refused(lambda: gate_job.enqueue({})),
        "sync_enqueue": await refused(lambda: gate_job.sync.enqueue({})),
        "info": await refused(lambda: app.info(ref.task_id)),
        "migrate": await refused(app.migrate),
        "sync_migrate": await refused(app.sync.migrate),
        "history": await refused(lambda: testing.history(app, ref)),
    }
    worker = app.worker(queues=["gate"], lease=3.0, poll_interval=0.05, handle_signals=False)
    out["worker"] = await refused(lambda: asyncio.wait_for(worker.run(), 30.0))
    # PY16-S1: stop() after the refused start, as a `finally: worker.stop()` does. Before the fix its
    # callback raised AssertionError in the event loop ("Exception in callback Worker._request_stop").
    loop = asyncio.get_running_loop()
    errors: list[str] = []
    loop.set_exception_handler(lambda _loop, context: errors.append(repr(context.get("exception") or context)))
    worker.stop()
    worker.stop()
    await asyncio.sleep(0.2)
    loop.set_exception_handler(None)
    out["stop_errors"] = errors
    async with await psycopg.AsyncConnection.connect(app.dsn, autocommit=True) as db:
        row = await (
            await db.execute("select state, epoch from ripresa.tasks where id = %s", (ref.task_id,))
        ).fetchone()
    out["task"] = list(row) if row else None
    out["epochs"] = epochs
    return out


async def test_install() -> dict[str, Any]:
    ref = await gate_job.enqueue({})
    worker = app.worker(queues=["gate"], lease=3.0, poll_interval=0.05, handle_signals=False)
    runner = asyncio.ensure_future(worker.run())
    try:
        result = await asyncio.wait_for(app.result(ref.task_id), 30.0)
    finally:
        worker.stop()
        await asyncio.wait_for(runner, 30.0)
    return {"result": result, "epochs": epochs, "sync_info": app.sync.info(ref.task_id) is not None}


async def replacement() -> dict[str, Any]:
    """Astra's ``replacement``: the App's calls pass on the test install; its async pool is closed
    and its sync pool kept; the database is reinstalled normally (no ``ripresa.install_test``). The
    same App then refuses at its next call on a new connection (enqueue, a worker's start) and, on
    the sync pool's kept connection, at its next sync (after the clock moved), and claims nothing."""
    before = {"info": await app.info(uuid.uuid4()), "sync_info": app.sync.info(uuid.uuid4())}
    await app.close()  # the sync pool stays open, its connection already synced
    with psycopg.connect(app.dsn, autocommit=True) as c:
        c.execute("drop schema ripresa_v1 cascade")
        c.execute("drop schema ripresa cascade")
    normal = ripresa.App(app.dsn)  # an ordinary reinstall: not a test install
    await normal.migrate()
    await normal.close()
    ref = await real_job.enqueue({"hold": True})  # a real-clock App still enqueues
    await clock.advance(1)  # the kept sync connection syncs at its next call
    out: dict[str, Any] = {
        "before": before,
        "enqueue": await refused(lambda: gate_job.enqueue({})),
        "sync_enqueue": await refused(lambda: gate_job.sync.enqueue({})),
        "history": await refused(lambda: testing.history(app, ref)),
    }
    worker = app.worker(queues=["gate"], lease=3.0, poll_interval=0.05, handle_signals=False)
    out["worker"] = await refused(lambda: asyncio.wait_for(worker.run(), 30.0))
    async with await psycopg.AsyncConnection.connect(app.dsn, autocommit=True) as db:
        row = await (
            await db.execute(
                "select t.state, t.epoch, i.test_install from ripresa.tasks t, ripresa.installation i where t.id = %s",
                (ref.task_id,),
            )
        ).fetchone()
    out["task"] = list(row) if row else None
    out["epochs"] = epochs
    return out


async def real_clock() -> dict[str, Any]:
    """An App on the real clock costs nothing per statement: its pools have no checkout check, and
    its sessions never set ripresa.fake_now."""
    ref = await real_job.enqueue({})
    await real.info(ref.task_id)
    pool = await real._get_pool()  # pyright: ignore[reportPrivateUsage]
    async with pool.connection() as conn:
        row = await (await conn.execute("select current_setting('ripresa.fake_now', true)")).fetchone()
    return {"check": pool._check is not None, "fake_now": row[0] if row else None}  # pyright: ignore[reportPrivateUsage]


MODES = {"production": production, "test": test_install, "replacement": replacement, "real": real_clock}


async def main(mode: str) -> None:
    try:
        out = await MODES[mode]()
    finally:
        await app.close()
        app.sync.close()
        await real.close()
    print(json.dumps(out, default=str), flush=True)


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
