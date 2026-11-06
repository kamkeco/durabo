"""A virtual clock against a production install (PY15-B1, Python round 16): every call of an App on
``testing.VirtualClock`` that would set ``ripresa.fake_now`` raises ``RipresaError`` before anything
else, and its worker claims nothing; on a test install the same App works. Astra's probe
(rv_py15_clock_probe.py): an ordinary worker on a 3 s lease, its async handler held for 4 s of real
time while the engine's clock ran on, so the engine reclaimed the lease and both epochs acted.

virtual_clock_gate.py production   the test turned the installation's test_install off first
virtual_clock_gate.py test         the test install as the fixture made it
Prints one JSON line.
"""

from __future__ import annotations

import asyncio
import json
import sys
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


async def main(mode: str) -> None:
    try:
        out = await (production() if mode == "production" else test_install())
    finally:
        await app.close()
        app.sync.close()
        await real.close()
    print(json.dumps(out, default=str), flush=True)


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
