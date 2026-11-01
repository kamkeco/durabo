"""The testing observer, ``boundary(point, info, signal)`` (Python round 12, item 7), as
e2e/tests/sdk-python/boundary.e2e.ts drives it.

boundary.py MODE

Runs a worker in this process with an observer that records every point it is awaited at, with
its info, and runs one task:

  points  bnd_flow (async) and bnd_flow_sync: a step, a step that fails and is caught, a
          transactional step and a sleep, then, replayed, the completion; and bnd_fails, which
          raises. Nothing is held.
  lost    bnd_flow, held at its first after_checkpoint until the signal aborts: the test's script
          expires the lease meanwhile, so the next renewal finds it lost.
  cancel  bnd_flow, held at after_claim: the task is cancelled meanwhile.
  cancel_lost  as cancel, and the attempt's acknowledge_cancel waits until the test's script has
          expired the lease, so it is answered lease_lost (conformance round 9's
          cancel/forced-one-lease-after-request).
  stop    bnd_flow, held at before_complete in its second attempt: the worker is stopped meanwhile.
  raises  the observer raises at bnd_flow's first after_claim.

Prints one JSON object: ``events`` (each point with its info, values never among them),
``effects`` (the steps' functions that ran, with their epoch), ``held`` (whether the hold began) and
``state`` (the task's final state).

RIPRESA_DSN names the database.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import os
import sys
from typing import Any

import psycopg
import ripresa
from ripresa import Context, SyncContext
from ripresa.testing import BoundaryInfo, BoundaryPoint, BoundarySignal

MODE = sys.argv[1]
DSN = os.environ["RIPRESA_DSN"]
EVENTS: list[dict[str, Any]] = []
EFFECTS: list[str] = []
HELD = asyncio.Event()
app = ripresa.App(DSN)
TARGET: dict[str, Any] = {}


def _hold_here(point: BoundaryPoint, info: BoundaryInfo) -> bool:
    if info.task_id is None or str(info.task_id) != TARGET.get("id") or HELD.is_set():
        return False
    wanted = {
        "lost": ("after_checkpoint", 1),
        "cancel": ("after_claim", 1),
        "cancel_lost": ("after_claim", 1),
        "stop": ("before_complete", 2),
    }
    return wanted.get(MODE) == (point, info.epoch)


async def observer(point: BoundaryPoint, info: BoundaryInfo, signal: BoundarySignal) -> None:
    seen = {key: value for key, value in dataclasses.asdict(info).items() if value is not None}
    EVENTS.append({"point": point, **{k: str(v) if k == "task_id" else v for k, v in seen.items()}})
    if MODE == "raises" and point == "after_claim" and info.epoch == 1:
        raise RuntimeError("the test's observer fails")
    if _hold_here(point, info):
        HELD.set()
        await signal.wait()


def _effect(ctx: Context | SyncContext, what: str) -> str:
    EFFECTS.append(f"{what}@{ctx.epoch}")
    return what


async def _ledger(conn: psycopg.AsyncConnection[Any]) -> int:
    await conn.execute("select 1")
    return 1


def _ledger_sync(conn: psycopg.Connection[Any]) -> int:
    conn.execute("select 1")
    return 1


def _flaky(ctx: Context | SyncContext) -> None:
    _effect(ctx, "flaky")
    raise ripresa.NonRetryable("the step fails, and the handler catches it")


@app.task("bnd_flow", queue="bnd")
async def bnd_flow(ctx: Context, p: dict[str, Any]) -> str:
    await ctx.step("first", lambda: _effect(ctx, "first"))
    try:
        await ctx.step("flaky", lambda: _flaky(ctx))
    except ripresa.NonRetryable:
        pass
    await ctx.transaction("ledger", _ledger)
    await ctx.sleep(float(p.get("secs", 0.3)), name="nap")
    return "done"


@app.task("bnd_flow_sync", queue="bnd")
def bnd_flow_sync(ctx: SyncContext, p: dict[str, Any]) -> str:
    ctx.step("first", lambda: _effect(ctx, "first"))
    try:
        ctx.step("flaky", lambda: _flaky(ctx))
    except ripresa.NonRetryable:
        pass
    ctx.transaction("ledger", _ledger_sync)
    ctx.sleep(float(p.get("secs", 0.3)), name="nap")
    return "done"


@app.task("bnd_fails", queue="bnd")
async def bnd_fails(ctx: Context, p: dict[str, Any]) -> str:
    raise ripresa.NonRetryable("it fails for good")


ACKNOWLEDGING = asyncio.Event()  # cancel_lost: the attempt's acknowledge_cancel waits for EXPIRED
EXPIRED = asyncio.Event()


def _hold_acknowledge() -> None:
    from ripresa import _worker
    from ripresa._sql import ACKNOWLEDGE_CANCEL

    finish = _worker.Worker._finish_call

    async def held(self: Any, run: Any, sql: Any, extra: tuple[Any, ...]) -> Any:
        if sql is ACKNOWLEDGE_CANCEL:
            ACKNOWLEDGING.set()
            await EXPIRED.wait()
        return await finish(self, run, sql, extra)

    _worker.Worker._finish_call = held  # type: ignore[method-assign]


async def _expire(db: psycopg.AsyncConnection[Any]) -> None:
    async with db.transaction():
        await db.execute("select 1 from ripresa.tasks where id = %s for no key update", (TARGET["id"],))
        await db.execute(
            "update ripresa.leases set expires_at = clock_timestamp() - interval '1 second' where task_id = %s",
            (TARGET["id"],),
        )


async def main() -> dict[str, Any]:
    tasks = {"points": [bnd_flow, bnd_flow_sync, bnd_fails]}.get(MODE, [bnd_flow])
    refs = [await app.enqueue(task, {}) for task in tasks]  # type: ignore[arg-type]
    TARGET["id"] = str(refs[0].task_id)
    if MODE == "cancel_lost":
        _hold_acknowledge()
    worker = app.worker(queues=["bnd"], concurrency=3, lease=3, poll_interval=0.1, shutdown_grace=30,
                        handle_signals=False, boundary=observer)  # fmt: skip
    running = asyncio.ensure_future(worker.run())
    async with await psycopg.AsyncConnection.connect(DSN, autocommit=True) as db:
        if MODE == "lost":
            await HELD.wait()
            await _expire(db)
        elif MODE in ("cancel", "cancel_lost"):
            await HELD.wait()
            await db.execute("select ripresa_v1.cancel(%s)", (TARGET["id"],))
            if MODE == "cancel_lost":
                await ACKNOWLEDGING.wait()
                await _expire(db)
                EXPIRED.set()
        elif MODE == "stop":
            await HELD.wait()
            worker.stop()
            worker.stop()  # a second stop skips the grace: the held attempt is stopped at once
        states: dict[str, str] = {}
        for _ in range(300):
            query = "select id, state from ripresa.tasks where id = any(%s)"
            rows = await (await db.execute(query, ([ref.task_id for ref in refs],))).fetchall()
            states = {str(row[0]): str(row[1]) for row in rows}
            epoch = {"lost": 1, "raises": 1, "stop": 2}.get(MODE)
            ended = any(e["point"] == "attempt_ended" and e.get("epoch") == epoch for e in EVENTS)
            settled = all(s in ("succeeded", "failed", "cancelled") for s in states.values())
            if (settled and epoch is None) or (epoch is not None and ended):
                break
            await asyncio.sleep(0.1)
    worker.stop()
    await running
    await app.close()
    return {"events": EVENTS, "effects": EFFECTS, "held": HELD.is_set(), "ids": [str(r.task_id) for r in refs],
            "states": states}  # fmt: skip


if __name__ == "__main__":
    print(json.dumps(asyncio.run(main()), default=str), flush=True)
