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
  sync_raises  as raises, from a plain function that raises before it returns an awaitable.

boundary.py stubborn exit|warn TASK_ID, boundary.py polite TASK_ID, boundary.py takeover TASK_ID

The observer's work is part of the attempt (PY12-B1). TASK_ID is a bnd_effect task the test
enqueued on queue bnd_effect, whose handler records ``handler`` in the e2e ledger (fx).

  stubborn  a 4 s lease and the given stuck_handler: held at the task's first after_claim, the
            observer ignores its signal and swallows every cancellation for 9 s, and so does a
            task it starts, each recording ``observer`` or ``child`` in fx every 50 ms. Once the
            hold began, this script holds the task's row lock, so no renewal gets through, records
            the lease's expiry in fx (``lease``, detail ``expires_ms``), and lets go 0.35 s after
            it. It then waits for the task to succeed.
  polite    a 60 s lease: held at the task's first after_claim, the observer and a task it starts
            ignore the signal but end when cancelled, recording ``cancelled``; the worker is
            stopped once the hold began, and the attempt is released.
  takeover  a plain worker on queue bnd_effect, until the task succeeds.

Every point is recorded in fx too (``point:<point>``, with its epoch). Prints one JSON object:
``events`` (each point with its info, values never among them), ``effects`` (the steps' functions
that ran, with their epoch), ``held`` (whether the hold began) and ``state`` (the task's final
state).

RIPRESA_DSN names the database, FX_URL the ledger.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import os
import sys
import threading
import time
from collections.abc import Awaitable
from typing import Any, Literal

import psycopg
import ripresa
from ripresa import Context, SyncContext
from ripresa.testing import BoundaryInfo, BoundaryPoint, BoundarySignal

MODE = sys.argv[1]
DSN = os.environ["RIPRESA_DSN"]
FX_URL = os.environ.get("FX_URL") or DSN
STUCK: Literal["exit", "warn"] = "warn" if MODE == "stubborn" and sys.argv[2] == "warn" else "exit"
EFFECT_ID = sys.argv[-1] if MODE in ("stubborn", "polite", "takeover") else None
OBSERVED = asyncio.Event()  # stubborn: the observer and the task it started have both ended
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


_fx_conn: list[psycopg.Connection[Any]] = []
_fx_lock = threading.Lock()


def mark(what: str, phase: str, epoch: int | None, detail: Any = None) -> None:
    """Records ``<task>/<what>`` in fx at once, on this script's own ledger connection."""
    with _fx_lock:
        if not _fx_conn:
            _fx_conn.append(psycopg.connect(FX_URL, autocommit=True))
        _fx_conn[0].execute(
            "select e2e.fx_record(%s::text, %s::text, %s::text, %s::bigint, %s::int, %s::jsonb)",
            (
                f"{EFFECT_ID}/{what}",
                phase,
                EFFECT_ID,
                epoch,
                os.getpid(),
                None if detail is None else json.dumps(detail),
            ),
        )


async def _stubborn(what: str, epoch: int, until: float) -> None:
    """Records ``what`` every 50 ms until ``until``, whatever cancels it meanwhile."""
    while time.monotonic() < until:
        try:
            await asyncio.sleep(0.05)
        except asyncio.CancelledError:
            pass  # swallowed: it goes on
        mark(what, "tick", epoch)


async def _polite(what: str, epoch: int) -> None:
    try:
        await asyncio.sleep(3600)
    except asyncio.CancelledError:
        mark(what, "cancelled", epoch)
        raise


CHILDREN: set[asyncio.Future[None]] = set()  # the observer's tasks, kept from the garbage collector


async def _held(info: BoundaryInfo) -> None:
    """stubborn and polite: the hold at the effect task's first after_claim; neither looks at its signal."""
    epoch = int(info.epoch or 0)
    HELD.set()
    if MODE == "stubborn":
        until = time.monotonic() + 9.0
        child = asyncio.ensure_future(_stubborn("child", epoch, until))
        try:
            await _stubborn("observer", epoch, until)
            while not child.done():
                try:
                    await asyncio.wait({child})
                except asyncio.CancelledError:
                    pass
        finally:
            OBSERVED.set()
    else:
        CHILDREN.add(asyncio.ensure_future(_polite("child", epoch)))
        await _polite("observer", epoch)


def _event(point: BoundaryPoint, info: BoundaryInfo) -> None:
    seen = {key: value for key, value in dataclasses.asdict(info).items() if value is not None}
    EVENTS.append({"point": point, **{k: str(v) if k == "task_id" else v for k, v in seen.items()}})


def sync_observer(point: BoundaryPoint, info: BoundaryInfo, signal: BoundarySignal) -> Awaitable[None]:
    """sync_raises: a callable observer, not an async one, that raises before returning an awaitable
    at bnd_flow's first after_claim (PY12-S1)."""
    if point == "after_claim" and info.epoch == 1 and str(info.task_id) == TARGET.get("id"):
        _event(point, info)
        raise RuntimeError("the test's synchronous observer fails")
    return observer(point, info, signal)


async def observer(point: BoundaryPoint, info: BoundaryInfo, signal: BoundarySignal) -> None:
    _event(point, info)
    if EFFECT_ID is not None and str(info.task_id) == EFFECT_ID:
        mark(f"point:{point}", str(info.outcome or ""), info.epoch)
        if MODE in ("stubborn", "polite") and point == "after_claim" and info.epoch == 1:
            await _held(info)
        return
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


@app.task("bnd_effect", queue="bnd_effect")
async def bnd_effect(ctx: Context, p: dict[str, Any]) -> str:
    mark("handler", "done", ctx.epoch)
    return "done"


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


async def effect_main() -> dict[str, Any]:
    """stubborn, polite and takeover: the test enqueued the bnd_effect task EFFECT_ID."""
    lease = {"stubborn": 4.0, "polite": 60.0}.get(MODE, 4.0)
    worker = app.worker(queues=["bnd_effect"], concurrency=1, lease=lease, poll_interval=0.05, shutdown_grace=30,
                        stuck_handler=STUCK, handle_signals=False, boundary=observer)  # fmt: skip
    running = asyncio.ensure_future(worker.run())
    state = ""
    async with await psycopg.AsyncConnection.connect(DSN, autocommit=True) as db:
        if MODE != "takeover":
            await asyncio.wait_for(HELD.wait(), 30)
        if MODE == "stubborn":
            async with db.transaction():  # no renewal gets through: it waits for this lock
                await db.execute("select 1 from ripresa.tasks where id = %s for update", (EFFECT_ID,))
                query = ("select extract(epoch from expires_at) * 1000 as expires_ms,"
                         " extract(epoch from expires_at - clock_timestamp()) as left_s"
                         " from ripresa.leases where task_id = %s")  # fmt: skip
                row = await (await db.execute(query, (EFFECT_ID,))).fetchone()
                assert row is not None
                mark("lease", "expires", 1, {"expires_ms": float(row[0])})
                await asyncio.sleep(max(0.0, float(row[1])) + 0.35)
        elif MODE == "polite":
            row = await (await db.execute(
                "select extract(epoch from expires_at) * 1000 from ripresa.leases where task_id = %s", (EFFECT_ID,)
            )).fetchone()  # fmt: skip
            assert row is not None
            mark("lease", "expires", 1, {"expires_ms": float(row[0])})
            worker.stop()  # the signal aborts: the observer and its task are cancelled, and end
        for _ in range(400):
            found = await (
                await db.execute("select state from ripresa_test.tasks where id = %s", (EFFECT_ID,))
            ).fetchone()
            state = str(found[0]) if found is not None else ""
            ended = any(e["point"] == "attempt_ended" and e.get("task_id") == EFFECT_ID for e in EVENTS)
            if (MODE == "polite" and ended) or state == "succeeded":
                break
            await asyncio.sleep(0.05)
        if MODE == "stubborn":
            await asyncio.wait_for(OBSERVED.wait(), 30)
    worker.stop()
    await running
    await app.close()
    return {"events": EVENTS, "held": HELD.is_set(), "state": state}


async def main() -> dict[str, Any]:
    if EFFECT_ID is not None:
        return await effect_main()
    tasks = {"points": [bnd_flow, bnd_flow_sync, bnd_fails]}.get(MODE, [bnd_flow])
    refs = [await app.enqueue(task, {}) for task in tasks]  # type: ignore[arg-type]
    TARGET["id"] = str(refs[0].task_id)
    if MODE == "cancel_lost":
        _hold_acknowledge()
    worker = app.worker(queues=["bnd"], concurrency=3, lease=3, poll_interval=0.1, shutdown_grace=30,
                        handle_signals=False, boundary=sync_observer if MODE == "sync_raises" else observer)  # fmt: skip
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
            query = "select id, state from ripresa_test.tasks where id = any(%s)"
            rows = await (await db.execute(query, ([ref.task_id for ref in refs],))).fetchall()
            states = {str(row[0]): str(row[1]) for row in rows}
            epoch = {"lost": 1, "raises": 1, "sync_raises": 1, "stop": 2}.get(MODE)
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
