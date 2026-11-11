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

The engine's time never moves while an attempt runs (Python round 18, PY17-B2):

virtual_clock_leases.py jump      Astra's ``jump``, five trials: ``advance(20)`` past a 6 s lease
                                  while the handler is held, then a tick (on the clock), then the
                                  handler released
virtual_clock_leases.py inflight  ``advance(20)`` while a claim is in flight (held at ``claim.sent``,
                                  the task already claimed in the engine)
virtual_clock_leases.py idle      100 advances while an idle worker polls every 10 ms; then five
                                  tasks, each run between two advances, read their lease's expiry
virtual_clock_leases.py drain     ``drain(auto_advance=True)`` of a receive timeout of an hour, a
                                  day's sleep and a total deadline of an hour

Prints one JSON line.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import sys
import time
import uuid
from datetime import datetime, timedelta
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
async def lease_job(ctx: ripresa.Context, p: dict[str, Any]) -> Any:
    if p.get("warm"):
        await asyncio.sleep(1.0)  # real time: a renewal (every 2 s, the first at once) opens its connection
        return ctx.epoch
    if p.get("probe"):  # the engine's time at the claim: the lease's expiry less the lease
        with psycopg.connect(app.dsn, autocommit=True) as db:
            row = db.execute("select expires_at from ripresa.leases where task_id = %s", (ctx.task_id,)).fetchone()
        claimed_at: datetime | None = row[0] - timedelta(seconds=6) if row else None
        return {"claimed_at": claimed_at, "wall": clock.wall}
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


@app.task("flow_job", queue="leases")
async def flow_job(ctx: ripresa.Context, p: dict[str, Any]) -> str:
    got = await ctx.receive("never", timeout=3_600)  # an hour's receive timeout
    await ctx.sleep(86_400)  # a day's sleep
    return f"woke after {type(got).__name__}"


@app.task("nap_job", queue="leases")
async def nap_job(ctx: ripresa.Context, p: dict[str, Any]) -> str:
    await ctx.sleep(86_400)  # past its total deadline of an hour: the engine fails it while it sleeps
    return "never"


async def move(seconds: float) -> Any:
    """``clock.advance``, a coroutine since round 18 (80e35c0c's returned at once)."""
    moved = clock.advance(seconds)
    return await moved if inspect.isawaitable(moved) else moved


def engine(task_id: Any, tick: bool = False, synced: bool = False) -> list[Any] | None:
    with psycopg.connect(app.dsn, autocommit=True) as db:
        if synced:  # the engine on the clock: the tick and the read see its time
            db.execute("select set_config('ripresa.fake_now', %s, false)", (clock.fake_now(),))
        if tick:
            db.execute(_TICK)
        row = db.execute(_STATE, (task_id,)).fetchone()
    return list(row) if row else None


async def running(warm: bool = False) -> dict[str, Any]:
    await app.info(uuid.uuid4())  # opens the async producer pool
    app.sync.info(uuid.uuid4())  # and the sync one
    # Warm: every connection of the worker opened and synced before the reinstall, and kept (one pool
    # connection, no listener, which would reconnect while the schemas are gone and be refused).
    kept: dict[str, Any] = {"wake_ups": False, "pool_size": 1} if warm else {}
    worker = app.worker(queues=["leases"], lease=6.0, concurrency=1, poll_interval=0.05, handle_signals=False, **kept)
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


def _worker(**settings: Any) -> ripresa.Worker:
    settings.setdefault("poll_interval", 0.05)
    return app.worker(queues=["leases"], lease=6.0, concurrency=1, handle_signals=False, **settings)


async def _stopped(worker: ripresa.Worker, runner: asyncio.Future[None]) -> None:
    release.set()
    testing.disarm()
    worker.stop()
    await asyncio.wait_for(runner, 30.0)


async def _refused(seconds: float) -> str | None:
    """What ``advance(seconds)`` raised, or None when it moved the clock."""
    try:
        await move(seconds)
    except Exception as exc:  # noqa: BLE001 - testing.AttemptRunning; its name is what the test reads
        return f"{type(exc).__name__}: {exc}"
    return None


async def _result(task_id: Any) -> Any:
    """The task's result, or None if it hasn't one within 10 s (a reaped task waits for its retry's
    back-off on the engine's clock, which nothing moves)."""
    try:
        return await asyncio.wait_for(app.result(task_id), 10.0)
    except TimeoutError:
        return None


async def jump() -> dict[str, Any]:
    worker = _worker()
    runner = asyncio.ensure_future(worker.run())
    trials: list[dict[str, Any]] = []
    try:
        for _ in range(5):
            entered.clear()
            release.clear()
            ref = await lease_job.enqueue({})
            await asyncio.wait_for(entered.wait(), 30.0)
            engine(ref.task_id, tick=True, synced=True)  # warm, as Astra's probe did
            raised = await _refused(20)
            reap = engine(ref.task_id, tick=True, synced=True)
            release.set()
            result = await _result(ref.task_id)
            trials.append({"task": str(ref.task_id), "raised": raised, "reap": reap, "result": result})
    finally:
        await _stopped(worker, runner)
    return {"trials": trials, "effects": effects, "aborted": aborted}


async def inflight() -> dict[str, Any]:
    ref = await lease_job.enqueue({})
    testing.arm("claim.sent", "hold")  # the first claim, which takes the task, holds once answered
    worker = _worker(wake_ups=False)
    runner = asyncio.ensure_future(worker.run())
    out: dict[str, Any] = {"task": str(ref.task_id)}
    try:
        give_up = time.monotonic() + 30.0
        while testing.fired("claim.sent") < 1 and time.monotonic() < give_up:
            await asyncio.sleep(0.01)
        wall = clock.wall
        moving = asyncio.ensure_future(_refused(20))
        await asyncio.sleep(0.5)
        out["waited"] = not moving.done()  # the move waits for the claim in flight
        testing.release("claim.sent")
        out["raised"] = await moving
        out["moved"] = (clock.wall - wall).total_seconds()
        await asyncio.wait({asyncio.ensure_future(entered.wait())}, timeout=10.0)
        out["entered"] = entered.is_set()
        out["reap"] = engine(ref.task_id, tick=True, synced=True)
        release.set()
        out["result"] = await _result(ref.task_id)
    finally:
        await _stopped(worker, runner)
    out["effects"] = effects
    out["aborted"] = aborted
    return out


async def idle() -> dict[str, Any]:
    worker = _worker(poll_interval=0.01)
    runner = asyncio.ensure_future(worker.run())
    out: dict[str, Any] = {"refused": []}
    try:
        await asyncio.sleep(0.3)
        wall = clock.wall
        for _ in range(100):
            if (raised := await _refused(60)) is not None:
                out["refused"].append(raised)
            await asyncio.sleep(0.003)
        out["moved"] = (clock.wall - wall).total_seconds()
        probes = []
        for _ in range(5):
            ref = await lease_job.enqueue({"probe": True})
            probes.append(await asyncio.wait_for(app.result(ref.task_id), 30.0))
            if (raised := await _refused(60)) is not None:  # at once after the result: it settles
                out["refused"].append(raised)
        out["probes"] = [p["claimed_at"] == p["wall"] for p in probes]
        out["probe_values"] = probes
    finally:
        await _stopped(worker, runner)
    return out


async def drain() -> dict[str, Any]:
    async with testing.worker(app, queues=["leases"], clock=clock, lease=6.0) as w:
        flow = await flow_job.enqueue({})
        missed = await nap_job.enqueue({}, deadlines=ripresa.Deadlines(total=3_600))
        wall, start = clock.wall, time.perf_counter()
        await w.drain(auto_advance=True)
        took = time.perf_counter() - start
        return {
            "flow": await app.result(flow.task_id, timeout=10.0),
            "missed": (await app.info(missed.task_id)).state,  # type: ignore[union-attr]
            "moved_s": (clock.wall - wall).total_seconds(),
            "wall": took,
        }


async def frozen() -> dict[str, Any]:
    """A task due 3 s ahead of a clock that stands still while real time runs past that: tick's
    ``due_in`` counts from the engine's time, so the idle worker keeps its poll interval."""
    await lease_job.enqueue({"probe": True}, delay=3)
    worker = _worker(poll_interval=0.5)
    ticks: list[float] = []
    tick = worker._tick  # pyright: ignore[reportPrivateUsage]

    async def counted() -> float | None:
        ticks.append(time.monotonic())
        return await tick()

    worker._tick = counted  # type: ignore[method-assign]  # pyright: ignore[reportPrivateUsage]
    runner = asyncio.ensure_future(worker.run())
    try:
        await asyncio.sleep(5.0)  # real time, past the task's run_at on the stopped clock
        start = time.monotonic()
        await asyncio.sleep(2.0)
        window = [t for t in ticks if t >= start]
    finally:
        await _stopped(worker, runner)
    return {"ticks_in_2s": len(window)}


MODES = {
    "running": running, "warm": warm, "jump": jump, "inflight": inflight, "idle": idle, "drain": drain, "frozen": frozen,
}  # fmt: skip


async def main(mode: str) -> None:
    try:
        out = await MODES[mode]()
    finally:
        await app.close()
        app.sync.close()
    print(json.dumps(out, default=str), flush=True)


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
