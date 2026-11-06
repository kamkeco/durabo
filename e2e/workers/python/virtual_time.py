"""Virtual time (Python round 15, item 1): one app on ``ripresa.testing.VirtualClock`` and a worker in
this process, on a test install. Each scenario waits until its task is parked, then moves the clock
and measures the wall time until the outcome; prints one JSON line per scenario.

virtual_time.py   runs: sleep_day, receive_timeout, deadline, lease_expiry, schedule, cadence
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from datetime import timedelta
from typing import Any

import psycopg
import ripresa
from ripresa import testing

clock = testing.VirtualClock()
app = ripresa.App(owner="vt-owner")
testing.install_clock(app, clock)
held: dict[str, Any] = {"aborted": 0}


@app.task("vt_sleep", queue="vt")
async def vt_sleep(ctx: ripresa.Context, p: dict[str, Any]) -> str:
    await ctx.sleep(86_400)  # a day
    return "woke"


@app.task("vt_receive", queue="vt")
async def vt_receive(ctx: ripresa.Context, p: dict[str, Any]) -> str:
    got = await ctx.receive("never", timeout=3_600)
    return f"timed out: {got!r}"


@app.task("vt_idle", queue="vt-nobody")
async def vt_idle(ctx: ripresa.Context, p: dict[str, Any]) -> str:
    return "never runs"


@app.task("vt_hold", queue="vt")
async def vt_hold(ctx: ripresa.Context, p: dict[str, Any]) -> str:
    if ctx.epoch == 1:
        try:
            await asyncio.sleep(3_600)  # real: only the lease's deadline ends it
        except asyncio.CancelledError:
            held["aborted"] += 1
            raise
    return f"epoch {ctx.epoch}"


@app.task("vt_tick", queue="vt")
async def vt_tick(ctx: ripresa.Context, p: dict[str, Any]) -> str:
    return "fired"


vt_tick.schedule("vt-hourly", every=3_600, payload={})


async def until(
    db: psycopg.AsyncConnection[Any], sql: str, args: tuple[Any, ...], ok: Any, within: float = 20.0
) -> Any:
    deadline = time.monotonic() + within
    while True:
        row = await (await db.execute(sql, args)).fetchone()
        value = row[0] if row else None
        if (ok(value) if callable(ok) else value == ok) or time.monotonic() > deadline:
            return value
        await asyncio.sleep(0.01)


STATE = "select state from ripresa.tasks where id = %s"


async def parked_then(
    db: psycopg.AsyncConnection[Any], task_id: Any, parked: str, seconds: float, done: str
) -> dict[str, Any]:
    before = await until(db, STATE, (task_id,), parked)
    await asyncio.sleep(0.3)  # nothing moves on its own while the clock stands still
    still = await until(db, STATE, (task_id,), parked, within=0)
    start = time.perf_counter()
    clock.advance(seconds)
    after = await until(db, STATE, (task_id,), done)
    return {"parked": before, "still": still, "state": after, "wall": time.perf_counter() - start}


async def main() -> None:
    worker = app.worker(queues=["vt"], concurrency=4, lease=6.0, poll_interval=0.05, handle_signals=False)
    runner = asyncio.ensure_future(worker.run())
    out: dict[str, Any] = {}
    async with await psycopg.AsyncConnection.connect(app.dsn, autocommit=True) as db:
        ref = await vt_sleep.enqueue({})
        out["sleep_day"] = await parked_then(db, ref.task_id, "scheduled", 86_401, "succeeded")
        out["sleep_day"]["result"] = await asyncio.wait_for(app.result(ref.task_id), 10.0)

        ref = await vt_receive.enqueue({})
        out["receive_timeout"] = await parked_then(db, ref.task_id, "waiting", 3_601, "succeeded")
        out["receive_timeout"]["result"] = await asyncio.wait_for(app.result(ref.task_id), 10.0)

        ref = await vt_idle.enqueue({}, deadlines=ripresa.Deadlines(start=600))
        out["deadline"] = await parked_then(db, ref.task_id, "ready", 601, "failed")

        ref = await vt_hold.enqueue({})
        expires = "select expires_at from ripresa.leases where task_id = %s"
        await until(db, "select epoch from ripresa.tasks where id = %s", (ref.task_id,), 1)
        first = await until(db, expires, (ref.task_id,), lambda v: v is not None)
        # A lease of 6 s is renewed every 2 s and due locally 4 s after its renewal, of the clock's
        # time: 4.5 s of real time later, neither has happened.
        await asyncio.sleep(4.5)
        unmoved = await until(db, expires, (ref.task_id,), lambda v: True)
        aborted_before = held["aborted"]
        wall = clock.advance(2.1)  # a renewal is due
        renewed = await until(db, expires, (ref.task_id,), lambda v: v != first, within=5.0)
        out["cadence"] = {
            "first": first.isoformat(), "unmoved": unmoved.isoformat(), "aborted": aborted_before,
            "renewed": renewed.isoformat(), "expected": (wall + timedelta(seconds=6)).isoformat(),
        }  # fmt: skip
        start = time.perf_counter()
        clock.advance(20)  # past the local deadline and the lease's expiry: aborted, and expired by tick
        state = await until(db, STATE, (ref.task_id,), lambda s: s != "running")
        wall_s = time.perf_counter() - start
        clock.advance(3_600)  # past the retry's back-off, on the same clock
        out["lease_expiry"] = {
            "expired_to": state, "aborted": held["aborted"], "wall": wall_s,
            "state": await until(db, STATE, (ref.task_id,), "succeeded"),
            "result": await asyncio.wait_for(app.result(ref.task_id), 10.0),
        }  # fmt: skip

        count = "select count(*) from ripresa.tasks where task = 'vt_tick' and state = 'succeeded'"
        await asyncio.sleep(0.3)
        fired = await until(db, count, (), lambda n: True)
        start = time.perf_counter()
        clock.advance(3_601)
        now_fired = await until(db, count, (), lambda n: n > fired)
        out["schedule"] = {"before": fired, "after": now_fired, "wall": time.perf_counter() - start}

    worker.stop()
    await asyncio.wait_for(runner, 30.0)
    for name, result in out.items():
        print(json.dumps({"scenario": name, **result}, default=str), flush=True)


if __name__ == "__main__":
    ripresa.enable_logging(logging.INFO)
    asyncio.run(main())
