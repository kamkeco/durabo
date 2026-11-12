"""Long-lived objects a handler starts: the app's async producer pool, and an application's own
(review 7, F1). Before the fix the producer pool was opened inside the first handler that enqueued
through ``app``, so its own tasks, which add connections and replace lost and expired ones, were
pieces of that attempt, cancelled when it ended.

apppool.py MODE   MODE: pool or untracked

Runs a worker in this process, with an app of its own (queue apppool, concurrency 2), and prints one
JSON object per line.

``pool``:

* round 0: two tasks, each enqueueing a child through ``app.enqueue_many``; then the producer pool's
  own tasks (its workers and its scheduler), and how many still run once those attempts ended;
* terminated: the pool's idle backends, ended with ``pg_terminate_backend``;
* round 1: two more tasks. psycopg_pool hands out the connections it holds without checking them;
  the SDK finds one whose server process ended while idle before it sends the call, and makes the
  call on another (round 8). Each handler still tries its enqueue up to four times on a connection
  error, as an application would, and reports the errors it saw: a first call made on a dead
  connection shows as a second try. A live pool replaces those connections; one whose own tasks
  were cancelled can't, and the enqueue waits for its ``PoolTimeout`` (30 s);
* stop, close: whether ``run()`` returned after ``stop()``, and whether ``app.close()`` returned.

``untracked``: an application object (``Ticker``: a background task that counts, and a job on the
loop's default executor that waits until this script lets it go), created by a handler:

* tracked: without ``ripresa.untracked()``, the control. Its task completes only once the job has
  ended, and the completion cancels the ticker;
* untracked: inside ``ripresa.untracked()``. Its task completes while the job still waits, and the
  ticker runs on: two later handlers read it, and its count went on between them;
* stop: whether ``run()`` returned after ``stop()`` with the ticker still running.

Tasks fail for good on their first failure.
"""

from __future__ import annotations

import asyncio
import json
import logging
import sys
import threading
import time
from typing import Any

import psycopg
import ripresa

MODE = sys.argv[1]
TERMINAL = ("succeeded", "failed", "quarantined", "cancelled")
ONCE = '{"max_attempts": 1}'

app = ripresa.App()


@app.task("apppool_child", queue="apppool_children")
async def apppool_child(ctx: ripresa.Context, p: dict[str, Any]) -> None:
    return None


@app.task("apppool_enqueue", queue="apppool")
async def apppool_enqueue(ctx: ripresa.Context, p: dict[str, Any]) -> dict[str, Any]:
    errors: list[str] = []
    for tries in range(1, 5):
        try:
            refs = await app.enqueue_many([apppool_child.item({})])
            return {"tries": tries, "errors": errors, "child": str(refs[0].task_id)}
        except psycopg.OperationalError as exc:  # PoolTimeout is one too
            errors.append(type(exc).__name__)
    return {"tries": None, "errors": errors}


class Ticker:
    """An application's own long-lived object, started by the first handler that needs it."""

    def __init__(self) -> None:
        self.ticks = 0
        self.task = asyncio.ensure_future(self._tick())
        self.release = threading.Event()
        self.job = asyncio.get_running_loop().run_in_executor(None, self.release.wait, 30.0)

    async def _tick(self) -> None:
        while True:
            await asyncio.sleep(0.01)
            self.ticks += 1

    def state(self) -> str:
        return "cancelled" if self.task.cancelled() else "done" if self.task.done() else "running"


objects: dict[str, Ticker] = {}


@app.task("apppool_ticker", queue="apppool")
async def apppool_ticker(ctx: ripresa.Context, p: dict[str, Any]) -> None:
    if p["untracked"]:
        with ripresa.untracked():
            objects["untracked"] = Ticker()
    else:
        objects["tracked"] = Ticker()


@app.task("apppool_read", queue="apppool")
async def apppool_read(ctx: ripresa.Context, p: dict[str, Any]) -> dict[str, Any]:
    ticker = objects["untracked"]
    return {"ticks": ticker.ticks, "ticker": ticker.state()}


def say(**fields: Any) -> None:
    print(json.dumps(fields, default=str), flush=True)


async def enqueue(db: psycopg.AsyncConnection[Any], task: str, payload: dict[str, Any]) -> Any:
    cur = await db.execute(
        "select task_id from ripresa_v1.enqueue('apppool', %s, %s, %s)", (task, json.dumps(payload), ONCE)
    )
    row = await cur.fetchone()
    assert row is not None
    return row[0]


async def settle(db: psycopg.AsyncConnection[Any], ids: list[Any], within: float) -> list[tuple[Any, ...]]:
    """The tasks' states, results and error types once all are final, or after ``within`` seconds."""
    deadline = time.monotonic() + within
    while True:
        cur = await db.execute(
            "select state, result, error->>'type' from ripresa_test.tasks where id = any(%s) order by id", (ids,)
        )
        rows = await cur.fetchall()
        if all(r[0] in TERMINAL for r in rows) or time.monotonic() > deadline:
            return rows
        await asyncio.sleep(0.05)


def running(pool: Any) -> list[bool]:
    """Whether each of the pool's own tasks (its workers, its scheduler) still runs."""
    found = [*getattr(pool, "_workers", []), getattr(pool, "_sched_runner", None)]
    return [not t.done() for t in found if t is not None]


async def pool_mode(db: psycopg.AsyncConnection[Any]) -> None:
    for n in (0, 1):
        ids = [await enqueue(db, "apppool_enqueue", {}) for _ in range(2)]
        # Below the pool's 30 s PoolTimeout: a pool that can't connect again shows as unsettled.
        rows = await settle(db, ids, 25.0)
        say(round=n, states=[r[0] for r in rows], results=[r[1] for r in rows], errors=[r[2] for r in rows])
        if n == 0:
            await asyncio.sleep(0.2)
            pool = app._pool  # pyright: ignore[reportPrivateUsage]
            alive = running(pool) if pool is not None else []
            say(pool_tasks=len(alive), still_running=sum(alive))
            pids = [c.info.backend_pid for c in getattr(pool, "_pool", [])]
            await db.execute("select pg_terminate_backend(p) from unnest(%s::int[]) as p", (pids,))
            for _ in range(200):
                cur = await db.execute("select count(*) from pg_stat_activity where pid = any(%s)", (pids,))
                row = await cur.fetchone()
                if row is not None and row[0] == 0:
                    break
                await asyncio.sleep(0.05)
            say(terminated=pids)


async def untracked_mode(db: psycopg.AsyncConnection[Any]) -> None:
    for kind in ("tracked", "untracked"):
        task_id = await enqueue(db, "apppool_ticker", {"untracked": kind == "untracked"})
        early = await settle(db, [task_id], 3.0)
        ticker = objects.get(kind)
        before = ticker.state() if ticker is not None else None
        if ticker is not None:
            ticker.release.set()  # the job ends: a tracked attempt's outcome can be written now
        rows = await settle(db, [task_id], 20.0)
        say(kind=kind, settled_before_release=early[0][0], state=rows[0][0], error=rows[0][2], ticker_then=before)
    reads = []
    for _ in range(2):
        rows = await settle(db, [await enqueue(db, "apppool_read", {})], 20.0)
        reads.append(rows[0][1])
        await asyncio.sleep(0.2)
    say(reads=reads)


async def main() -> None:
    worker = app.worker(queues=["apppool"], concurrency=2, lease=10.0, poll_interval=0.1, handle_signals=False)
    runner = asyncio.ensure_future(worker.run())
    async with await psycopg.AsyncConnection.connect(app.dsn, autocommit=True) as db:
        await (pool_mode(db) if MODE == "pool" else untracked_mode(db))
    worker.stop()
    try:
        await asyncio.wait_for(runner, 30.0)
        say(stop="returned")
    except BaseException as exc:  # noqa: BLE001 - reported to the test
        say(stop=f"raised {type(exc).__name__}")
    ticker = objects.get("untracked")
    if ticker is not None:
        say(ticker_after_stop=ticker.state())
        ticker.task.cancel()
    try:
        await asyncio.wait_for(app.close(), 30.0)
        say(close="returned")
    except BaseException as exc:  # noqa: BLE001 - reported to the test
        say(close=f"raised {type(exc).__name__}")


if __name__ == "__main__":
    ripresa.enable_logging(logging.INFO)
    asyncio.run(main())
