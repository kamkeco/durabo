"""The worker's transaction pools (review 6, R6-1): the connections ``ctx.transaction`` runs on
when the step has none of its own. Before the fix the async pool was opened inside the first
handler that needed it, so its own tasks (which add connections and replace lost and expired ones)
were pieces of that attempt, cancelled when it ended.

txpool.py KIND MODE   KIND: async or sync handlers; MODE: dies or lifetime

Runs a worker in this process, with an app of its own (queue txpool, concurrency 4), and prints one
JSON object per line:

* round 0: three tasks, each one transactional step that returns the step's epoch and its
  connection's backend pid; then the pool's own tasks (async) or threads (sync), and how many still
  run after the attempts that used the pool ended;
* ``dies``: every backend round 0 used is terminated; round 1's three steps must still succeed, in
  their first attempt, on new connections;
* ``lifetime``: the pools' max_lifetime is 1 s here (psycopg_pool's default is an hour); rounds 1
  to 4, 1.3 s apart, each find every connection expired, so each is replaced;
* stop: whether ``run()`` returned or raised after ``stop()``.

Tasks fail for good on their first failure, so a pool that can't make a connection shows at once.
"""

from __future__ import annotations

import asyncio
import json
import logging
import sys
import time
from typing import Any

import psycopg
import ripresa
import ripresa._worker as worker_module
from psycopg_pool import AsyncConnectionPool, ConnectionPool

KIND, MODE = sys.argv[1], sys.argv[2]
LIFETIME = 1.0 if MODE == "lifetime" else 3600.0
TERMINAL = ("succeeded", "failed", "quarantined", "cancelled")


def _short(kwargs: dict[str, Any]) -> dict[str, Any]:
    if str(kwargs.get("name", "")).startswith("ripresa-transactions"):
        kwargs["max_lifetime"] = LIFETIME
    return kwargs


class _AsyncPool(AsyncConnectionPool):  # type: ignore[type-arg]
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **_short(kwargs))


class _SyncPool(ConnectionPool):  # type: ignore[type-arg]
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **_short(kwargs))


worker_module.AsyncConnectionPool = _AsyncPool  # type: ignore[misc]
worker_module.ConnectionPool = _SyncPool  # type: ignore[misc]

app = ripresa.App()


@app.task("txpool_async", queue="txpool")
async def txpool_async(ctx: ripresa.Context, p: dict[str, Any]) -> dict[str, int]:
    async def write(conn: psycopg.AsyncConnection[Any]) -> dict[str, int]:
        await conn.execute("select 1")
        return {"epoch": ctx.epoch, "pid": conn.info.backend_pid}

    return await ctx.transaction("write", write)


@app.task("txpool_sync", queue="txpool")
def txpool_sync(ctx: ripresa.SyncContext, p: dict[str, Any]) -> dict[str, int]:
    def write(conn: psycopg.Connection[Any]) -> dict[str, int]:
        conn.execute("select 1")
        return {"epoch": ctx.epoch, "pid": conn.info.backend_pid}

    return ctx.transaction("write", write)


def say(**fields: Any) -> None:
    print(json.dumps(fields, default=str), flush=True)


async def round_of(db: psycopg.AsyncConnection[Any], n: int) -> list[int]:
    """Three tasks; reports how they ended and returns their steps' backend pids."""
    ids = []
    for _ in range(3):
        cur = await db.execute(
            "select task_id from ripresa_v1.enqueue('txpool', %s, '{}', '{\"max_attempts\": 1}')", (f"txpool_{KIND}",)
        )
        row = await cur.fetchone()
        assert row is not None
        ids.append(row[0])
    deadline = time.monotonic() + 30.0
    while True:
        cur = await db.execute(
            "select state, result, error->>'type' from ripresa_test.tasks where id = any(%s) order by id", (ids,)
        )
        rows = await cur.fetchall()
        if all(r[0] in TERMINAL for r in rows) or time.monotonic() > deadline:
            break
        await asyncio.sleep(0.05)
    say(round=n, states=[r[0] for r in rows], results=[r[1] for r in rows], errors=[r[2] for r in rows])
    return [int(r[1]["pid"]) for r in rows if isinstance(r[1], dict) and "pid" in r[1]]


def pool_of(worker: Any) -> Any:
    return worker._tx_pool if KIND == "async" else worker._tx_sync_pool


def running(pool: Any) -> list[bool]:
    """Whether each of the pool's own tasks or threads (its workers, its scheduler) still runs."""
    found = [*getattr(pool, "_workers", []), getattr(pool, "_sched_runner", None)]
    return [(not t.done()) if isinstance(t, asyncio.Future) else t.is_alive() for t in found if t is not None]


async def main() -> None:
    worker = app.worker(queues=["txpool"], concurrency=4, lease=10.0, poll_interval=0.1, handle_signals=False)
    runner = asyncio.ensure_future(worker.run())
    async with await psycopg.AsyncConnection.connect(app.dsn, autocommit=True) as db:
        pids = await round_of(db, 0)
        await asyncio.sleep(0.2)
        pool = pool_of(worker)
        alive = running(pool) if pool is not None else []
        say(pool_tasks=len(alive), still_running=sum(alive))
        if MODE == "dies":
            await db.execute("select pg_terminate_backend(p) from unnest(%s::int[]) as p", (pids,))
            for _ in range(200):
                cur = await db.execute("select count(*) from pg_stat_activity where pid = any(%s)", (pids,))
                row = await cur.fetchone()
                if row is not None and row[0] == 0:
                    break
                await asyncio.sleep(0.05)
            say(terminated=pids)
            await round_of(db, 1)
        else:
            for n in range(1, 5):
                await asyncio.sleep(LIFETIME + 0.3)
                await round_of(db, n)
        pool = pool_of(worker)
        if pool is not None:
            say(stats=pool.get_stats())
    worker.stop()
    try:
        await asyncio.wait_for(runner, 30.0)
        say(stop="returned")
    except BaseException as exc:  # noqa: BLE001 - reported to the test
        say(stop=f"raised {type(exc).__name__}")


if __name__ == "__main__":
    ripresa.enable_logging(logging.INFO)
    asyncio.run(main())
