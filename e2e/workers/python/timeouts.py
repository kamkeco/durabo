"""Socket, statement and keepalive timeouts on every connection the SDK opens (Python round 13,
Part 3 item 4), as e2e/tests/sdk-python/timeouts.e2e.ts drives it.

Runs a worker (lease 10 s, wake-ups on) whose async and sync tasks each run a transactional step, so
both transaction pools hold a connection, then reads every kind of connection: its libpq parameters
(``conn.info.get_parameters()``: the connect timeout, keepalives and TCP user timeout, set on the
client's socket) and, on the connection itself, the server settings its startup options set
(``pg_settings``: statement_timeout, idle_in_transaction_session_timeout,
default_transaction_isolation). The kinds: the worker's pool, the renewal connection, the listener,
both transaction pools, both producer pools, and migrate()'s session (a dry run). Prints one JSON
object, by kind.

RIPRESA_DSN names the database.
"""

from __future__ import annotations

import asyncio
import json
import os
from typing import Any

import psycopg
import ripresa
from ripresa import Context, SyncContext

DSN = os.environ["RIPRESA_DSN"]
CLIENT = (
    "connect_timeout",
    "keepalives",
    "keepalives_idle",
    "keepalives_interval",
    "keepalives_count",
    "tcp_user_timeout",
)
SERVER = ("statement_timeout", "idle_in_transaction_session_timeout", "default_transaction_isolation")
QUERY = "select name, setting from pg_settings where name = any(%s)"
app = ripresa.App(DSN)


async def _write(conn: psycopg.AsyncConnection[Any]) -> int:
    await conn.execute("select 1")
    return 1


def _write_sync(conn: psycopg.Connection[Any]) -> int:
    conn.execute("select 1")
    return 1


@app.task("to_async", queue="timeouts")
async def to_async(ctx: Context, p: dict[str, Any]) -> int:
    return await ctx.transaction("write", _write)


@app.task("to_hold", queue="timeouts")
async def to_hold(ctx: Context, p: dict[str, Any]) -> int:
    await asyncio.sleep(6)  # past lease / 3: a renewal, so the renewal connection opens
    return 0


@app.task("to_sync", queue="timeouts")
def to_sync(ctx: SyncContext, p: dict[str, Any]) -> int:
    return ctx.transaction("write", _write_sync)


def _client(conn: psycopg.Connection[Any] | psycopg.AsyncConnection[Any]) -> dict[str, Any]:
    params = conn.info.get_parameters()
    return {key: params.get(key) for key in CLIENT}


def read_sync(conn: psycopg.Connection[Any]) -> dict[str, Any]:
    rows = conn.execute(QUERY, (list(SERVER),)).fetchall()
    return {**_client(conn), **{str(name): str(setting) for name, setting in rows}}


async def read(conn: psycopg.AsyncConnection[Any]) -> dict[str, Any]:
    rows = await (await conn.execute(QUERY, (list(SERVER),))).fetchall()
    return {**_client(conn), **{str(name): str(setting) for name, setting in rows}}


async def main() -> dict[str, Any]:
    from ripresa import _migrate

    out: dict[str, Any] = {}
    loop = asyncio.get_running_loop()
    worker = app.worker(queues=["timeouts"], lease=10, poll_interval=0.1, handle_signals=False)
    running = asyncio.ensure_future(worker.run())
    try:
        hold = await to_hold.enqueue({})
        refs = [await to_async.enqueue({}), await to_sync.enqueue({})]
        for ref in refs:
            await ref.result(timeout=60)
        w: Any = worker
        async with w._pool.connection() as conn:
            out["worker pool"] = await read(conn)
        async with w._tx_pool.connection() as conn:
            out["transaction pool"] = await read(conn)

        def sync_pool() -> dict[str, Any]:
            with w._tx_sync_pool.connection() as conn:
                return read_sync(conn)

        out["sync transaction pool"] = await loop.run_in_executor(None, sync_pool)
        for _ in range(200):  # the renewal connection opens at the first renewal, lease / 3 in
            if w._keeper._conn is not None:
                break
            await asyncio.sleep(0.1)
        out["renewal"] = await loop.run_in_executor(None, read_sync, w._keeper._conn)
        for _ in range(200):
            if w._listener is not None and w._listener.conn is not None:
                break
            await asyncio.sleep(0.1)
        out["listener"] = await read(w._listener.conn)
        await app.info(refs[0].task_id)  # opens the producer pools
        async with app._pool.connection() as conn:  # type: ignore[union-attr]
            out["producer pool"] = await read(conn)

        def sync_producer() -> dict[str, Any]:
            app.sync.info(refs[0].task_id)
            with app.sync._pool.connection() as conn:  # type: ignore[union-attr]
                return read_sync(conn)

        out["sync producer pool"] = await loop.run_in_executor(None, sync_producer)

        def migration() -> dict[str, Any]:
            seen: dict[str, Any] = {}
            _migrate.migrate_dsn(DSN, dry_run=True, opened=lambda conn: seen.update(read_sync(conn)))
            return seen

        out["migration session"] = await loop.run_in_executor(None, migration)
        await hold.result(timeout=60)
    finally:
        worker.stop()
        await running
        await app.close()
        app.sync.close()
    return out


if __name__ == "__main__":
    print(json.dumps(asyncio.run(main())), flush=True)
