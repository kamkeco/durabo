"""The SDK's own engine connections run at READ COMMITTED (core contract, section 6, item 21; STATUS,
"SDKs run their own engine connections at READ COMMITTED"), whatever the database's or the DSN's
default says; a connection the application lends keeps the application's level.

isolation.py WHERE   WHERE: ``database`` (the database's default is SERIALIZABLE, by ALTER DATABASE)
                     or ``dsn`` (the DSN's own options say SERIALIZABLE)

Every connection this process opens through psycopg (``psycopg.connect`` and both classes'
``connect``, which the pools call) is recorded as it opens: where it was opened (the pool's name,
else the SDK module that opened it), its application name and what ``show transaction_isolation``
says on it. The run makes every kind of SDK connection: the migration client's session (a dry
run), both producer pools, the worker's pool, its renewal connection, its listener and both
transaction pools (an async task with transactional steps at the default level, at
``serializable`` and on a lent connection, and a sync task with one). Prints one JSON object:
``default`` (a plain connection's level), ``connections``, ``lent`` (the level a lent connection
shows inside its transaction after an enqueue, async and sync), ``results`` and ``states``.
"""

from __future__ import annotations

import asyncio
import json
import sys
from typing import Any

import psycopg
import ripresa
from psycopg import sql
from psycopg.conninfo import make_conninfo
from psycopg_pool import AsyncConnectionPool, ConnectionPool

WHERE = sys.argv[1]
LEVEL = "show transaction_isolation"
app = ripresa.App()
DSN = app.dsn
if WHERE == "dsn":
    app.dsn = make_conninfo(app.dsn, options="-c default_transaction_isolation=serializable")

_sync_connect = psycopg.Connection.connect
_async_connect = psycopg.AsyncConnection.connect
connections: list[dict[str, Any]] = []


def _where() -> str:
    frame = sys._getframe(2)
    while frame is not None:
        owner = frame.f_locals.get("self")
        if isinstance(owner, (ConnectionPool, AsyncConnectionPool)):
            return f"pool:{owner.name}"
        module = str(frame.f_globals.get("__name__", ""))
        if module.startswith("ripresa."):
            return module
        frame = frame.f_back  # type: ignore[assignment]
    return "unknown"


def _seen(where: str, conn: psycopg.Connection[Any], level: Any) -> None:
    connections.append({"where": where, "app": conn.info.parameter_status("application_name"), "level": level})


def _record_sync(*args: Any, **kwargs: Any) -> psycopg.Connection[Any]:
    where = _where()
    conn = _sync_connect(*args, **kwargs)
    row = conn.execute(LEVEL).fetchone()
    if not conn.autocommit:
        conn.rollback()
    _seen(where, conn, row[0] if row else None)
    return conn


async def _record_async(*args: Any, **kwargs: Any) -> psycopg.AsyncConnection[Any]:
    where = _where()
    conn = await _async_connect(*args, **kwargs)
    row = await (await conn.execute(LEVEL)).fetchone()
    if not conn.autocommit:
        await conn.rollback()
    _seen(where, conn, row[0] if row else None)  # type: ignore[arg-type]
    return conn


def _install() -> None:
    psycopg.connect = _record_sync  # type: ignore[assignment]
    psycopg.Connection.connect = staticmethod(_record_sync)  # type: ignore[assignment,method-assign]
    psycopg.AsyncConnection.connect = staticmethod(_record_async)  # type: ignore[assignment,method-assign]


async def _level(conn: psycopg.AsyncConnection[Any]) -> str:
    row = await (await conn.execute(LEVEL)).fetchone()
    return str(row[0]) if row else ""


@app.task("iso_async", queue="iso")
async def iso_async(ctx: ripresa.Context, p: dict[str, Any]) -> dict[str, str]:
    out = {
        "default": await ctx.transaction("default", _level),
        "serializable": await ctx.transaction("serializable", _level, isolation="serializable"),
    }
    async with await _async_connect(app.dsn) as lent:  # the application's own connection
        out["lent_step"] = await ctx.transaction("lent", _level, connection=lent)
        out["lent_after"] = await _level(lent)
    for _ in range(300):  # until the renewal connection opens, at the first renewal (lease / 3)
        if any(c["where"] == "ripresa._lease" for c in connections):
            break
        await asyncio.sleep(0.05)
    return out


@app.task("iso_sync", queue="iso")
def iso_sync(ctx: ripresa.SyncContext, p: dict[str, Any]) -> dict[str, str]:
    def level(conn: psycopg.Connection[Any]) -> str:
        row = conn.execute(LEVEL).fetchone()
        return str(row[0]) if row else ""

    out = {"default": ctx.transaction("default", level)}
    with _sync_connect(app.dsn) as lent:  # the application's own connection
        out["lent_step"] = ctx.transaction("lent", level, connection=lent)
        out["lent_after"] = level(lent)
    return out


async def main() -> None:
    if WHERE == "database":
        async with await _async_connect(DSN, autocommit=True) as admin:
            name = (await (await admin.execute("select current_database()")).fetchone() or [""])[0]
            await admin.execute(
                sql.SQL("alter database {} set default_transaction_isolation to 'serializable'").format(
                    sql.Identifier(name)
                )
            )
    async with await _async_connect(app.dsn) as plain:
        default = await _level(plain)
    _install()
    try:
        await app.migrate(dry_run=True)
        migrated = "ok"
    except ripresa.RipresaError as exc:
        migrated = type(exc).__name__  # the session opened all the same
    refs: list[Any] = [await iso_async.enqueue({}), await asyncio.to_thread(iso_sync.sync.enqueue, {})]
    lent: dict[str, str] = {}
    async with await _async_connect(app.dsn) as conn, conn.transaction():
        refs.append(await iso_sync.enqueue({}, conn=conn))
        lent["async"] = await _level(conn)

    def lend_sync() -> None:
        with _sync_connect(app.dsn) as conn, conn.transaction():
            refs.append(iso_sync.sync.enqueue({}, conn=conn))  # type: ignore[arg-type]
            row = conn.execute(LEVEL).fetchone()
            lent["sync"] = str(row[0]) if row else ""

    await asyncio.to_thread(lend_sync)
    worker = app.worker(queues=["iso"], concurrency=2, lease=6.0, poll_interval=0.1, handle_signals=False)
    runner = asyncio.ensure_future(worker.run())
    results = [await app.result(ref.task_id, timeout=60) for ref in refs]
    states = [getattr(await app.info(ref.task_id), "state", None) for ref in refs]
    worker.stop()
    await runner
    await asyncio.to_thread(app.sync.close)
    await app.close()
    print(json.dumps({"default": default, "migrate": migrated, "connections": connections, "lent": lent,
                      "results": results, "states": states}), flush=True)  # fmt: skip


asyncio.run(main())
