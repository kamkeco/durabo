"""A transactional step's function starts only while its attempt may act (Astra's audit, PYA-B3).

txloss.py KIND WHERE    KIND: async or sync handlers; WHERE: acquire or xact

Runs a worker in this process (queue txloss, a 2 s lease) whose transaction pools mark the first
attempt's lease lost, as the keeper's renewal thread does when a renew is refused, while the step's
connection is being acquired (``acquire``) or once BEGIN has run, while the transaction's id is read
(``xact``); the pool then goes on, so only the SDK's own check stands between the lost lease and the
step's function. Before the fix the function started in that attempt and its effect was rolled back
afterwards. The task is then reaped and run again, without the hook. Prints one JSON object: the
epochs in which the function started, and how the task ended.
"""

from __future__ import annotations

import asyncio
import json
import logging
import sys
import time
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from typing import Any

import psycopg
import ripresa
import ripresa._worker as worker_module
from psycopg_pool import AsyncConnectionPool, ConnectionPool
from ripresa._sql import CURRENT_XACT

KIND, WHERE = sys.argv[1], sys.argv[2]
CURRENT: dict[str, Any] = {}
STARTED: list[int] = []
LOST: list[int] = []


def lose() -> None:
    """Marks the first attempt's lease lost, once."""
    ctx = CURRENT.get("ctx")
    if ctx is not None and not LOST:
        LOST.append(ctx.epoch)
        ctx._run.lease.mark("lost")


class _AsyncCursor(psycopg.AsyncCursor):  # type: ignore[type-arg]
    async def execute(self, query: Any, *args: Any, **kwargs: Any) -> Any:
        answer = await super().execute(query, *args, **kwargs)
        if WHERE == "xact" and query == CURRENT_XACT:
            lose()
        return answer


class _SyncCursor(psycopg.Cursor):  # type: ignore[type-arg]
    def execute(self, query: Any, *args: Any, **kwargs: Any) -> Any:
        answer = super().execute(query, *args, **kwargs)
        if WHERE == "xact" and query == CURRENT_XACT:
            lose()
        return answer


def _ours(kwargs: dict[str, Any]) -> bool:
    return str(kwargs.get("name", "")).startswith("ripresa-transactions")


class _AsyncPool(AsyncConnectionPool):  # type: ignore[type-arg]
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.hooked = _ours(kwargs)
        if self.hooked:
            kwargs["kwargs"] = {**kwargs.get("kwargs", {}), "cursor_factory": _AsyncCursor}
        super().__init__(*args, **kwargs)

    @asynccontextmanager
    async def connection(self, timeout: float | None = None) -> AsyncIterator[Any]:
        if self.hooked and WHERE == "acquire":
            lose()
        async with super().connection(timeout) as conn:
            yield conn


class _SyncPool(ConnectionPool):  # type: ignore[type-arg]
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.hooked = _ours(kwargs)
        if self.hooked:
            kwargs["kwargs"] = {**kwargs.get("kwargs", {}), "cursor_factory": _SyncCursor}
        super().__init__(*args, **kwargs)

    @contextmanager
    def connection(self, timeout: float | None = None) -> Iterator[Any]:
        if self.hooked and WHERE == "acquire":
            lose()
        with super().connection(timeout) as conn:
            yield conn


worker_module.AsyncConnectionPool = _AsyncPool  # type: ignore[misc]
worker_module.ConnectionPool = _SyncPool  # type: ignore[misc]

app = ripresa.App()


@app.task("txloss_async", queue="txloss")
async def txloss_async(ctx: ripresa.Context, p: dict[str, Any]) -> int:
    CURRENT["ctx"] = ctx

    async def body(conn: psycopg.AsyncConnection[Any]) -> int:
        STARTED.append(ctx.epoch)
        await conn.execute("select 1")
        return ctx.epoch

    return await ctx.transaction("guarded", body)


@app.task("txloss_sync", queue="txloss")
def txloss_sync(ctx: ripresa.SyncContext, p: dict[str, Any]) -> int:
    CURRENT["ctx"] = ctx

    def body(conn: psycopg.Connection[Any]) -> int:
        STARTED.append(ctx.epoch)
        conn.execute("select 1")
        return ctx.epoch

    return ctx.transaction("guarded", body)


async def main() -> None:
    worker = app.worker(queues=["txloss"], concurrency=1, lease=2.0, poll_interval=0.1, handle_signals=False)
    runner = asyncio.ensure_future(worker.run())
    async with await psycopg.AsyncConnection.connect(app.dsn, autocommit=True) as db:
        cur = await db.execute("select task_id from ripresa_v1.enqueue('txloss', %s, '{}')", (f"txloss_{KIND}",))
        row = await cur.fetchone()
        assert row is not None
        deadline = time.monotonic() + 40.0
        while True:
            cur = await db.execute("select state, epoch, result from ripresa_test.tasks where id = %s", (row[0],))
            found = await cur.fetchone()
            assert found is not None
            if found[0] in ("succeeded", "failed", "quarantined", "cancelled") or time.monotonic() > deadline:
                break
            await asyncio.sleep(0.05)
    worker.stop()
    await asyncio.wait_for(runner, 30.0)
    print(json.dumps({"lost": LOST, "started": STARTED, "state": found[0], "epoch": found[1], "result": found[2]}))


if __name__ == "__main__":
    ripresa.enable_logging(logging.INFO)
    asyncio.run(main())
