"""A worker stopped while a call of its claim loop is in flight (PY11-S1; wake arming's section 7,
step 7, S8), as e2e/tests/sdk-python/wake-stop.e2e.ts drives it.

listener_stop.py MODE

Runs a worker in this process, with wake-ups, on queue s1. Every call on the listener's session is
recorded (``Listener._call``) with whether the stop had been asked for when it started. The test's
database function MODE names waits on an advisory lock this script holds; once a backend waits
there, the worker is asked to stop, and the lock is let go.

  startup  register_worker: the worker hasn't started its claim loop yet
  ping     ping_listener, the fresh session's first health ping
  check    wake_check, after a safety poll claimed the shards it holds keys on
  pay      wake_handover: the listener's backend is terminated once it holds its keys, so the
           next session owes a handover, which it pays once the old backend has ended

Prints one JSON object: ``after``, the listener calls started after the stop; ``calls``, how many
there were in all.

RIPRESA_DSN names the database, as its owner.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
from typing import Any

import psycopg
import ripresa
from ripresa._listener import Listener

LOCK = 18_743_121
BLOCKED = {
    "startup": ("register_worker", "p_worker_id uuid, p_info jsonb", "void", "perform ripresa_v1.{held}($1, $2)"),
    "ping": (
        "ping_listener",
        "p_channel text",
        "table (channel text, queue_usage double precision)",
        "return query select * from ripresa_v1.{held}($1)",
    ),
    "check": (
        "wake_check",
        "p_channels text[], p_work jsonb",
        "table (channel text, state text)",
        "return query select * from ripresa_v1.{held}($1, $2)",
    ),
    "pay": ("wake_handover", "p_channels text[]", "setof text", "return query select * from ripresa_v1.{held}($1)"),
}


async def until(test: Any, seconds: float = 30.0) -> None:
    deadline = asyncio.get_running_loop().time() + seconds
    while not await test():
        if asyncio.get_running_loop().time() > deadline:
            raise TimeoutError(f"not within {seconds:g} s")
        await asyncio.sleep(0.02)


async def main(mode: str) -> dict[str, Any]:
    dsn = os.environ["RIPRESA_DSN"]
    name, args, returns, body = BLOCKED[mode]
    held = f"{name}_held"
    app = ripresa.App(dsn)

    @app.task("stop_probe", queue="s1")
    async def probe(ctx: ripresa.Context, payload: dict[str, Any]) -> int:
        return 0

    async with (
        await psycopg.AsyncConnection.connect(dsn, autocommit=True, application_name="stop-test") as db,
        await psycopg.AsyncConnection.connect(dsn, autocommit=True, application_name="stop-test-lock") as holder,
    ):
        await db.execute(f"alter function ripresa_v1.{name}({args}) rename to {held}")
        await db.execute(
            f"create function ripresa_v1.{name}({args}) returns {returns} language plpgsql as $$"
            f" begin perform pg_advisory_xact_lock({LOCK}); {body.format(held=held)}; end $$"
        )
        seen: list[tuple[str, bool]] = []
        worker = app.worker(queues=["s1"], concurrency=1, poll_interval=0.1, handle_signals=False)
        original = Listener._call

        async def traced(self: Listener, query: Any, *rest: Any, **kwargs: Any) -> Any:
            seen.append((str(query)[:100], worker._stopping))
            return await original(self, query, *rest, **kwargs)

        Listener._call = traced  # type: ignore[method-assign]
        if mode != "pay":
            await holder.execute("select pg_advisory_lock(%s)", (LOCK,))
        running = asyncio.ensure_future(worker.run())
        if mode == "pay":

            async def armed() -> bool:
                listener = worker._listener
                return listener is not None and bool(listener.holding())

            await until(armed)
            await holder.execute("select pg_advisory_lock(%s)", (LOCK,))
            await db.execute(
                "select pg_terminate_backend(pid) from pg_stat_activity"
                " where datname = current_database() and application_name = 'ripresa-listener'"
            )

        async def waiting() -> bool:
            query = (
                "select 1 from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock'"
                " and query like %s"
            )
            return bool(await (await db.execute(query, (f"%{name}%",))).fetchall())

        await until(waiting)
        worker.stop()
        await asyncio.sleep(0.1)
        await holder.execute("select pg_advisory_unlock(%s)", (LOCK,))
        await asyncio.wait_for(running, 30)
        Listener._call = original  # type: ignore[method-assign]
        await app.close()
    return {"after": [query for query, stopping in seen if stopping], "calls": len(seen)}


if __name__ == "__main__":
    print(json.dumps(asyncio.run(main(sys.argv[1]))), flush=True)
