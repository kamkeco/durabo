"""An async migrate() cancelled at a chosen point (PY11-B1), as e2e/tests/sdk-python/migrate-cancel.e2e.ts
drives it.

migrate_cancel.py MODE BUNDLE

The migration session's statements all go through psycopg.Cursor.execute, which this script wraps:
right after the first statement MODE names has returned, the run's thread waits there, between two
statements, while the script cancels the task, then lets the thread go on.

  again    after the first COMMIT: a batch's run that answered again has just committed
  between  after the first migrate_begin, inside that run's transaction
  twice    as again, and a second cancellation 0.2 s after the first, while its cleanup waits
  stuck    as again, but the thread waits up to 15 s: longer than the cleanup's bound (5 s)

Prints one JSON object: ``outcome`` (cancelled or finished); ``after``, the statements the session
started after the cancellation; ``returned_early``, whether the task had returned while the thread
still waited, and ``terminated``, whether the session's backend was gone while the task hadn't
returned; then, once migrate() returned, ``backends`` (the session's, by its application_name),
``lock`` (what another session's migrate_lock() says) and ``ticks`` (the batch's runs, counted by
public.e17_cancel_seq).

RIPRESA_DSN names the database, as the owner, with an application_name of its own.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import threading
from typing import Any

import psycopg
from psycopg.conninfo import conninfo_to_dict


def main() -> int:
    mode, bundle = sys.argv[1], sys.argv[2]
    import ripresa

    ripresa.enable_logging()
    dsn = os.environ["RIPRESA_DSN"]
    application = conninfo_to_dict(dsn)["application_name"]
    paused, resume, cancelled = threading.Event(), threading.Event(), threading.Event()
    after: list[str] = []
    real = psycopg.Cursor.execute

    def text_of(cur: psycopg.Cursor[Any], query: Any) -> str:
        if isinstance(query, bytes):
            return query.decode()
        return query if isinstance(query, str) else str(query.as_string(cur))

    def due(text: str) -> bool:
        said = text.strip().lower()
        if mode == "between":
            return "migrate_begin" in said
        return said == "commit" or said.endswith("\ncommit")  # alone, or after a write-blocking step's report

    def execute(self: psycopg.Cursor[Any], query: Any, params: Any = None, **kwargs: Any) -> Any:
        text = text_of(self, query)
        if cancelled.is_set():
            after.append(text[:120])
        result = real(self, query, params, **kwargs)
        if not paused.is_set() and due(text):
            paused.set()
            resume.wait(30)
        return result

    psycopg.Cursor.execute = execute  # type: ignore[method-assign]
    app = ripresa.App(dsn)

    async def scenario() -> dict[str, Any]:
        loop = asyncio.get_running_loop()
        task = asyncio.ensure_future(app.migrate(bundle=bundle))
        report: dict[str, Any] = {"returned_early": False, "terminated": False}
        if not await asyncio.to_thread(paused.wait, 60):
            raise RuntimeError("the run never reached the point to cancel at")
        async with await psycopg.AsyncConnection.connect(
            dsn, autocommit=True, application_name="py-migrate-cancel-observer"
        ) as observer:

            async def backends() -> list[int]:
                query = "select pid from pg_stat_activity where application_name = %s"
                return [row[0] for row in await (await observer.execute(query, (application,))).fetchall()]

            cancelled.set()
            task.cancel()
            if mode == "twice":
                await asyncio.sleep(0.2)
                task.cancel()
                await asyncio.wait({task}, timeout=0.5)
                report["returned_early"] = task.done()
            if mode == "stuck":
                deadline = loop.time() + 15
                while await backends() and loop.time() < deadline:
                    await asyncio.sleep(0.1)
                report["terminated"] = not await backends() and not task.done()
            await asyncio.sleep(0.1)
            resume.set()
            try:
                await task
                report["outcome"] = "finished"
            except asyncio.CancelledError:
                report["outcome"] = "cancelled"
            report["after"] = after
            report["backends"] = await backends()
            row = await (await observer.execute("select status from ripresa.migrate_lock()")).fetchone()
            report["lock"] = row[0] if row else None
            if report["lock"] == "acquired":
                await observer.execute("select ripresa.migrate_unlock()")
            query = "select case when is_called then last_value else 0 end from public.e17_cancel_seq"
            row = await (await observer.execute(query)).fetchone()
            report["ticks"] = row[0] if row else None
        return report

    print(json.dumps(asyncio.run(scenario())), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
