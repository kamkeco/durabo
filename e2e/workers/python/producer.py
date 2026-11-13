"""Producer scenarios for the e2e tests. Each prints one JSON object on stdout.

producer.py tx          enqueue inside the caller's transaction, rolled back and committed
producer.py profile     values outside the value profile, against an unreachable database
producer.py api         enqueue_many, idempotency keys, result, cancel and info
producer.py mapping     what the engine refuses past the local checks, and transient retries
producer.py decoding    PostgreSQL's input-decoding errors on a caller's connection: never the value
producer.py decoding_debug   the same with debug_values: PostgreSQL's messages
producer.py versions    timestamps from other SDKs, a step, a sleep and a typed result (any Python)
producer.py hooks       a worker on the application's loop gives its executor and SIGTERM handler back
producer.py migrate DSN migrate(): install the engine when absent (exit 3 on a protocol mismatch)
producer.py send TASK TOPIC PAYLOAD...   app.send: one in a transaction rolled back, then each
                        payload (the first with the async API, the others with app.sync)
"""

from __future__ import annotations

import asyncio
import functools
import json
import logging
import math
import os
import re
import shutil
import signal
import sys
import tempfile
import uuid
from collections.abc import Awaitable, Callable
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import psycopg
import ripresa
from ripresa._profile import MAX_JSON_BYTES, debug_values

from tasks import Order, add_async, add_sync, app, fails, typed, until, when


async def tx() -> dict[str, Any]:
    dsn = os.environ["RIPRESA_DSN"]
    out: dict[str, Any] = {}
    async with await psycopg.AsyncConnection.connect(dsn) as conn:
        ref = await add_async.enqueue({"a": 1, "b": 1}, conn=conn)
        many = await app.enqueue_many([add_async.item({"a": 2, "b": 2}), add_sync.item({"a": 3, "b": 3})], conn=conn)
        await conn.rollback()
        out["rolled_back"] = [str(ref.task_id), *(str(r.task_id) for r in many)]
        ref = await add_async.enqueue({"a": 4, "b": 4}, conn=conn)
        await conn.commit()
        out["committed"] = [str(ref.task_id)]
    with psycopg.connect(dsn) as sconn:
        sref = add_sync.sync.enqueue({"a": 5, "b": 5}, conn=sconn)
        sconn.rollback()
        out["rolled_back"].append(str(sref.task_id))
        sref = add_sync.sync.enqueue({"a": 6, "b": 6}, conn=sconn)
        sconn.commit()
        out["committed"].append(str(sref.task_id))
    await app.close()
    return out


async def profile() -> dict[str, Any]:
    """Every case must fail with ValueProfileError before any connection is attempted: the app
    points at a port where nothing listens."""
    offline = ripresa.App("postgresql://nobody@127.0.0.1:1/none?connect_timeout=2")
    task = offline.task("probe", queue="probe")(add_async.fn)
    nested: Any = 1
    for _ in range(70):
        nested = [nested]
    cases: dict[str, Any] = {
        "nan": lambda: task.enqueue({"a": math.nan}),
        "big_int": lambda: task.enqueue({"a": 2**53}),
        "set": lambda: task.enqueue({"a": {1, 2}}),
        "deep": lambda: task.enqueue({"a": nested}),
        "huge": lambda: task.enqueue({"a": "x" * (1 << 20)}),
        "queue": lambda: task.enqueue({"a": 1}, queue="bad name"),
        "idempotency_key": lambda: task.enqueue({"a": 1}, idempotency_key=""),
        "priority": lambda: task.enqueue({"a": 1}, priority=40_000),
        "delay": lambda: task.enqueue({"a": 1}, delay=-1),
        "run_at": lambda: task.enqueue({"a": 1}, run_at=datetime(2030, 1, 1)),
        "headers": lambda: task.enqueue({"a": 1}, headers={"k": 1}),
        "retry": lambda: task.enqueue({"a": 1}, retry=ripresa.RetryPolicy.fixed(timedelta(days=8))),
        "nul": lambda: task.enqueue({"a": "x\0y"}),
        "nul_key": lambda: task.enqueue({"a\0": 1}),
        "surrogate": lambda: task.enqueue({"a": "\ud800"}),
        "header_nul": lambda: task.enqueue({"a": 1}, headers={"x": "a\0b"}),
        "header_surrogate": lambda: task.enqueue({"a": 1}, headers={"\udc00": "b"}),
        "big_float": lambda: task.enqueue({"a": 1e300}),
        # jsonb writes 1e-300 out in full: 4,000 of them are 1.2 MB.
        "expanded_floats": lambda: task.enqueue({"a": [1e-300] * 4000}),
        "idempotency_key_surrogate": lambda: task.enqueue({"a": 1}, idempotency_key="k\ud800"),
        # Checked before any conversion: no rounding to zero, no OverflowError.
        "delay_tiny_negative": lambda: task.enqueue({"a": 1}, delay=-0.0001),
        "delay_huge_float": lambda: task.enqueue({"a": 1}, delay=1e308),
        "delay_huge_int": lambda: task.enqueue({"a": 1}, delay=10**400),
        "minus_zeros_over": lambda: task.enqueue([-0.0] * (MAX_JSON_BYTES // 5 + 1)),  # type: ignore[arg-type]
        # PY-3: every other argument check of the producer API raises the SDK's own error too.
        "run_at_and_delay": lambda: task.enqueue({"a": 1}, run_at=datetime(2030, 1, 1, tzinfo=UTC), delay=1),
        "run_at_and_delay_sync": lambda: _sync(
            lambda: task.sync.enqueue({"a": 1}, run_at=datetime(2030, 1, 1, tzinfo=UTC), delay=1)
        ),
        "unknown_option": lambda: task.enqueue({"a": 1}, max_attemps=3),  # type: ignore[call-arg]
        "retry_not_a_policy": lambda: task.enqueue({"a": 1}, retry={"kind": "none"}),  # type: ignore[typeddict-item]
        "retry_kind": lambda: task.enqueue({"a": 1}, retry=ripresa.RetryPolicy(kind="later")),  # type: ignore[arg-type]
        "retry_factor": lambda: task.enqueue({"a": 1}, retry=ripresa.RetryPolicy.exponential(factor="2")),  # type: ignore[arg-type]
        "retry_seconds": lambda: task.enqueue({"a": 1}, retry=ripresa.RetryPolicy.fixed("1")),  # type: ignore[arg-type]
        "headers_not_a_mapping": lambda: task.enqueue({"a": 1}, headers=["k"]),  # type: ignore[typeddict-item]
        "enqueue_many_item": lambda: offline.enqueue_many([{"a": 1}]),  # type: ignore[list-item]
        "enqueue_many_item_sync": lambda: _sync(lambda: offline.sync.enqueue_many([{"a": 1}])),  # type: ignore[list-item]
        "result_task_id": lambda: offline.result("not-a-task-id"),
        "cancel_task_id": lambda: offline.cancel(42),  # type: ignore[arg-type]
        "info_task_id_sync": lambda: _sync(lambda: offline.sync.info("not-a-task-id")),
        "result_timeout": lambda: offline.result(uuid.uuid4(), timeout=-1),
        "result_timeout_sync": lambda: _sync(lambda: offline.sync.result(uuid.uuid4(), timeout=math.nan)),
        # The deadlines option (contract section 5), validated as the engine validates it.
        "deadline_negative": lambda: task.enqueue({"a": 1}, deadlines=ripresa.Deadlines(start=-1)),
        "deadline_nan": lambda: task.enqueue({"a": 1}, deadlines=ripresa.Deadlines(run=math.nan)),
        "deadline_text": lambda: task.enqueue({"a": 1}, deadlines=ripresa.Deadlines(total="1")),  # type: ignore[arg-type]
        "deadline_century": lambda: task.enqueue(
            {"a": 1}, deadlines=ripresa.Deadlines(progress=timedelta(days=36_501))
        ),
        "deadlines_mapping": lambda: task.enqueue({"a": 1}, deadlines={"start_ms": 1}),  # type: ignore[typeddict-item]
        "deadline_sync": lambda: _sync(lambda: task.sync.enqueue({"a": 1}, deadlines=ripresa.Deadlines(start=-1))),
    }
    out: dict[str, Any] = {}
    for name, make in cases.items():
        try:
            await asyncio.wait_for(make(), 5)
            out[name] = {"error": None}
        except ripresa.ValueProfileError as exc:
            out[name] = {"error": "ValueProfileError", "field": exc.field}
        except BaseException as exc:  # noqa: BLE001 - reported to the test
            out[name] = {"error": type(exc).__name__, "message": str(exc)[:200]}
    return out


async def _sync(call: Callable[[], Any]) -> Any:
    """A call of the sync facade, for a table of coroutines: it raises before any round trip."""
    return call()


def _refusal(state: str, exc: BaseException | None) -> Any:
    if isinstance(exc, ripresa.ValueProfileError):
        return {"field": exc.field, "sqlstate": str(exc).endswith(f"(SQLSTATE {state})")}
    return None if exc is None else type(exc).__name__


async def _refused(state: str, call: Awaitable[Any]) -> Any:
    try:
        await call
    except Exception as exc:  # noqa: BLE001 - reported to the test
        return _refusal(state, exc)
    return None


def _refused_sync(state: str, call: Callable[[], Any]) -> Any:
    try:
        call()
    except Exception as exc:  # noqa: BLE001 - reported to the test
        return _refusal(state, exc)
    return None


async def refused_by_trigger(dsn: str, out: dict[str, Any]) -> None:
    """A BEFORE INSERT trigger raising 22021, then 22003, as the engine would on a value the SDK
    misjudged: Task.enqueue raises ValueProfileError on the SDK's own connections and on the
    caller's, async and sync."""
    payload = {"a": 1, "b": 1}
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as admin:
        for state in ("22021", "22003"):
            await admin.execute(
                "create or replace function public.refuse() returns trigger language plpgsql as $$ begin"
                f" raise exception using errcode = '{state}', message = 'injected refusal'; end $$"
            )
            await admin.execute(
                "create or replace trigger refuse before insert on ripresa.tasks execute function public.refuse()"
            )
            out[f"{state}/trigger/pool"] = await _refused(state, add_async.enqueue(payload, queue="nobody"))
            async with await psycopg.AsyncConnection.connect(dsn) as conn:
                caller = add_async.enqueue(payload, queue="nobody", conn=conn)
                out[f"{state}/trigger/caller"] = await _refused(state, caller)
            out[f"{state}/trigger/sync"] = _refused_sync(state, lambda: add_sync.sync.enqueue(payload, queue="nobody"))
            with psycopg.connect(dsn) as sconn:
                sync_caller = functools.partial(add_sync.sync.enqueue, payload, queue="nobody", conn=sconn)
                out[f"{state}/trigger/sync-caller"] = _refused_sync(state, sync_caller)
        await admin.execute("drop trigger refuse on ripresa.tasks")


async def mapping() -> dict[str, Any]:
    """What the engine and PostgreSQL refuse, sent past the SDK's own checks (as a value the SDK
    misjudged would be): ValueProfileError on the SDK's pool and on the caller's connection. Then
    a timestamp with an offset in seconds, sent in UTC, and injected serialization failures."""
    dsn = os.environ["RIPRESA_DSN"]
    refused = {
        "22P05": ("select * from ripresa_v1.enqueue('basic', 'add_async', %s::jsonb, null)", ('{"a": "x\\u0000y"}',)),
        "22023": (
            "select * from ripresa_v1.enqueue('basic', 'add_async', %s::jsonb, null)",
            (json.dumps([1e-300] * 4000),),
        ),
        "22P02": ("select * from ripresa_v1.task(%s::uuid)", ("not-a-uuid",)),
        "22021": ("select convert_from(%s::bytea, 'UTF8')", (b"\xff",)),
        "22003": ("select %s::int", ("99999999999",)),
        "22007": ("select %s::timestamptz", ("not a time",)),
        "22008": ("select %s::timestamptz", ("2030-01-01 25:00:00",)),
    }
    out: dict[str, Any] = {}
    async with await psycopg.AsyncConnection.connect(dsn) as conn:
        for state, (sql, params) in refused.items():
            for where, on in (("pool", None), ("caller", conn)):
                try:
                    await app._rows(sql, params, on)
                    out[f"{state}/{where}"] = None
                except ripresa.ValueProfileError as exc:
                    out[f"{state}/{where}"] = {"field": exc.field, "sqlstate": str(exc).endswith(f"(SQLSTATE {state})")}
                if on is not None:
                    await conn.rollback()
    await refused_by_trigger(dsn, out)
    # jsonb writes -0.0 as 0.0, five bytes with ", ": the largest list that fits is accepted, and
    # measured the same by PostgreSQL. One more element is refused locally (the "profile" scenario).
    fits = await add_async.enqueue([-0.0] * (MAX_JSON_BYTES // 5), queue="nobody")  # type: ignore[arg-type]
    async with await psycopg.AsyncConnection.connect(dsn) as conn:
        cur = await conn.execute(
            "select octet_length(payload::text) from ripresa_test.tasks where id = %s", (fits.task_id,)
        )
        out["minus_zeros"] = {"bytes": (await cur.fetchone() or [None])[0], "limit": MAX_JSON_BYTES}
    seconds = timezone(timedelta(hours=1, seconds=30))
    ref = await add_async.enqueue({"a": 1, "b": 1}, queue="nobody", run_at=datetime(2030, 1, 1, tzinfo=seconds))
    info = await ref.info()
    out["run_at"] = info.run_at.astimezone(UTC).isoformat() if info and info.run_at else None
    # Two injected serialization failures: the SDK's own call runs again; the caller's doesn't.
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as admin:
        await admin.execute("create sequence public.flaky_seq")
        await admin.execute(
            "create function public.flaky() returns trigger language plpgsql as $$ begin"
            " if nextval('public.flaky_seq') <= 2 then"
            " raise exception using errcode = '40001', message = 'injected serialization failure'; end if;"
            " return new; end $$"
        )
        await admin.execute("create trigger flaky before insert on ripresa.tasks execute function public.flaky()")
        ref = await add_async.enqueue({"a": 2, "b": 2}, queue="nobody")
        out["retried"] = await (await admin.execute("select last_value from public.flaky_seq")).fetchone()
        await admin.execute("alter sequence public.flaky_seq restart")
        async with await psycopg.AsyncConnection.connect(dsn) as conn:
            try:
                await add_async.enqueue({"a": 3, "b": 3}, queue="nobody", conn=conn)
                out["caller"] = None
            except psycopg.errors.SerializationFailure:
                out["caller"] = "SerializationFailure"
        await admin.execute("drop trigger flaky on ripresa.tasks")
    await app.close()
    return out


_DECODING: dict[str, tuple[str, tuple[Any, ...]]] = {
    "22P02": ("select %s::uuid", ("RV_SECRET_UUID",)),
    "22P05": ("select %s::jsonb", ('{"RV_SECRET_JSON": "x\\u0000y"}',)),
    "22021": ("select convert_from(%s::bytea, 'UTF8')", (b"RV_SECRET_BYTES\xff",)),
    "22003": ("select %s::int", ("98765432109876",)),
    "22007": ("select %s::timestamptz", ("RV_SECRET_TIME",)),
    "22008": ("select %s::timestamptz", ("2030-01-01 25:17:39",)),
}
_QUOTED = re.compile(r"RV_SECRET|98765432109876|25:17:39")


async def decoding(debug: bool = False) -> dict[str, Any]:
    """Malformed values passed through a caller's connection, async and sync: PostgreSQL's
    input-decoding errors, whose messages quote the value, on the SDK's own call, then through
    enqueue with a trigger refusing the row the way PostgreSQL would. Each ValueProfileError is
    logged with its traceback as an application would; everything logs at DEBUG. ``debug`` sets
    debug_values: PostgreSQL's messages then."""
    dsn = os.environ["RIPRESA_DSN"]
    logging.basicConfig(level=logging.DEBUG, format="%(levelname)s %(name)s: %(message)s")
    debug_values.set(debug)
    out: dict[str, Any] = {}

    def note(case: str, exc: ripresa.ValueProfileError, quoted: bool | None = None) -> None:
        logging.getLogger("app").error("%s: refused", case, exc_info=exc)
        context = exc.__context__
        out[case] = {"field": exc.field, "message": str(exc), "context": type(context).__name__ if context else None}
        if quoted is not None:
            out[case]["postgres_quotes_it"] = quoted

    async with await psycopg.AsyncConnection.connect(dsn) as conn:
        for state, (sql, params) in _DECODING.items():
            quoted = False
            try:
                await conn.execute(sql, params)
            except psycopg.Error as exc:
                quoted = bool(_QUOTED.search(exc.diag.message_primary or ""))
            await conn.rollback()
            try:
                await app._rows(sql, params, conn)
            except ripresa.ValueProfileError as exc:
                note(f"{state}/async", exc, quoted)
            await conn.rollback()
    with psycopg.connect(dsn) as sconn:
        for state, (sql, params) in _DECODING.items():
            try:
                app.sync._rows(sql, params, sconn)
            except ripresa.ValueProfileError as exc:
                note(f"{state}/sync", exc)
            sconn.rollback()
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as admin:
        await admin.execute(
            "create function public.refuse_quoting() returns trigger language plpgsql as $$ begin raise exception"
            " using errcode = '22P02', message = 'invalid input syntax for type uuid: \"RV_SECRET_ROW\"'; end $$"
        )
        await admin.execute(
            "create trigger refuse_quoting before insert on ripresa.tasks execute function public.refuse_quoting()"
        )
        try:
            async with await psycopg.AsyncConnection.connect(dsn) as conn:
                try:
                    await add_async.enqueue({"a": 1, "b": 1}, queue="nobody", conn=conn)
                except ripresa.ValueProfileError as exc:
                    note("trigger/async", exc)
            with psycopg.connect(dsn) as sconn:
                try:
                    add_sync.sync.enqueue({"a": 1, "b": 1}, queue="nobody", conn=sconn)
                except ripresa.ValueProfileError as exc:
                    note("trigger/sync", exc)
        finally:
            await admin.execute("drop trigger refuse_quoting on ripresa.tasks")
            await admin.execute("drop function public.refuse_quoting()")
    await app.close()
    return out


async def decoding_debug() -> dict[str, Any]:
    return await decoding(debug=True)


async def hooks() -> dict[str, Any]:
    """An application's own default executor and SIGTERM handler on the loop a worker runs on: both
    are its again once the worker has stopped."""
    loop = asyncio.get_running_loop()
    mine = ThreadPoolExecutor(1, thread_name_prefix="app")
    loop.set_default_executor(mine)
    terms: list[str] = []
    loop.add_signal_handler(signal.SIGTERM, terms.append, "app")
    worker = app.worker(queues=["basic"], concurrency=1, lease=10, poll_interval=0.1)
    running = asyncio.ensure_future(worker.run())
    out: dict[str, Any] = {"sum": (await (await add_async.enqueue({"a": 1, "b": 2})).result(timeout=15))["sum"]}
    worker.stop()
    await running
    out["factory"] = loop.get_task_factory() is None
    out["executor"] = getattr(loop, "_default_executor", None) is mine
    os.kill(os.getpid(), signal.SIGTERM)
    await asyncio.sleep(0.2)
    out["sigterm"] = terms
    await app.close()
    return out


async def versions() -> dict[str, Any]:
    """On the Python this script runs on, through the worker serving basic and flow: timestamps as
    other SDKs and PostgreSQL write them, a step, a durable sleep_until and a typed result."""
    out: dict[str, Any] = {"python": list(sys.version_info[:2])}
    texts = {
        "z": "2030-01-01T00:00:00Z",
        "fraction": "2030-01-01T00:00:00.5+01:00",
        "postgres": "2030-01-01 00:00:00+00",
    }
    for name, text in texts.items():
        out[name] = await (await when.enqueue(text)).result(timeout=30)  # type: ignore[arg-type]
    out["sum"] = (await (await add_async.enqueue({"a": 2, "b": 3})).result(timeout=30))["sum"]
    at = (datetime.now(UTC) + timedelta(seconds=1)).isoformat().replace("+00:00", "Z")
    out["until"] = await (await until.enqueue({"at": at})).result(timeout=30)
    order = Order("o-2", 5, datetime(2026, 1, 1, tzinfo=UTC))
    out["typed"] = (await (await typed.enqueue(order)).result(timeout=30)).total
    await app.close()
    return out


async def deadlines() -> dict[str, Any]:
    """The deadlines enqueue option (contract section 5), on a queue no worker serves: through
    enqueue, enqueue_many and the sync facade, and a task without it. The test reads the rows."""
    every = ripresa.Deadlines(start=1.5, run=2.0005, total=timedelta(minutes=1), progress=0.25)
    out: dict[str, Any] = {}
    out["every"] = str((await add_async.enqueue({"a": 1, "b": 1}, queue="deadlines_nobody", deadlines=every)).task_id)
    many = await app.enqueue_many(
        [add_async.item({"a": 2, "b": 2}, queue="deadlines_nobody", deadlines=ripresa.Deadlines(total=10))]
    )
    out["total"] = str(many[0].task_id)
    start = ripresa.Deadlines(start=timedelta(seconds=3))
    out["start_sync"] = str(add_sync.sync.enqueue({"a": 3, "b": 3}, queue="deadlines_nobody", deadlines=start).task_id)
    out["none"] = str(
        (await add_async.enqueue({"a": 4, "b": 4}, queue="deadlines_nobody", deadlines=ripresa.Deadlines())).task_id
    )
    await app.close()
    app.sync.close()
    return out


async def api() -> dict[str, Any]:
    out: dict[str, Any] = {}
    refs = await app.enqueue_many([add_async.item({"a": 1, "b": 2}), add_sync.item({"a": 3, "b": 4})])
    out["many"] = [await ref.result(timeout=15) for ref in refs]
    first = await add_async.enqueue({"a": 5, "b": 5}, idempotency_key="k-1")
    again = await add_async.enqueue({"a": 9, "b": 9}, idempotency_key="k-1")
    out["idempotency"] = {"same": first.task_id == again.task_id, "created": [first.created, again.created]}
    out["sync_result"] = add_sync.sync.enqueue({"a": 20, "b": 22}).result(timeout=15)
    receipt = await (await typed.enqueue(Order("o-1", 21, datetime(2026, 1, 1, tzinfo=UTC)))).result(timeout=15)
    out["typed"] = {"class": type(receipt).__name__, "total": receipt.total, "lines": receipt.lines}
    try:
        await (await fails.enqueue({"non_retryable": True})).result(timeout=15)
    except ripresa.TaskFailed as exc:
        out["failed"] = {"type": exc.error.get("type"), "message": exc.error.get("message")}
    parked = await add_async.enqueue({"a": 0, "b": 0}, queue="nobody")
    try:
        await parked.result(timeout=0.5)
    except ripresa.ResultTimeout:
        out["timeout"] = True
    out["cancel"] = await parked.cancel()
    info = await parked.info()
    out["cancelled_state"] = info.state if info else None
    # Both budgets, as TaskInfo reports them (the recovery budget, revised OI-14).
    out["counters"] = (
        {k: getattr(info, k) for k in ("failures", "max_attempts", "losses", "max_losses")} if info else None
    )
    try:
        await parked.result(timeout=5)
    except ripresa.TaskCancelled:
        out["result_after_cancel"] = "TaskCancelled"
    await app.close()
    app.sync.close()
    return out


def migrate(dsn: str) -> int:
    try:
        installed = ripresa.App(dsn).sync.migrate().installed
    except ripresa.ProtocolMismatch as exc:
        print(json.dumps({"error": "ProtocolMismatch", "message": str(exc)}))
        return 3
    except ripresa.RipresaError as exc:
        print(json.dumps({"error": type(exc).__name__, "message": str(exc)}))
        return 4
    print(json.dumps({"installed": installed}))
    return 0


def migrate_retry(dsn: str, mode: str) -> int:
    """migrate() on a copy of the engine's files with a first file that raises 40001 twice, counted
    by a sequence outside the transaction, then a second one whose error carries a DETAIL: the whole
    migration runs again until it installs; then an error names the file, without the DETAIL."""
    source = Path(__file__).resolve().parents[3] / "sql" / "ripresa"
    with tempfile.TemporaryDirectory() as tmp:
        for path in source.glob("*.sql"):
            shutil.copy(path, tmp)
        Path(tmp, "000_retry_probe.sql").write_text(
            "do $$ begin if nextval('public.migrate_probe') <= 2 then raise exception using errcode = '40001',"
            " message = 'injected serialization failure in a migration'; end if; end $$;\n",
            encoding="utf-8",
        )
        with psycopg.connect(dsn, autocommit=True) as admin:
            admin.execute("create sequence public.migrate_probe")
        app = ripresa.App(dsn, sql_dir=tmp)
        installed = (asyncio.run(app.migrate()) if mode == "async" else app.sync.migrate()).installed
        with psycopg.connect(dsn, autocommit=True) as admin:
            row = admin.execute("select last_value from public.migrate_probe").fetchone()
            admin.execute("drop schema ripresa cascade; drop schema ripresa_v1 cascade")
        Path(tmp, "000_retry_probe.sql").write_text(
            "do $$ begin raise exception using errcode = 'P0001', message = 'injected failure',"
            " detail = 'RV_SECRET_DETAIL', hint = 'RV_SECRET_HINT'; end $$;\n",
            encoding="utf-8",
        )
        try:
            asyncio.run(app.migrate()) if mode == "async" else app.sync.migrate()
            failed: Any = None
        except ripresa.RipresaError as exc:
            failed = {"type": type(exc).__name__, "message": str(exc), "cause": repr(exc.__cause__)}
    print(json.dumps({"installed": installed, "attempts": row[0] if row else None, "failed": failed}))
    return 0


async def refused_protocol() -> dict[str, Any]:
    """Against a hello that raises RP002 (Astra's audit, PYA-B1): each producer call raises
    ProtocolMismatch before its statement, the async and sync pools' and the caller's connection's
    (in the caller's transaction, which stays open and uncommitted)."""
    out: dict[str, Any] = {}

    def name(exc: BaseException) -> str:
        return type(exc).__name__

    try:
        await add_async.enqueue({"a": 1, "b": 2})
        out["async"] = "enqueued"
    except Exception as exc:  # noqa: BLE001 - reported to the test
        out["async"] = name(exc)
    try:
        add_async.sync.enqueue({"a": 1, "b": 2})
        out["sync"] = "enqueued"
    except Exception as exc:  # noqa: BLE001 - reported to the test
        out["sync"] = name(exc)
    async with await psycopg.AsyncConnection.connect(os.environ["RIPRESA_DSN"]) as conn:
        try:
            await add_async.enqueue({"a": 1, "b": 2}, conn=conn)
            out["caller"] = "enqueued"
        except Exception as exc:  # noqa: BLE001 - reported to the test
            out["caller"] = name(exc)
        out["caller_status"] = conn.info.transaction_status.name
        await conn.rollback()
    try:
        await app.info(uuid.uuid4())
        out["info"] = "answered"
    except Exception as exc:  # noqa: BLE001 - reported to the test
        out["info"] = name(exc)
    await app.close()
    app.sync.close()
    return out


def _send_result(sent: ripresa.SendResult) -> dict[str, Any]:
    return {"task_id": None if sent.task_id is None else str(sent.task_id), "delivery": sent.delivery}


def _send_error(exc: Exception) -> dict[str, Any]:
    return {"name": type(exc).__name__, "bound": getattr(exc, "bound", None), "message": str(exc)}


async def send(task: str, topic: str, payloads: list[str]) -> dict[str, Any]:
    """E06's producer send (rule 12): inside the caller's transaction, rolled back (the message is
    unsent), then each payload for real, the first with the async API, the others with app.sync."""
    async with await psycopg.AsyncConnection.connect(os.environ["RIPRESA_DSN"]) as conn:
        rolled_back = _send_result(await app.send(task, topic, json.loads(payloads[0]), conn=conn))
        await conn.rollback()
    results: list[dict[str, Any]] = []
    for i, payload in enumerate(payloads):
        try:
            if i == 0:
                sent = await app.send({"task_id": task}, topic, json.loads(payload))
            else:
                sent = await asyncio.to_thread(app.sync.send, task, topic, json.loads(payload))
            results.append(_send_result(sent))
        except ripresa.RipresaError as exc:
            results.append(_send_error(exc))
    await app.close()
    if len(payloads) > 1:
        app.sync.close()
    return {"rolled_back": rolled_back, "results": results}


def main() -> int:
    command = sys.argv[1]
    if command == "migrate":
        return migrate(sys.argv[2])
    if command == "send":
        print(json.dumps(asyncio.run(send(sys.argv[2], sys.argv[3], sys.argv[4:]))))
        return 0
    if command == "migrate_retry":
        return migrate_retry(sys.argv[2], sys.argv[3])
    scenarios = {
        "tx": tx,
        "profile": profile,
        "api": api,
        "mapping": mapping,
        "decoding": decoding,
        "decoding_debug": decoding_debug,
        "versions": versions,
        "hooks": hooks,
        "refused_protocol": refused_protocol,
        "deadlines": deadlines,
    }
    scenario = scenarios[command]
    print(json.dumps(asyncio.run(scenario()), default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
