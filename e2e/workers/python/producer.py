"""Producer scenarios for the e2e tests. Each prints one JSON object on stdout.

producer.py tx          enqueue inside the caller's transaction, rolled back and committed
producer.py profile     values outside the value profile, against an unreachable database
producer.py api         enqueue_many, idempotency keys, result, cancel and info
producer.py migrate DSN install the engine when absent (exit 3 on a protocol mismatch)
"""

from __future__ import annotations

import asyncio
import json
import math
import os
import sys
from datetime import datetime, timedelta, timezone
from typing import Any

import psycopg
import ripresa

from tasks import Order, add_async, add_sync, app, fails, typed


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


async def api() -> dict[str, Any]:
    out: dict[str, Any] = {}
    refs = await app.enqueue_many([add_async.item({"a": 1, "b": 2}), add_sync.item({"a": 3, "b": 4})])
    out["many"] = [await ref.result(timeout=15) for ref in refs]
    first = await add_async.enqueue({"a": 5, "b": 5}, idempotency_key="k-1")
    again = await add_async.enqueue({"a": 9, "b": 9}, idempotency_key="k-1")
    out["idempotency"] = {"same": first.task_id == again.task_id, "created": [first.created, again.created]}
    out["sync_result"] = add_sync.sync.enqueue({"a": 20, "b": 22}).result(timeout=15)
    receipt = await (await typed.enqueue(Order("o-1", 21, datetime(2026, 1, 1, tzinfo=timezone.utc)))).result(
        timeout=15
    )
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
    try:
        await parked.result(timeout=5)
    except ripresa.TaskCancelled:
        out["result_after_cancel"] = "TaskCancelled"
    await app.close()
    app.sync.close()
    return out


def migrate(dsn: str) -> int:
    try:
        installed = ripresa.App(dsn).sync.migrate()
    except ripresa.ProtocolMismatch as exc:
        print(json.dumps({"error": "ProtocolMismatch", "message": str(exc)}))
        return 3
    print(json.dumps({"installed": installed}))
    return 0


def main() -> int:
    command = sys.argv[1]
    if command == "migrate":
        return migrate(sys.argv[2])
    scenario = {"tx": tx, "profile": profile, "api": api}[command]
    print(json.dumps(asyncio.run(scenario()), default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
