"""Numeric arguments at their edges (Astra's PY12-S2), as e2e/tests/sdk-python/arguments.e2e.ts drives
it: every public numeric argument, in both facades, given a huge integer (10**1000), a negative
number, NaN, infinity, a bool and a 1.5 ms timedelta. Each is refused locally with a
``ValueProfileError`` naming the argument, never an ``OverflowError`` or another error, except a
timedelta where the README's durations take one (delays, sleeps, leases, receive and wait timeouts,
deadlines, retry delays, step and transaction timeouts): that is rounded up to 2 ms.

Producers and workers are tried here, before any round trip; the durable API inside an async and a
sync handler (``arg_async``, ``arg_sync``), which record their own cases and return them. The engine
calls are traced, so a timedelta accepted by a durable call shows as the milliseconds it sent.

Prints one JSON object: ``cases``, each ``{"where", "field", "edge", "got"}``, where ``got`` is
``refused:<field>``, ``ok:<what was sent>`` or ``error:<type>: <message>``.

RIPRESA_DSN names the database.
"""

# Every lambda in a loop here is called at once, in its own iteration: none outlives its loop variable.
# ruff: noqa: B023

from __future__ import annotations

import asyncio
import json
import math
import os
from collections.abc import Callable
from datetime import timedelta
from typing import Any

import psycopg
import ripresa
from psycopg.types.json import Jsonb
from ripresa import Context, SyncContext

DSN = os.environ["RIPRESA_DSN"]
TD = timedelta(microseconds=1500)
EDGES: dict[str, Any] = {
    "huge": 10**1000,
    "negative": -1.5,
    "nan": math.nan,
    "inf": math.inf,
    "bool": True,
    "timedelta": TD,
}
app = ripresa.App(DSN)
TRACED: dict[str, dict[str, Any]] = {}  # by task id: what its durable calls sent
_execute = psycopg.AsyncCursor.execute


async def _traced(self: Any, query: Any, params: Any = None, **kwargs: Any) -> Any:
    text = str(query)
    values = list(params) if isinstance(params, (tuple, list)) else []
    seen = TRACED.setdefault(str(values[0]), {}) if values else {}
    if "ripresa_v1.sleep(" in text:
        seen["sleep"] = values[-1]
    elif "ripresa_v1.receive(" in text:
        seen["receive"] = values[-1]
    elif "ripresa_v1.spawn(" in text:
        seen["spawn"] = next(v.obj for v in reversed(values) if isinstance(v, Jsonb)).get("delay_ms")
    return await _execute(self, query, params, **kwargs)


psycopg.AsyncCursor.execute = _traced  # type: ignore[method-assign]


def outcome(call: Callable[[], Any], seen: Callable[[Any], Any] = lambda value: None) -> str:
    """What a call did: refused naming a field, accepted (and what ``seen`` makes of its value), or
    another error, which the test refuses."""
    try:
        value = call()
    except ripresa.ValueProfileError as exc:
        return f"refused:{exc.field}"
    except Exception as exc:  # noqa: BLE001 - what the test must never see
        return f"error:{type(exc).__name__}: {exc}"
    return f"ok:{seen(value)}"


async def outcome_async(call: Callable[[], Any], seen: Callable[[Any], Any] = lambda value: None) -> str:
    try:
        value = await call()
    except ripresa.ValueProfileError as exc:
        return f"refused:{exc.field}"
    except Exception as exc:  # noqa: BLE001 - recorded, as above
        return f"error:{type(exc).__name__}: {exc}"
    return f"ok:{seen(value)}"


@app.task("arg_child", queue="args_nobody")
async def arg_child(ctx: Context, p: dict[str, Any]) -> int:
    return 0


async def _slow() -> None:
    await asyncio.sleep(2)


async def _slow_tx(conn: psycopg.AsyncConnection[Any]) -> None:
    await asyncio.sleep(2)


def _slow_sync() -> None:
    import time

    time.sleep(2)


def _slow_tx_sync(conn: psycopg.Connection[Any]) -> None:
    import time

    time.sleep(2)


def _message(exc: Exception) -> str:
    return f"{type(exc).__name__}: {exc}"


@app.task("arg_async", queue="args")
async def arg_async(ctx: Context, p: dict[str, Any]) -> list[dict[str, str]]:
    cases: list[dict[str, str]] = []

    def case(field: str, edge: str, got: str) -> None:
        cases.append({"where": "Context", "field": field, "edge": edge, "got": got})

    child = await ctx.spawn(arg_child, {}, delay=TD)  # seq 0: a timedelta delay, traced
    case("delay", "timedelta", f"ok:{TRACED.get(str(ctx.task_id), {}).get('spawn')}")
    for edge, v in EDGES.items():
        if edge != "timedelta":
            case("timeout", edge, outcome(lambda: ctx.step("s", lambda: 1, timeout=v)))
            case("timeout", edge, outcome(lambda: ctx.transaction("t", _slow_tx, timeout=v)))
            case("duration", edge, outcome(lambda: ctx.sleep(v)))
            case("timeout", edge, outcome(lambda: ctx.receive("nothing", timeout=v)))
            case("timeout", edge, outcome(lambda: ctx.wait_all([child], timeout=v)))
            case("timeout", edge, outcome(lambda: ctx.wait_first([child], timeout=v)))
            case("delay", edge, outcome(lambda: ctx.spawn(arg_child, {}, delay=v)))
            case("delay", edge, await outcome_async(lambda: ctx.continue_as_new({}, delay=v)))
            case("deadlines.run", edge, outcome(lambda: ctx.spawn(arg_child, {}, deadlines=ripresa.Deadlines(run=v))))
        case("max_attempts", edge, outcome(lambda: ctx.step("s", lambda: 1, max_attempts=v)))
        case("retry.factor", edge, outcome(lambda: ctx.step("s", lambda: 1, retry=ripresa.RetryPolicy(factor=v))))
        case("retry.jitter", edge, outcome(lambda: ctx.transaction("t", _slow_tx, retry=ripresa.RetryPolicy(jitter=v))))
        case("priority", edge, outcome(lambda: ctx.spawn(arg_child, {}, priority=v)))
        case("max_attempts", edge, outcome(lambda: ctx.spawn(arg_child, {}, max_attempts=v)))
        case("handler_version", edge, await outcome_async(lambda: ctx.continue_as_new({}, handler_version=v)))
    # The timedeltas the durable calls take, rounded up: seen in what they send or raise.
    try:
        await ctx.step("slow", _slow, timeout=TD)
    except Exception as exc:  # noqa: BLE001 - its StepTimeout says the timeout it ran with
        case("timeout", "timedelta", f"ok:{_message(exc)}")
    try:
        await ctx.transaction("slow_tx", _slow_tx, timeout=TD)
    except Exception as exc:  # noqa: BLE001 - as above
        case("timeout", "timedelta", f"ok:{_message(exc)}")
    await ctx.receive("nothing", timeout=TD)
    case("timeout", "timedelta", f"ok:{TRACED.get(str(ctx.task_id), {}).get('receive')}")
    await ctx.sleep(TD, name="tiny")
    case("duration", "timedelta", f"ok:{TRACED.get(str(ctx.task_id), {}).get('sleep')}")
    return cases


@app.task("arg_sync", queue="args")
def arg_sync(ctx: SyncContext, p: dict[str, Any]) -> list[dict[str, str]]:
    cases: list[dict[str, str]] = []

    def case(field: str, edge: str, got: str) -> None:
        cases.append({"where": "SyncContext", "field": field, "edge": edge, "got": got})

    child = ctx.spawn(arg_child, {}, delay=TD)
    case("delay", "timedelta", f"ok:{TRACED.get(str(ctx.task_id), {}).get('spawn')}")
    for edge, v in EDGES.items():
        if edge != "timedelta":
            case("timeout", edge, outcome(lambda: ctx.step("s", lambda: 1, timeout=v)))
            case("timeout", edge, outcome(lambda: ctx.transaction("t", _slow_tx_sync, timeout=v)))
            case("duration", edge, outcome(lambda: ctx.sleep(v)))
            case("timeout", edge, outcome(lambda: ctx.receive("nothing", timeout=v)))
            case("timeout", edge, outcome(lambda: ctx.wait_all([child], timeout=v)))
            case("timeout", edge, outcome(lambda: ctx.wait_first([child], timeout=v)))
            case("delay", edge, outcome(lambda: ctx.spawn(arg_child, {}, delay=v)))
            case("delay", edge, outcome(lambda: ctx.continue_as_new({}, delay=v)))
            case("deadlines.run", edge, outcome(lambda: ctx.spawn(arg_child, {}, deadlines=ripresa.Deadlines(run=v))))
        case("max_attempts", edge, outcome(lambda: ctx.step("s", lambda: 1, max_attempts=v)))
        case("retry.factor", edge, outcome(lambda: ctx.step("s", lambda: 1, retry=ripresa.RetryPolicy(factor=v))))
        case(
            "retry.jitter",
            edge,
            outcome(lambda: ctx.transaction("t", _slow_tx_sync, retry=ripresa.RetryPolicy(jitter=v))),
        )
        case("priority", edge, outcome(lambda: ctx.spawn(arg_child, {}, priority=v)))
        case("max_attempts", edge, outcome(lambda: ctx.spawn(arg_child, {}, max_attempts=v)))
        case("handler_version", edge, outcome(lambda: ctx.continue_as_new({}, handler_version=v)))
    try:
        ctx.step("slow", _slow_sync, timeout=TD)
    except Exception as exc:  # noqa: BLE001 - its StepTimeout says the timeout it ran with
        case("timeout", "timedelta", f"ok:{_message(exc)}")
    try:
        ctx.transaction("slow_tx", _slow_tx_sync, timeout=TD)
    except Exception as exc:  # noqa: BLE001 - as above
        case("timeout", "timedelta", f"ok:{_message(exc)}")
    ctx.receive("nothing", timeout=TD)
    case("timeout", "timedelta", f"ok:{TRACED.get(str(ctx.task_id), {}).get('receive')}")
    ctx.sleep(TD, name="tiny")
    case("duration", "timedelta", f"ok:{TRACED.get(str(ctx.task_id), {}).get('sleep')}")
    return cases


def producer_cases(ref_sync: Any) -> list[dict[str, str]]:
    cases: list[dict[str, str]] = []

    def case(where: str, field: str, edge: str, got: str) -> None:
        cases.append({"where": where, "field": field, "edge": edge, "got": got})

    def options(key: str) -> Callable[[Any], Any]:
        return lambda item: (
            item.options.get(key) if "." not in key else item.options[key.split(".")[0]].get(key.split(".")[1])
        )

    for edge, v in EDGES.items():
        case("App", "pool_size", edge, outcome(lambda: ripresa.App(DSN, pool_size=v)))
        case("App.task", "version", edge, outcome(lambda: ripresa.App(DSN).task("t", version=v)(arg_child.fn)))
        case(
            "App.task", "max_attempts", edge, outcome(lambda: ripresa.App(DSN).task("t", max_attempts=v)(arg_child.fn))
        )
        policy = outcome(lambda: ripresa.App(DSN).task("t", retry=ripresa.RetryPolicy(factor=v))(arg_child.fn))
        case("App.task", "retry.factor", edge, policy)
        case("Task.item", "delay", edge, outcome(lambda: arg_child.item({}, delay=v), options("delay_ms")))
        case("Task.item", "priority", edge, outcome(lambda: arg_child.item({}, priority=v), options("priority")))
        case("Task.item", "max_attempts", edge, outcome(lambda: arg_child.item({}, max_attempts=v)))
        for name in ("start", "run", "total", "progress"):
            deadlines = lambda name=name: ripresa.Deadlines(**{name: v})
            got = outcome(lambda: arg_child.item({}, deadlines=deadlines()), options(f"deadlines.{name}_ms"))
            case("Task.item", f"deadlines.{name}", edge, got)
        retry: dict[str, Callable[[], Any]] = {
            "retry.delay": lambda: ripresa.RetryPolicy.fixed(v),
            "retry.base": lambda: ripresa.RetryPolicy.exponential(v),
            "retry.max_delay": lambda: ripresa.RetryPolicy.exponential(1, max_delay=v),
            "retry.factor": lambda: ripresa.RetryPolicy.exponential(1, factor=v),
            "retry.jitter": lambda: ripresa.RetryPolicy.exponential(1, jitter=v),
        }
        sent = {"retry.delay": "delay_ms", "retry.base": "base_ms", "retry.max_delay": "max_ms"}
        for field, make in retry.items():
            got = outcome(lambda make=make: arg_child.item({}, retry=make()), options(f"retry.{sent.get(field, 'x')}"))
            case("Task.item", field, edge, got)
        case("SyncApp", "timeout", edge, outcome(lambda: app.sync.result(ref_sync.task_id, timeout=v)))
        case("SyncTaskRef", "timeout", edge, outcome(lambda: ref_sync.result(timeout=v)))
        case("SyncApp", "lock_wait", edge, outcome(lambda: app.sync.migrate(lock_wait=v)))
        worker: dict[str, Callable[[], Any]] = {
            "lease": lambda: app.worker(lease=v, handle_signals=False),
            "concurrency": lambda: app.worker(concurrency=v, handle_signals=False),
            "poll_interval": lambda: app.worker(poll_interval=v, handle_signals=False),
            "arm_delay": lambda: app.worker(arm_delay=v, handle_signals=False),
            "shutdown_grace": lambda: app.worker(shutdown_grace=v, handle_signals=False),
            "pool_size": lambda: app.worker(pool_size=v, handle_signals=False),
            "threads": lambda: app.worker(threads=v, handle_signals=False),
            "checkpoint_page": lambda: app.worker(checkpoint_page=v, handle_signals=False),
            "health_port": lambda: app.worker(health_port=v, handle_signals=False),
            "liveness_bound": lambda: app.worker(liveness_bound=v, handle_signals=False),
        }
        for field, make in worker.items():
            case("Worker", field, edge, outcome(make))
    return cases


async def async_producer_cases(ref: Any) -> list[dict[str, str]]:
    cases: list[dict[str, str]] = []
    for edge, v in EDGES.items():
        cases.append(
            {
                "where": "App",
                "field": "timeout",
                "edge": edge,
                "got": await outcome_async(lambda: app.result(ref.task_id, timeout=v)),
            }
        )
        cases.append(
            {
                "where": "TaskRef",
                "field": "timeout",
                "edge": edge,
                "got": await outcome_async(lambda: ref.result(timeout=v)),
            }
        )
        got = await outcome_async(lambda: arg_child.enqueue({}, delay=v, run_at=None), lambda r: "enqueued")
        cases.append({"where": "Task.enqueue", "field": "delay", "edge": edge, "got": got})
        cases.append(
            {
                "where": "App",
                "field": "lock_wait",
                "edge": edge,
                "got": await outcome_async(lambda: app.migrate(lock_wait=v)),
            }
        )
    return cases


async def main() -> dict[str, Any]:
    ref = await arg_child.enqueue({}, delay=3600)  # never run: result() is asked about it
    cases = await async_producer_cases(ref)
    loop = asyncio.get_running_loop()

    def sync_part() -> list[dict[str, str]]:
        return producer_cases(arg_child.sync.enqueue({}, delay=3600))

    cases += await loop.run_in_executor(None, sync_part)
    refs = [await arg_async.enqueue({}), await arg_sync.enqueue({})]
    worker = app.worker(queues=["args"], concurrency=2, lease=10, poll_interval=0.1, handle_signals=False)
    running = asyncio.ensure_future(worker.run())
    try:
        for handler_ref in refs:
            cases += await handler_ref.result(timeout=90)
    finally:
        worker.stop()
        await running
        await app.close()
        app.sync.close()
    return {"cases": cases}


if __name__ == "__main__":
    print(json.dumps(asyncio.run(main())), flush=True)
