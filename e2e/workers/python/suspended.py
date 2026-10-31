"""Every durable call after a suspension the handler caught (PY11-S2), as
e2e/tests/sdk-python/suspended.e2e.ts drives it.

suspended.py FACADE    FACADE: async or sync handlers

Runs a worker in this process, queue ``sus``, and one task per durable call. Each handler catches
BaseException around a durable sleep, which suspends its first attempt, then makes the call: step,
transaction, sleep, sleep_until, send, receive, spawn, wait_all, wait_first or continue_as_new (the
waits on a child spawned before the sleep). While the call runs, every statement the process sends
with the task's id among its parameters is recorded, and so is any effect of the call's function.
The second attempt replays to the sleep's end and returns.

Prints one JSON object, by call: ``raised`` (the exception's type, or ``returned``), ``statements``
(what the call sent), ``effects`` (what its function did), ``state`` (how the task ended) and
``control``, what the first attempt's sleep sent, recorded the same way.

RIPRESA_DSN names the database.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import uuid
from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from typing import Any

import psycopg
import ripresa
from ripresa import Context, SyncContext

FACADE = sys.argv[1]
CALLS = ["step", "transaction", "sleep", "sleep_until", "send", "receive", "spawn", "wait_all", "wait_first",
         "continue_as_new"]  # fmt: skip
WATCHED: dict[uuid.UUID, str] = {}  # the tasks whose watched call runs now: the sleep, or the call after it
STATEMENTS: dict[tuple[str, str], list[str]] = {}
EFFECTS: dict[str, list[str]] = {}
RAISED: dict[str, str] = {}
app = ripresa.App(os.environ["RIPRESA_DSN"])


def _record(query: Any, params: Any) -> None:
    for value in params if isinstance(params, (tuple, list)) else ():
        if isinstance(value, uuid.UUID) and value in WATCHED:
            STATEMENTS.setdefault((WATCHED[value], str(value)), []).append(str(query)[:100])


_async_execute = psycopg.AsyncCursor.execute
_sync_execute = psycopg.Cursor.execute


async def _traced_async(self: Any, query: Any, params: Any = None, **kwargs: Any) -> Any:
    _record(query, params)
    return await _async_execute(self, query, params, **kwargs)


def _traced_sync(self: Any, query: Any, params: Any = None, **kwargs: Any) -> Any:
    _record(query, params)
    return _sync_execute(self, query, params, **kwargs)


psycopg.AsyncCursor.execute = _traced_async  # type: ignore[method-assign]
psycopg.Cursor.execute = _traced_sync  # type: ignore[method-assign]


@app.task("sus_child", queue="sus")
async def sus_child(ctx: Context, p: dict[str, Any]) -> int:
    return 1


def _effect(ctx: Context | SyncContext, what: str) -> Callable[..., Any]:
    def ran(*_: Any) -> str:
        EFFECTS.setdefault(str(ctx.task_id), []).append(what)
        return what

    return ran


def _calls(ctx: Context, kid: Any) -> dict[str, Callable[[], Any]]:
    return {
        "step": lambda: ctx.step("after", _effect(ctx, "step")),
        "transaction": lambda: ctx.transaction("after", _effect(ctx, "transaction")),
        "sleep": lambda: ctx.sleep(0.1, name="again"),
        "sleep_until": lambda: ctx.sleep_until(datetime.now(timezone.utc) + timedelta(seconds=1), name="again"),
        "send": lambda: ctx.send(ctx.task_id, "topic", {"n": 1}),
        "receive": lambda: ctx.receive("topic", timeout=0),
        "spawn": lambda: ctx.spawn(sus_child, {}, name="late"),
        "wait_all": lambda: ctx.wait_all([kid]),
        "wait_first": lambda: ctx.wait_first([kid]),
        "continue_as_new": lambda: ctx.continue_as_new({"call": "none"}),
    }


@app.task("sus_each", queue="sus")
async def sus_each(ctx: Context, p: dict[str, Any]) -> str:
    call = p["call"]
    kid = await ctx.spawn(sus_child, {}) if call.startswith("wait_") else None
    WATCHED[ctx.task_id] = "sleep"  # the control: the trace sees the sleep's own call
    try:
        await ctx.sleep(0.3)
    except BaseException:  # noqa: BLE001, S110 - the point of the test
        pass
    del WATCHED[ctx.task_id]
    if ctx.epoch > 1:
        return "done"  # the replay: the call never ran in the first attempt, so there's nothing to meet
    WATCHED[ctx.task_id] = "after"
    try:
        await _calls(ctx, kid)[call]()
        RAISED[str(ctx.task_id)] = "returned"
    except BaseException as exc:  # noqa: BLE001 - recorded for the test
        RAISED[str(ctx.task_id)] = type(exc).__name__
    finally:
        del WATCHED[ctx.task_id]
    return "first attempt"


@app.task("sus_each_sync", queue="sus")
def sus_each_sync(ctx: SyncContext, p: dict[str, Any]) -> str:
    call = p["call"]
    kid = ctx.spawn(sus_child, {}) if call.startswith("wait_") else None
    WATCHED[ctx.task_id] = "sleep"  # the control: the trace sees the sleep's own call
    try:
        ctx.sleep(0.3)
    except BaseException:  # noqa: BLE001, S110 - the point of the test
        pass
    del WATCHED[ctx.task_id]
    if ctx.epoch > 1:
        return "done"
    WATCHED[ctx.task_id] = "after"
    try:
        _calls(ctx, kid)[call]()  # type: ignore[arg-type]
        RAISED[str(ctx.task_id)] = "returned"
    except BaseException as exc:  # noqa: BLE001 - recorded for the test
        RAISED[str(ctx.task_id)] = type(exc).__name__
    finally:
        del WATCHED[ctx.task_id]
    return "first attempt"


async def main() -> dict[str, Any]:
    task = sus_each if FACADE == "async" else sus_each_sync
    refs = {call: await app.enqueue(task, {"call": call}) for call in CALLS}  # type: ignore[arg-type]
    worker = app.worker(queues=["sus"], concurrency=4, lease=10, poll_interval=0.1, handle_signals=False)
    running = asyncio.ensure_future(worker.run())
    states: dict[str, str] = {}
    async with await psycopg.AsyncConnection.connect(os.environ["RIPRESA_DSN"], autocommit=True) as db:
        deadline = asyncio.get_running_loop().time() + 60
        while asyncio.get_running_loop().time() < deadline:
            query = "select id, state from ripresa.tasks where id = any(%s)"
            rows = await (await db.execute(query, ([ref.task_id for ref in refs.values()],))).fetchall()
            states = {str(row[0]): str(row[1]) for row in rows}
            if all(state in ("succeeded", "failed", "quarantined") for state in states.values()):
                break
            await asyncio.sleep(0.2)
    worker.stop()
    await running
    await app.close()
    out: dict[str, Any] = {}
    for call, ref in refs.items():
        key = str(ref.task_id)
        out[call] = {"raised": RAISED.get(key), "statements": STATEMENTS.get(("after", key), []),
                     "effects": EFFECTS.get(key, []), "state": states.get(key),
                     "control": STATEMENTS.get(("sleep", key), [])}  # fmt: skip
    return out


if __name__ == "__main__":
    print(json.dumps(asyncio.run(main())), flush=True)
