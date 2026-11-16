"""A renewal that races its attempt's final call (S5c, E12 line 6). Prints one JSON line.

lease_race.py race    the renewer's renew of a running task's lease is held until the task's
                      complete has committed, and the worker records that completion only once the
                      renew's answer (lost: no running row) has been applied. Nothing failed, so
                      nothing may say so: no "lost the lease" for the task.
lease_race.py race-sleep, race-wait
                      the same with a sleep, and a receive that waits, as the final call: the run is
                      suspended (the engine let go of the lease, Lease.let_go after the answer), not
                      abandoned after a lost lease, and it resumes and succeeds at epoch 2.
lease_race.py count   a fresh worker (lease 30 s) runs N tasks of 0.3 s each, one at a time: the
                      renew calls it makes. A lease's first renewal is due lease / 3 after its claim.

Only the order of the threads is forced (the keeper's renewer, the event loop), through the
keeper's and the worker's own methods: no timing decides which comes first.
"""

from __future__ import annotations

import asyncio
import json
import logging
import sys
import threading
from typing import Any

import ripresa
from ripresa import testing
from ripresa._lease import Keeper, Lease
from ripresa._worker import Worker

app = ripresa.App()
QUEUE = "lease_race"
WAIT_S = 20.0

entered = threading.Event()  # the renewer is about to send a renew of the task's lease
committed = threading.Event()  # the task's complete is answered: its commit happened
applied = threading.Event()  # the renewer has applied that renew's answer
state: dict[str, Any] = {"task_id": None, "rows": None, "statuses": [], "renews": 0}


@app.task("lr_race", queue=QUEUE)
async def lr_race(ctx: ripresa.Context, p: dict[str, Any]) -> int:
    while not entered.is_set():  # returns once the renew is held, before it is sent
        await asyncio.sleep(0.01)
    return ctx.epoch


@app.task("lr_sleep", queue=QUEUE)
async def lr_sleep(ctx: ripresa.Context, p: dict[str, Any]) -> int:
    while not entered.is_set():  # the sleep is sent once the renew is held, before it is sent
        await asyncio.sleep(0.01)
    await ctx.sleep(0.5)
    return ctx.epoch


@app.task("lr_wait", queue=QUEUE)
async def lr_wait(ctx: ripresa.Context, p: dict[str, Any]) -> int:
    while not entered.is_set():
        await asyncio.sleep(0.01)
    await ctx.receive("never", timeout=0.5)  # no message: the wait suspends the run
    return ctx.epoch


@app.task("lr_short", queue=QUEUE)
async def lr_short(ctx: ripresa.Context, p: dict[str, Any]) -> int:
    await asyncio.sleep(0.3)
    return ctx.epoch


_renew = Keeper._renew
_apply = Keeper._apply
_reported = Worker._reported
_let_go = Lease.let_go


def renew(self: Keeper, leases: list[Lease]) -> tuple[list[dict[str, Any]], float]:
    state["renews"] += 1
    if entered.is_set() or not any(str(lease.task_id) == state["task_id"] for lease in leases):
        return _renew(self, leases)
    entered.set()
    committed.wait(WAIT_S)  # sent once the complete has committed
    rows, sent = _renew(self, leases)
    state["rows"] = rows
    return rows, sent


def apply(self: Keeper, leases: list[Lease], rows: list[dict[str, Any]], sent: float) -> Any:
    try:
        return _apply(self, leases, rows, sent)
    finally:
        if rows is state["rows"]:
            state["statuses"] = [str(row["status"]) for row in rows if str(row["task_id"]) == state["task_id"]]
            applied.set()


def recorded(lease: Lease) -> None:
    """The attempt's final call is answered: its commit happened. The worker records that only once
    the held renew, sent now, has had its answer applied."""
    if str(lease.task_id) == state["task_id"] and entered.is_set() and not committed.is_set():
        committed.set()
        applied.wait(WAIT_S)


def reported(self: Worker, lease: Lease, final: bool) -> None:
    recorded(lease)  # a complete
    _reported(self, lease, final)


def let_go(self: Lease) -> None:
    recorded(self)  # a sleep or a wait that suspended the run
    _let_go(self)


class Lines(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.lines.append(record.getMessage())


async def race(task: Any) -> dict[str, Any]:
    ref = await task.enqueue({})
    state["task_id"] = str(ref.task_id)
    async with testing.worker(app, queues=[QUEUE], lease=3.0, concurrency=1) as w:
        await w.until(ref, "succeeded", timeout=30.0)
        result = await app.result(ref.task_id)
    return {"task_id": state["task_id"], "result": result, "statuses": state["statuses"], "applied": applied.is_set()}


RACES = {"race": lr_race, "race-sleep": lr_sleep, "race-wait": lr_wait}


async def count(n: int) -> dict[str, Any]:
    refs = [await lr_short.enqueue({"i": i}) for i in range(n)]
    async with testing.worker(app, queues=[QUEUE], lease=30.0, concurrency=1) as w:
        for ref in refs:
            await w.until(ref, "succeeded", timeout=30.0)
    return {"tasks": n, "renews": state["renews"]}


async def main(name: str) -> dict[str, Any]:
    lines = Lines()
    logging.getLogger("ripresa").addHandler(lines)
    Keeper._renew = renew  # type: ignore[method-assign]
    Keeper._apply = apply  # type: ignore[method-assign]
    Worker._reported = reported  # type: ignore[method-assign]
    Lease.let_go = let_go  # type: ignore[method-assign]
    out = await race(RACES[name]) if name in RACES else await count(int(sys.argv[2]) if len(sys.argv) > 2 else 10)
    out["lost_logged"] = [line for line in lines.lines if "lost the lease" in line or "after losing its lease" in line]
    return out


if __name__ == "__main__":
    ripresa.enable_logging(logging.INFO)
    name = sys.argv[1]
    print(json.dumps({"scenario": name, **asyncio.run(main(name))}, default=str), flush=True)
