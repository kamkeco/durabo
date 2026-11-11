"""Named fault points (Python round 15, item 3), armed through ``ripresa.testing``. Prints one JSON line.

faults.py checkpoint        drop_answer at checkpoint.committed_unanswered: the step's put_checkpoint
                            committed, its answer lost; the retry answers exists
faults.py transaction       drop_answer at transaction.commit_unanswered: the step's COMMIT succeeded,
                            its answer lost; the probe settles it (section 6, item 19)
faults.py renew             raise (a lost connection) at renew.answer_lost: the keeper reconnects
faults.py kill              kill at transaction.before_commit: prints the task id, then the process ends
                            with 137 before the step's COMMIT
faults.py resume ID         a worker without faults (lease 2 s) runs task ID to its end
"""

from __future__ import annotations

import asyncio
import json
import logging
import sys
from typing import Any

import psycopg
import ripresa
from ripresa import testing

app = ripresa.App()
ran: dict[str, int] = {"charge": 0, "debit": 0}
LEDGER = "create table if not exists public.fx_ledger (task_id uuid not null, epoch bigint not null)"


@app.task("fx_step", queue="fx")
async def fx_step(ctx: ripresa.Context, p: dict[str, Any]) -> int:
    def charge() -> int:
        ran["charge"] += 1
        return 42

    return await ctx.step("charge", charge)


@app.task("fx_tx", queue="fx")
async def fx_tx(ctx: ripresa.Context, p: dict[str, Any]) -> dict[str, Any]:
    async def debit(conn: psycopg.AsyncConnection[Any]) -> int:
        ran["debit"] += 1
        await conn.execute("insert into public.fx_ledger values (%s, %s)", (ctx.task_id, ctx.epoch))
        return 1

    return {"debited": await ctx.transaction("debit", debit), "epoch": ctx.epoch}


@app.task("fx_hold", queue="fx")
async def fx_hold(ctx: ripresa.Context, p: dict[str, Any]) -> int:
    await asyncio.sleep(2.5)  # a 2 s lease, renewed every 0.67 s
    return ctx.epoch


class Lines(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.lines.append(record.getMessage())


async def rows(task_id: Any, sql: str) -> int:
    async with await psycopg.AsyncConnection.connect(app.dsn, autocommit=True) as db:
        row = await (await db.execute(sql, (task_id,))).fetchone()
        return int(row[0]) if row else -1


async def scenario(name: str, arg: str | None) -> dict[str, Any]:
    lines = Lines()
    logging.getLogger("ripresa").addHandler(lines)
    async with await psycopg.AsyncConnection.connect(app.dsn, autocommit=True) as db:
        await db.execute(LEDGER)
    if name == "resume":
        async with testing.worker(app, queues=["fx"], lease=2.0) as w:
            await w.until(arg, "succeeded", timeout=30.0)
            return {"result": await app.result(arg), "ledger": await rows(arg, LEDGER_ROWS), "debit_ran": ran["debit"]}
    point, action, task = {
        "checkpoint": ("checkpoint.committed_unanswered", "drop_answer", fx_step),
        "transaction": ("transaction.commit_unanswered", "drop_answer", fx_tx),
        "renew": ("renew.answer_lost", "raise", fx_hold),
        "kill": ("transaction.before_commit", "kill", fx_tx),
    }[name]
    testing.arm(point, action)  # type: ignore[arg-type]
    async with testing.worker(app, queues=["fx"], lease=2.0) as w:
        ref = await task.enqueue({})
        print(json.dumps({"task_id": str(ref.task_id)}), flush=True)
        await w.until(ref, "succeeded", timeout=30.0)
        out: dict[str, Any] = {"result": await app.result(ref.task_id), "fired": testing.fired(point)}
    testing.disarm()
    out.update(
        charge_ran=ran["charge"],
        debit_ran=ran["debit"],
        checkpoints=await rows(ref.task_id, "select count(*) from ripresa_test.checkpoints where task_id = %s"),
        ledger=await rows(ref.task_id, LEDGER_ROWS),
        logged=[line for line in lines.lines if "renewal" in line or "transactional step" in line],
    )
    return out


LEDGER_ROWS = "select count(*) from public.fx_ledger where task_id = %s"

if __name__ == "__main__":
    ripresa.enable_logging(logging.INFO)
    name = sys.argv[1]
    got = asyncio.run(scenario(name, sys.argv[2] if len(sys.argv) > 2 else None))
    print(json.dumps({"scenario": name, **got}, default=str), flush=True)
