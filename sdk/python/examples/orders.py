"""Example application code, type-checked with mypy --strict and pyright (strict) in CI of the SDK.

The two marked lines at the bottom are deliberate type errors: each checker must report them, and
``warn_unused_ignores`` / ``reportUnnecessaryTypeIgnoreComment`` turn a missed error into a failure.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import psycopg
from pydantic import BaseModel

import ripresa

app = ripresa.App("postgresql://ripresa:ripresa@127.0.0.1:55440/example")


@dataclass
class Order:
    order_id: str
    amount_cents: int


class Receipt(BaseModel):
    order_id: str
    charged: int
    at: datetime


def charge(order: Order, key: str) -> int:
    return order.amount_cents


@app.task("charge-order", queue="orders", max_attempts=5, retry=ripresa.RetryPolicy.exponential(2.0))
async def charge_order(ctx: ripresa.Context, order: Order) -> Receipt:
    async def reserve() -> int:
        await asyncio.sleep(0)
        return order.amount_cents

    reserved = await ctx.step("reserve", reserve)
    key = ctx.idempotency_key("charge")
    charged = await ctx.step("charge", lambda: charge(order, key), max_attempts=3, timeout=10)
    await ctx.sleep(timedelta(minutes=5))
    await ctx.sleep_until(datetime(2030, 1, 1, tzinfo=timezone.utc))
    assert reserved == charged
    return Receipt(order_id=order.order_id, charged=charged, at=datetime.now(timezone.utc))


@app.task("nightly-report", queue="reports")
def nightly_report(ctx: ripresa.SyncContext, day: str) -> dict[str, int]:
    rows = ctx.step("count", lambda: 42)
    ctx.sleep(1.5)
    if rows < 0:
        raise ripresa.NonRetryable("negative count")
    return {"day": len(day), "rows": rows}


async def produce(conn: psycopg.AsyncConnection[object]) -> None:
    ref = await charge_order.enqueue(Order("o-1", 1250), priority=5, idempotency_key="o-1")
    receipt: Receipt = await ref.result(timeout=30)
    print(receipt.charged)
    async with conn.transaction():
        await charge_order.enqueue(Order("o-2", 990), conn=conn, delay=timedelta(seconds=3))
    refs = await app.enqueue_many([charge_order.item(Order("o-3", 1)), charge_order.item(Order("o-4", 2))])
    print([r.task_id for r in refs], await app.cancel(refs[0].task_id))


def produce_sync() -> None:
    ref = nightly_report.sync.enqueue("2026-10-28")
    counts: dict[str, int] = ref.result(timeout=10)
    print(counts, app.sync.info(ref.task_id))


async def main() -> None:
    await app.migrate()
    await app.worker(queues=["orders", "reports"], concurrency=4, lease=30).run()


async def wrong_payloads() -> None:
    await charge_order.enqueue("not an order")  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]
    nightly_report.sync.enqueue(Order("o-5", 3))  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]
