"""Enqueue a task in the same SQLAlchemy transaction as the application's own rows (E08).

    RIPRESA_DSN=postgresql://... python examples/sqlalchemy_orders.py commit|rollback [sync|async]

places an order and enqueues the task that charges it in one transaction, then commits it or rolls
it back (a declined payment, say): after a rollback there is neither the order nor the task. The
engine is on psycopg 3 (``postgresql+psycopg://``, ``postgresql+psycopg_async://`` for asyncio).
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
from dataclasses import dataclass

from sqlalchemy import Integer, String, create_engine, func, select
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column

import ripresa
import ripresa.adapters.sqlalchemy as ripresa_sa

DSN = os.environ.get("RIPRESA_DSN") or "postgresql://localhost/orders"
app = ripresa.App(DSN)


class Base(DeclarativeBase):
    pass


class Order(Base):
    __tablename__ = "orders"
    order_id: Mapped[str] = mapped_column(String, primary_key=True)
    amount_cents: Mapped[int] = mapped_column(Integer)


@dataclass
class Charge:
    order_id: str
    amount_cents: int


@app.task("charge-order", queue="orders")
async def charge_order(ctx: ripresa.Context, charge: Charge) -> int:
    return charge.amount_cents


def place_order(session: Session, order_id: str, amount_cents: int) -> ripresa.SyncTaskRef[int]:
    """The order and its charge task, in the session's transaction."""
    session.add(Order(order_id=order_id, amount_cents=amount_cents))
    return charge_order.sync.enqueue(Charge(order_id, amount_cents), conn=ripresa_sa.connection(session))


async def place_order_async(session: AsyncSession, order_id: str, amount_cents: int) -> ripresa.TaskRef[int]:
    session.add(Order(order_id=order_id, amount_cents=amount_cents))
    conn = await ripresa_sa.async_connection(session)
    return await charge_order.enqueue(Charge(order_id, amount_cents), conn=conn)


class Declined(Exception):
    pass


def url(driver: str) -> str:
    return f"postgresql+{driver}{DSN[DSN.index(':') :]}"


def run_sync(commit: bool) -> str:
    engine = create_engine(url("psycopg"))
    Base.metadata.create_all(engine)
    task_id = ""
    try:
        with Session(engine) as session, session.begin():
            task_id = str(place_order(session, "A-1", 1200).task_id)
            if not commit:
                raise Declined("payment declined")
    except Declined:
        pass
    engine.dispose()
    return task_id


async def run_async(commit: bool) -> str:
    engine = create_async_engine(url("psycopg_async"))
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    task_id = ""
    try:
        async with AsyncSession(engine) as session, session.begin():
            task_id = str((await place_order_async(session, "A-1", 1200)).task_id)
            if not commit:
                raise Declined("payment declined")
    except Declined:
        pass
    await engine.dispose()
    return task_id


def main() -> None:
    commit = sys.argv[1] == "commit"
    task_id = asyncio.run(run_async(commit)) if sys.argv[2:] == ["async"] else run_sync(commit)
    engine = create_engine(url("psycopg"))
    with Session(engine) as session:
        orders = session.scalar(select(func.count()).select_from(Order))
    engine.dispose()
    info = app.sync.info(task_id) if task_id else None
    app.sync.close()
    print(json.dumps({"task_id": task_id, "orders": orders, "task": info.state if info else None}))


if __name__ == "__main__":
    main()
