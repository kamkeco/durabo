"""Enqueue inside a SQLAlchemy transaction, on an engine with the psycopg 3 driver
(``postgresql+psycopg://``, or ``postgresql+psycopg_async://`` with asyncio)::

    with Session(engine) as session, session.begin():
        session.add(Order(order_id="A-1", amount_cents=1200))
        charge_order.sync.enqueue(order, conn=ripresa.adapters.sqlalchemy.connection(session))

    async with AsyncSession(engine) as session, session.begin():
        session.add(Order(order_id="A-1", amount_cents=1200))
        await charge_order.enqueue(order, conn=await ripresa.adapters.sqlalchemy.async_connection(session))

The enqueue runs on the session's connection, in its transaction: the task exists if the session
commits, and not at all if it rolls back. Ripresa never commits, rolls back or retries there.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast

import psycopg
from sqlalchemy import Connection
from sqlalchemy.orm import Session

from .._errors import RipresaError

if TYPE_CHECKING:  # imported when used: SQLAlchemy's asyncio needs greenlet (extra ripresa[sqlalchemy])
    from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession

_DRIVER = "ripresa needs SQLAlchemy's psycopg 3 driver (postgresql+psycopg:// or postgresql+psycopg_async://)"
_BEGIN = "begin the transaction first (connection.begin()): the task is created in it, and commits with it"


def connection(target: Session | Connection) -> psycopg.Connection[Any]:
    """The psycopg connection under ``target`` in its transaction: a ``Session`` (which begins its
    transaction, if it hasn't yet) or a ``Connection`` in a transaction."""
    if isinstance(target, Session):
        conn = target.connection()
    else:
        conn = target
        if not conn.in_transaction():
            raise RipresaError(_BEGIN)
    raw = conn.connection.driver_connection
    if not isinstance(raw, psycopg.Connection):
        raise TypeError(f"{_DRIVER}, not {type(raw).__module__}")
    return cast("psycopg.Connection[Any]", raw)  # type: ignore[redundant-cast]  # mypy: Any already; pyright: Unknown


async def async_connection(target: AsyncSession | AsyncConnection) -> psycopg.AsyncConnection[Any]:
    """The psycopg connection under ``target`` in its transaction: an ``AsyncSession`` (which begins
    its transaction, if it hasn't yet) or an ``AsyncConnection`` in a transaction."""
    from sqlalchemy.ext.asyncio import AsyncSession

    if isinstance(target, AsyncSession):
        conn = await target.connection()
    else:
        conn = target
        if not conn.in_transaction():
            raise RipresaError(_BEGIN)
    raw = (await conn.get_raw_connection()).driver_connection
    if not isinstance(raw, psycopg.AsyncConnection):
        raise TypeError(f"{_DRIVER}, not {type(raw).__module__}")
    return cast("psycopg.AsyncConnection[Any]", raw)  # type: ignore[redundant-cast]  # as above
