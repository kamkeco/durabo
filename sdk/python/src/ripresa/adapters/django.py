"""Enqueue inside a Django transaction, with Django's postgresql backend on psycopg 3::

    with transaction.atomic():
        Order.objects.create(order_id="A-1", amount_cents=1200)
        charge_order.sync.enqueue(order, conn=ripresa.adapters.django.connection())

The enqueue runs on Django's connection, in the ``atomic`` block's transaction: the task exists if
the block commits, and not at all if it rolls back. Ripresa never commits, rolls back or retries
there. Django isn't imported until ``connection()`` runs.
"""

from __future__ import annotations

import importlib
from typing import Any, cast

import psycopg

from .._errors import RipresaError


def connection(using: str = "default") -> psycopg.Connection[Any]:
    """The psycopg connection of Django's database ``using``, inside ``transaction.atomic()``."""
    db: Any = importlib.import_module("django.db")
    wrapper: Any = db.connections[using]
    if not wrapper.in_atomic_block:
        raise RipresaError(
            "ripresa.adapters.django.connection() enqueues in the application's transaction: call it inside"
            " transaction.atomic(); outside one, Django autocommits and the task would exist whatever happens next"
        )
    wrapper.ensure_connection()
    raw: object = wrapper.connection
    if not isinstance(raw, psycopg.Connection):
        raise TypeError(f"ripresa needs Django's postgresql backend on psycopg 3, not {type(raw).__module__}")
    return cast("psycopg.Connection[Any]", raw)  # type: ignore[redundant-cast]  # mypy: Any already; pyright: Unknown
