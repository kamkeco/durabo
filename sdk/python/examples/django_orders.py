# pyright: basic
# Django ships no type information: pyright checks this file in basic mode, mypy treats Django as Any.
"""Enqueue a task in the same Django transaction as the application's own rows (E08).

    RIPRESA_DSN=postgresql://... python examples/django_orders.py commit|rollback

places an order and enqueues the task that charges it inside ``transaction.atomic()``, then commits
or rolls back (a declined payment, say): after a rollback there is neither the order nor the task.
Django's postgresql backend runs on psycopg 3. The order is raw SQL to keep the example free of an
app and its migrations; a model's ``objects.create`` works the same way.
"""

from __future__ import annotations

import json
import os
import sys
from collections.abc import Callable
from contextlib import AbstractContextManager
from dataclasses import dataclass
from typing import cast

import django
from django.conf import settings
from django.db import connection, transaction
from psycopg.conninfo import conninfo_to_dict

import ripresa
import ripresa.adapters.django as ripresa_django

# Django ships no type information: its transaction.atomic, typed for the checkers.
_atomic = cast("Callable[[], AbstractContextManager[object]]", transaction.atomic)

DSN = os.environ.get("RIPRESA_DSN") or "postgresql://localhost/orders"
app = ripresa.App(DSN)


@dataclass
class Charge:
    order_id: str
    amount_cents: int


@app.task("charge-order", queue="orders")
async def charge_order(ctx: ripresa.Context, charge: Charge) -> int:
    return charge.amount_cents


def configure() -> None:
    parts = conninfo_to_dict(DSN)
    database = {
        "ENGINE": "django.db.backends.postgresql",
        "NAME": parts.get("dbname"),
        "USER": parts.get("user"),
        "PASSWORD": parts.get("password"),
        "HOST": parts.get("host"),
        "PORT": parts.get("port"),
    }
    settings.configure(DATABASES={"default": database}, USE_TZ=True)
    django.setup()


def place_order(order_id: str, amount_cents: int) -> ripresa.SyncTaskRef[int]:
    """The order and its charge task, in the atomic block's transaction."""
    with connection.cursor() as cursor:
        cursor.execute("insert into orders (order_id, amount_cents) values (%s, %s)", [order_id, amount_cents])
    return charge_order.sync.enqueue(Charge(order_id, amount_cents), conn=ripresa_django.connection())


class Declined(Exception):
    pass


def main() -> None:
    configure()
    with connection.cursor() as cursor:
        cursor.execute("create table if not exists orders (order_id text primary key, amount_cents int not null)")
    task_id = ""
    try:
        with _atomic():
            task_id = str(place_order("A-1", 1200).task_id)
            if sys.argv[1] != "commit":
                raise Declined("payment declined")
    except Declined:
        pass
    with connection.cursor() as cursor:
        cursor.execute("select count(*) from orders")
        orders = cursor.fetchone()[0]
    info = app.sync.info(task_id) if task_id else None
    app.sync.close()
    print(json.dumps({"task_id": task_id, "orders": orders, "task": info.state if info else None}))


if __name__ == "__main__":
    main()
