"""A virtual clock runs against a test install only (PY15-B1, Python round 16).

The engine honours ``ripresa.fake_now`` on a test install only (``ripresa.fake_now()``,
000_schemas.sql: the installation's ``test_install`` flag) and ignores it everywhere else. An App on a
``VirtualClock`` would then freeze its own lease renewal and watchdog time while the engine's clock
runs on: the engine reclaims a lease whose handler still runs, and two attempts act. So an App with a
virtual clock asks the installation once, before its first engine call that would set ``fake_now``
(its producers' first call, a worker's start, ``migrate``, the testing kit's reads), on a connection
of its own that sets nothing, and raises ``RipresaError`` naming the reason before anything else
when the database isn't a test install. Apps on the real clock never ask.

The flag is read through ``ripresa_v1.hello``, which returns ``ripresa.installation.test_install``
(950_admin.sql), the row ``ripresa.fake_now()`` reads, to every role. ``migrate`` into a database
without Ripresa is let through when its session installs a test install (``ripresa.install_test``
is ``on``, 990_finish.sql), and the App asks again at its next call.
"""

from __future__ import annotations

import weakref
from typing import TYPE_CHECKING, Any, Final

import psycopg
from psycopg.types.json import Jsonb

from ._conn import PROTOCOL, Limits, connect_kwargs
from ._errors import RipresaError
from ._hello import CLIENT, HELLO, mismatch

if TYPE_CHECKING:
    from ._app import App

__all__ = ["require_test_install", "require_test_install_sync"]

_PROBE: Final = (
    "select to_regprocedure('ripresa_v1.hello(integer,jsonb)') is not null,"
    " coalesce(current_setting('ripresa.install_test', true), '')"
)

_verified: weakref.WeakSet[App] = weakref.WeakSet()  # apps whose database answered test_install


def _needed(app: App) -> bool:
    return app.clock.virtual and app not in _verified


def _verdict(app: App, installed: bool, test_install: bool, setting: str, migrating: bool) -> None:
    """Records the App as verified, lets an installing migration through, or raises."""
    if installed and test_install:
        _verified.add(app)
        return
    if not installed and migrating and setting == "on":
        return  # it installs a test install now; the App's next call asks again
    why = (
        "the database has no Ripresa installation"
        if not installed
        else "the installation isn't a test install (ripresa.installation.test_install is false)"
    )
    raise RipresaError(
        f"this App runs on a virtual clock (ripresa.testing.VirtualClock), and {why}: the engine ignores"
        " ripresa.fake_now there while the App's leases would follow the virtual clock, so the engine would"
        " reclaim leases whose handlers still run. Use a virtual clock against a test install only"
        " (installed with ripresa.install_test=on, as the pytest plugin's template is)"
    )


def _kwargs(app: App) -> dict[str, Any]:
    return {"autocommit": True, **connect_kwargs(app.dsn, Limits.for_producer(), "ripresa-client")}


async def require_test_install(app: App, *, migrating: bool = False) -> None:
    """Raises ``RipresaError`` unless ``app`` is on the real clock or its database is a test install;
    asks the database once per App, on a connection of its own."""
    if not _needed(app):
        return
    async with await psycopg.AsyncConnection.connect(app.dsn, **_kwargs(app)) as conn:
        row = await (await conn.execute(_PROBE)).fetchone()
        installed, setting = (bool(row[0]), str(row[1])) if row is not None else (False, "")
        test_install = False
        if installed:
            try:
                hello = await (await conn.execute(HELLO, (PROTOCOL, Jsonb(CLIENT)))).fetchone()
            except psycopg.Error as exc:
                found = mismatch(exc)
                if found is not None:
                    raise found from None
                raise
            test_install = hello is not None and hello[3] is True
    _verdict(app, installed, test_install, setting, migrating)


def require_test_install_sync(app: App, *, migrating: bool = False) -> None:
    """``require_test_install`` for the synchronous facade."""
    if not _needed(app):
        return
    with psycopg.connect(app.dsn, **_kwargs(app)) as conn:
        row = conn.execute(_PROBE).fetchone()
        installed, setting = (bool(row[0]), str(row[1])) if row is not None else (False, "")
        test_install = False
        if installed:
            try:
                hello = conn.execute(HELLO, (PROTOCOL, Jsonb(CLIENT))).fetchone()
            except psycopg.Error as exc:
                found = mismatch(exc)
                if found is not None:
                    raise found from None
                raise
            test_install = hello is not None and hello[3] is True
    _verdict(app, installed, test_install, setting, migrating)
