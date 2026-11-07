"""A virtual clock runs against a test install only (PY15-B1, Python rounds 16 and 17).

The engine honours ``ripresa.fake_now`` on a test install only (``ripresa.fake_now()``,
000_schemas.sql: the installation's ``test_install`` flag) and ignores it everywhere else, so a test
on an App with a ``VirtualClock`` would run against a database that may be production. Since Python
round 18 the SDK's lease timers are real whatever the clock, so this guard tells the user where the
test points; it isn't what keeps a lease safe.

The answer is per connection and never cached (PY16-B2): every SDK-owned connection asks in the
statement that sets ``fake_now`` (``_clock.sync_fake_now``), so a reinstall is seen at its next sync.
This module asks on a connection of its own, which sets nothing, where no SDK-owned connection is
about to: before each start of a worker (before its pool, keeper, listener or first claim), before
``migrate`` and before a producer call on a connection the application lends (``conn=``, where the
SDK sets nothing). It raises ``NotATestInstall``, a ``RipresaError`` naming the reason, when the
database isn't a test install. Apps on the real clock never ask.

The flag is read through ``ripresa_v1.hello``, which returns ``ripresa.installation.test_install``
(950_admin.sql), the row ``ripresa.fake_now()`` reads, to every role. ``migrate`` into a database
without Ripresa is let through when its session installs a test install (``ripresa.install_test``
is ``on``, 990_finish.sql), and its connections ask again at their first sync.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Final

import psycopg
from psycopg.types.json import Jsonb

from ._clock import refusal
from ._conn import PROTOCOL, Limits, connect_kwargs
from ._hello import CLIENT, HELLO, mismatch

if TYPE_CHECKING:
    from ._app import App

__all__ = ["require_test_install", "require_test_install_sync"]

_PROBE: Final = (
    "select to_regprocedure('ripresa_v1.hello(integer,jsonb)') is not null,"
    " coalesce(current_setting('ripresa.install_test', true), '')"
)


def _verdict(installed: bool, test_install: bool, setting: str, migrating: bool) -> None:
    """Lets a test install or an installing migration through, or raises."""
    if installed and test_install:
        return
    if not installed and migrating and setting == "on":
        return  # it installs a test install now; the App's connections ask at their first sync
    raise refusal(installed)


def _kwargs(app: App) -> dict[str, Any]:
    return {"autocommit": True, **connect_kwargs(app.dsn, Limits.for_producer(), "ripresa-client")}


async def require_test_install(app: App, *, migrating: bool = False) -> None:
    """Raises ``NotATestInstall`` unless ``app`` is on the real clock or its database is a test
    install; asks the database now, on a connection of its own."""
    if not app.clock.virtual:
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
    _verdict(installed, test_install, setting, migrating)


def require_test_install_sync(app: App, *, migrating: bool = False) -> None:
    """``require_test_install`` for the synchronous facade."""
    if not app.clock.virtual:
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
    _verdict(installed, test_install, setting, migrating)
