"""``hello`` first on every connection (core contract, section 6, item 1; Astra's audit, PYA-B1).

Every connection the SDK makes an engine call on calls ``hello(PROTOCOL, {sdk, version})`` before
its first one: the producers' pools, the worker's pool, the transaction pools, the keeper's renewal
connection and the listener's, each new connection and each replacement, and a connection the
application lends (``conn=``, E08's ``connection``), there inside the application's transaction,
without committing it and without a retry. ``hello`` keeps nothing in the session, so once per
connection object is enough, through any pooler. ``RP002``, a protocol the engine doesn't speak,
raises ``ProtocolMismatch`` wherever it comes from.
"""

from __future__ import annotations

import weakref
from typing import Any, Final

import psycopg
from psycopg.types.json import Jsonb

from ._conn import PROTOCOL, SDK_NAME, SDK_VERSION
from ._errors import NotATestInstall, ProtocolMismatch, RipresaError

HELLO: Final = "select * from ripresa_v1.hello(%s, %s)"
CLIENT: Final = {"sdk": SDK_NAME, "version": SDK_VERSION}

_greeted: weakref.WeakSet[Any] = weakref.WeakSet()  # connections hello answered on
# Pooled connections a virtual clock's checkout refused (``_clock.pool_check``): a pool's ``check``
# can't raise to its caller (the pool would try other connections until its timeout), so it
# records the refusal here, and ``greet``, the first thing every checkout does, raises it.
_refused: weakref.WeakKeyDictionary[Any, RipresaError] = weakref.WeakKeyDictionary()


def greeted(conn: Any) -> None:
    """Records that ``hello`` answered on ``conn`` (the clock's sync calls it too)."""
    _greeted.add(conn)


def refuse(conn: Any, exc: NotATestInstall | ProtocolMismatch) -> None:
    """``conn``'s checkout was refused: its next ``greet`` raises ``exc`` again."""
    _refused[conn] = exc


def accept(conn: Any) -> None:
    """``conn``'s checkout passed: a refusal recorded before is gone."""
    if _refused:
        _refused.pop(conn, None)


def _raise_refused(conn: Any) -> None:
    exc = _refused.get(conn)
    if exc is not None:
        raise type(exc)(*exc.args)


def mismatch(exc: BaseException) -> ProtocolMismatch | None:
    """The ``ProtocolMismatch`` an ``RP002`` means; None for any other error."""
    if not isinstance(exc, psycopg.Error) or exc.sqlstate != "RP002":
        return None
    primary = exc.diag.message_primary or "protocol mismatch"
    return ProtocolMismatch(f"the database refuses this SDK's protocol {PROTOCOL}: {primary} (SQLSTATE RP002)")


async def greet(conn: Any) -> None:
    """``hello`` on ``conn`` unless it answered there already. An idle autocommit connection stays
    idle; a lent one runs it in the application's transaction, which this never commits."""
    if _refused:
        _raise_refused(conn)
    if conn in _greeted:
        return
    try:
        await conn.execute(HELLO, (PROTOCOL, Jsonb(CLIENT)))
    except psycopg.Error as exc:
        found = mismatch(exc)
        if found is not None:
            raise found from None
        raise
    _greeted.add(conn)


def greet_sync(conn: Any) -> None:
    """``greet`` for a synchronous connection."""
    if _refused:
        _raise_refused(conn)
    if conn in _greeted:
        return
    try:
        conn.execute(HELLO, (PROTOCOL, Jsonb(CLIENT)))
    except psycopg.Error as exc:
        found = mismatch(exc)
        if found is not None:
            raise found from None
        raise
    _greeted.add(conn)
