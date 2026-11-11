"""What the engine's errors mean to the SDK's callers, and the retries the SDK makes itself.

* Invalid input raises ``ValueProfileError``: the engine's ``22023`` (with a message
  ``<field>: <problem>``), and the input-decoding errors PostgreSQL raises before a function body
  runs: ``22P02`` (invalid text representation), ``22P05`` (``\\u0000`` in jsonb), ``22021`` (a NUL
  byte or bytes that aren't UTF-8 in text), ``22003`` (a number beyond its type's range), ``22007``
  and ``22008`` (timestamps). The SDK checks values before sending them, so these are a second line.
  PostgreSQL's messages for those quote the offending value: the SDK raises and logs them as the
  SQLSTATE with a description of its own (``DECODING``), PostgreSQL's message only with the
  worker's ``debug_values``.
* A per-task bound (``RP003``, E06) raises ``TaskBound``, naming the bound its CONSTRAINT field
  names. A wait that would deadlock a concurrency limit (``RP005``, E09) raises ``WaitDeadlock``, a
  workflow's programming error, not retried. A drained version (``RP004``, E11) raises
  ``VersionDrained``, never retried.
* A serialization failure (``40001``) or a deadlock (``40P01``) rolls the transaction back: the
  SDK runs its own transactions again, a few times with a growing, jittered delay. On a caller's
  connection the transaction is the caller's, so the error goes to the caller, who owns the retry.
* An engine call that fails with no answer (``answerless``) may still have done what it was asked;
  one refused with an SQLSTATE on a session that goes on did nothing (core contract, section 6,
  item 19). A call is judged by all of its tries, not by its last one: when an earlier try failed
  without an answer, that try may have done it, whatever a later try's error (``unanswered``).
"""

from __future__ import annotations

import asyncio
import random
import time
from collections.abc import Awaitable, Callable
from typing import TypeVar

import psycopg
from psycopg_pool import PoolTimeout

from ._conn import log
from ._errors import RipresaError, TaskBound, ValueProfileError, VersionDrained, WaitDeadlock
from ._hello import mismatch
from ._profile import debug_values

T = TypeVar("T")

DECODING: dict[str, str] = {
    "22P02": "a value is not valid input for its type",
    "22P05": "a value holds a character the database can't store",
    "22021": "a value holds a NUL byte or bytes that aren't valid in the database's encoding",
    "22003": "a number is out of its type's range",
    "22007": "a date or time is malformed",
    "22008": "a date or time field is out of range",
}
"""PostgreSQL's input-decoding errors, whose messages quote the value, in the SDK's own words."""
VALUE_PROFILE_SQLSTATES = frozenset({"22023", *DECODING})
TRANSIENT_SQLSTATES = frozenset({"40001", "40P01"})
TRANSIENT_RETRIES = 5

_log = log.getChild("client")


def value_profile_error(exc: BaseException) -> ValueProfileError | None:
    """The ``ValueProfileError`` a database error means, or None. An input-decoding error gives
    its SQLSTATE and the SDK's own description: PostgreSQL's message, which quotes the value, only
    with ``debug_values``."""
    if not isinstance(exc, psycopg.Error) or exc.sqlstate not in VALUE_PROFILE_SQLSTATES:
        return None
    own = DECODING.get(exc.sqlstate or "")
    if own is not None and not debug_values.get():
        return ValueProfileError("value", f"{own} (SQLSTATE {exc.sqlstate})")
    message = exc.diag.message_primary or str(exc)
    field, sep, problem = message.partition(": ")
    if not sep or not field or " " in field:
        field, problem = "value", message
    return ValueProfileError(field, f"{problem} (SQLSTATE {exc.sqlstate})")


BOUNDS = {"max_task_children": "children", "max_task_messages": "messages", "max_task_patches": "patches"}
"""RP003's CONSTRAINT field: the queue setting that bounds, and the bound ``TaskBound`` names."""


def task_bound(exc: BaseException) -> TaskBound | None:
    """The ``TaskBound`` an RP003 means (core contract, E06 SDK rule 8): the bound read from the
    error's CONSTRAINT field, never from its message, which may change. None for any other error."""
    if not isinstance(exc, psycopg.Error) or exc.sqlstate != "RP003":
        return None
    try:
        constraint = exc.diag.constraint_name
    except Exception:  # noqa: BLE001 - an error object that can't say names no bound
        constraint = None
    return TaskBound(db_message(exc), BOUNDS.get(constraint or ""))


def wait_deadlock(exc: BaseException) -> WaitDeadlock | None:
    """The ``WaitDeadlock`` an RP005 means (core contract, "Flow control (E09)"); None otherwise."""
    if not isinstance(exc, psycopg.Error) or exc.sqlstate != "RP005":
        return None
    return WaitDeadlock(db_message(exc))


def version_drained(exc: BaseException) -> VersionDrained | None:
    """The ``VersionDrained`` an RP004 means (core contract, "Changing workflow code (E11)"); None
    otherwise. Its message names the queue, task and version, identifiers, never a value."""
    if not isinstance(exc, psycopg.Error) or exc.sqlstate != "RP004":
        return None
    return VersionDrained(db_message(exc))


def mapped_error(exc: psycopg.Error) -> RipresaError | None:
    """The SDK's error for a database error, if it has one: ``ValueProfileError``, ``TaskBound``,
    ``WaitDeadlock``, ``VersionDrained``, or ``ProtocolMismatch`` for ``RP002`` (section 6, item
    17)."""
    return value_profile_error(exc) or task_bound(exc) or wait_deadlock(exc) or version_drained(exc) or mismatch(exc)


def transient(exc: BaseException) -> bool:
    return isinstance(exc, psycopg.Error) and exc.sqlstate in TRANSIENT_SQLSTATES


_UNANSWERED = "ripresa_unanswered"


def unanswered(exc: BaseException, earlier: BaseException) -> BaseException:
    """Marks ``exc``, the error an engine call finally failed with, as the error of a call one of
    whose earlier tries, failing with ``earlier``, got no answer: that try may have done what it was
    asked, so the call has no answer, whatever ``exc`` is (core contract, section 6, item 19 (a);
    review 8, N1). A later try that answers makes the call succeed instead: it is never marked.
    Returns ``exc``."""
    if getattr(exc, _UNANSWERED, None) is None:
        try:
            setattr(exc, _UNANSWERED, earlier)
        except AttributeError:  # every error an engine call raises takes one (psycopg's, PoolTimeout, ours)
            pass
    return exc


def earlier_unanswered(exc: BaseException) -> BaseException | None:
    """The error of an earlier try that got no answer, if ``unanswered`` marked ``exc`` so."""
    found = getattr(exc, _UNANSWERED, None)
    return found if isinstance(found, BaseException) else None


def no_answer_code(sqlstate: str | None) -> bool:
    """Whether an engine call's error code alone makes it no answer, whatever its severity: none at
    all, or one of class ``58`` (system error) or ``XX`` (internal error), which a ``PANIC`` almost
    always carries (core contract, section 6, item 19 (a); STATUS, "Session-ending errors by
    class"). The listener's ``wake_*`` calls are judged so too (section 7, step 8)."""
    return sqlstate is None or sqlstate[:2] in ("58", "XX")


def answerless(exc: BaseException) -> bool:
    """Whether an engine call that failed with ``exc``, past the SDK's retries, failed without an
    answer, so it may still have done what it was asked (core contract, section 6, item 19 (a)): no
    connection to send it on (``PoolTimeout``), an error without an SQLSTATE (a lost connection,
    psycopg's own) or with one of class ``58`` or ``XX``, whatever its severity, or one that ended
    the session (severity ``FATAL`` or ``PANIC``, the server's own word for it, not the localized
    one: a server process can be ended after its statement committed, before the answer is sent);
    and any error at all of a call one of whose earlier tries failed so (``unanswered``). Any other
    error with an SQLSTATE rolled the call back on a session that goes on: a definite refusal,
    which wrote nothing."""
    if earlier_unanswered(exc) is not None or isinstance(exc, PoolTimeout):
        return True
    if not isinstance(exc, psycopg.Error):
        return False
    if no_answer_code(exc.sqlstate):
        return True
    try:
        severity = exc.diag.severity_nonlocalized or exc.diag.severity
    except Exception:  # noqa: BLE001 - an error object that can't say is taken as the worse case
        return True
    return severity in ("FATAL", "PANIC")


def db_message(exc: psycopg.Error, limit: int = 2_000) -> str:
    """A database error as the SDK reports and logs it: the primary message and the SQLSTATE,
    bounded, or for an input-decoding error, whose message quotes the value, the SDK's own
    description (``DECODING``). Never its DETAIL, HINT, CONTEXT or statement, which can quote the
    values sent."""
    try:
        primary = exc.diag.message_primary
        state = exc.sqlstate
    except BaseException:  # noqa: BLE001 - a broken error object still gets a description
        primary, state = None, None
    own = DECODING.get(state or "")
    text = own if own is not None else primary if isinstance(primary, str) and primary else type(exc).__name__
    if len(text) > limit:
        text = text[:limit] + "…"
    return f"{text} (SQLSTATE {state or 'unknown'})"


def backoff(attempt: int) -> float:
    """Seconds before retry ``attempt`` (1, 2, ...): 25 ms doubling up to 1 s, with full jitter."""
    return random.uniform(0.0, min(1.0, 0.025 * 2**attempt))


async def call_async(op: Callable[[], Awaitable[T]], *, retry: bool = True) -> T:
    """Runs ``op``, one database round trip or transaction: invalid input raises
    ``ValueProfileError``, and with ``retry`` a transient conflict runs it again."""
    attempt = 0
    while True:
        try:
            return await op()
        except psycopg.Error as exc:
            mapped = mapped_error(exc)
            if mapped is None:
                if not retry or not transient(exc) or attempt >= TRANSIENT_RETRIES:
                    raise
                attempt += 1
                _log.warning("%s; retry %d of %d", db_message(exc), attempt, TRANSIENT_RETRIES)
                await asyncio.sleep(backoff(attempt))
                continue
        # Raised outside the handler: the database error, which can quote the values sent, isn't
        # attached to it, not even as its context.
        raise mapped from None


def call_sync(op: Callable[[], T], *, retry: bool = True) -> T:
    """The synchronous twin of ``call_async``."""
    attempt = 0
    while True:
        try:
            return op()
        except psycopg.Error as exc:
            mapped = mapped_error(exc)
            if mapped is None:
                if not retry or not transient(exc) or attempt >= TRANSIENT_RETRIES:
                    raise
                attempt += 1
                _log.warning("%s; retry %d of %d", db_message(exc), attempt, TRANSIENT_RETRIES)
                time.sleep(backoff(attempt))
                continue
        raise mapped from None  # outside the handler, as in call_async
