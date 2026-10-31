"""Exceptions as JSON: the error objects a worker writes when a handler fails.

Error objects follow the engine's error profile (core contract, section 4): a JSON object with
``type`` and ``message`` strings, at most 64 KiB as jsonb text, in the JSON value profile, so no
NUL and no lone surrogates anywhere. An exception whose own type or message holds such text is one
the value profile refuses: it is reported as the SDK's ``value_profile``, quoting nothing of it, and
fails the task without a retry (section 6, items 15 and 17; PY-2). The fields the SDK adds (module,
traceback) are cleaned instead. Step failures a replay raises again are ``_stepfail``'s.
"""

from __future__ import annotations

import re
import traceback
from types import TracebackType
from typing import cast

import psycopg

from ._codec import JSON
from ._dberrors import db_message
from ._errors import DATABASE_ERROR, VALUE_PROFILE, StepError, stored_type
from ._profile import MAX_ERROR_BYTES, json_size

_BAD_TEXT = re.compile("[\x00\ud800-\udfff]")
_SQLSTATE = re.compile("[0-9A-Z]{5}")
DATABASE_MESSAGE_CHARS = 2_000  # as a step error's message (StepError)
CUT = "…"
MESSAGE_CHARS = 2_000
"""How much of an exception's message the SDK logs, by default."""
TRACEBACK_CHARS = 8_000
_CHAIN = 16


def clean_text(text: str) -> str:
    """Text the engine can store: NUL and lone surrogates become U+FFFD."""
    return _BAD_TEXT.sub("\ufffd", text)


def message_of(exc: BaseException) -> str:
    try:
        return str(exc)
    except BaseException:  # noqa: BLE001 - a broken __str__ must not break the report
        return f"<{type(exc).__name__}: str() failed>"


def traceback_of(
    exc: BaseException, *, debug: bool = False, limit: int = TRACEBACK_CHARS, durable: bool = False
) -> str:
    """The traceback of ``exc`` with its causes and contexts, as Python prints it, except that each
    exception is ``describe``d (a database error shows its primary message and SQLSTATE only) and,
    unless ``debug``, each frame shows its file, line and function without the line's source, which
    can hold values (a SQL statement written out in the call, say). A cause or context that is a
    database error is ``DatabaseError: <message> (SQLSTATE <code>)`` (core contract, section 6, item
    17): in a ``durable`` record its primary message as is, in the logs as ``describe`` gives it. The
    tail is kept when it is longer than ``limit``. Never raises."""
    try:
        chain: list[tuple[BaseException, str]] = []
        current: BaseException | None = exc
        link = ""
        while current is not None and len(chain) < _CHAIN and all(current is not seen for seen, _ in chain):
            chain.append((current, link))
            if current.__cause__ is not None:
                current, link = (
                    current.__cause__,
                    "\nThe above exception was the direct cause of the following exception:\n\n",
                )
            elif current.__context__ is not None and not current.__suppress_context__:
                current, link = (
                    current.__context__,
                    "\nDuring handling of the above exception, another exception occurred:\n\n",
                )
            else:
                current = None
        parts: list[str] = []
        for i in range(len(chain) - 1, -1, -1):
            item = chain[i][0]
            frames = _frames(item.__traceback__, debug)
            if frames:
                parts.append("Traceback (most recent call last):\n" + "".join(frames))
            parts.append(_described(item, debug, durable, wrapped=i > 0) + "\n")
            if i > 0:
                parts.append(chain[i][1])  # how chain[i - 1], printed next, led to this one
        text = "".join(parts)
    except BaseException:  # noqa: BLE001 - a report never fails
        text = describe(exc, debug=debug)
    return text if len(text) <= limit else CUT + text[len(text) - limit :]


def _described(item: BaseException, debug: bool, durable: bool, *, wrapped: bool) -> str:
    """One exception of a traceback: a wrapped database error as item 17's ``DatabaseError``."""
    stored = database_error(item) if wrapped and isinstance(item, psycopg.Error) else None
    if stored is None:
        return describe(item, debug=debug)
    text = (
        stored["message"] if durable or debug else db_message(cast("psycopg.Error", item)).rsplit(" (SQLSTATE ", 1)[0]
    )
    return f"{DATABASE_ERROR}: {text} (SQLSTATE {stored['sqlstate']})"


def _frames(tb: TracebackType | None, debug: bool) -> list[str]:
    if debug:
        return traceback.format_tb(tb)
    frames = traceback.StackSummary.extract(traceback.walk_tb(tb), lookup_lines=False)
    return [f'  File "{frame.filename}", line {frame.lineno}, in {frame.name}\n' for frame in frames]


def describe(exc: BaseException, *, debug: bool = False, limit: int = MESSAGE_CHARS) -> str:
    """``Type: message`` for logs and reports, the message cut at ``limit`` characters. A database
    error (psycopg's) gives its primary message and SQLSTATE only, never its DETAIL, HINT, CONTEXT or
    statement, which can quote values, unless ``debug``. Never raises."""
    try:
        name = type(exc).__qualname__
        if isinstance(exc, psycopg.Error) and not debug:
            text = db_message(exc, limit)
        else:
            text = message_of(exc)
            if len(text) > limit:
                text = text[:limit] + CUT
        return f"{name}: {text}" if text else name
    except BaseException:  # noqa: BLE001 - a report never fails
        return "<an exception that could not be described>"


def bounded(err: dict[str, JSON], limit: int = MAX_ERROR_BYTES) -> dict[str, JSON]:
    """Fits an error object into ``limit`` bytes of jsonb text (UTF-8, escapes included). The
    traceback loses its head first; then ``attrs``, ``args``, ``slots``, ``cause``, ``context`` and
    the traceback go; then the message loses its tail. Every cut is marked with "…"."""
    if json_size(err) <= limit:
        return err
    if isinstance(err.get("traceback"), str):
        _cut(err, "traceback", limit, keep_tail=True)
    for key in ("attrs", "args", "slots", "cause", "context", "traceback"):
        if json_size(err) <= limit:
            return err
        err.pop(key, None)
    for key in ("message", "module", "type"):
        if json_size(err) <= limit:
            return err
        if isinstance(err.get(key), str):
            _cut(err, key, limit, keep_tail=False)
    return err


def _cut(err: dict[str, JSON], key: str, limit: int, *, keep_tail: bool) -> None:
    """Shortens ``err[key]`` to the longest cut that fits, found by bisection on its length."""
    text = cast("str", err[key])

    def fits(kept: int) -> bool:
        err[key] = CUT + text[len(text) - kept :] if keep_tail else text[:kept] + CUT
        return json_size(err) <= limit

    lo, hi = 0, len(text)
    while lo < hi:
        mid = (lo + hi + 1) // 2
        if fits(mid):
            lo = mid
        else:
            hi = mid - 1
    fits(lo)


def database_error(exc: BaseException) -> dict[str, JSON] | None:
    """How a database error is stored (core contract, section 6, item 17): an error psycopg raised
    for one the server sent (it has an SQLSTATE), or the ``StepError`` a step failure of one became,
    is ``{"type": "DatabaseError", "message", "sqlstate"}``, and nothing more of it. The message is
    the server's primary message (``diag.message_primary``), never ``str()``, which adds the DETAIL
    and the LINE context quoting the statement; bounded as a step error's message is. It is stored as
    is, whatever the SQLSTATE and whatever ``debug_values``: an error of the application's own SQL is
    its result, not a diagnostic (item 18's fixed descriptions are for the engine's errors over what
    the SDK sent). None for any other exception. Never raises."""
    try:
        if isinstance(exc, StepError):
            if exc.type_name != DATABASE_ERROR:
                return None
            code, text = exc.sqlstate, exc.message
        elif isinstance(exc, psycopg.Error):
            code = exc.sqlstate
            primary = exc.diag.message_primary
            text = primary if isinstance(primary, str) and primary else type(exc).__name__
        else:
            return None
        if not isinstance(code, str) or _SQLSTATE.fullmatch(code) is None:
            return None
    except BaseException:  # noqa: BLE001 - an error object that can't be read is stored as any other
        return None
    if len(text) > DATABASE_MESSAGE_CHARS:
        text = text[:DATABASE_MESSAGE_CHARS] + CUT
    return {"type": DATABASE_ERROR, "message": clean_text(text), "sqlstate": code}


def error_object(exc: BaseException, limit: int = MAX_ERROR_BYTES - 1024) -> dict[str, JSON]:
    """The error object a worker reports for an exception: its type (an SDK-made error's shared
    name, ``value_profile`` say), message and module, and as much of its traceback as fits in
    ``limit`` bytes of jsonb text. A database error is ``database_error``'s object alone."""
    stored = database_error(exc)
    if stored is not None:
        return stored
    cls = type(exc)
    message = db_message(exc) if isinstance(exc, psycopg.Error) else message_of(exc)
    for field, text in (("type", stored_type(cls)), ("message", message)):
        if _BAD_TEXT.search(text):
            return refused_error(field)
    err: dict[str, JSON] = {
        "type": clean_text(stored_type(cls)),
        "message": clean_text(message or cls.__name__),
        "module": clean_text(cls.__module__),
        "traceback": clean_text(traceback_of(exc, durable=True)),
    }
    return bounded(err, limit)


def refused_error(field: str) -> dict[str, JSON]:
    """The ``value_profile`` error an exception the value profile refuses is reported as: the field
    at fault named, nothing of its text quoted (the SDK's diagnostics carry no values)."""
    return {
        "type": VALUE_PROFILE,
        "message": f"the exception's {field} holds a NUL or a lone surrogate, which the value profile refuses:"
        " the task fails without a retry",
    }


def minimal_error(exc: BaseException, refused: BaseException) -> dict[str, JSON]:
    """What a worker reports when the engine refused an exception's full error object."""
    why = clean_text(describe(refused))
    return {
        "type": clean_text(stored_type(type(exc)))[:200] or "Error",
        "message": f"the engine refused this error's full report ({why[:1000]})",
    }


def clean_json(value: JSON) -> JSON:
    """A copy of a JSON value with every string and key cleaned as ``clean_text`` does."""
    if isinstance(value, str):
        return clean_text(value)
    if isinstance(value, list):
        return [clean_json(item) for item in cast("list[object]", value)]
    if isinstance(value, dict):
        return {clean_text(str(key)): clean_json(item) for key, item in cast("dict[object, JSON]", value).items()}
    return value
