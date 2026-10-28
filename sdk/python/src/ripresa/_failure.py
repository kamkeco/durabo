"""Exceptions as JSON: the error objects a worker writes when a handler fails.

Error objects follow the engine's error profile (core contract, section 4): a JSON object with
``type`` and ``message`` strings, at most 64 KiB as jsonb text, in the JSON value profile, so no
NUL and no lone surrogates anywhere. Step failures a replay raises again are ``_stepfail``'s.
"""

from __future__ import annotations

import re
import traceback
from typing import cast

from ._codec import JSON
from ._profile import MAX_ERROR_BYTES, json_size

_BAD_TEXT = re.compile("[\x00\ud800-\udfff]")
CUT = "…"


def clean_text(text: str) -> str:
    """Text the engine can store: NUL and lone surrogates become U+FFFD."""
    return _BAD_TEXT.sub("\ufffd", text)


def message_of(exc: BaseException) -> str:
    try:
        return str(exc)
    except BaseException:  # noqa: BLE001 - a broken __str__ must not break the report
        return f"<{type(exc).__name__}: str() failed>"


def traceback_of(exc: BaseException) -> str:
    try:
        return "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
    except BaseException:  # noqa: BLE001 - as above
        return ""


def bounded(err: dict[str, JSON], limit: int = MAX_ERROR_BYTES) -> dict[str, JSON]:
    """Fits an error object into ``limit`` bytes of jsonb text (UTF-8, escapes included). The
    traceback loses its head first; then ``attrs``, ``args``, ``slots``, ``cause`` and the traceback
    go; then the message loses its tail. Every cut is marked with "…"."""
    if json_size(err) <= limit:
        return err
    if isinstance(err.get("traceback"), str):
        _cut(err, "traceback", limit, keep_tail=True)
    for key in ("attrs", "args", "slots", "cause", "traceback"):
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


def error_object(exc: BaseException, limit: int = MAX_ERROR_BYTES - 1024) -> dict[str, JSON]:
    """The error object a worker reports for an exception: its type, message and module, and as
    much of its traceback as fits in ``limit`` bytes of jsonb text."""
    cls = type(exc)
    err: dict[str, JSON] = {
        "type": clean_text(cls.__qualname__),
        "message": clean_text(message_of(exc) or cls.__name__),
        "module": clean_text(cls.__module__),
        "traceback": clean_text(traceback_of(exc)),
    }
    return bounded(err, limit)


def minimal_error(exc: BaseException, refused: BaseException) -> dict[str, JSON]:
    """What a worker reports when the engine refused an exception's full error object."""
    why = clean_text(f"{type(refused).__name__}: {message_of(refused)}")
    return {
        "type": clean_text(type(exc).__qualname__)[:200] or "Error",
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
