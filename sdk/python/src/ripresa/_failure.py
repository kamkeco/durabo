"""Exceptions as JSON: the error objects a worker writes, and step failures that a replay raises again.

Error objects follow the engine's error profile (core contract, section 4): a JSON object with
``type`` and ``message`` strings, at most 64 KiB as jsonb text, in the JSON value profile, so no
NUL and no lone surrogates anywhere.

A step's checkpoint is an envelope: ``{"ok": value}``, or ``{"error": error}`` for a failure the
handler survived. That error object also records what it takes to raise the same exception again,
so that ``except SomeError`` matches on replay as it did the first time: the class's ``module`` and
qualified name (``type``), and its ``args`` and instance attributes (``attrs``) when they are plain
JSON that survives the round trip unchanged.
"""

from __future__ import annotations

import contextlib
import importlib
import math
import re
import traceback
import types
from collections.abc import Mapping
from typing import Any, cast

from ._codec import JSON
from ._profile import MAX_ERROR_BYTES, MAX_SAFE_INT, json_size

_BAD_TEXT = re.compile("[\x00\ud800-\udfff]")
_CUT = "…"
_STEP_TRACEBACK_CHARS = 8_000


def clean_text(text: str) -> str:
    """Text the engine can store: NUL and lone surrogates become U+FFFD."""
    return _BAD_TEXT.sub("\ufffd", text)


def message_of(exc: BaseException) -> str:
    try:
        return str(exc)
    except Exception:  # noqa: BLE001 - a broken __str__ must not break the report
        return f"<{type(exc).__name__}: str() failed>"


def traceback_of(exc: BaseException) -> str:
    try:
        return "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
    except Exception:  # noqa: BLE001 - as above
        return ""


def bounded(err: dict[str, JSON], limit: int = MAX_ERROR_BYTES) -> dict[str, JSON]:
    """Fits an error object into ``limit`` bytes of jsonb text (UTF-8, escapes included). The
    traceback loses its head first; then ``attrs``, ``args`` and the traceback go; then the message
    loses its tail. Every cut is marked with "…"."""
    if json_size(err) <= limit:
        return err
    if isinstance(err.get("traceback"), str):
        _cut(err, "traceback", limit, keep_tail=True)
    for key in ("attrs", "args", "traceback"):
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
        err[key] = _CUT + text[len(text) - kept :] if keep_tail else text[:kept] + _CUT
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


def step_failure(exc: Exception) -> dict[str, JSON]:
    """The error object a step failure is checkpointed with."""
    cls = type(exc)
    err: dict[str, JSON] = {
        "type": clean_text(cls.__qualname__),
        "message": clean_text(message_of(exc)),
        "module": clean_text(cls.__module__),
    }
    args: list[Any] = list(exc.args)
    if _exact(args):
        err["args"] = args
    attrs = {
        key: value
        for key, value in cast("dict[str, Any]", getattr(exc, "__dict__", {})).items()
        if not key.startswith(("__", "_ripresa")) and _exact(key) and _exact(value)
    }
    if attrs:
        err["attrs"] = attrs
    tb = traceback_of(exc)
    err["traceback"] = clean_text(tb if len(tb) <= _STEP_TRACEBACK_CHARS else _CUT + tb[-_STEP_TRACEBACK_CHARS:])
    return bounded(err)


def _exact(value: object, depth: int = 0) -> bool:
    """True when ``value`` comes back from a JSON round trip unchanged, inside the value profile."""
    if value is None or isinstance(value, (bool, str)):
        return not isinstance(value, str) or _BAD_TEXT.search(value) is None
    if isinstance(value, int):
        return abs(value) <= MAX_SAFE_INT
    if isinstance(value, float):
        return math.isfinite(value) and abs(value) <= MAX_SAFE_INT
    if depth >= 32:
        return False
    if isinstance(value, list):
        return all(_exact(item, depth + 1) for item in cast("list[object]", value))
    if isinstance(value, dict):
        items = cast("dict[object, object]", value).items()
        return all(isinstance(k, str) and _exact(k) and _exact(v, depth + 1) for k, v in items)
    return False


def rebuild(error: Mapping[str, JSON]) -> Exception | None:
    """The exception a checkpointed step failure records, raised again on replay: an instance of
    the recorded class, built from its ``args`` when that gives the same message, otherwise an
    instance of a subclass of it, created without calling ``__init__``, that carries the recorded
    args, attributes and message. None when the class can't be imported (or instantiated)."""
    cls = _importable(error.get("module"), error.get("type"))
    if cls is None:
        return None
    message = error.get("message")
    text = message if isinstance(message, str) else ""
    raw_args: object = error.get("args")
    args = cast("list[object]", raw_args) if isinstance(raw_args, list) else None
    raw_attrs = error.get("attrs")
    attrs = cast("dict[str, Any]", raw_attrs) if isinstance(raw_attrs, dict) else {}
    if args is not None:
        try:
            exc: Exception | None = cls(*args)
        except Exception:  # noqa: BLE001 - the constructor doesn't take its args back
            exc = None
        if isinstance(exc, cls) and message_of(exc) == text:
            _restore(exc, attrs)
            return exc
    return _stand_in(cls, text, args, attrs)


_stand_ins: dict[type[Exception], type[Exception]] = {}


def _stand_in(cls: type[Exception], message: str, args: list[object] | None, attrs: dict[str, Any]) -> Exception | None:
    sub = _stand_ins.get(cls)
    if sub is None:
        namespace = {
            "__module__": cls.__module__,
            "__qualname__": cls.__qualname__,
            "__doc__": cls.__doc__,
            "__str__": _recorded_str,
            "ripresa_replayed": True,
        }
        try:
            sub = cast(
                "type[Exception]", types.new_class(cls.__name__, (cls,), exec_body=lambda ns: ns.update(namespace))
            )
        except Exception:  # noqa: BLE001 - a class that can't be subclassed
            return None
        _stand_ins[cls] = sub
    exc: Exception | None = None
    for new_args in ((), tuple(args or [message])):
        try:
            exc = cls.__new__(sub, *new_args)
            break
        except Exception:  # noqa: BLE001, S112 - try the next way; none calls __init__
            continue
    if exc is None:
        return None
    exc.args = tuple(args) if args is not None else (message,)
    with contextlib.suppress(Exception):  # without a __dict__, str() falls back to the args
        exc.__dict__["_ripresa_message"] = message
    _restore(exc, attrs)
    return exc


def _recorded_str(self: BaseException) -> str:
    recorded = getattr(self, "__dict__", {}).get("_ripresa_message")
    return recorded if isinstance(recorded, str) else BaseException.__str__(self)


def _restore(exc: Exception, attrs: dict[str, Any]) -> None:
    for key, value in attrs.items():
        try:
            setattr(exc, key, value)
        except Exception:  # noqa: BLE001, S112 - a read-only attribute keeps what the class gave it
            continue


def _importable(module: JSON, qualname: JSON) -> type[Exception] | None:
    if not isinstance(module, str) or not isinstance(qualname, str) or "<" in qualname:
        return None
    try:
        found: object = importlib.import_module(module)
        for part in qualname.split("."):
            found = getattr(found, part)
    except Exception:  # noqa: BLE001 - not importable, whatever the reason
        return None
    if isinstance(found, type) and issubclass(found, Exception):
        return found
    return None
