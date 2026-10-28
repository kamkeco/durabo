"""Step failures a replay raises again, exactly (core contract, section 4; STATUS: step failures).

A step's checkpoint is ``{"ok": value}``, or ``{"error": error}`` for a failure the handler
survived. The error object records what it takes to raise the same exception again: the class's
``module`` and qualified name (``type``), its ``message``, its ``args``, its instance attributes
(``attrs``) and the data descriptors its class defines (``slots``: ``OSError.filename``, a class's
``__slots__``), as ``[name, value]`` pairs in order, and its ``__cause__`` chain (``cause``), each
when it is plain JSON that survives the round trip unchanged.

Exact replay is checked when a failure is recorded: the exception is rebuilt from the record at once,
as jsonb will give the record back, and compared with the original (class, ``str()``, args, the
attributes, the data descriptors and the cause chain, with exact types). If anything differs, or the
exception can't even be read (a hostile ``args`` getter, a ``__str__`` that raises), the handler gets
a ``StepError`` instead, on the first run already: a static stand-in made from the class name and,
when it could be read, the message, and recorded without touching the original again.
"""

from __future__ import annotations

import importlib
import math
import types
import weakref
from collections.abc import Mapping
from typing import Any, NamedTuple, cast

import psycopg

from ._codec import JSON
from ._dberrors import db_message
from ._errors import SDK_ERROR_CLASSES, NonRetryable, StepError, stored_type
from ._failure import CUT, bounded, clean_text, traceback_of
from ._profile import MAX_SAFE_INT

CAUSE_DEPTH = 8
"""How many links of a ``__cause__`` chain a record keeps; a longer chain can't be replayed."""
STEP_ERROR_MESSAGE_CHARS = 2_000
_TRACEBACK_CHARS = 8_000
_UNSET: Any = object()  # a data descriptor with nothing set: getattr raises AttributeError
# BaseException's own state, observed separately or not part of what a handler sees.
_CORE = frozenset(
    {
        "args",
        "__traceback__",
        "__context__",
        "__cause__",
        "__suppress_context__",
        "__dict__",
        "__weakref__",
        "__class__",
    }
)


class _Seen(NamedTuple):
    """What a handler can observe of an exception, read once."""

    cls: type
    message: str
    args: tuple[object, ...]
    attrs: list[tuple[object, object]]
    slots: list[tuple[str, object]]
    suppress: bool
    cause: _Seen | None


def survived(exc: Exception) -> tuple[dict[str, JSON], Exception]:
    """The record of a step failure the handler may survive, and what the handler gets: ``exc``
    itself when a replay rebuilds it exactly, otherwise a ``StepError``, which a replay rebuilds
    exactly. Never raises, whatever ``exc`` does."""
    module, qualname = _names(type(exc))
    message: str | None = None
    try:
        seen = _see(exc, 0)
        message = seen.message
        if _aliased(seen):
            raise ValueError("an object is shared within the exception's state: JSON can't say so")
        record = _record(seen, _traceback(exc))
        again = rebuild(jsonb_form(record))
        if again is not None and _same(seen, _see(again, 0)):
            return record, exc
    except BaseException:  # noqa: BLE001, S110 - unreadable or not rebuilt alike: a StepError instead
        pass
    text = message if message is not None else "(the exception could not be read)"
    if isinstance(exc, psycopg.Error):
        text = db_message(exc)  # never its DETAIL, HINT, CONTEXT or statement
    if len(text) > STEP_ERROR_MESSAGE_CHARS:
        text = text[:STEP_ERROR_MESSAGE_CHARS] + CUT
    substitute = StepError(f"{module}.{qualname}", clean_text(text), retryable=not isinstance(exc, NonRetryable))
    return _record(_see(substitute, 0), None), substitute


def _names(cls: type) -> tuple[str, str]:
    try:
        module = getattr(cls, "__module__", None)
        qualname = getattr(cls, "__qualname__", None)
        if isinstance(module, str) and isinstance(qualname, str):
            return clean_text(module)[:500], clean_text(qualname)[:500]
    except BaseException:  # noqa: BLE001, S110 - a hostile metaclass
        pass
    return "builtins", "<unknown>"


def _see(exc: BaseException, depth: int) -> _Seen:
    """Reads ``exc`` once; raises if any of it can't be read, or if its cause chain is too long."""
    cls = _origins.get(type(exc), type(exc))
    message: object = str(exc)
    args: object = exc.args
    state: object = exc.__dict__
    if type(message) is not str or type(args) is not tuple or type(state) is not dict:
        raise TypeError("not an exception's usual state")
    items = cast("dict[object, object]", state).items()
    attrs = [(key, value) for key, value in items if not (isinstance(key, str) and key.startswith("_ripresa"))]
    slots = [(name, getattr(exc, name, _UNSET)) for name in _slot_names(cls)]
    cause = exc.__cause__
    if cause is not None and depth + 1 >= CAUSE_DEPTH:
        raise ValueError("the cause chain is too long")
    seen_cause = _see(cause, depth + 1) if cause is not None else None
    suppress = bool(exc.__suppress_context__)
    return _Seen(cls, message, cast("tuple[object, ...]", args), attrs, slots, suppress, seen_cause)


def _aliased(seen: _Seen) -> bool:
    """True when a list or dict appears twice in what was read (or inside itself): a rebuild from
    JSON would make separate copies."""
    stack: list[object] = []
    node: _Seen | None = seen
    while node is not None:
        stack.extend(node.args)
        stack.extend(value for _, value in node.attrs)
        stack.extend(value for _, value in node.slots)
        node = node.cause
    ids: set[int] = set()
    while stack:
        item = stack.pop()
        if isinstance(item, (list, dict)):
            key = id(cast("object", item))
            if key in ids:
                return True
            ids.add(key)
            if isinstance(item, dict):
                stack.extend(cast("dict[object, object]", item).values())
            else:
                stack.extend(cast("list[object]", item))
    return False


def _slot_names(cls: type) -> list[str]:
    """The data descriptors of ``cls`` and its bases, BaseException's own excepted."""
    names: list[str] = []
    for klass in cls.__mro__:
        for name, attr in vars(klass).items():
            descriptor = isinstance(attr, (types.GetSetDescriptorType, types.MemberDescriptorType))
            if descriptor and name not in _CORE and name not in names:
                names.append(name)
    return names


def _traceback(exc: BaseException) -> str:
    return traceback_of(exc, limit=_TRACEBACK_CHARS)


def _record(seen: _Seen, traceback: str | None) -> dict[str, JSON]:
    err: dict[str, JSON] = {"type": stored_type(seen.cls), "message": clean_text(seen.message)}
    err["module"] = seen.cls.__module__
    if _exact(list(seen.args)):
        err["args"] = list(seen.args)
    attrs: list[JSON] = [
        [key, value] for key, value in seen.attrs if type(key) is str and _exact(key) and _exact(value)
    ]
    if attrs:
        err["attrs"] = attrs
    slots: list[JSON] = [[key, value] for key, value in seen.slots if value is not _UNSET and _exact(value)]
    if slots:
        err["slots"] = slots
    if seen.suppress:
        err["suppress_context"] = True
    if seen.cause is not None:
        err["cause"] = _record(seen.cause, None)
    if traceback:
        err["traceback"] = clean_text(traceback)
    return bounded(err) if traceback is not None else err


def _exact(value: object, depth: int = 0) -> bool:
    """True when ``value`` comes back from a JSON round trip unchanged, inside the value profile."""
    if value is None or isinstance(value, bool):
        return True
    if type(value) is str:
        return clean_text(value) == value
    if type(value) is int:
        return abs(value) <= MAX_SAFE_INT
    if type(value) is float:
        return math.isfinite(value) and abs(value) <= MAX_SAFE_INT and not (value == 0 and math.copysign(1, value) < 0)
    if depth >= 32:
        return False
    if type(value) is list:
        return all(_exact(item, depth + 1) for item in cast("list[object]", value))
    if type(value) is dict:
        items = cast("dict[object, object]", value).items()
        return all(type(k) is str and _exact(k) and _exact(v, depth + 1) for k, v in items)
    return False


def jsonb_form(value: JSON) -> JSON:
    """``value`` as jsonb gives it back: object keys shortest first, then by their UTF-8 bytes."""
    if isinstance(value, dict):
        pairs = cast("dict[str, JSON]", value).items()
        ordered = sorted(
            pairs, key=lambda kv: (len(kv[0].encode("utf-8", "surrogatepass")), kv[0].encode("utf-8", "surrogatepass"))
        )
        return {key: jsonb_form(item) for key, item in ordered}
    if isinstance(value, list):
        return [jsonb_form(item) for item in cast("list[object]", value)]
    return value


def _same(a: object, b: object) -> bool:
    """Equal with exact types, in order, recursively; floats by their repr; anything else by identity."""
    if type(a) is not type(b):
        return False
    if isinstance(a, (tuple, list)):
        left, right = cast("tuple[object, ...]", a), cast("tuple[object, ...]", b)
        return len(left) == len(right) and all(_same(x, y) for x, y in zip(left, right))
    if isinstance(a, dict):
        return _same(list(cast("dict[object, object]", a).items()), list(cast("dict[object, object]", b).items()))
    if isinstance(a, float):
        return repr(a) == repr(b)
    if a is None or isinstance(a, (bool, int, str)):
        return a == b
    return a is b


def rebuild(error: Mapping[str, JSON], depth: int = 0) -> Exception | None:
    """The exception a checkpointed step failure records: an instance of the recorded class, built
    from its ``args`` when that gives the recorded message, otherwise an instance of a subclass of
    it created without calling ``__init__``; with the recorded attributes, data descriptors and
    cause chain. None when the class (or a cause's) can't be imported or the exception rebuilt."""
    cls = _sdk_class(error) or _importable(error.get("module"), error.get("type"))
    if cls is None:
        return None
    message = error.get("message")
    text = message if isinstance(message, str) else ""
    raw_args: object = error.get("args")
    args = cast("list[object]", raw_args) if isinstance(raw_args, list) else None
    state = _pairs(error.get("slots")) + _pairs(error.get("attrs"))
    exc: Exception | None = None
    if args is not None:
        try:
            made = cls(*args)
            if isinstance(made, cls) and _restore(made, state) and str(made) == text:
                exc = made
        except BaseException:  # noqa: BLE001, S110 - the constructor doesn't take its args back
            pass
    if exc is None:
        exc = _stand_in(cls, text, args, state)
    if exc is None:
        return None
    raw_cause = error.get("cause")
    cause = None
    if isinstance(raw_cause, dict):
        cause = rebuild(cast("dict[str, JSON]", raw_cause), depth + 1) if depth + 1 < CAUSE_DEPTH else None
        if cause is None:
            return None
    try:
        if cause is not None:
            exc.__cause__ = cause
        exc.__suppress_context__ = error.get("suppress_context") is True
    except BaseException:  # noqa: BLE001 - a class that refuses them can't be replayed
        return None
    return exc


def _pairs(raw: JSON) -> list[tuple[str, object]]:
    """``[[name, value], ...]``; a JSON object, as records before pairs had it, works too."""
    if isinstance(raw, dict):
        return list(cast("dict[str, object]", raw).items())
    if not isinstance(raw, list):
        return []
    pairs: list[tuple[str, object]] = []
    for item in cast("list[object]", raw):
        if isinstance(item, list) and len(cast("list[object]", item)) == 2:
            key, value = cast("list[object]", item)
            if isinstance(key, str):
                pairs.append((key, value))
    return pairs


_stand_ins: dict[type, type] = {}
_origins: dict[type, type] = {}  # a stand-in class -> the class it stands in for
_messages: dict[int, str] = {}  # id of a stand-in -> its recorded message, while it lives


def _stand_in(
    cls: type[Exception], message: str, args: list[object] | None, state: list[tuple[str, object]]
) -> Exception | None:
    sub = _stand_ins.get(cls)
    if sub is None:
        try:
            namespace = {"__module__": cls.__module__, "__qualname__": cls.__qualname__, "__doc__": cls.__doc__,
                         "__str__": _recorded_str}  # fmt: skip
            sub = types.new_class(cls.__name__, (cls,), exec_body=lambda ns: ns.update(namespace))
        except BaseException:  # noqa: BLE001 - a class that can't be subclassed
            return None
        _stand_ins[cls] = sub
        _origins[sub] = cls
    exc: Exception | None = None
    for new_args in ((), tuple(args or [message])):
        try:
            exc = cast("Exception", cls.__new__(sub, *new_args))
            break
        except BaseException:  # noqa: BLE001, S112 - try the next way; none calls __init__
            continue
    if exc is None:
        return None
    try:
        exc.args = tuple(args) if args is not None else (message,)
        key = id(exc)
        _messages[key] = message
        weakref.finalize(exc, _messages.pop, key, None)
    except BaseException:  # noqa: BLE001 - not weakly referenceable, say
        return None
    return exc if _restore(exc, state) else None


def _recorded_str(self: BaseException) -> str:
    recorded = _messages.get(id(self))
    return recorded if recorded is not None else BaseException.__str__(self)


def _restore(exc: BaseException, state: list[tuple[str, object]]) -> bool:
    """Sets the recorded attributes and data descriptors; False if one can't be set."""
    for key, value in state:
        try:
            setattr(exc, key, value)
        except BaseException:  # noqa: BLE001 - read-only: the record-time check sees the difference
            return False
    return True


def _sdk_class(error: Mapping[str, JSON]) -> type[Exception] | None:
    """The SDK's class for a record of an SDK-made error, stored with its shared type
    (``step_timeout``): records made before the shared types name the class itself."""
    name = error.get("type")
    cls = SDK_ERROR_CLASSES.get(name) if isinstance(name, str) else None
    return cls if cls is not None and error.get("module", cls.__module__) == cls.__module__ else None


def _importable(module: JSON, qualname: JSON) -> type[Exception] | None:
    if not isinstance(module, str) or not isinstance(qualname, str) or "<" in qualname:
        return None
    try:
        found: object = importlib.import_module(module)
        for part in qualname.split("."):
            found = getattr(found, part)
        if isinstance(found, type) and issubclass(found, Exception):
            return found
    except BaseException:  # noqa: BLE001, S110 - not importable, whatever the reason
        pass
    return None
