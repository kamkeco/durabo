"""The JSON codec for payloads, results and step values.

``encode`` turns a Python value into plain JSON (dict, list, str, int, float, bool, None) and
checks it against the value profile. ``decode`` turns plain JSON back into the declared type.

Supported: the JSON types, tuples (as arrays), pydantic models (``model_dump(mode="json")`` and
``model_validate``, found by duck typing so pydantic stays optional), dataclasses (field by field,
following their type hints), enums (by value), and datetime, date and UUID (as ISO strings). Sets
are refused because their order changes between processes, which would make replays diverge.
"""

from __future__ import annotations

import dataclasses
import enum
import re
import types
import typing
import uuid
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime
from typing import Any, Union, cast

from ._errors import CodecError, ValueProfileError
from ._profile import MAX_JSON_BYTES, check_json, debug_values, member

__all__ = ["JSON", "debug_values", "decode", "encode"]
JSON = Any  # dict[str, JSON] | list[JSON] | str | int | float | bool | None


def encode(value: object, field: str = "value", max_bytes: int = MAX_JSON_BYTES) -> JSON:
    """Converts ``value`` to plain JSON and checks the value profile; raises ValueProfileError."""
    plain = _to_plain(value, field)
    check_json(field, plain, max_bytes)
    return plain


def _to_plain(value: object, path: str) -> JSON:
    subject = value  # never narrowed, for the error message
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, enum.Enum):
        return _to_plain(value.value, path)
    if isinstance(value, (list, tuple)):
        items = cast("Sequence[object]", value)
        return [_to_plain(item, f"{path}[{i}]") for i, item in enumerate(items)]
    if isinstance(value, dict):
        out: dict[str, JSON] = {}
        mapping = cast("Mapping[object, object]", value)
        for index, (key, item) in enumerate(mapping.items()):
            if not isinstance(key, str):
                raise ValueProfileError(path, f"JSON object keys must be strings, got {type(key).__name__}")
            out[key] = _to_plain(item, member(path, key, index))
        return out
    dump = getattr(value, "model_dump", None)
    if callable(dump) and not isinstance(value, type):
        dumped: object = dump(mode="json")
        return _to_plain(dumped, path)
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {f.name: _to_plain(getattr(value, f.name), f"{path}.{f.name}") for f in dataclasses.fields(value)}
    if isinstance(value, datetime) and value.utcoffset() is not None:
        try:
            return value.astimezone(UTC).isoformat()  # in UTC, like every timestamp sent
        except OverflowError:
            raise ValueProfileError(path, "is out of range in UTC") from None
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, (set, frozenset)):
        raise ValueProfileError(path, "sets have no stable order; pass a sorted list")
    raise ValueProfileError(
        path,
        f"{_type_name(subject)} is not supported by the JSON codec; use a pydantic model, a dataclass or plain JSON",
    )


def _type_name(value: object) -> str:
    return type(value).__name__


def decode(value: JSON, tp: Any, path: str = "value") -> Any:
    """Converts plain JSON to ``tp``; raises CodecError with the path of the first mismatch."""
    if tp is Any or tp is object or tp is None and value is None:
        return value
    if tp is type(None) or tp is None:
        if value is not None:
            raise CodecError(f"{_short(path)}: expected null, got {type(value).__name__}")
        return None
    origin = typing.get_origin(tp)
    args = typing.get_args(tp)
    if origin is Union or (hasattr(types, "UnionType") and origin is types.UnionType):
        if value is None and type(None) in args:
            return None
        errors: list[str] = []
        for arg in args:
            if arg is type(None):
                continue
            try:
                return decode(value, arg, path)
            except (CodecError, ValueError, TypeError) as exc:
                errors.append(str(exc))
        raise CodecError(f"{_short(path)}: matches no member of {tp}: {'; '.join(errors)}")
    if origin is typing.Literal:
        if value not in args:
            raise CodecError(f"{_short(path)}: not one of the literal values {args}")
        return value
    if origin is typing.Annotated:
        return decode(value, args[0], path)
    if origin in (list, Sequence, typing.List) or tp in (list, Sequence):  # noqa: UP006
        if not isinstance(value, list):
            raise CodecError(f"{_short(path)}: expected an array, got {type(value).__name__}")
        item_tp = args[0] if args else Any
        return [decode(item, item_tp, f"{path}[{i}]") for i, item in enumerate(value)]  # pyright: ignore[reportUnknownVariableType, reportUnknownArgumentType]
    if origin is tuple or tp is tuple:
        if not isinstance(value, list):
            raise CodecError(f"{_short(path)}: expected an array, got {type(value).__name__}")
        items: list[Any] = value  # pyright: ignore[reportUnknownVariableType]
        if len(args) == 2 and args[1] is Ellipsis:
            return tuple(decode(item, args[0], f"{path}[{i}]") for i, item in enumerate(items))
        if args and len(args) != len(items):
            raise CodecError(f"{_short(path)}: expected {len(args)} items, got {len(items)}")
        return tuple(decode(item, args[i] if args else Any, f"{path}[{i}]") for i, item in enumerate(items))
    if origin in (dict, Mapping) or tp in (dict, Mapping):
        if not isinstance(value, dict):
            raise CodecError(f"{_short(path)}: expected an object, got {type(value).__name__}")
        val_tp = args[1] if len(args) == 2 else Any
        mapping: dict[str, Any] = value  # pyright: ignore[reportUnknownVariableType]
        return {k: decode(v, val_tp, member(path, k, i)) for i, (k, v) in enumerate(mapping.items())}
    if origin is not None:
        return value  # other generics: pass through
    if not isinstance(tp, type):
        return value  # TypeVar, NewType, forward references left unresolved: pass through
    validate = getattr(tp, "model_validate", None)
    if callable(validate):
        try:
            return validate(value)
        except ValueError as exc:
            raise CodecError(f"{_short(path)}: {_problems(exc, tp)}") from exc
    if dataclasses.is_dataclass(tp):
        return _decode_dataclass(value, tp, path)
    if issubclass(tp, enum.Enum):
        try:
            return tp(value)
        except ValueError as exc:
            raise CodecError(f"{_short(path)}: not a value of {tp.__name__}") from exc
    if tp is datetime or tp is date or tp is uuid.UUID:
        if not isinstance(value, str):
            raise CodecError(f"{_short(path)}: expected an ISO string, got {type(value).__name__}")
        try:
            if tp is datetime:
                return parse_datetime(value)
            return date.fromisoformat(value) if tp is date else uuid.UUID(value)
        except ValueError as exc:
            raise CodecError(
                f"{path}: not an ISO 8601 {tp.__name__}" if tp is not uuid.UUID else f"{path}: not a UUID"
            ) from exc
    if tp is float and isinstance(value, (int, float)) and not isinstance(value, bool):
        return float(value)
    if tp in (bool, int, str, float):
        if isinstance(value, tp) and not (tp is int and isinstance(value, bool)):
            return value
        raise CodecError(f"{_short(path)}: expected {tp.__name__}, got {type(value).__name__}")
    return value


_FRACTION = re.compile(r"(\d{2}:\d{2}:\d{2})\.(\d+)")
_SHORT_OFFSET = re.compile(r"([+-]\d{2})(\d{2})?$")


def parse_datetime(text: str) -> datetime:
    """An ISO 8601 timestamp as other SDKs and PostgreSQL write it: a trailing ``Z`` (or ``z``),
    fractions of any length, an offset of ``+HH`` or ``+HHMM``. Written for Python 3.10's
    ``fromisoformat``, which took none of them; 3.11's, the oldest this SDK supports, takes them, and
    this stays as it was (round 13: nothing that works changes only to use 3.11)."""
    value = text.strip()
    if value[-1:] in ("Z", "z"):
        value = value[:-1] + "+00:00"
    value = _FRACTION.sub(lambda m: f"{m.group(1)}.{(m.group(2) + '000000')[:6]}", value, count=1)
    if "T" in value or " " in value:
        value = _SHORT_OFFSET.sub(lambda m: f"{m.group(1)}:{m.group(2) or '00'}", value, count=1)
    return datetime.fromisoformat(value)


def _short(path: str) -> str:
    """A JSON path in a message: it can hold a payload's keys, so at most about 200 characters."""
    return path if len(path) <= 200 else path[:200] + "…"


def _problems(exc: Exception, tp: Any) -> str:
    """What a pydantic ValidationError says, without the values it may quote: each error's location
    and type (``int_parsing``, ``value_error``). Its message, which a custom validator can fill with
    the rejected value, and the keys of the location that aren't field names of ``tp`` (a dict's
    keys are data), only with ``debug_values``."""
    errors = getattr(exc, "errors", None)
    if callable(errors):
        try:
            items = cast("list[dict[str, Any]]", errors(include_url=False, include_context=False, include_input=False))
            debug = debug_values.get()
            names = frozenset[str]() if debug else _declared(tp)

            def loc(parts: Any) -> str:
                shown = (str(p) if debug or type(p) is int or p in names else "<key>" for p in parts)
                return _short(".".join(shown))

            what = "msg" if debug else "type"
            return "; ".join(f"{loc(item.get('loc', ()))}: {item.get(what)}" for item in items)
        except Exception:  # noqa: BLE001 - not pydantic's: say only what it is
            return type(exc).__name__
    return type(exc).__name__


def _declared(tp: Any) -> frozenset[str]:
    """The field names and aliases of the models and dataclasses ``tp`` is made of: what an error's
    location may name. Any other key in a location is data."""
    names: set[str] = set()
    seen: set[int] = set()
    stack: list[Any] = [tp]
    while stack and len(seen) < 1_000:
        item = stack.pop()
        if item is None or id(item) in seen:
            continue
        seen.add(id(item))
        stack.extend(typing.get_args(item))
        fields: object = getattr(item, "model_fields", None) if isinstance(item, type) else None
        if isinstance(fields, dict):
            for name, info in cast("dict[str, Any]", fields).items():
                names.add(name)
                names.update(
                    a
                    for a in (getattr(info, "alias", None), getattr(info, "validation_alias", None))
                    if isinstance(a, str)
                )
                stack.append(getattr(info, "annotation", None))
        elif isinstance(item, type) and dataclasses.is_dataclass(item):
            try:
                hints = typing.get_type_hints(item)
            except Exception:  # noqa: BLE001 - unresolved hints: the names alone
                hints = {}
            for field in dataclasses.fields(item):
                names.add(field.name)
                stack.append(hints.get(field.name))
    return frozenset(names)


def _decode_dataclass(value: JSON, tp: type[Any], path: str) -> Any:
    if not isinstance(value, dict):
        raise CodecError(f"{_short(path)}: expected an object for {tp.__name__}, got {type(value).__name__}")
    data: dict[str, Any] = value  # pyright: ignore[reportUnknownVariableType]
    try:
        hints = typing.get_type_hints(tp)
    except (NameError, TypeError):
        hints = {}
    kwargs: dict[str, Any] = {}
    for field in dataclasses.fields(tp):
        if not field.init:
            continue
        if field.name in data:
            kwargs[field.name] = decode(data[field.name], hints.get(field.name, Any), f"{path}.{field.name}")
        elif field.default is dataclasses.MISSING and field.default_factory is dataclasses.MISSING:
            raise CodecError(f"{_short(path)}: missing field {field.name!r} of {tp.__name__}")
    try:
        return tp(**kwargs)
    except (TypeError, ValueError) as exc:
        raise CodecError(f"{_short(path)}: {tp.__name__}(...) raised {type(exc).__name__}") from exc


def handler_types(fn: Any) -> tuple[Any, Any]:
    """The payload type (second parameter) and result type of a handler, Any when not annotated."""
    import inspect

    try:
        hints = typing.get_type_hints(fn)
    except (NameError, TypeError):
        hints = {}
    params = list(inspect.signature(fn).parameters.values())
    payload: Any = hints.get(params[1].name, Any) if len(params) >= 2 else Any
    result: Any = hints.get("return", Any)
    return payload, result


def callable_result_type(fn: Any) -> Any:
    """The annotated return type of a step function, or Any (lambdas, unannotated functions)."""
    try:
        hints = typing.get_type_hints(fn)
    except (NameError, TypeError, AttributeError):
        return Any
    result = hints.get("return", Any)
    origin = typing.get_origin(result)
    if origin is not None and getattr(origin, "__name__", "") in ("Coroutine", "Awaitable"):
        args = typing.get_args(result)
        return args[-1] if args else Any
    return result
