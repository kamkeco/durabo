"""The engine's value profile (core contract, section 4), enforced before the round trip.

The engine validates every value on write; checking here too turns a server error into a clear
local one that names the field, and keeps a bad value out of the caller's transaction.
"""

from __future__ import annotations

import contextvars
import decimal
import json
import math
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from fractions import Fraction
from typing import Any, Literal, cast

from ._errors import ValueProfileError

MAX_JSON_BYTES = 1 << 20
MAX_ERROR_BYTES = 64 << 10
MAX_HEADERS_BYTES = 16 << 10
MAX_DEPTH = 64
MAX_SAFE_INT = 2**53 - 1
MAX_DURATION_MS = 3_153_600_000_000
MAX_RETRY_DELAY_MS = 7 * 24 * 3600 * 1000
MIN_LEASE_MS, MAX_LEASE_MS = 1_000, 3_600_000

debug_values: contextvars.ContextVar[bool] = contextvars.ContextVar("ripresa_debug_values", default=False)
"""Set by a worker with ``debug_values=True``: diagnostics may then quote data (an object's keys,
what validators said)."""


def member(path: str, key: str, index: int) -> str:
    """The path of an object's member in a diagnostic. Its key is data, which SDK messages don't
    quote: by default the member is named by its position (``payload.<key 2>``), by its key only
    with ``debug_values``."""
    return f"{path}.{key}" if debug_values.get() else f"{path}.<key {index}>"


_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}")
_BAD_TEXT = re.compile("[\x00\ud800-\udfff]")
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_LAST = datetime(9999, 12, 31, tzinfo=timezone.utc)  # inclusive: every time zone still shows year 9999
EPOCH, LAST = _EPOCH, _LAST  # the profile's timestamp range, for values read back (stored_problem)
MAX_BATCH = 1000  # enqueue_many items, renew leases, claim limit and capabilities


def check_name(field: str, value: object) -> str:
    """Queue and task names: ``^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$``."""
    if not isinstance(value, str) or _NAME.fullmatch(value) is None:
        raise ValueProfileError(field, "is not a valid name (letters, digits, '.', '_', ':', '-'; 1-128)")
    return value


def check_text(field: str, value: object, max_bytes: int) -> str:
    """Step, wait names (255 bytes) and idempotency keys (512 bytes): UTF-8 text without NUL."""
    if not isinstance(value, str):
        raise ValueProfileError(field, f"expected a string, got {type(value).__name__}")
    check_string(field, value)
    size = len(value.encode("utf-8"))
    if size == 0 or size > max_bytes:
        raise ValueProfileError(field, f"must be 1 to {max_bytes} bytes of UTF-8, got {size}")
    return value


def check_string(field: str, value: str, what: str = "a string") -> None:
    """Text PostgreSQL can store: no NUL (jsonb refuses \\u0000) and no lone surrogate (not UTF-8)."""
    bad = _BAD_TEXT.search(value)
    if bad is not None:
        problem = "NUL" if bad.group() == "\x00" else "a lone surrogate"
        raise ValueProfileError(field, f"{what} contains {problem} at index {bad.start()}")


def check_int(field: str, value: object, lo: int, hi: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueProfileError(field, f"expected an integer, got {type(value).__name__}")
    if not lo <= value <= hi:
        raise ValueProfileError(field, f"must be from {lo} to {hi}")
    return value


def whole_ms(seconds: float) -> int:
    """``seconds`` (finite, 0 or more) as whole milliseconds, a fraction rounded up (STATUS, an API
    in seconds rounds up to whole milliseconds), on the decimal the float is written as, its shortest
    repr, which is what the caller typed: 1.1 s is 1100 ms, though 1.1 * 1000 is 1100.0000000000002
    in binary floating point. The arithmetic is exact, on that decimal as a fraction, so the
    application's decimal context plays no part (PY12-S3; STATUS, numbers never depend on it):
    ``Decimal * 1000`` rounds to the context's precision, and at precision 2 made 16.1 s 16000 ms."""
    return math.ceil(Fraction(repr(float(seconds))) * 1000)


def duration_ms(field: str, value: float | timedelta, hi: int = MAX_DURATION_MS) -> int:
    """A duration given in seconds (int or float) or as a timedelta, as whole milliseconds, rounded
    up (``whole_ms``; a timedelta's microseconds likewise). The range is checked before any
    conversion, so a negative duration never rounds to zero and a huge one raises
    ``ValueProfileError``, not ``OverflowError``."""
    outside = f"must be from 0 to {hi} ms"
    if isinstance(value, timedelta):
        if value < timedelta(0) or value > timedelta(milliseconds=hi):
            raise ValueProfileError(field, outside)
        return -(-(value // timedelta(microseconds=1)) // 1000)
    if isinstance(value, bool) or not isinstance(value, (int, float)):  # pyright: ignore[reportUnnecessaryIsInstance]
        raise ValueProfileError(field, f"expected seconds or a timedelta, got {type(value).__name__}")
    if isinstance(value, int):
        if not 0 <= value * 1000 <= hi:
            raise ValueProfileError(field, outside)
        return value * 1000
    if not math.isfinite(value):
        raise ValueProfileError(field, "must be finite")
    if value < 0 or value > hi / 1000:
        raise ValueProfileError(field, outside)
    ms = whole_ms(value)
    if ms > hi:
        raise ValueProfileError(field, outside)
    return ms


def check_seconds(field: str, value: object, *, positive: bool = False, hi: float = MAX_DURATION_MS / 1000) -> float:
    """A local wait or interval in seconds, taken as a number (an int or a float, not a bool):
    finite, 0 or more (above 0 with ``positive``) and at most ``hi`` (100 years by default). The range
    is checked before any conversion to float, so a huge integer is refused like any value out of
    range, with ``ValueProfileError`` naming ``field``, never an ``OverflowError`` (PY12-S2)."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueProfileError(field, f"expected a number of seconds, got {type(value).__name__}")
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueProfileError(field, "must be finite")
    if value < 0 or (positive and value == 0) or value > hi:
        floor = "above 0" if positive else "0 or more"
        raise ValueProfileError(field, f"must be a number of seconds, {floor}, at most {hi:g}")
    return float(value)


def lease_ms(field: str, value: float | timedelta) -> int:
    ms = duration_ms(field, value)
    if not MIN_LEASE_MS <= ms <= MAX_LEASE_MS:
        raise ValueProfileError(field, "a lease must be 1 s to 1 h")
    return ms


def check_timestamp(field: str, value: object) -> str:
    """An aware datetime from 1970 to 9999, as an ISO 8601 string."""
    if not isinstance(value, datetime):
        raise ValueProfileError(field, f"expected a datetime, got {type(value).__name__}")
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueProfileError(field, "must be timezone-aware: the worker's local time zone is not a clock we trust")
    if not _EPOCH <= value <= _LAST:
        raise ValueProfileError(field, "must be from 1970-01-01T00:00:00Z to 9999-12-31T00:00:00Z")
    # In UTC: the engine refuses offsets with seconds, which old dates in some zones have.
    return value.astimezone(timezone.utc).isoformat()


def check_headers(field: str, value: Mapping[str, str]) -> dict[str, str]:
    out: dict[str, str] = {}
    for index, (key, item) in enumerate(value.items()):
        if not isinstance(key, str) or not isinstance(item, str):  # pyright: ignore[reportUnnecessaryIsInstance]
            raise ValueProfileError(field, "headers map strings to strings")
        check_string(member(field, key, index), key, "the key")
        check_string(member(field, key, index), item)
        out[key] = item
    if json_size(out) > MAX_HEADERS_BYTES:
        raise ValueProfileError(field, f"at most {MAX_HEADERS_BYTES} bytes")
    return out


def json_size(value: Any) -> int:
    """The size of a JSON value as ``jsonb`` text, which the engine's limits measure: UTF-8, with
    ', ' and ': ' between items, and every number in plain decimal notation (``1e-300`` is written
    out as ``0.000…001``, 302 bytes)."""
    extra = 0
    stack: list[object] = [value]
    while stack:
        item = stack.pop()
        if isinstance(item, dict):
            stack.extend(cast("dict[str, object]", item).values())
        elif isinstance(item, list):
            stack.extend(cast("list[object]", item))
        elif isinstance(item, float):
            extra += _plain_extra(item)
    return _dumps_size(value) + extra


def _dumps_size(value: Any) -> int:
    text = json.dumps(value, ensure_ascii=False, separators=(", ", ": "), allow_nan=False)
    return len(text.encode("utf-8", errors="surrogatepass"))


def _plain_extra(number: float) -> int:
    """How many more bytes jsonb writes for a float than ``json.dumps``, which writes ``repr``: the
    digits of an exponent written out, and one fewer for ``-0.0``, which jsonb writes ``0.0``."""
    if number == 0 and math.copysign(1.0, number) < 0:
        return -1
    text = repr(number)
    if "e" not in text:
        return 0
    return len(format(decimal.Decimal(text), "f")) - len(text)


def check_json(field: str, value: Any, max_bytes: int = MAX_JSON_BYTES) -> None:
    """Checks an already JSON-compatible value the way the engine does: nesting depth, strings and
    keys without NUL or lone surrogates, every number finite and within ±(2^53-1), fractions too,
    and the size of its jsonb text."""
    extra = 0
    stack: list[tuple[object, int]] = [(value, 1)]
    while stack:
        item, depth = stack.pop()
        if isinstance(item, (dict, list)) and depth > MAX_DEPTH:
            raise ValueProfileError(field, f"nesting deeper than {MAX_DEPTH}")
        if isinstance(item, dict):
            for key, child in cast("dict[object, object]", item).items():
                if not isinstance(key, str):
                    raise ValueProfileError(field, f"JSON object keys must be strings, got {type(key).__name__}")
                check_string(field, key, "a key")
                stack.append((child, depth + 1))
        elif isinstance(item, list):
            stack.extend((child, depth + 1) for child in cast("list[object]", item))
        elif isinstance(item, str):
            check_string(field, item)
        elif isinstance(item, bool) or item is None:
            continue
        elif isinstance(item, int):
            if abs(item) > MAX_SAFE_INT:
                raise ValueProfileError(field, "a number is outside ±(2^53-1); send larger numbers as strings")
        elif isinstance(item, float):
            if not math.isfinite(item):
                raise ValueProfileError(field, "a number is not finite")
            if abs(item) > MAX_SAFE_INT:
                raise ValueProfileError(field, "a number is outside ±(2^53-1); send larger numbers as strings")
            extra += _plain_extra(item)
        else:
            raise ValueProfileError(field, f"{type(item).__name__} is not a JSON value")
    size = _dumps_size(value) + extra
    if size > max_bytes:
        raise ValueProfileError(field, f"{size} bytes as JSON, more than {max_bytes}")


@dataclass(frozen=True)
class Deadlines:
    """A task's deadlines (core contract, section 5, enqueue's ``deadlines``), each in seconds or a
    timedelta, on the database's clock; a fraction of a millisecond rounds up. ``start`` runs from
    the task's ``run_at`` to its first claim and ``total`` from its enqueue to its end: past either
    the task fails for good. ``run`` bounds each attempt and ``progress`` the time between two of
    an attempt's checkpoints: past either the attempt fails, as ``deadline_exceeded``, and the retry
    policy may run the task again. None (the default) sets no such deadline."""

    start: float | timedelta | None = None
    run: float | timedelta | None = None
    total: float | timedelta | None = None
    progress: float | timedelta | None = None

    def to_json(self, field: str = "deadlines") -> dict[str, int]:
        """The engine's ``deadlines`` object: ``start_ms``, ``run_ms``, ``total_ms``, ``progress_ms``
        for those set, each 0 to 100 years (``ValueProfileError`` naming it otherwise)."""
        out: dict[str, int] = {}
        for name in ("start", "run", "total", "progress"):
            value: float | timedelta | None = getattr(self, name)
            if value is not None:
                out[f"{name}_ms"] = duration_ms(f"{field}.{name}", value)
        return out


@dataclass(frozen=True)
class RetryPolicy:
    """How long to wait before each retry. Maps to the engine's retry policy JSON.

    ``none()`` never retries, ``fixed(delay)`` waits ``delay`` seconds each time (0 retries at once), and
    ``exponential(base, ...)`` waits ``base * factor ** (n - 1)`` seconds, capped at ``max_delay``,
    with up to ``jitter`` of it removed at random. The same policy drives step retries in-process.
    """

    kind: Literal["none", "fixed", "exponential"] = "exponential"
    delay: float = 1.0
    factor: float = 2.0
    max_delay: float = 300.0
    jitter: float = 0.2

    @classmethod
    def none(cls) -> RetryPolicy:
        return cls(kind="none", delay=0.0)

    @classmethod
    def fixed(cls, delay: float | timedelta) -> RetryPolicy:
        return cls(kind="fixed", delay=_seconds(delay, "retry.delay"))

    @classmethod
    def exponential(
        cls,
        base: float | timedelta = 1.0,
        *,
        factor: float = 2.0,
        max_delay: float | timedelta = 300.0,
        jitter: float = 0.2,
    ) -> RetryPolicy:
        return cls(
            kind="exponential",
            delay=_seconds(base, "retry.base"),
            factor=factor,
            max_delay=_seconds(max_delay, "retry.max_delay"),
            jitter=jitter,
        )

    def to_json(self, field: str = "retry") -> dict[str, Any]:
        """The engine's retry policy JSON; ``ValueProfileError`` naming the member for anything it
        would refuse, a kind or a number of the wrong type included (PY-3)."""
        if self.kind == "none":
            return {"kind": "none"}
        if self.kind == "fixed":
            return {"kind": "fixed", "delay_ms": duration_ms(f"{field}.delay", self.delay, MAX_RETRY_DELAY_MS)}
        if self.kind != "exponential":
            raise ValueProfileError(f"{field}.kind", "must be 'none', 'fixed' or 'exponential'")
        if not _real(self.factor) or not 1 <= self.factor <= 10:
            raise ValueProfileError(f"{field}.factor", "must be 1 to 10")
        if not _real(self.jitter) or not 0 <= self.jitter <= 1:
            raise ValueProfileError(f"{field}.jitter", "must be 0 to 1")
        return {
            "kind": "exponential",
            "base_ms": duration_ms(f"{field}.base", self.delay, MAX_RETRY_DELAY_MS),
            "factor": self.factor,
            "max_ms": duration_ms(f"{field}.max_delay", self.max_delay, MAX_RETRY_DELAY_MS),
            "jitter": self.jitter,
        }

    def delay_for(self, failures: int, rand: float) -> float:
        """Seconds to wait after ``failures`` failed attempts (1, 2, ...); ``rand`` in [0, 1)."""
        if self.kind == "none":
            return 0.0
        if self.kind == "fixed":
            return self.delay
        raw = min(self.max_delay, self.delay * self.factor ** max(0, failures - 1))
        return raw * (1 - self.jitter * rand)


def _real(value: object) -> bool:
    """A finite int or float, not a bool. An int is finite however large: it is never converted to
    float here, so a huge one fails the caller's range check instead of raising ``OverflowError``."""
    if isinstance(value, bool):
        return False
    return isinstance(value, int) or (isinstance(value, float) and math.isfinite(value))


def _seconds(value: float | timedelta, field: str) -> float:
    """A retry policy's delay as given: a timedelta becomes its seconds, and a number stays as it is
    (an int isn't converted to float), so ``to_json`` checks its range, naming the member."""
    if isinstance(value, timedelta):
        return value.total_seconds()
    if isinstance(value, bool) or not isinstance(value, (int, float)):  # pyright: ignore[reportUnnecessaryIsInstance]
        raise ValueProfileError(field, f"expected seconds or a timedelta, got {type(value).__name__}")
    return value
