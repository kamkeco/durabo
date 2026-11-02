"""Waits, mailboxes and child workflows (E06): what ``ctx.spawn``, ``ctx.send``, ``ctx.receive``,
``ctx.wait_all``, ``ctx.wait_first`` and ``app.send`` take and return, the checks they make before
the call (core contract, "Waits, mailboxes and child workflows (E06)", SDK rule 2), and the
checkpoints of their kinds, decoded strictly: anything but exactly the engine's form is undecodable
(rules 3 and 7).
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Generic, Literal, NamedTuple, TypeVar, cast

from ._codec import JSON, decode, encode, parse_datetime
from ._errors import ValueProfileError
from ._profile import (
    EPOCH,
    LAST,
    MAX_BATCH,
    MAX_ERROR_BYTES,
    MAX_JSON_BYTES,
    RetryPolicy,
    check_int,
    check_json,
    check_name,
    check_text,
    json_size,
)
from ._sql import enqueue_options

if TYPE_CHECKING:
    from ._app import App
    from ._encryption import Codec
    from ._task import Task

R = TypeVar("R")
T = TypeVar("T")

Delivery = Literal["delivered", "queued", "finished", "not_found"]
DELIVERIES = frozenset({"delivered", "queued", "finished", "not_found"})
MESSAGE_BYTES = MAX_JSON_BYTES - 31  # {"value": <payload>, "outcome": "value"} adds 31 bytes and a level


@dataclass(frozen=True)
class Child(Generic[R]):
    """A child workflow ``ctx.spawn`` started, its handle for ``ctx.wait_all`` and
    ``ctx.wait_first``. ``created`` is False when the spawn's idempotency key was held already:
    ``task_id`` is then that task, a child of this one (and one it can wait for) only if this task
    spawned it. A child spawned from a task definition carries its result type, which its outcome
    is decoded into. ``app`` is the App whose worker spawned it: only that App's ``send`` takes it
    as a target, since its task reads messages with that App's encryption (PY13-B1)."""

    task_id: uuid.UUID
    created: bool
    result_type: Any = field(default=Any, repr=False, compare=False)
    app: App | None = field(default=None, repr=False, compare=False)


@dataclass(frozen=True)
class SendResult:
    """What a send did: ``delivered`` (it resolved the target's waiting receive), ``queued`` (kept
    until a receive takes it), ``finished`` (the target is final: nothing is stored) or
    ``not_found``; ``task_id`` is the task it reached, None when none."""

    task_id: uuid.UUID | None
    delivery: Delivery


@dataclass(frozen=True)
class Received(Generic[T]):
    """The message a receive took: the engine's outcome envelope ``{"outcome": "value", "value"}``."""

    value: T
    outcome: Literal["value"] = "value"


@dataclass(frozen=True)
class TimedOut:
    """A wait's timeout passed first; only a call given a ``timeout`` returns it."""

    outcome: Literal["timeout"] = "timeout"


@dataclass(frozen=True)
class ChildSucceeded(Generic[R]):
    task_id: uuid.UUID
    result: R
    state: Literal["succeeded"] = "succeeded"


@dataclass(frozen=True)
class ChildFailed:
    task_id: uuid.UUID
    error: dict[str, Any]
    state: Literal["failed"] = "failed"


@dataclass(frozen=True)
class ChildCancelled:
    task_id: uuid.UUID
    error: dict[str, Any] | None
    state: Literal["cancelled"] = "cancelled"


ChildOutcome = ChildSucceeded[R] | ChildFailed | ChildCancelled
"""A child's final state, recorded once, when the wait resolved: later changes don't show."""


@dataclass(frozen=True)
class AllDone(Generic[R]):
    """Every child is final: their outcomes in the order given."""

    children: list[ChildOutcome[R]]
    outcome: Literal["value"] = "value"


@dataclass(frozen=True)
class FirstDone(Generic[R]):
    """The first child to finish (by its final transition, then its position): its outcome and its
    index in the children given."""

    index: int
    child: ChildOutcome[R]
    outcome: Literal["value"] = "value"


class SpawnRequest(NamedTuple):
    task: str
    payload: JSON
    options: dict[str, JSON]
    result_type: Any


def spawn_request(
    task: Task[Any, Any] | str, payload: object, options: Mapping[str, Any], codec: Codec
) -> SpawnRequest:
    """``spawn``'s task, payload and options, checked as ``enqueue`` checks them (rule 2). A task
    this application defines sends its queue and handler version and its payload encoded as
    ``enqueue`` encodes it; one given by its name sends ``queue`` only when the caller names one (the
    engine's default is the caller's queue) and handler version 1 unless the caller gives another
    (rule 4)."""
    known = {"queue", "run_at", "delay", "priority", "max_attempts", "retry", "idempotency_key", "headers", "deadlines"}
    if isinstance(task, str):
        known.add("handler_version")
    unknown = sorted(set(options) - known)
    if unknown:
        raise ValueProfileError("options", f"unknown option {unknown[0]!r}")
    defined: Task[Any, Any] | None = None if isinstance(task, str) else task
    version = (
        defined.version
        if defined is not None
        else check_int("handler_version", options.get("handler_version", 1), 1, 2_147_483_647)
    )
    retry = options.get("retry", defined.retry if defined is not None else None)
    if retry is not None and not isinstance(retry, RetryPolicy):
        raise ValueProfileError("retry", "must be a RetryPolicy")
    run_at = options.get("run_at")
    if run_at is not None and not isinstance(run_at, datetime):
        raise ValueProfileError("run_at", "must be an aware datetime")
    delay = options.get("delay")
    if delay is not None and not isinstance(delay, (int, float, timedelta)):
        raise ValueProfileError("delay", "must be seconds or a timedelta")
    opts = enqueue_options(
        version=version,
        run_at=run_at,
        delay=delay,
        priority=options.get("priority"),
        max_attempts=options.get("max_attempts", defined.max_attempts if defined is not None else None),
        retry=retry,
        idempotency_key=options.get("idempotency_key"),
        headers=options.get("headers"),
        deadlines=options.get("deadlines"),
    )
    if defined is not None:
        opts["queue"] = check_name("queue", options.get("queue", defined.queue))
        return SpawnRequest(defined.name, codec.seal(encode(payload, "payload"), "payload"), opts, defined.result_type)
    if options.get("queue") is not None:
        opts["queue"] = check_name("queue", options["queue"])
    return SpawnRequest(check_name("task", task), codec.seal(encode(payload, "payload"), "payload"), opts, Any)


def message_json(field_name: str, payload: object, codec: Codec) -> JSON:
    """A message's payload in the value profile once wrapped in its outcome envelope (rule 2): at
    most 1,048,545 bytes as jsonb text and 63 levels deep, encrypted when the application encrypts."""
    plain = codec.seal(encode(payload, field_name), field_name, max_bytes=MESSAGE_BYTES)
    try:
        check_json(field_name, {"outcome": "value", "value": plain})
    except ValueProfileError as exc:
        raise ValueProfileError(
            field_name,
            f"a message is stored inside its outcome envelope, so it may take at most {MESSAGE_BYTES} bytes as JSON"
            f" and 63 levels: {exc.args[1]}",
        ) from None
    return plain


def task_uuid(field_name: str, value: object) -> uuid.UUID:
    """A task id: a ``uuid.UUID`` or its text."""
    if isinstance(value, uuid.UUID):
        return value
    if isinstance(value, str):
        try:
            return uuid.UUID(value)
        except ValueError:
            pass
    raise ValueProfileError(field_name, "must be a task id (a UUID)")


def target_json(target: object) -> dict[str, JSON]:
    """A send's target as the engine takes it: ``{"task_id"}`` for a task id, a ``Child`` or a task
    reference, or ``{"queue", "idempotency_key"}`` for the task holding that key."""
    if isinstance(target, Mapping):
        given = cast("Mapping[str, object]", target)
        if set(given) == {"task_id"}:
            return {"task_id": str(task_uuid("target.task_id", given["task_id"]))}
        if set(given) == {"queue", "idempotency_key"}:
            return {
                "queue": check_name("target.queue", given["queue"]),
                "idempotency_key": check_text("target.idempotency_key", given["idempotency_key"], 512),
            }
        raise ValueProfileError("target", 'must be a task id, a Child, or {"queue", "idempotency_key"}')
    return {"task_id": str(task_uuid("target", getattr(target, "task_id", target)))}


def child_ids(children: object) -> list[uuid.UUID]:
    """A child wait's 1 to 1,000 children, each once, as ``ctx.spawn`` returned them (rule 2)."""
    if isinstance(children, (str, bytes)) or not isinstance(children, Sequence):
        raise ValueProfileError("children", "must be a list of the children ctx.spawn returned")
    found = cast("Sequence[object]", children)
    if not 1 <= len(found) <= MAX_BATCH:
        raise ValueProfileError("children", f"must hold 1 to {MAX_BATCH} children")
    ids: list[uuid.UUID] = []
    for i, child in enumerate(found):
        if not isinstance(child, Child):
            raise ValueProfileError(f"children[{i}]", "must be a child ctx.spawn returned")
        ids.append(child.task_id)
    if len(set(ids)) != len(ids):
        raise ValueProfileError("children", "must not name a task twice")
    return ids


# -- the checkpoints of E06's kinds, decoded strictly (rule 3) ---------------------------------------


def _exactly(value: JSON, keys: frozenset[str]) -> dict[str, JSON] | None:
    if isinstance(value, dict) and frozenset(cast("dict[str, JSON]", value)) == keys:
        return cast("dict[str, JSON]", value)
    return None


def _uuid_text(value: JSON) -> uuid.UUID | None:
    if not isinstance(value, str):
        return None
    try:
        return uuid.UUID(value)
    except ValueError:
        return None


def _int_in(value: JSON, lo: int, hi: int) -> bool:
    return type(value) is int and lo <= value <= hi


def stored_child(value: JSON) -> tuple[uuid.UUID, bool] | None:
    """A ``spawn`` checkpoint: exactly ``{"task_id": <uuid>, "created": <boolean>}``."""
    found = _exactly(value, frozenset({"task_id", "created"}))
    task_id = _uuid_text(found["task_id"]) if found is not None else None
    if found is None or task_id is None or not isinstance(found["created"], bool):
        return None
    return task_id, found["created"]


def stored_send(value: JSON) -> SendResult | None:
    """A ``send`` checkpoint: exactly ``{"task_id": <uuid or null>, "delivery": <one of four>}``."""
    found = _exactly(value, frozenset({"task_id", "delivery"}))
    if found is None or found["delivery"] not in DELIVERIES:
        return None
    task_id = None if found["task_id"] is None else _uuid_text(found["task_id"])
    if found["task_id"] is not None and task_id is None:
        return None
    return SendResult(task_id, cast("Delivery", found["delivery"]))


def wait_outcome(value: JSON) -> tuple[str, JSON] | None:
    """A ``receive`` or ``wait`` checkpoint's outcome: ``("value", v)``, ``("timeout", None)`` or
    ``("cancelled", None)``; None for anything else."""
    found = _exactly(value, frozenset({"outcome", "value"}))
    if found is not None and found["outcome"] == "value":
        return "value", found["value"]
    found = _exactly(value, frozenset({"outcome"}))
    if found is not None and found["outcome"] in ("timeout", "cancelled"):
        return cast("str", found["outcome"]), None
    return None


def child_wait(value: JSON) -> tuple[str, int, int] | None:
    """A child wait's value: ``{"mode": "all", "count": 1-1000}`` or ``{"mode": "first", "count": 1,
    "index": 0-999}``, as ``(mode, count, index)`` (index 0 for ``all``)."""
    found = _exactly(value, frozenset({"mode", "count"}))
    if found is not None and found["mode"] == "all" and _int_in(found["count"], 1, MAX_BATCH):
        return "all", cast("int", found["count"]), 0
    found = _exactly(value, frozenset({"mode", "count", "index"}))
    first = found is not None and found["mode"] == "first" and _int_in(found["count"], 1, 1)
    if found is not None and first and _int_in(found["index"], 0, MAX_BATCH - 1):
        return "first", 1, cast("int", found["index"])
    return None


def child_outcome(row: Mapping[str, Any], result_type: Any, codec: Codec) -> ChildOutcome[Any] | None:
    """A row of ``wait_results``: a final state with its result or error, the result decrypted and
    decoded into the child's result type (``CodecError`` when it doesn't fit); None for anything else."""
    task_id = row.get("task_id")
    if not isinstance(task_id, uuid.UUID):
        return None
    state, error = row.get("state"), row.get("error")
    if state == "succeeded":
        result = codec.open(row.get("result"), "a child's result")
        return ChildSucceeded(task_id, decode(result, result_type, "a child's result"))
    if state == "failed" and _error_object(error):
        return ChildFailed(task_id, cast("dict[str, Any]", error))
    if state == "cancelled" and (error is None or _error_object(error)):
        return ChildCancelled(task_id, cast("dict[str, Any] | None", error))
    return None


def _error_object(value: object) -> bool:
    if not isinstance(value, dict):
        return False
    error = cast("dict[str, object]", value)
    return isinstance(error.get("type"), str) and isinstance(error.get("message"), str)


# -- stored values, read defensively (Astra's audit, PYA-B2) ---------------------------------------

_SQLSTATE = re.compile(r"[0-9A-Z]{5}")
_NOT_ENVELOPE = 'not a step envelope: exactly one member, {"ok": value} or {"error": error object}'


def profile_problem(value: JSON, what: str) -> str | None:
    """Why a stored JSON value isn't one value of the profile (core contract, section 4: 64 nested
    containers, every number finite and within ±(2^53-1), strings and keys without NUL or lone
    surrogates, at most 1 MiB as jsonb text), in words that quote nothing of it; None when it is."""
    try:
        check_json(what, value)
    except ValueProfileError as exc:
        return str(exc)
    return None


def error_problem(error: JSON) -> str | None:
    """Why a stored error isn't the profile's error object: a JSON object with ``type`` and
    ``message`` strings, at most 64 KiB as jsonb text, and a five-character SQLSTATE of digits and
    capital letters when it carries one (a database error's record); None when it is."""
    if not _error_object(error):
        return "not an error object: a JSON object with type and message strings"
    found = cast("dict[str, JSON]", error)
    if json_size(found) > MAX_ERROR_BYTES:
        return f"an error object of more than {MAX_ERROR_BYTES} bytes"
    code = found.get("sqlstate")
    if ("sqlstate" in found or found.get("type") == "DatabaseError") and not (
        isinstance(code, str) and _SQLSTATE.fullmatch(code)
    ):
        return "an error object whose sqlstate isn't five digits or capital letters"
    return None


def stored_problem(kind: str, value: JSON) -> str | None:
    """Why a stored checkpoint isn't exactly the engine's form for its kind, before anything of it
    reaches user code; None when it is. Every kind is one value of the profile, the envelope counted
    as a level; a step's or a transaction's value has exactly one member, ``ok`` or ``error`` (an
    error object); a sleep's is ``wake_at`` alone, an ISO 8601 time with an offset from 1970-01-01
    to 9999-12-31. E06's kinds are held to their schemas where they are replayed (rules 3 and 7)."""
    problem = profile_problem(value, "checkpoint")
    if problem is not None:
        return problem
    if kind in ("step", "transaction"):
        if not isinstance(value, dict) or len(cast("dict[str, JSON]", value)) != 1:
            return _NOT_ENVELOPE
        envelope = cast("dict[str, JSON]", value)
        if "ok" in envelope:
            return None
        return error_problem(envelope["error"]) if "error" in envelope else _NOT_ENVELOPE
    if kind == "sleep":
        found = _exactly(value, frozenset({"wake_at"}))
        raw = found["wake_at"] if found is not None else None
        if not isinstance(raw, str):
            return 'not {"wake_at": an ISO 8601 time with an offset}, alone'
        try:
            wake = parse_datetime(raw)
        except ValueError:
            return "wake_at isn't an ISO 8601 time"
        if wake.utcoffset() is None:
            return "wake_at has no offset"
        if not EPOCH <= wake <= LAST:
            return "wake_at is outside 1970-01-01T00:00:00Z to 9999-12-31T00:00:00Z"
    return None


def row_problem(row: Mapping[str, Any]) -> str | None:
    """Why a child's row of a wait (``wait_results``) can't be read: its result or error outside the
    profile, or an error that isn't an error object; None when it can (E06 rule 7)."""
    for key in ("result", "error"):
        problem = profile_problem(row.get(key), f"a child's {key}")
        if problem is not None:
            return problem
    error = row.get("error")
    return None if error is None else error_problem(error)
