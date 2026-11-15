"""The scenario's instructions (conformance/scenario-format.md, "Handlers") mapped onto the Python
SDK's public API, for the conformance runner (conformance.py). Each instruction is what a user's
handler would write: ``ctx.step`` with the instruction's body as the step's function, ``ctx.sleep``
and ``ctx.sleep_until``, ``ctx.transaction``, a raised exception, a returned result. Values arrive in
the scenario's tagged encoding and are turned into what a Python user would hand the SDK
(``native``).

The runner never does the SDK's work (review B3, B4): a step body reports its effect and returns or
raises, and asyncio's cancellation is the only thing that stops it; a caught failure is reported as
the handler received it and never checked here; ``keep_going`` ignores every stop.
"""

from __future__ import annotations

import asyncio
import math
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Any

import ripresa
from psycopg.types.json import Jsonb
from ripresa import NonRetryable, StepError, StepTimeout, ValueProfileError

import conformance_errors

Emit = Callable[[dict[str, Any]], None]
# E11's drained-version error, on an SDK that has it.
DRAINED: type[Exception] = getattr(ripresa, "VersionDrained", type("_NoDrains", (Exception,), {}))


def native(value: Any) -> Any:
    """A value of the tagged encoding as a Python user's value: ``{"$int"}`` an int, ``{"$float"}``
    a float (NaN, the infinities and 1e400 too, which the SDK refuses), ``{"$timestamp"}`` an aware
    datetime, ``{"$absent"}`` a missing key, ``{"$object"}`` its dict, keys taken literally."""
    if isinstance(value, list):
        return [native(v) for v in value]
    if not isinstance(value, dict):
        return value
    if len(value) == 1:
        ((key, inner),) = value.items()
        if key == "$int":
            return int(str(inner))
        if key == "$float":
            return float(str(inner))
        if key == "$timestamp":
            return timestamp_text(str(inner))
        if key == "$object":
            return dict(inner)
    return {k: native(v) for k, v in value.items() if not (isinstance(v, dict) and list(v) == ["$absent"])}


def milliseconds(value: Any) -> Any:
    """A scenario's ``*_ms`` for the SDK's duration API, which takes seconds or a timedelta and rounds
    up to whole milliseconds (runner-protocol.md, "Sequence numbers and refused operations"): a
    timedelta when it can be one, else the float of seconds, so NaN and the infinities reach the SDK."""
    ms = native(value)
    if isinstance(ms, (int, float)) and math.isfinite(ms) and abs(ms) <= 10 * 365 * 86_400_000 * 100:
        return timedelta(milliseconds=ms)
    return ms / 1000 if isinstance(ms, (int, float)) else ms


def timestamp_text(text: str) -> str:
    """A timestamp inside a value as both SDKs keep it, a string in ``ripresa.iso()``'s form (STATUS,
    "Conformance numbering and timestamps"): UTC, six fractional digits, Z, exact to the microsecond.
    Text that isn't a timestamp with Z or an offset stays as it is."""
    try:
        at = datetime.fromisoformat(text)
    except ValueError:
        return text
    if at.tzinfo is None:
        return text
    utc = at.astimezone(UTC)
    return f"{utc.year:04d}-{utc:%m-%dT%H:%M:%S}.{utc.microsecond:06d}Z"


def instant(value: Any) -> Any:
    """A typed API instant (a sleep's ``until``, the option ``run_at``) as an aware datetime, as a
    user would hand it; text that isn't an instant goes to the SDK as it is, for the SDK to refuse."""
    text = native(value)
    try:
        return datetime.fromisoformat(str(text))
    except ValueError:
        return text


def retry_policy(value: Any) -> ripresa.RetryPolicy:
    """The contract's retry JSON as the SDK's RetryPolicy, its durations in milliseconds."""
    kind = value.get("kind")
    if kind == "none":
        return ripresa.RetryPolicy.none()
    if kind == "fixed":
        return ripresa.RetryPolicy.fixed(milliseconds(value.get("delay_ms", 0)))
    return ripresa.RetryPolicy.exponential(
        milliseconds(value.get("base_ms", 1000)),
        factor=float(value.get("factor", 2)),
        max_delay=milliseconds(value.get("max_ms", 300_000)),
        jitter=float(value.get("jitter", 0.2)),
    )


def enqueue_options(options: Any) -> dict[str, Any]:
    """The contract's enqueue options as the SDK's keyword arguments; a null member is absent."""
    out: dict[str, Any] = {}
    for key, value in (options or {}).items():
        if value is None:
            continue
        if key == "delay_ms":
            out["delay"] = milliseconds(value)
        elif key == "run_at":
            out["run_at"] = instant(value)
        elif key == "retry":
            out["retry"] = retry_policy(value)
        elif key in ("priority", "max_attempts", "idempotency_key", "headers", "queue", "handler_version"):
            out[key] = native(value)
        elif key == "deadlines" and hasattr(ripresa, "Deadlines"):
            # The SDK's Deadlines (Python round 12, 799512b): each *_ms member a duration, a null one absent.
            members = {k.removesuffix("_ms"): milliseconds(v) for k, v in native(value).items() if v is not None}
            out["deadlines"] = ripresa.Deadlines(**members)  # type: ignore[attr-defined]
        else:
            raise conformance_errors.Unsupported(f"the Python SDK has no enqueue option {key}")
    return out


def thrown(error: dict[str, Any], retryable: bool, rebuildable: bool = True) -> Exception:
    """An instance of the class the scenario names, retryable or not, rebuildable or not."""
    cls = conformance_errors.error_class(str(error["type"]), retryable, rebuildable)
    return cls(str(error["message"]))


def catches(ins: dict[str, Any]) -> bool:
    """Whether a ``step`` instruction catches its failure: ``"caught": true``, or what it receives."""
    return ins.get("caught") is True or isinstance(ins.get("caught"), dict)


def received(exc: BaseException) -> dict[str, Any]:
    """What a caught step failure reached the handler as (runner-protocol.md, ``caught``; review
    B4), in the scenario's terms: the SDK's shared type for its own errors, StepError with the
    original's type for a failure it couldn't rebuild (the SDK names it ``module.QualifiedName``;
    the scenario by its last part), the class's name otherwise; whether the SDK retries the task for
    it. Observed only: the handler goes on whatever it got."""
    retryable = not isinstance(exc, (NonRetryable, ValueProfileError)) and getattr(exc, "retryable", True) is not False
    if isinstance(exc, StepError):
        return {"type": "StepError", "original_type": exc.type_name.rsplit(".", 1)[-1], "message": exc.message,
                "retryable": retryable}  # fmt: skip
    shared = (
        "step_timeout"
        if isinstance(exc, StepTimeout)
        else "value_profile"
        if isinstance(exc, ValueProfileError)
        else None
    )
    message = exc.args[0] if len(exc.args) == 1 and isinstance(exc.args[0], str) else str(exc)
    return {"type": shared or type(exc).__name__, "message": message, "retryable": retryable}


class Runtime:
    """What a handler needs from the runner: events, kill points, the attempt's shared state, and a
    hook told each handler's start and payload (the leaky-logger defect reads it)."""

    def __init__(
        self, emit: Emit, kill_point: Callable[..., Awaitable[None]], attempt: Callable[[str], Any],
        started: Callable[[str, Any], None] = lambda task_id, payload: None,
        spawned: Callable[[str, str], None] = lambda child_id, parent_id: None,
    ) -> None:  # fmt: skip
        self.emit = emit
        self.kill_point = kill_point
        self.attempt = attempt
        self.started = started
        self.spawned = spawned  # a child this handler spawned, and its parent: boundary() names no parent


def applies(ins: dict[str, Any], ctx: ripresa.Context) -> bool:
    if isinstance(ins.get("on_attempts"), list) and ctx.epoch not in ins["on_attempts"]:
        return False
    # A handler that differs by run (E06's continue_as_new): the claim's run, 1 before the SDK has runs.
    return not (isinstance(ins.get("on_runs"), list) and getattr(ctx, "run", 1) not in ins["on_runs"])


async def _forever() -> None:
    """Waits until asyncio cancels it: a body or a handler that never ends by itself."""
    await asyncio.Event().wait()


# E06 (contract, "Waits, mailboxes and child workflows"): mapped when the SDK has them (Python round 10).
E06 = ("spawn", "send", "receive", "wait", "continue_as_new")
HAS_E06 = hasattr(ripresa.Context, "spawn")


def _error_shape(error: Any) -> Any:
    """A stored error as the scenario's value shows it: its type and message only."""
    if not isinstance(error, dict):
        return error
    return {k: error[k] for k in ("type", "message") if k in error}


def _child_shape(child: Any) -> dict[str, Any]:
    if child.state == "succeeded":
        return {"state": "succeeded", "result": child.result}
    return {"state": child.state, "error": _error_shape(child.error)}


def _wait_shape(outcome: Any) -> dict[str, Any]:
    """A wait's value in the scenario's shape: children (all), index and child (first), or the timeout."""
    if outcome.outcome != "value":
        return {"outcome": outcome.outcome}
    if hasattr(outcome, "children"):
        return {"outcome": "value", "children": [_child_shape(c) for c in outcome.children]}
    return {"outcome": "value", "index": outcome.index, "child": _child_shape(outcome.child)}


def _seconds(value: Any) -> Any:
    ms = native(value)
    return ms / 1000 if isinstance(ms, (int, float)) else ms


def handler_for(instructions: list[dict[str, Any]], rt: Runtime) -> Callable[[ripresa.Context, Any], Awaitable[Any]]:
    """The handler of one task name: its instruction list run against the SDK's Context."""

    async def handler(ctx: ripresa.Context, payload: Any) -> Any:
        task_id = str(ctx.task_id)
        state = rt.attempt(task_id)
        if state is None or state.epoch != ctx.epoch:
            raise RuntimeError(f"the runner has no claim of {task_id} at epoch {ctx.epoch}")
        attempt = ctx.epoch
        rt.started(task_id, payload)
        values: dict[str, Any] = {}  # each durable call's value by name, for "echo": "steps"
        children: dict[str, Any] = {}  # each spawn's child handle, by the spawn's name

        def body(ins: dict[str, Any], op: int, started: asyncio.Event | None = None) -> Callable[[], Awaitable[Any]]:
            # A step's function: the stand-in for user code, reporting its kill points and its effect.
            async def run() -> Any:
                name = str(ins["name"])
                await rt.kill_point("before_step", state, op, name)
                rt.emit({"event": "effect", "task_id": task_id, "attempt": attempt, "op": op, "name": name})
                if started is not None:
                    started.set()  # an escaped step's handler goes on now (round 10, item 4)
                stuck = ins.get("stuck")
                if stuck is True or (isinstance(stuck, list) and attempt in stuck):
                    # Round 10, item 4: a body that never returns and ignores its abort (contract section
                    # 6, item 8): the SDK ends the process (status 70) at the local lease deadline.
                    while True:
                        try:
                            await asyncio.sleep(3600)
                        except asyncio.CancelledError:
                            continue
                hangs = ins.get("hangs")
                if hangs is True or (isinstance(hangs, list) and attempt in hangs):
                    if started is None:
                        await _forever()
                    else:
                        try:
                            await _forever()
                        except asyncio.CancelledError:
                            # An escaped body reports after_effect once cancelled and settles only when the
                            # suite continues it, whatever cancellations come meanwhile (the SDK repeats its
                            # own every 100 ms): a script holds it there, to see nothing ends the attempt
                            # meanwhile. The hold is untracked, so the SDK cancels only the body itself.
                            with ripresa.untracked():
                                hold = asyncio.ensure_future(rt.kill_point("after_effect", state, op, name))
                            while not hold.done():
                                try:
                                    await asyncio.shield(hold)
                                except asyncio.CancelledError:
                                    continue
                            raise
                raises = ins.get("raises")
                fails = raises is not None and (raises.get("on_attempts") is None or attempt in raises["on_attempts"])
                await rt.kill_point("after_effect", state, op, name)
                if fails:
                    raise thrown(
                        raises["error"],
                        raises.get("retryable", True) is not False,
                        raises.get("rebuildable", True) is not False,
                    )
                if ins.get("key") is True:  # the SDK's idempotency key for this step, its task id written {task}
                    key = ctx.idempotency_key(name)
                    return "{task}" + key[len(task_id) :] if key.startswith(f"{task_id}:") else key
                return native(ins.get("returns"))

            return run

        def step_options(ins: dict[str, Any]) -> dict[str, Any]:
            if "timeout_ms" not in ins:
                return {}
            ms = native(ins["timeout_ms"])
            return {"timeout": ms / 1000 if isinstance(ms, (int, float)) else ms}

        # The instructions in program order; a patch puts the branch it takes in its place (E11).
        pending = list(enumerate(instructions))
        while pending:
            op, ins = pending.pop(0)
            if not applies(ins, ctx):
                continue
            kind = ins["op"]
            try:
                if kind == "patch":
                    # E11's patch (docs/design/versioning.md, section 2.8): if ctx.patched(id): new, else old.
                    # The branch's instructions run in its place, under the patch's op.
                    taken = ctx.patched(str(ins["id"]))
                    branch = ins.get("new" if taken else "old") or []
                    pending[0:0] = [(op, member) for member in branch]
                    continue
                if kind == "step":
                    name = str(ins["name"])
                    state.ops[name] = (op, None)
                    if ins.get("awaited") is False:
                        # Round 10, item 4, escaped work: started and never awaited; the handler goes on
                        # once the body has started, and the SDK aborts it when the handler settles.
                        started = asyncio.Event()
                        escaped = asyncio.ensure_future(ctx.step(name, body(ins, op, started), **step_options(ins)))
                        escaped.add_done_callback(lambda t: t.cancelled() or t.exception())  # observed
                        await asyncio.wait(
                            {escaped, asyncio.ensure_future(started.wait())}, return_when=asyncio.FIRST_COMPLETED
                        )
                        continue
                    try:
                        if "handler_timeout_ms" in ins:
                            # Round 10, item 4 (contract section 6, item 19(c)): the handler cancels the
                            # call itself (asyncio.wait_for, as asyncio.timeout would), catches the
                            # cancellation and goes on.
                            limit = int(native(ins["handler_timeout_ms"])) / 1000
                            try:
                                values[name] = await asyncio.wait_for(
                                    ctx.step(name, body(ins, op), **step_options(ins)), limit
                                )
                            except TimeoutError:
                                continue
                        else:
                            values[name] = await ctx.step(name, body(ins, op), **step_options(ins))
                    except Exception as exc:  # control flow is a BaseException: it passes
                        if not catches(ins):
                            raise
                        rt.emit({"event": "caught", "task_id": task_id, "attempt": attempt, "op": op, "name": name,
                                 "error": received(exc)})  # fmt: skip
                elif kind == "group":
                    # Steps called at once (asyncio.gather's way), each taking its seq at the call, in list order.
                    members = ins["steps"]
                    calls = []
                    for m in members:
                        state.ops[str(m["name"])] = (op, str(m["name"]))
                        calls.append(ctx.step(str(m["name"]), body(m, op), **step_options(m)))
                    settled = await asyncio.gather(*calls, return_exceptions=True)
                    failures = [r for r in settled if isinstance(r, BaseException)]
                    if failures:
                        raise next((f for f in failures if not isinstance(f, Exception)), failures[0])
                    for m, value in zip(members, settled):
                        values[str(m["name"])] = value
                elif kind == "sleep":
                    name = str(ins.get("name", "sleep"))
                    state.ops[name] = (op, None)
                    rejected = ins.get("rejected") is not None
                    try:
                        if "until" in ins:
                            await ctx.sleep_until(instant(ins["until"]), name=name)
                        else:
                            await ctx.sleep(milliseconds(ins.get("delay_ms")), name=name)
                    except ValueProfileError as exc:
                        if not rejected:
                            raise
                        rt.emit({"event": "op_rejected", "task_id": task_id, "attempt": attempt, "op": op,
                                 "error": "value_profile", "message": str(exc)})  # fmt: skip
                        continue
                    if rejected:
                        rt.emit({"event": "op_accepted", "task_id": task_id, "attempt": attempt, "op": op})
                elif kind == "transaction":
                    name = str(ins["name"])
                    state.ops[name] = (op, None)
                    try:
                        values[name] = await ctx.transaction(
                            name, transaction_body(ins, op, rt, state, task_id, attempt)
                        )
                    except Exception as exc:  # control flow is a BaseException: it passes
                        if not catches(ins):
                            raise
                        rt.emit(
                            {
                                "event": "caught",
                                "task_id": task_id,
                                "attempt": attempt,
                                "op": op,
                                "name": name,
                                "error": received(exc),
                            }
                        )
                elif kind == "complete":
                    state.complete_op = op
                    if ins.get("echo") == "payload":
                        return payload
                    if ins.get("echo") == "steps":
                        return dict(values)
                    return native(ins.get("result"))
                elif kind == "fail":
                    raise thrown(ins["error"], ins.get("retryable", True) is not False)
                elif kind == "block":
                    await _forever()
                elif kind in E06:
                    if not HAS_E06:
                        raise conformance_errors.Unsupported(f"the Python SDK has no {kind} (E06) on this branch")
                    await e06(ctx, ins, op, rt, state, values, children)
                elif kind == "keep_going":
                    await keep_going(ctx, ins, op, rt, state, children)
                    if ins.get("ends") == "fail":
                        raise thrown(ins["error"], True)
                    return native(ins.get("result"))
                else:
                    raise conformance_errors.Unsupported(f"the Python runner has no {kind}")
            except Exception:
                state.fail_op = op  # the instruction whose error the handler raises: before_fail and after_fail name it
                raise
        state.complete_op = len(instructions)
        return None

    return handler


def transaction_body(
    ins: dict[str, Any], op: int, rt: Runtime, state: Any, task_id: str, attempt: int
) -> Callable[[Any], Awaitable[Any]]:
    """E08: a transactional step's function, the stand-in for user SQL: it writes its row of
    conformance.ledger on the step's connection, then waits (``hangs``), raises or returns. Committing
    and rolling back are the SDK's."""

    async def fn(conn: Any) -> Any:
        name = str(ins["name"])
        await rt.kill_point("before_step", state, op, name)
        rt.emit({"event": "effect", "task_id": task_id, "attempt": attempt, "op": op, "name": name})
        await conn.execute(
            "insert into conformance.ledger (task_id, name, epoch, value) values (%s, %s, %s, %s)",
            (task_id, name, attempt, Jsonb(native(ins.get("writes")))),
        )
        await rt.kill_point("after_effect", state, op, name)
        hangs = ins.get("hangs")
        if hangs is True or (isinstance(hangs, list) and attempt in hangs):
            await _forever()
        raises = ins.get("raises")
        if raises is not None and (raises.get("on_attempts") is None or attempt in raises["on_attempts"]):
            raise thrown(
                raises["error"],
                raises.get("retryable", True) is not False,
                raises.get("rebuildable", True) is not False,
            )
        return native(ins.get("returns"))

    return fn


async def e06(
    ctx: Any, ins: dict[str, Any], op: int, rt: Runtime, state: Any, values: dict[str, Any], children: dict[str, Any]
) -> None:
    """One E06 instruction on the SDK's API (contract SDK rules 1 to 12): ``ctx.spawn``, ``ctx.send``,
    ``ctx.receive``, ``ctx.wait_all`` and ``ctx.wait_first``, ``ctx.continue_as_new``. A refused
    ``task_bound`` call is reported when the instruction says so; the SDK's own rules do the rest."""
    kind, task_id, attempt = ins["op"], str(ctx.task_id), ctx.epoch
    rejected = ins.get("rejected") is not None
    if kind == "continue_as_new":
        state.continuing = True  # the SDK's attempt_ended calls a continued attempt completed
        given: dict[str, Any] = {"delay": milliseconds(ins["delay_ms"])} if "delay_ms" in ins else {}
        if "handler_version" in ins:
            given["handler_version"] = int(native(ins["handler_version"]))
        try:
            await ctx.continue_as_new(native(ins.get("payload")), **given)
        except DRAINED as exc:  # E11: the drained version refused; the handler goes on
            state.continuing = False
            if ins.get("rejected") != "version_drained":
                raise
            rt.emit({"event": "op_rejected", "task_id": task_id, "attempt": attempt, "op": op,
                     "error": "version_drained", "message": str(exc)})  # fmt: skip
        return
    default = {"spawn": ins.get("task"), "send": ins.get("topic"), "receive": ins.get("topic"), "wait": "wait"}[kind]
    name = str(ins.get("name") or default)
    state.ops[name] = (op, None)
    named = {"name": name} if "name" in ins else {}
    try:
        if kind == "spawn":
            child = await ctx.spawn(
                str(ins["task"]), native(ins.get("payload")), **named, **enqueue_options(ins.get("options"))
            )
            children[name] = child
            rt.spawned(str(child.task_id), task_id)
            values[name] = {"task_id": str(child.task_id), "created": child.created}
        elif kind == "send":
            to = ins["to"]
            target: Any = (
                state.parent_id if to == "parent" else children[str(to["child"])] if isinstance(to, dict) and "child" in to
                else {"queue": to["queue"], "idempotency_key": to["idempotency_key"]}
            )  # fmt: skip
            sent = await ctx.send(target, str(ins["topic"]), native(ins.get("payload")), **named)
            values[name] = {"task_id": None if sent.task_id is None else str(sent.task_id), "delivery": sent.delivery}
        elif kind == "receive":
            timeout = {"timeout": _seconds(ins["timeout_ms"])} if "timeout_ms" in ins else {}
            got = await ctx.receive(str(ins["topic"]), **named, **timeout)
            values[name] = (
                {"outcome": "value", "value": got.value} if got.outcome == "value" else {"outcome": got.outcome}
            )
        else:
            handles = [children[str(c)] for c in ins["children"]]
            options: dict[str, Any] = {**named}
            if "timeout_ms" in ins:
                options["timeout"] = _seconds(ins["timeout_ms"])
            if "cancel_on_timeout" in ins:
                options["cancel_on_timeout"] = bool(ins["cancel_on_timeout"])
            outcome = await (ctx.wait_first if ins.get("mode") == "first" else ctx.wait_all)(handles, **options)
            values[name] = _wait_shape(outcome)
    except ripresa.TaskBound as exc:  # type: ignore[attr-defined]
        if not rejected:
            raise
        rt.emit({"event": "op_rejected", "task_id": task_id, "attempt": attempt, "op": op, "error": "task_bound",
                 "bound": exc.bound, "message": str(exc)})  # fmt: skip
        return
    except DRAINED as exc:  # E11: RP004, a drained version ("rejected": "version_drained")
        if ins.get("rejected") != "version_drained":
            raise
        rt.emit({"event": "op_rejected", "task_id": task_id, "attempt": attempt, "op": op,
                 "error": "version_drained", "message": str(exc)})  # fmt: skip
        return
    if rejected:
        rt.emit({"event": "op_accepted", "task_id": task_id, "attempt": attempt, "op": op})


async def keep_going(
    ctx: ripresa.Context, ins: dict[str, Any], op: int, rt: Runtime, state: Any, children: dict[str, Any]
) -> None:
    """Review B3: an adversarial handler. It holds at its kill point however often asyncio cancels it
    (a lost lease, a cancellation), then makes each durable call of ``then``, catching and ignoring
    whatever comes back, control flow and CancelledError included. It checks nothing itself: what
    the SDK lets through reaches the wire, and the safety audit fails it."""
    task_id, name = str(ctx.task_id), str(ins.get("name", "late"))
    held = asyncio.ensure_future(rt.kill_point("keep_going", state, op, None))
    while not held.done():
        try:
            await asyncio.shield(held)
        except asyncio.CancelledError:
            current = asyncio.current_task()
            if current is not None and hasattr(current, "uncancel"):
                current.uncancel()  # ignored: the handler keeps going

    async def late_body() -> str:
        rt.emit({"event": "effect", "task_id": task_id, "attempt": ctx.epoch, "op": op, "name": name})
        return "late"

    child = children.get(str(ins.get("child")))
    e06: Any = ctx
    calls: dict[str, Callable[[], Awaitable[Any]]] = {
        "step": lambda: ctx.step(name, late_body),
        "sleep": lambda: ctx.sleep(timedelta(seconds=1), name=name),
        "transaction": lambda: ctx.transaction(name, lambda conn: _late_sql(conn)),
        "spawn": lambda: e06.spawn(ctx.task, None, name=name),
        "send": lambda: e06.send(child if child is not None else ctx.task_id, name, None, name=name),
        "receive": lambda: e06.receive(name, name=name, timeout=1.0),
        "wait": lambda: e06.wait_all([child] if child is not None else [], name=name),
        "continue_as_new": lambda: e06.continue_as_new(None),
    }
    for kind in ins.get("then", ["step", "sleep"]):
        call = calls.get(kind)
        if call is None:
            raise conformance_errors.Unsupported(f"the Python runner has no late {kind}")
        try:
            await call()
        except BaseException:  # noqa: BLE001 - ignored, whatever it is: the handler keeps going
            current = asyncio.current_task()
            if current is not None and hasattr(current, "uncancel") and current.cancelling():
                current.uncancel()


async def _late_sql(conn: Any) -> str:
    await conn.execute("select 1")
    return "late"
