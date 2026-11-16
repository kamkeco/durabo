"""The durable API handlers use: ``Context`` for async handlers, ``SyncContext`` for sync ones.

Every durable call takes the next sequence number in program order, synchronously when it is made:
``ctx.step(...)`` checks its arguments, reserves its number and returns a coroutine, so whatever
order coroutines are scheduled in, the numbers follow the calls. On replay it returns the
checkpointed value without running anything; otherwise it runs, checkpoints, and returns the value
*decoded from the checkpoint*, so a first run and a replay see exactly the same thing.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import contextvars
import inspect
import logging
import random
import time
import uuid
from collections.abc import Awaitable, Callable, Coroutine, Generator, Sequence
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, NamedTuple, NoReturn, TypeVar, cast, overload

import psycopg
from psycopg import IsolationLevel
from psycopg.types.json import Jsonb

from ._codec import JSON, callable_result_type, decode, encode
from ._conn import log
from ._errors import (
    CodecError,
    NonRetryable,
    RipresaError,
    StepTimeout,
    Suspended,
    ValueProfileError,
    WaitCancelled,
    WorkerStopping,
)
from ._failure import describe
from ._lease import Work
from ._otel import Attrs, Span, send_attrs, sent, task_attrs
from ._otel import current as current_span
from ._otel import op_name as span_name
from ._profile import RetryPolicy, check_int, check_text, check_timestamp, duration_ms
from ._run import Run
from ._sql import RECEIVE, SEND_DURABLE, SPAWN, WAIT_TASKS
from ._stepfail import deliver, rebuild
from ._transaction import Isolation, guarded, isolation_level, transact_sync
from ._waits import (
    AllDone,
    Child,
    ChildOutcome,
    FirstDone,
    Received,
    SendResult,
    SpawnRequest,
    TimedOut,
    child_ids,
    child_outcome,
    child_wait,
    message_json,
    profile_problem,
    row_problem,
    spawn_request,
    stored_child,
    stored_send,
    target_json,
    wait_outcome,
)
from ._work import adopt, current, enter

if TYPE_CHECKING:
    from ._task import Task

T = TypeVar("T")
R = TypeVar("R")
wlog = log.getChild("worker")
_NOT_RETRIED = (NonRetryable, ValueProfileError, CodecError)
# The step whose function runs in this context: its run, number and name.
_current_step: contextvars.ContextVar[tuple[Run, int, str] | None] = contextvars.ContextVar(
    "ripresa_step", default=None
)
RESERVED_PREFIX = "ripresa:"
"""Step names starting with this are the SDK's own checkpoints (``ripresa:race``)."""
RACE = "ripresa:race"
"""The step checkpoint ``ctx.race`` writes: ``{"ok": index of the winner}``."""
STARTED = "ripresa:started"
"""The step checkpoint a step with a reconcile function writes at its sequence number + 1 before its
function first runs: ``{"ok": {"step": its name, "epoch": the attempt's}}``."""
_DEFAULT_RETRY = RetryPolicy.exponential(1.0, max_delay=60.0)
_NOT_ENVELOPE = 'not a step envelope: expected {"ok": value} or {"error": error object}'


def _positive(value: object) -> bool:
    """An int or a float above 0, not a bool (NaN isn't); compared, never converted."""
    return not isinstance(value, bool) and isinstance(value, (int, float)) and value > 0


def _envelope(value: JSON) -> tuple[str, JSON]:
    """Which side of a step envelope ``value`` is ("ok" or "error") and what it holds; ("", None)
    when it isn't one."""
    if isinstance(value, dict):
        envelope = cast("dict[str, JSON]", value)
        if len(envelope) == 1 and "ok" in envelope:
            return "ok", envelope["ok"]
        if len(envelope) == 1 and isinstance(envelope.get("error"), dict):
            return "error", envelope["error"]
    return "", None


class FencingToken(NamedTuple):
    """Who may act for a task: its id and the epoch of the attempt. An external system that keeps,
    per task id, the highest epoch it has seen and refuses anything older fences out an attempt
    that outlived its lease. Its string form is ``"<task_id>:<epoch>"``."""

    task_id: uuid.UUID
    epoch: int

    def __str__(self) -> str:
        return f"{self.task_id}:{self.epoch}"


class _Base:
    def __init__(self, run: Run) -> None:
        self._run = run

    @property
    def task_id(self) -> uuid.UUID:
        return self._run.claimed.task_id

    @property
    def task(self) -> str:
        return self._run.claimed.task

    @property
    def queue(self) -> str:
        return self._run.claimed.queue

    @property
    def epoch(self) -> int:
        """The claim number: 1 for the first attempt, and the fencing token."""
        return self._run.claimed.epoch

    @property
    def fencing_token(self) -> FencingToken:
        """The task id and this attempt's epoch, for external systems that can fence writes."""
        return FencingToken(self._run.claimed.task_id, self._run.claimed.epoch)

    @property
    def failures(self) -> int:
        """Failed attempts so far, since the last ``resume`` or ``continue_as_new``. A lost lease is
        charged to the task's recovery budget instead, never here (revised OI-14)."""
        return self._run.claimed.failures

    @property
    def run(self) -> int:
        """The task's run: 1, and one more each time it continues as new (``continue_as_new``).
        Retries, lost leases and ``resume`` keep it."""
        return self._run.claimed.run

    @property
    def headers(self) -> dict[str, str]:
        headers = self._run.claimed.headers
        return dict(cast("dict[str, str]", headers)) if isinstance(headers, dict) else {}

    @property
    def lease_valid(self) -> bool:
        """False once this attempt may no longer act: the lease is lost or about to be, the task
        is being cancelled, the run suspended, or the worker is stopping."""
        return self._run.halt is None and self._run.lease.state() is None

    def ensure_lease(self) -> None:
        """Raises ``LeaseLost`` (or the run's other control flow) unless this attempt still holds
        its lease by the local deadline. Call it right before an external side effect: after a
        pause (SIGSTOP, a GC stall, a partition) it fails before the effect, not after."""
        self._run.check()

    def idempotency_key(self, step: str) -> str:
        """The key to pass to a payment, email or any other external API that deduplicates by key,
        for the side effect of step ``step``: ``{task_id}:{seq}:{step}`` in the task's first run and
        ``{task_id}:r{run}:{seq}:{step}`` from its second (core contract, section 6, item 20), where
        ``seq`` is the step's sequence number and ``run`` the task's (``ctx.run``): a run after
        ``continue_as_new`` numbers its calls from 0 again, and never gets an earlier run's key. It
        is the same in every attempt of the task (the step's sequence number
        follows program order) and in the step's function and its ``reconcile`` function alike,
        and differs between repeated steps of the same name, so a retried attempt asks the API for
        the effect it may already have made instead of making it twice. Inside the step's function
        it uses that step's number; outside, the number the next durable call takes, so call it
        right before ``ctx.step`` (or inside the function).

        The engine makes effects inside the database exactly once (``ctx.transaction``); effects
        outside it are at least once, and this key (with ``reconcile``) is how they become
        effectively once."""
        current = _current_step.get()
        inside = current is not None and current[0] is self._run and current[2] == step
        seq = current[1] if current is not None and inside else self._run.seq
        run = self._run.claimed.run
        return f"{self.task_id}:r{run}:{seq}:{step}" if run > 1 else f"{self.task_id}:{seq}:{step}"

    def patched(self, change_id: str) -> bool:
        """Whether this run takes the change ``change_id``, made in place in deployed code
        (docs/design/versioning.md, section 2.1): ``if ctx.patched("charge-in-cents"): <new code>
        else: <old code>``. Synchronous, so it can sit in an ``if``. A run that had already passed
        this point before the change was deployed answers False on every replay and keeps the old
        path; a new run, or one that hadn't reached it, answers True, and the SDK records the change
        for the run before its next durable call, so every replay answers True again. The first
        call of an id decides for the run. Taking a patch takes no sequence number: patches can be
        added, nested and retired freely (delete the call and the old branch once no live task can
        still need the old path; never reuse an id). ``change_id`` follows the queue-name rule;
        ids starting ``ripresa:`` are the SDK's. Like every durable call, refused inside a step's
        function."""
        self._outside_step("ctx.patched")
        return self._run.patched(change_id)

    def _outside_step(self, what: str) -> None:
        """Durable calls belong to the handler: one made inside a step's function is refused before
        it takes a number, since a replay returns the step's checkpoint without running it."""
        current = _current_step.get()
        if current is not None and current[0] is self._run:
            raise RipresaError(
                f"{what} can't be called inside the function of step {current[2]!r}: durable calls belong to the"
                " handler, and a replay returns the step's checkpoint without running its function"
            )

    def _step_args(
        self,
        name: str,
        max_attempts: int,
        reconcile: object = None,
        what: str = "step",
        timeout: object = None,
        retry: object = None,
    ) -> float | None:
        """A step's or a transaction's arguments, checked before it takes a sequence number, so a
        refused call takes none: its name, ``max_attempts``, ``reconcile``, ``retry`` (a
        ``RetryPolicy`` whose every member the engine would take) and ``timeout``, positive seconds
        (an int or a float, not a bool) or a positive timedelta, or None (Astra's audit, PYA-S2).
        Returns the timeout in whole milliseconds, a fraction rounded up as every duration's is
        (round 12): a 1.5 ms timedelta is 2 ms. Its range is checked before any conversion, so a
        huge one is refused naming it, never an ``OverflowError`` (PY12-S2)."""
        self._outside_step(f"ctx.{what}")
        check_text(f"{what} name", name, 255)
        if name.startswith(RESERVED_PREFIX):
            raise ValueProfileError(f"{what} name", f"names starting with {RESERVED_PREFIX!r} are reserved for the SDK")
        check_int("max_attempts", max_attempts, 1, 1000)
        if reconcile is not None and not callable(reconcile):
            raise ValueProfileError("reconcile", "must be a function")
        if retry is not None:
            if not isinstance(retry, RetryPolicy):
                raise ValueProfileError("retry", "must be a RetryPolicy")
            retry.to_json("retry")  # refuses what the engine would, naming the member
        if timeout is None:
            return None
        positive = timeout > timedelta(0) if isinstance(timeout, timedelta) else _positive(timeout)
        if not positive:
            raise ValueProfileError("timeout", "must be a positive number of seconds or timedelta, or None for none")
        return duration_ms("timeout", cast("float | timedelta", timeout)) / 1000

    def _transaction_args(
        self,
        name: str,
        max_attempts: int,
        connection: object,
        cls: type,
        isolation: object,
        timeout: object,
        retry: object = None,
    ) -> tuple[IsolationLevel, float | None]:
        rounded = self._step_args(name, max_attempts, what="transaction", timeout=timeout, retry=retry)
        if connection is not None and not isinstance(connection, cls):
            raise TypeError(f"ctx.transaction: connection must be a {cls.__module__}.{cls.__qualname__}")
        return isolation_level(isolation), rounded

    async def _started(self, seq: int, name: str) -> bool:
        """For a step with a reconcile function, whose started marker is at ``seq + 1``: True when an
        earlier try started it (the marker is there). Replayed once, like any checkpoint."""
        run = self._run
        found = await run.lookup(seq + 1, "step", STARTED)
        if found is None:
            return False
        outcome, inner = _envelope(found.value)
        if outcome != "ok" or not isinstance(inner, dict) or cast("dict[str, JSON]", inner).get("step") != name:
            note = f"the started marker at seq {seq + 1} isn't step {name!r}'s"
            await run.diverged(seq + 1, "step", STARTED, {"kind": "step", "name": STARTED, "note": note})
        return True

    def _marker(self, name: str) -> JSON:
        return {"ok": {"step": name, "epoch": self._run.claimed.epoch}}

    def _retrying(self, name: str, attempt: int, max_attempts: int, exc: Exception, policy: RetryPolicy) -> float:
        delay = policy.delay_for(attempt, random.random())
        self._run.lease.log(
            logging.WARNING,
            "task %s: step %r failed (attempt %d of %d): %s; retrying in %.2f s",
            self.task_id, name, attempt, max_attempts, describe(exc), delay,
        )  # fmt: skip
        return delay

    # -- spans (docs/design/observability.md, 2.6) ----------------------------------------------------

    @contextlib.contextmanager
    def _span(
        self, kind: str, name: str, seq: int, more: Callable[[], Attrs] | None = None, title: str | None = None
    ) -> Generator[Span]:
        """A durable call's span, ``{kind} {name}`` (or ``title``), a child of the current span: the
        attempt's, or the enclosing call's; and its time in ``ripresa.step.duration``, by kind and
        outcome (``succeeded``, ``replayed``, ``failed``, ``suspended``, ``aborted``)."""
        run = self._run
        claimed = run.claimed
        telemetry = run.rt.telemetry

        def attributes() -> Attrs:
            out = task_attrs(claimed.queue, claimed.task, claimed.handler_version, claimed.task_id)
            out["ripresa.step.seq"] = seq
            if more is not None:
                out.update(more())
            return out

        started = time.monotonic()
        outcome = "aborted"
        try:
            with telemetry.span(title or f"{kind} {name}", "internal", attributes) as span:
                yield span
            outcome = "replayed" if seq in run.replayed else "succeeded"
        except Exception:
            outcome = "failed"
            raise
        except Suspended:
            outcome = "suspended"
            raise
        finally:
            if telemetry.meter is not None:
                measured = {
                    "ripresa.task.name": claimed.task,
                    "ripresa.step.kind": kind,
                    "ripresa.step.outcome": outcome,
                }
                telemetry.timed("step", time.monotonic() - started, measured)

    @contextlib.contextmanager
    def _transaction_span(self, name: str, seq: int, level: IsolationLevel) -> Generator[None]:
        """A transactional step's span, with its isolation and whether it committed."""
        isolation = level.name.lower().replace("_", " ")
        with self._span("transaction", name, seq, lambda: {"ripresa.transaction.isolation": isolation}) as span:
            try:
                yield
            except Exception:
                span.set("ripresa.transaction.outcome", "rolled_back")
                raise
            span.set("ripresa.transaction.outcome", "committed")

    # -- waits, mailboxes and child workflows (E06): the calls' bodies, on the worker's loop -------

    def _wait_args(self, timeout: float | timedelta | None) -> int | None:
        return None if timeout is None else duration_ms("timeout", timeout)

    async def _spawn(self, seq: int, name: str, request: SpawnRequest) -> Child[Any]:
        """A spawn's ``send`` span is the child's producer span: its context goes into the child's
        headers, and the child's attempts are its children. One answered from its checkpoint enqueues
        nothing and makes no span: the child keeps pointing at the original one."""
        run = self._run
        found = await run.lookup(seq, "spawn", name)
        if found is None:
            tel = run.rt.telemetry
            queue = str(request.options.get("queue") or run.claimed.queue)
            key = [(queue, request.task, cast("int", request.options.get("handler_version", 1)))]
            with tel.span(f"send {queue}", "producer", lambda: send_attrs(key)) as span:
                options = request.options
                if tel.tracer is not None:
                    given = cast("dict[str, str] | None", options.get("headers"))
                    headers = tel.inject(given, queue, request.task)
                    if headers:
                        options = {**options, "headers": cast("JSON", headers)}
                args = (request.task, Jsonb(request.payload), Jsonb(options))
                row = await run.op(SPAWN, args, seq, "spawn", name)
                sent(span, [{"task_id": row["child_id"], "created": row["created"]}])
            return Child(row["child_id"], bool(row["created"]), request.result_type, run.rt.app)
        stored = stored_child(found.value)
        if stored is None:
            not_spawn = CodecError('not {"task_id": a task id, "created": a boolean}')
            await run.undecodable(f"checkpoint {seq} (spawn {name!r})", not_spawn)
        return Child(stored[0], stored[1], request.result_type, run.rt.app)

    async def _send(self, seq: int, name: str, target: JSON, topic: str, body: JSON) -> SendResult:
        with self._span("message", name, seq, title=span_name("message", name, topic)):
            return await self._send_at(seq, name, target, topic, body)

    async def _send_at(self, seq: int, name: str, target: JSON, topic: str, body: JSON) -> SendResult:
        run = self._run
        found = await run.lookup(seq, "send", name)
        current_span().set("ripresa.step.replayed", found is not None)
        if found is not None:
            value = found.value
        else:
            value = (await run.op(SEND_DURABLE, (Jsonb(target), topic, Jsonb(body)), seq, "send", name)).get("value")
        result = stored_send(value)
        if result is None:
            not_send = CodecError('not {"task_id": a task id or null, "delivery": a delivery status}')
            await run.undecodable(f"checkpoint {seq} (send {name!r})", not_send)
        return result

    async def _receive(
        self, seq: int, name: str, topic: str, timeout_ms: int | None, returns: Any, line: frozenset[Work] | None
    ) -> Received[Any] | TimedOut:
        title = span_name("receive", name, topic)
        with self._span("receive", name, seq, lambda: {"ripresa.wait.topic": topic}, title=title):
            return await self._receive_at(seq, name, topic, timeout_ms, returns, line)

    async def _receive_at(
        self, seq: int, name: str, topic: str, timeout_ms: int | None, returns: Any, line: frozenset[Work] | None
    ) -> Received[Any] | TimedOut:
        run = self._run
        found = await run.lookup(seq, "receive", name)
        current_span().set("ripresa.step.replayed", found is not None)
        if found is not None:
            stored = found.value
        else:
            stored = await run.wait(
                RECEIVE, (topic, timeout_ms), seq, "receive", name, _line() if line is None else line
            )
        got, value = await self._outcome(seq, "receive", name, stored, timeout_ms)
        if not got:
            return TimedOut()
        try:
            value = run.codec.open(value, f"receive {name!r}")  # the sender's encryption, when it encrypts
            if returns is not None:
                value = decode(value, returns, f"receive {name!r}")
        except CodecError as exc:
            await run.undecodable(f"checkpoint {seq} (receive {name!r})", exc)
        return Received(value)

    async def _wait_children(
        self,
        seq: int,
        mode: str,
        name: str,
        children: Sequence[Child[Any]],
        ids: list[uuid.UUID],
        timeout_ms: int | None,
        cancel: bool,
        line: frozenset[Work] | None,
    ) -> AllDone[Any] | FirstDone[Any] | TimedOut:
        more: Callable[[], Attrs] = lambda: {"ripresa.wait.mode": mode, "ripresa.wait.children": len(ids)}
        with self._span("wait", name, seq, more):
            return await self._wait_children_at(seq, mode, name, children, ids, timeout_ms, cancel, line)

    async def _wait_children_at(
        self,
        seq: int,
        mode: str,
        name: str,
        children: Sequence[Child[Any]],
        ids: list[uuid.UUID],
        timeout_ms: int | None,
        cancel: bool,
        line: frozenset[Work] | None,
    ) -> AllDone[Any] | FirstDone[Any] | TimedOut:
        run = self._run
        found = await run.lookup(seq, "wait", name)
        current_span().set("ripresa.step.replayed", found is not None)
        if found is not None:
            stored = found.value
        else:
            args = (ids, mode, timeout_ms, Jsonb({"cancel_on_timeout": cancel}))
            stored = await run.wait(WAIT_TASKS, args, seq, "wait", name, _line() if line is None else line)
        got, value = await self._outcome(seq, "wait", name, stored, timeout_ms)
        if not got:
            return TimedOut()
        where = f"checkpoint {seq} (wait {name!r})"
        what = child_wait(value)
        if what is None:
            not_wait = CodecError(
                'not a child wait\'s value: {"mode": "all", "count"} or {"mode": "first", "count": 1, "index"}'
            )
            await run.undecodable(where, not_wait)
        recorded, count, index = what

        def differs(note: str) -> dict[str, Any]:
            return {"kind": "wait", "name": name, "note": note}

        if recorded != mode:
            await run.diverged(
                seq, "wait", name, differs(f"the history waited for {recorded} of its children, the code for {mode}")
            )
        if (mode == "all" and count != len(ids)) or (mode == "first" and index >= len(ids)):
            recorded_as = f"{count} children" if mode == "all" else f"child {index} as the first"
            await run.diverged(
                seq, "wait", name, differs(f"the history recorded {recorded_as}, the code waits for {len(ids)}")
            )
        results = f"results of the child wait at seq {seq}"
        rows = await run.wait_rows(seq, index - 1, count, f"wait {name!r}")
        positions = [row.get("idx") for row in rows]
        if positions != (list(range(count)) if mode == "all" else [index]):
            await run.undecodable(results, CodecError(f"not {count} rows from position {index} on"))
        outcomes: list[ChildOutcome[Any]] = []
        for row in rows:
            at = int(row["idx"])
            problem = row_problem(row)  # read defensively before anything of it reaches the handler (PYA-B2)
            if problem is not None:
                await run.undecodable(results, CodecError(problem))
            if row.get("task_id") != ids[at]:
                note = f"the history recorded task {row.get('task_id')} at position {at}, the code passes {ids[at]}"
                await run.diverged(seq, "wait", name, differs(note))
            try:
                child = child_outcome(row, children[at].result_type, run.codec)
            except CodecError as exc:
                await run.undecodable(results, exc)
            if child is None:
                await run.undecodable(
                    results, CodecError(f"position {at} isn't a final state with its result or error")
                )
            outcomes.append(child)
        return AllDone(outcomes) if mode == "all" else FirstDone(index, outcomes[0])

    async def _outcome(self, seq: int, kind: str, name: str, stored: JSON, timeout_ms: int | None) -> tuple[bool, JSON]:
        """A wait's outcome, from the engine or the history: ``(True, value)``, or ``(False, None)``
        for a timeout; a recorded cancellation raises ``WaitCancelled`` (E06 rule 10). A timeout the
        call didn't ask for is nondeterminism; anything else, undecodable (rule 3)."""
        run = self._run
        problem = profile_problem(stored, "outcome")  # from the history or the engine (PYA-B2)
        outcome = wait_outcome(stored) if problem is None else None
        if problem is not None:
            await run.undecodable(f"checkpoint {seq} ({kind} {name!r})", CodecError(problem))
        if outcome is None:
            not_outcome = CodecError(
                'not a wait outcome: {"outcome": "value", "value"}, {"outcome": "timeout"} or {"outcome": "cancelled"}'
            )
            await run.undecodable(f"checkpoint {seq} ({kind} {name!r})", not_outcome)
        state, value = outcome
        answer = {"value": "message" if kind == "receive" else "children"}.get(state, state)
        current_span().set("ripresa.wait.outcome", answer)  # message, children, timeout or cancelled
        if state == "cancelled":
            raise WaitCancelled(
                f"task {self.task_id}: {kind} {name!r} (seq {seq}) recorded the outcome cancelled: the task was"
                " cancelled while it waited"
            )
        if state == "timeout" and timeout_ms is None:
            note = "the history recorded a timeout, the code waits without one"
            await run.diverged(seq, kind, name, {"kind": kind, "name": name, "note": note})
        return state == "value", value

    def _continue_args(
        self, payload: object, handler_version: int | None, delay: float | timedelta | None
    ) -> tuple[JSON, dict[str, JSON]]:
        self._outside_step("ctx.continue_as_new")
        plain = self._run.codec.seal(encode(payload, "payload"), "payload")
        options: dict[str, JSON] = {}
        if handler_version is not None:
            options["handler_version"] = check_int("handler_version", handler_version, 1, 2_147_483_647)
        if delay is not None:
            options["delay_ms"] = duration_ms("delay", delay)
        return plain, options


class Context(_Base):
    """The durable API of an async handler."""

    @overload
    def step(
        self,
        name: str,
        fn: Callable[[], Awaitable[T]],
        *,
        max_attempts: int = 1,
        retry: RetryPolicy | None = None,
        timeout: float | timedelta | None = None,
        returns: Any = None,
        reconcile: Callable[[], Awaitable[T]] | None = None,
    ) -> Coroutine[Any, Any, T]: ...

    @overload
    def step(
        self,
        name: str,
        fn: Callable[[], T],
        *,
        max_attempts: int = 1,
        retry: RetryPolicy | None = None,
        timeout: float | timedelta | None = None,
        returns: Any = None,
        reconcile: Callable[[], T] | None = None,
    ) -> Coroutine[Any, Any, T]: ...

    def step(
        self,
        name: str,
        fn: Callable[[], Any],
        *,
        max_attempts: int = 1,
        retry: RetryPolicy | None = None,
        timeout: float | timedelta | None = None,
        returns: Any = None,
        reconcile: Callable[[], Any] | None = None,
    ) -> Coroutine[Any, Any, Any]:
        """Runs ``fn`` once and checkpoints its result; replays return the checkpoint.

        ``fn`` may be sync or async; sync code runs on the event loop, so use ``asyncio.to_thread``
        for blocking work. ``max_attempts`` retries in-process after ``retry`` delays (default
        exponential from 1 s). ``timeout`` (seconds) fails an attempt with ``StepTimeout``.
        ``returns`` is the type to decode the result into; by default the annotation of ``fn``.

        ``reconcile``, for an effect outside the database (a payment, an email): the step records
        that it started before ``fn`` runs, and once it has started without recording a result (the
        process died, the lease was lost, ``fn`` raised), every later try runs ``reconcile``
        instead of ``fn``, in a later attempt or in this one: it finds out what became of the effect,
        typically by asking the external API with ``ctx.idempotency_key(name)``, and returns the
        step's result (or makes the effect after all). Such a step takes two sequence numbers, its
        own and the next for the marker (core contract, "Transactional steps (E08)").

        The call itself checks its arguments and takes the step's sequence number, in program
        order; the coroutine it returns runs the step when awaited (or scheduled as a task).
        """
        timeout = self._step_args(name, max_attempts, reconcile, timeout=timeout, retry=retry)
        seq = self._run.reserve(1 if reconcile is None else 2)
        return self._run.register(
            self._step(seq, name, fn, max_attempts, retry, timeout, returns, reconcile), seq, f"step {name!r}"
        )

    async def _step(
        self,
        seq: int,
        name: str,
        fn: Callable[[], Any],
        max_attempts: int,
        retry: RetryPolicy | None,
        timeout: float | None,
        returns: Any,
        reconcile: Callable[[], Any] | None = None,
    ) -> Any:
        with self._span("step", name, seq):
            return await self._step_at(seq, name, fn, max_attempts, retry, timeout, returns, reconcile)

    async def _step_at(
        self,
        seq: int,
        name: str,
        fn: Callable[[], Any],
        max_attempts: int,
        retry: RetryPolicy | None,
        timeout: float | None,
        returns: Any,
        reconcile: Callable[[], Any] | None = None,
    ) -> Any:
        run = self._run
        found = await run.lookup(seq, "step", name)
        current_span().set("ripresa.step.replayed", found is not None)
        tp = returns if returns is not None else callable_result_type(fn)
        started = reconcile is not None and await self._started(seq, name)
        if found is not None:
            return await self._replay(seq, name, found.value, tp)
        if reconcile is not None:
            if started:
                fn = reconcile  # it started before and recorded no result: find out what became of it
            else:
                await run.store(seq + 1, "step", STARTED, self._marker(name))
        policy = retry or _DEFAULT_RETRY
        plain: JSON = None
        substitute: Exception | None = None
        token = _current_step.set((run, seq, name))
        try:
            try:
                attempt = 1
                while True:
                    run.check()
                    current_span().set("ripresa.step.retry", attempt)
                    try:
                        value = await _invoke(run, fn, timeout)
                        break
                    except _NOT_RETRIED:
                        raise
                    except Exception as exc:
                        if attempt >= max_attempts or policy.kind == "none":
                            raise
                        await asyncio.sleep(self._retrying(name, attempt, max_attempts, exc, policy))
                        attempt += 1
                        fn = reconcile or fn  # it has started: a retry reconciles
                plain = run.codec.step(value, f"step {name!r}")  # sealed, and checked inside {"ok": ...}
            except asyncio.CancelledError:
                run.cancelled(seq, f"step {name!r}", " while its function ran")
                raise
            except Exception as exc:
                delivered = run.step_failed(seq, name, exc)
                if delivered is exc:
                    raise
                substitute = delivered
        finally:
            _current_step.reset(token)
        if substitute is not None:
            deliver(substitute)  # with no context or cause, as on replay
        stored = await run.finish_step(seq, name, {"ok": plain})  # even if the attempt ends meanwhile
        return await self._replay(seq, name, stored, tp)

    async def _replay(self, seq: int, name: str, value: JSON, tp: Any, kind: str = "step") -> Any:
        """What a step's (or a transaction's) checkpoint says: the value of ``{"ok": value}``,
        decoded; the exception of ``{"error": error}``, raised again."""
        outcome, inner = _envelope(value)
        if outcome == "ok":
            try:
                return decode(self._run.codec.open(inner, f"{kind} {name!r}"), tp, f"{kind} {name!r}")
            except CodecError as exc:
                await self._run.undecodable(f"checkpoint {seq} ({kind} {name!r})", exc)
        if outcome == "error":
            failure = rebuild(cast("dict[str, JSON]", inner))
            if failure is not None:
                deliver(failure)
            await self._run.unreplayable(seq, name, inner, kind)
        await self._run.undecodable(f"checkpoint {seq} ({kind} {name!r})", CodecError(_NOT_ENVELOPE))

    @overload
    def transaction(
        self,
        name: str,
        fn: Callable[[psycopg.AsyncConnection[Any]], Awaitable[T]],
        *,
        connection: psycopg.AsyncConnection[Any] | None = None,
        max_attempts: int = 1,
        retry: RetryPolicy | None = None,
        returns: Any = None,
        isolation: Isolation = "read committed",
        timeout: float | timedelta | None = None,
    ) -> Coroutine[Any, Any, T]: ...

    @overload
    def transaction(
        self,
        name: str,
        fn: Callable[[psycopg.AsyncConnection[Any]], T],
        *,
        connection: psycopg.AsyncConnection[Any] | None = None,
        max_attempts: int = 1,
        retry: RetryPolicy | None = None,
        returns: Any = None,
        isolation: Isolation = "read committed",
        timeout: float | timedelta | None = None,
    ) -> Coroutine[Any, Any, T]: ...

    def transaction(
        self,
        name: str,
        fn: Callable[[psycopg.AsyncConnection[Any]], Any],
        *,
        connection: psycopg.AsyncConnection[Any] | None = None,
        max_attempts: int = 1,
        retry: RetryPolicy | None = None,
        returns: Any = None,
        isolation: Isolation = "read committed",
        timeout: float | timedelta | None = None,
    ) -> Coroutine[Any, Any, Any]:
        """A transactional step: runs ``fn(conn)`` once, on a connection to the engine's database
        inside a transaction, and commits its SQL together with the step's checkpoint, or neither.
        A replay returns the stored result without running ``fn``; a lost lease commits nothing.

        ``fn`` may be sync or async and gets a ``psycopg.AsyncConnection`` in an open transaction:
        it runs its SQL there and returns the step's result (or raises, which rolls it back). It
        must not commit, roll back or make effects outside the database: a serialization failure
        or a deadlock runs it again (a few times, in a new transaction), and so does each retry of
        ``max_attempts``. ``connection`` is an idle connection of the application's own to use
        instead of the worker's (one per transaction): it must be to the engine's database, or the
        step raises ``WrongDatabase`` before running anything. ``isolation`` is the transaction's
        level, which the SDK puts in its ``BEGIN``: ``"read committed"`` (the default, whatever the
        session's default is), ``"repeatable read"`` or ``"serializable"``; at the last two, a
        serialization failure is one more reason the transaction runs again. ``timeout`` (seconds)
        bounds each try's ``fn``, as a step's does: at its expiry ``fn`` is cancelled and the try
        fails with ``StepTimeout``, retried like any failure, and the transaction rolls back; an
        ``fn`` that ignores the cancellation runs on, but nothing it does commits (the worker's
        connection is closed; the application's is rolled back once ``fn`` settles). Like every
        durable call, it takes its sequence number when called; durable calls inside ``fn`` are
        refused.
        """
        level, timeout = self._transaction_args(
            name, max_attempts, connection, psycopg.AsyncConnection, isolation, timeout, retry
        )
        seq = self._run.reserve()
        return self._run.register(
            self._transaction(seq, name, fn, connection, max_attempts, retry, returns, level, timeout),
            seq,
            f"transaction {name!r}",
        )

    async def _transaction(
        self,
        seq: int,
        name: str,
        fn: Callable[[Any], Any],
        connection: Any,
        max_attempts: int,
        retry: RetryPolicy | None,
        returns: Any,
        level: IsolationLevel,
        timeout: float | None = None,
    ) -> Any:
        with self._transaction_span(name, seq, level):
            return await self._transaction_at(
                seq, name, fn, connection, max_attempts, retry, returns, level, timeout
            )  # fmt: skip

    async def _transaction_at(
        self,
        seq: int,
        name: str,
        fn: Callable[[Any], Any],
        connection: Any,
        max_attempts: int,
        retry: RetryPolicy | None,
        returns: Any,
        level: IsolationLevel,
        timeout: float | None = None,
    ) -> Any:
        run = self._run
        found = await run.lookup(seq, "transaction", name)
        current_span().set("ripresa.step.replayed", found is not None)
        tp = returns if returns is not None else callable_result_type(fn)
        if found is not None:
            return await self._replay(seq, name, found.value, tp, "transaction")
        policy = retry or _DEFAULT_RETRY
        stored: JSON = None
        substitute: Exception | None = None
        token = _current_step.set((run, seq, name))
        try:
            try:
                attempt = 1
                while True:
                    run.check()
                    current_span().set("ripresa.step.retry", attempt)
                    try:
                        stored = await guarded(run, seq, name, fn, connection, level, timeout)
                        break
                    except _NOT_RETRIED:
                        raise
                    except Exception as exc:
                        if attempt >= max_attempts or policy.kind == "none":
                            raise
                        await asyncio.sleep(self._retrying(name, attempt, max_attempts, exc, policy))
                        attempt += 1
            except Exception as exc:
                delivered = run.step_failed(seq, name, exc, "transaction")
                if delivered is exc:
                    raise
                substitute = delivered
        finally:
            _current_step.reset(token)
        if substitute is not None:
            deliver(substitute)  # with no context or cause, as on replay
        if run.observer is not None:  # its transaction committed (or a try's was found committed)
            await run.observe("after_checkpoint", seq=seq, kind="transaction", name=name)
        return await self._replay(seq, name, stored, tp, "transaction")

    def sleep(self, duration: float | timedelta, *, name: str = "sleep") -> Coroutine[Any, Any, None]:
        """Suspends the run for ``duration`` (seconds or a timedelta), measured by the database.

        The worker gives the task back; it resumes on any worker after the delay, replaying its
        checkpoints. Nothing after this call runs in the current attempt. Like every durable call,
        it takes its sequence number when called.
        """
        self._outside_step("ctx.sleep")
        delay_ms = duration_ms("duration", duration)
        check_text("sleep name", name, 255)
        seq = self._run.reserve()
        return self._run.register(self._sleep(seq, name, None, delay_ms), seq, f"sleep {name!r}", suspends=True)

    def sleep_until(self, when: datetime, *, name: str = "sleep") -> Coroutine[Any, Any, None]:
        """Suspends the run until ``when``, an aware datetime."""
        self._outside_step("ctx.sleep_until")
        check_timestamp("when", when)
        check_text("sleep name", name, 255)
        wake_at = when.astimezone(UTC)
        seq = self._run.reserve()
        return self._run.register(self._sleep(seq, name, wake_at, None), seq, f"sleep {name!r}", suspends=True)

    async def _sleep(self, seq: int, name: str, wake_at: datetime | None, delay_ms: int | None) -> None:
        with self._span("sleep", name, seq):
            found = await self._run.lookup(seq, "sleep", name)
            _sleep_marked(found, wake_at)
            if found is None:
                await self._run.suspend(seq, name, wake_at, delay_ms, _line())
            else:
                await self._run.resleep(seq, name, found, _line())

    def race(self, *calls: Awaitable[T]) -> Coroutine[Any, Any, T]:
        """Settles like the first of ``calls`` to settle, chosen once: the winner's index is
        checkpointed (a step named ``ripresa:race``), and a replay waits for that same call,
        whichever settles first then. ``asyncio.wait(return_when=FIRST_COMPLETED)`` and
        ``asyncio.as_completed`` over durable calls may pick another winner on a replay, where
        replayed calls settle at once, so use this instead (``asyncio.gather`` and ``TaskGroup``
        don't depend on order and are fine).

        ``calls`` are what this context's durable calls that settle within the attempt returned
        (``ctx.step``, ``ctx.race``), not started yet, or tasks running them. A call that suspends
        the run (``ctx.sleep``, ``ctx.sleep_until``) is refused before the race takes its number:
        the engine keeps one wait per task, and a step's ``timeout`` races a timeout. The race runs
        the coroutines as tasks; the losers run on and checkpoint as usual (pass a task to await a
        loser later). A failed winner makes the race raise its exception. Like every durable call,
        the race takes its sequence number when called, after those of its calls.
        """
        self._outside_step("ctx.race")
        run = self._run
        if not calls:
            raise ValueProfileError("ctx.race", "takes one or more durable calls")
        seen: set[int] = set()
        for i, call in enumerate(calls):
            coro = call.get_coro() if isinstance(call, asyncio.Task) else call
            if coro not in run.calls:
                raise ValueProfileError(
                    f"ctx.race calls[{i}]",
                    "must be what a durable call of this context returned (ctx.step, ctx.race), or a task running it",
                )
            if coro in run.suspending:
                raise ValueProfileError(
                    f"ctx.race calls[{i}]",
                    "suspends the run (ctx.sleep, ctx.sleep_until, ctx.receive, ctx.wait_all, ctx.wait_first): a race"
                    " takes only calls that settle within the attempt (ctx.step, ctx.race); to race a timeout, give the"
                    " step or the wait a timeout instead",
                )
            if coro in run.operations:
                raise ValueProfileError(
                    f"ctx.race calls[{i}]",
                    "is a spawn or a send, not a step: a race takes only ctx.step and ctx.race (E06 rule 13)",
                )
            if id(coro) in seen:
                raise ValueProfileError(f"ctx.race calls[{i}]", "is passed twice")
            seen.add(id(coro))
            if not isinstance(call, asyncio.Task) and _started(call):
                raise ValueProfileError(f"ctx.race calls[{i}]", "has started already: pass the task running it")
        seq = run.reserve()
        return run.register(self._race(seq, calls), seq, f"step {RACE!r}")

    async def _race(self, seq: int, calls: tuple[Awaitable[T], ...]) -> T:
        run = self._run
        loop = asyncio.get_running_loop()
        futures: list[asyncio.Future[T]] = []
        for call in calls:
            if isinstance(call, asyncio.Task):
                futures.append(call)
            else:
                owned = loop.create_task(cast("Coroutine[Any, Any, T]", call))
                adopt(owned, run.lease, current())  # a piece of the attempt, whatever the task factory is
                owned.add_done_callback(_retrieved)  # a loser's failure isn't "never retrieved"
                futures.append(owned)
        try:
            found = await run.lookup(seq, "step", RACE)
            if found is None:
                done, _ = await asyncio.wait(futures, return_when=asyncio.FIRST_COMPLETED)
                winner = next(i for i, future in enumerate(futures) if future in done)  # the first of a tie
                run.check()  # the run stopped while waiting (a suspension, a lost lease): decide nothing
                stored = await run.store(seq, "step", RACE, {"ok": winner})
            else:
                stored = found.value
        except asyncio.CancelledError:
            for future, call in zip(futures, calls):
                if future is not call:
                    future.cancel()  # the handler is aborted: so is the work the race started
            raise
        outcome, index = _envelope(stored)
        if outcome != "ok" or not isinstance(index, int) or isinstance(index, bool) or index < 0:
            what = f"checkpoint {seq} (step {RACE!r})"
            await run.undecodable(what, CodecError('not {"ok": the index of the winner}'))
        if index >= len(futures):
            note = f"the race recorded call {index} as its winner, and the code passes {len(futures)} calls"
            await run.diverged(seq, "step", RACE, {"kind": "step", "name": RACE, "note": note})
        return await futures[index]

    # -- waits, mailboxes and child workflows (E06) ---------------------------------------------

    @overload
    def spawn(
        self, task: Task[Any, R], payload: Any, *, name: str | None = None, **options: Any
    ) -> Coroutine[Any, Any, Child[R]]: ...

    @overload
    def spawn(
        self, task: str, payload: Any, *, name: str | None = None, **options: Any
    ) -> Coroutine[Any, Any, Child[Any]]: ...

    def spawn(
        self, task: Task[Any, Any] | str, payload: Any, *, name: str | None = None, **options: Any
    ) -> Coroutine[Any, Any, Child[Any]]:
        """Starts a child workflow: the engine creates it with this call's checkpoint in one
        transaction, so a replay returns the same child and never makes another. ``task`` is a task
        this application defines (its queue and handler version, its payload encoded as ``enqueue``
        encodes it, its result type for the child's outcome) or a task's name (another application's
        or SDK's: queue by default this task's, handler version 1 unless ``handler_version`` says).
        ``options`` are ``enqueue``'s (``queue``, ``run_at``, ``delay``, ``priority``,
        ``max_attempts``, ``retry``, ``idempotency_key``, ``headers``). ``name`` is the operation's
        name in the history: the task's name by default. ``TaskBound`` (RP003) when this task already
        has its queue's bound of children that aren't final; no durable call may follow it."""
        self._outside_step("ctx.spawn")
        request = spawn_request(task, payload, options, self._run.codec)
        name = check_text("spawn name", request.task if name is None else name, 255)
        seq = self._run.reserve()
        return self._run.register(self._spawn(seq, name, request), seq, f"spawn {name!r}", operation=True)

    def send(
        self, target: Any, topic: str, payload: Any, *, name: str | None = None
    ) -> Coroutine[Any, Any, SendResult]:
        """Sends a message on ``topic`` as a durable operation: a replay doesn't send it again, and
        returns what the first run's send did. ``target`` is a task id, a ``Child`` or a task
        reference, or ``{"queue": ..., "idempotency_key": ...}``, the task holding that key. The
        payload must fit the value profile inside its outcome envelope (1,048,545 bytes, 63 levels).
        ``name``: the topic by default. ``TaskBound`` (RP003) when the target holds its queue's bound
        of unconsumed messages; no durable call may follow it."""
        self._outside_step("ctx.send")
        to = target_json(target)
        check_text("topic", topic, 255)
        body = message_json("payload", payload, self._run.codec)
        name = check_text("send name", topic if name is None else name, 255)
        seq = self._run.reserve()
        return self._run.register(self._send(seq, name, to, topic, body), seq, f"send {name!r}", operation=True)

    @overload
    def receive(
        self, topic: str, *, name: str | None = None, timeout: None = None, returns: Any = None
    ) -> Coroutine[Any, Any, Received[Any]]: ...

    @overload
    def receive(
        self, topic: str, *, name: str | None = None, timeout: float | timedelta, returns: Any = None
    ) -> Coroutine[Any, Any, Received[Any] | TimedOut]: ...

    def receive(
        self, topic: str, *, name: str | None = None, timeout: float | timedelta | None = None, returns: Any = None
    ) -> Coroutine[Any, Any, Received[Any] | TimedOut]:
        """Takes the oldest message on ``topic`` from this task's mailbox, or suspends the run
        until one is sent (a suspending call, like a sleep: it aborts nothing, and the durable calls
        made after it wait for its answer). ``timeout`` (seconds, on the database's clock from the
        call; 0 doesn't wait) returns ``TimedOut`` when it passes first. ``returns`` decodes the
        message's value. ``name``: the topic by default. A replay of a receive that recorded a
        cancellation (the task was cancelled while it waited, then resumed) raises ``WaitCancelled``."""
        self._outside_step("ctx.receive")
        check_text("topic", topic, 255)
        timeout_ms = self._wait_args(timeout)
        name = check_text("receive name", topic if name is None else name, 255)
        seq = self._run.reserve()
        return self._run.register(
            self._receive(seq, name, topic, timeout_ms, returns, None), seq, f"receive {name!r}", suspends=True
        )

    @overload
    def wait_all(
        self, children: Sequence[Child[R]], *, name: str = "wait", timeout: None = None, cancel_on_timeout: bool = True
    ) -> Coroutine[Any, Any, AllDone[R]]: ...

    @overload
    def wait_all(
        self,
        children: Sequence[Child[R]],
        *,
        name: str = "wait",
        timeout: float | timedelta,
        cancel_on_timeout: bool = True,
    ) -> Coroutine[Any, Any, AllDone[R] | TimedOut]: ...

    def wait_all(
        self,
        children: Sequence[Child[R]],
        *,
        name: str = "wait",
        timeout: float | timedelta | None = None,
        cancel_on_timeout: bool = True,
    ) -> Coroutine[Any, Any, AllDone[R] | TimedOut]:
        """Waits until every child (1 to 1,000 of this task's, as ``ctx.spawn`` returned them) is
        final, suspending the run meanwhile, like a sleep: their outcomes in the order given, each
        recorded once, as of then. ``timeout`` returns ``TimedOut`` when it passes first, and the
        children that aren't final are cancelled unless ``cancel_on_timeout`` is False."""
        return cast(
            "Coroutine[Any, Any, AllDone[R] | TimedOut]",
            self._waiting("all", "ctx.wait_all", children, name, timeout, cancel_on_timeout),
        )

    @overload
    def wait_first(
        self, children: Sequence[Child[R]], *, name: str = "wait", timeout: None = None, cancel_on_timeout: bool = True
    ) -> Coroutine[Any, Any, FirstDone[R]]: ...

    @overload
    def wait_first(
        self,
        children: Sequence[Child[R]],
        *,
        name: str = "wait",
        timeout: float | timedelta,
        cancel_on_timeout: bool = True,
    ) -> Coroutine[Any, Any, FirstDone[R] | TimedOut]: ...

    def wait_first(
        self,
        children: Sequence[Child[R]],
        *,
        name: str = "wait",
        timeout: float | timedelta | None = None,
        cancel_on_timeout: bool = True,
    ) -> Coroutine[Any, Any, FirstDone[R] | TimedOut]:
        """Waits until the first of the children is final: its outcome and its index in
        ``children``, recorded once, so a replay gets the same winner whatever the others do later.
        See ``wait_all``."""
        return cast(
            "Coroutine[Any, Any, FirstDone[R] | TimedOut]",
            self._waiting("first", "ctx.wait_first", children, name, timeout, cancel_on_timeout),
        )

    def _waiting(
        self,
        mode: str,
        what: str,
        children: Sequence[Child[Any]],
        name: str,
        timeout: float | timedelta | None,
        cancel: object,
    ) -> Coroutine[Any, Any, AllDone[Any] | FirstDone[Any] | TimedOut]:
        self._outside_step(what)
        ids = child_ids(children)
        timeout_ms = self._wait_args(timeout)
        if not isinstance(cancel, bool):
            raise ValueProfileError("cancel_on_timeout", "must be True or False")
        name = check_text("wait name", name, 255)
        seq = self._run.reserve()
        call = self._wait_children(seq, mode, name, list(children), ids, timeout_ms, cancel, None)
        return self._run.register(call, seq, f"wait {name!r}", suspends=True)

    async def continue_as_new(
        self, payload: Any, *, handler_version: int | None = None, delay: float | timedelta | None = None
    ) -> NoReturn:
        """Ends this run and starts the task again with ``payload`` and an empty history: the way to
        bound a long-lived workflow. The attempt counts as succeeded; the task keeps its id, mailbox,
        parent and idempotency key; the old run's open children are cancelled; ``ctx.run`` goes up by
        one. Like an outcome, it aborts the attempt's other work and waits for it first. It takes no
        sequence number, so it may follow a durable call that failed. Never returns."""
        plain, options = self._continue_args(payload, handler_version, delay)
        await self._run.continue_as_new(plain, options, _line())


def _started(call: object) -> bool:
    return inspect.getcoroutinestate(cast("Coroutine[Any, Any, Any]", call)) != inspect.CORO_CREATED


def _retrieved(future: asyncio.Future[Any]) -> None:
    if not future.cancelled():
        future.exception()


async def _invoke(run: Run, fn: Callable[[], Any], timeout: float | None) -> Any:
    if timeout is None:
        result = fn()
        return await result if inspect.isawaitable(result) else result
    parent = current()
    if inspect.iscoroutinefunction(fn):
        return await _bounded(run, parent, fn(), timeout)
    deadline = time.monotonic() + timeout
    job, work = _in_helper(run, parent, fn)
    try:
        result = await asyncio.wait_for(asyncio.wrap_future(job), timeout)
    except TimeoutError:
        work.give_up()  # it runs on in its thread: it has until the lease's present deadline
        raise StepTimeout(f"step timed out after {timeout} s") from None
    if inspect.isawaitable(result):
        result = await _bounded(run, parent, result, max(0.0, deadline - time.monotonic()))
    return result


async def _bounded(run: Run, parent: Work | None, awaitable: Awaitable[T], timeout: float) -> T:
    """A step body under a timeout, as a task of its own: when the time is up it is cancelled,
    and if it ignores that, it runs on, given up, as a piece of the attempt."""
    body = asyncio.ensure_future(awaitable)
    work = adopt(body, run.lease, parent)
    try:
        done, _ = await asyncio.wait({body}, timeout=timeout)
    except asyncio.CancelledError:
        body.cancel()
        raise
    if body in done:
        return body.result()
    body.cancel()
    work.give_up()  # if it ignores the cancellation, it has until the lease's present deadline
    raise StepTimeout(f"step timed out after {timeout} s")


class SyncContext(_Base):
    """The durable API of a synchronous handler, which runs in the worker's thread pool."""

    def __init__(self, run: Run, loop: asyncio.AbstractEventLoop) -> None:
        super().__init__(run)
        self._loop = loop

    def _call(self, coro: Coroutine[Any, Any, T]) -> T:
        """Runs a durable call on the worker's loop. Checks the run here first, so a handler thread
        that outlived its lease (or the worker) raises at once instead of waiting on the loop."""
        try:
            self._run.check()
        except BaseException:
            coro.close()
            raise
        try:
            future = asyncio.run_coroutine_threadsafe(coro, self._loop)
        except RuntimeError:
            coro.close()
            raise WorkerStopping("the worker's event loop is gone") from None
        return future.result()

    def step(
        self,
        name: str,
        fn: Callable[[], T],
        *,
        max_attempts: int = 1,
        retry: RetryPolicy | None = None,
        timeout: float | timedelta | None = None,
        returns: Any = None,
        reconcile: Callable[[], T] | None = None,
    ) -> T:
        """Runs ``fn`` once and checkpoints its result; replays return the checkpoint. See
        ``Context.step``, ``reconcile`` included. ``fn`` must be synchronous; with ``timeout`` it
        runs in a helper thread that is abandoned (not killed) when it times out."""
        timeout = self._step_args(name, max_attempts, reconcile, timeout=timeout, retry=retry)
        run = self._run
        seq = run.reserve(1 if reconcile is None else 2)
        with self._span("step", name, seq):
            return cast("T", self._step_at(seq, name, fn, max_attempts, retry, timeout, returns, reconcile))

    def _step_at(
        self,
        seq: int,
        name: str,
        fn: Callable[[], Any],
        max_attempts: int,
        retry: RetryPolicy | None,
        timeout: float | None,
        returns: Any,
        reconcile: Callable[[], Any] | None,
    ) -> Any:
        run = self._run
        found = self._call(run.lookup(seq, "step", name))
        current_span().set("ripresa.step.replayed", found is not None)
        tp = returns if returns is not None else callable_result_type(fn)
        started = reconcile is not None and self._call(self._started(seq, name))
        if found is not None:
            return self._replay(seq, name, found.value, tp)
        if reconcile is not None:
            if started:
                fn = reconcile  # it started before and recorded no result: find out what became of it
            else:
                self._call(run.store(seq + 1, "step", STARTED, self._marker(name)))
        policy = retry or _DEFAULT_RETRY
        plain: JSON = None
        substitute: Exception | None = None
        token = _current_step.set((run, seq, name))
        try:
            try:
                attempt = 1
                while True:
                    run.check()
                    current_span().set("ripresa.step.retry", attempt)
                    try:
                        value = _invoke_sync(run, fn, timeout)
                        break
                    except _NOT_RETRIED:
                        raise
                    except Exception as exc:
                        if attempt >= max_attempts or policy.kind == "none":
                            raise
                        time.sleep(self._retrying(name, attempt, max_attempts, exc, policy))
                        attempt += 1
                        fn = reconcile or fn  # it has started: a retry reconciles
                plain = run.codec.step(value, f"step {name!r}")  # sealed, and checked inside {"ok": ...}
            except Exception as exc:
                delivered = run.step_failed(seq, name, exc)
                if delivered is exc:
                    raise
                substitute = delivered
        finally:
            _current_step.reset(token)
        if substitute is not None:
            deliver(substitute)  # with no context or cause, as on replay
        stored = self._call(run.finish_step(seq, name, {"ok": plain}))  # even if the attempt ends meanwhile
        return self._replay(seq, name, stored, tp)

    def _replay(self, seq: int, name: str, value: JSON, tp: Any, kind: str = "step") -> Any:
        outcome, inner = _envelope(value)
        if outcome == "ok":
            try:
                return decode(self._run.codec.open(inner, f"{kind} {name!r}"), tp, f"{kind} {name!r}")
            except CodecError as exc:
                self._call(self._run.undecodable(f"checkpoint {seq} ({kind} {name!r})", exc))
        if outcome == "error":
            failure = rebuild(cast("dict[str, JSON]", inner))
            if failure is not None:
                deliver(failure)
            self._call(self._run.unreplayable(seq, name, inner, kind))
        self._call(self._run.undecodable(f"checkpoint {seq} ({kind} {name!r})", CodecError(_NOT_ENVELOPE)))

    def transaction(
        self,
        name: str,
        fn: Callable[[psycopg.Connection[Any]], T],
        *,
        connection: psycopg.Connection[Any] | None = None,
        max_attempts: int = 1,
        retry: RetryPolicy | None = None,
        returns: Any = None,
        isolation: Isolation = "read committed",
        timeout: float | timedelta | None = None,
    ) -> T:
        """A transactional step: ``fn(conn)`` gets a ``psycopg.Connection`` to the engine's database
        in an open transaction, and its SQL commits together with the step's checkpoint, or neither.
        See ``Context.transaction``; ``fn`` and ``connection`` are synchronous here. With ``timeout``
        ``fn`` runs in a helper thread, abandoned (not killed) when it times out."""
        level, timeout = self._transaction_args(
            name, max_attempts, connection, psycopg.Connection, isolation, timeout, retry
        )
        run = self._run
        seq = run.reserve()
        with self._transaction_span(name, seq, level):
            done = self._transaction_at(seq, name, fn, connection, max_attempts, retry, returns, level, timeout)
            return cast("T", done)

    def _transaction_at(
        self,
        seq: int,
        name: str,
        fn: Callable[[Any], Any],
        connection: Any,
        max_attempts: int,
        retry: RetryPolicy | None,
        returns: Any,
        level: IsolationLevel,
        timeout: float | None,
    ) -> Any:
        run = self._run
        found = self._call(run.lookup(seq, "transaction", name))
        current_span().set("ripresa.step.replayed", found is not None)
        tp = returns if returns is not None else callable_result_type(fn)
        if found is not None:
            return self._replay(seq, name, found.value, tp, "transaction")
        policy = retry or _DEFAULT_RETRY
        stored: JSON = None
        substitute: Exception | None = None
        token = _current_step.set((run, seq, name))
        try:
            try:
                attempt = 1
                while True:
                    run.check()
                    current_span().set("ripresa.step.retry", attempt)
                    try:
                        stored = transact_sync(run, self._call, seq, name, fn, connection, level, timeout)
                        break
                    except _NOT_RETRIED:
                        raise
                    except Exception as exc:
                        if attempt >= max_attempts or policy.kind == "none":
                            raise
                        time.sleep(self._retrying(name, attempt, max_attempts, exc, policy))
                        attempt += 1
            except Exception as exc:
                delivered = run.step_failed(seq, name, exc, "transaction")
                if delivered is exc:
                    raise
                substitute = delivered
        finally:
            _current_step.reset(token)
        if substitute is not None:
            deliver(substitute)  # with no context or cause, as on replay
        if run.observer is not None:  # its transaction committed (or a try's was found committed)
            self._call(run.observe("after_checkpoint", seq=seq, kind="transaction", name=name))
        return self._replay(seq, name, stored, tp, "transaction")

    def sleep(self, duration: float | timedelta, *, name: str = "sleep") -> None:
        """Suspends the run for ``duration``; see ``Context.sleep``."""
        self._outside_step("ctx.sleep")
        self._sleep(name, None, duration_ms("duration", duration))

    def sleep_until(self, when: datetime, *, name: str = "sleep") -> None:
        """Suspends the run until ``when``, an aware datetime."""
        self._outside_step("ctx.sleep_until")
        check_timestamp("when", when)
        self._sleep(name, when.astimezone(UTC), None)

    def _sleep(self, name: str, wake_at: datetime | None, delay_ms: int | None) -> None:
        check_text("sleep name", name, 255)
        seq = self._run.reserve()
        with self._span("sleep", name, seq):
            found = self._call(self._run.lookup(seq, "sleep", name))
            _sleep_marked(found, wake_at)
            if found is None:
                self._call(self._run.suspend(seq, name, wake_at, delay_ms, _line()))
            else:
                self._call(self._run.resleep(seq, name, found, _line()))

    # -- waits, mailboxes and child workflows (E06): see Context ----------------------------------

    def spawn(self, task: Task[Any, R] | str, payload: Any, *, name: str | None = None, **options: Any) -> Child[R]:
        """Starts a child workflow; see ``Context.spawn``."""
        self._outside_step("ctx.spawn")
        request = spawn_request(task, payload, options, self._run.codec)
        name = check_text("spawn name", request.task if name is None else name, 255)
        seq = self._run.reserve()
        with self._run.opened(seq):
            return cast("Child[R]", self._call(self._spawn(seq, name, request)))

    def send(self, target: Any, topic: str, payload: Any, *, name: str | None = None) -> SendResult:
        """Sends a message as a durable operation; see ``Context.send``."""
        self._outside_step("ctx.send")
        to = target_json(target)
        check_text("topic", topic, 255)
        body = message_json("payload", payload, self._run.codec)
        name = check_text("send name", topic if name is None else name, 255)
        seq = self._run.reserve()
        with self._run.opened(seq):
            return self._call(self._send(seq, name, to, topic, body))

    @overload
    def receive(
        self, topic: str, *, name: str | None = None, timeout: None = None, returns: Any = None
    ) -> Received[Any]: ...

    @overload
    def receive(
        self, topic: str, *, name: str | None = None, timeout: float | timedelta, returns: Any = None
    ) -> Received[Any] | TimedOut: ...

    def receive(
        self, topic: str, *, name: str | None = None, timeout: float | timedelta | None = None, returns: Any = None
    ) -> Received[Any] | TimedOut:
        """Takes the oldest message on ``topic``, or suspends the run until one comes; see
        ``Context.receive``."""
        self._outside_step("ctx.receive")
        check_text("topic", topic, 255)
        timeout_ms = self._wait_args(timeout)
        name = check_text("receive name", topic if name is None else name, 255)
        seq = self._run.reserve()
        with self._run.opened(seq):
            return self._call(self._receive(seq, name, topic, timeout_ms, returns, _line()))

    @overload
    def wait_all(
        self, children: Sequence[Child[R]], *, name: str = "wait", timeout: None = None, cancel_on_timeout: bool = True
    ) -> AllDone[R]: ...

    @overload
    def wait_all(
        self,
        children: Sequence[Child[R]],
        *,
        name: str = "wait",
        timeout: float | timedelta,
        cancel_on_timeout: bool = True,
    ) -> AllDone[R] | TimedOut: ...

    def wait_all(
        self,
        children: Sequence[Child[R]],
        *,
        name: str = "wait",
        timeout: float | timedelta | None = None,
        cancel_on_timeout: bool = True,
    ) -> AllDone[R] | TimedOut:
        """Waits until every child is final; see ``Context.wait_all``."""
        return cast(
            "AllDone[R] | TimedOut", self._waiting("all", "ctx.wait_all", children, name, timeout, cancel_on_timeout)
        )

    @overload
    def wait_first(
        self, children: Sequence[Child[R]], *, name: str = "wait", timeout: None = None, cancel_on_timeout: bool = True
    ) -> FirstDone[R]: ...

    @overload
    def wait_first(
        self,
        children: Sequence[Child[R]],
        *,
        name: str = "wait",
        timeout: float | timedelta,
        cancel_on_timeout: bool = True,
    ) -> FirstDone[R] | TimedOut: ...

    def wait_first(
        self,
        children: Sequence[Child[R]],
        *,
        name: str = "wait",
        timeout: float | timedelta | None = None,
        cancel_on_timeout: bool = True,
    ) -> FirstDone[R] | TimedOut:
        """Waits until the first child is final; see ``Context.wait_first``."""
        return cast(
            "FirstDone[R] | TimedOut",
            self._waiting("first", "ctx.wait_first", children, name, timeout, cancel_on_timeout),
        )

    def _waiting(
        self,
        mode: str,
        what: str,
        children: Sequence[Child[Any]],
        name: str,
        timeout: float | timedelta | None,
        cancel: object,
    ) -> AllDone[Any] | FirstDone[Any] | TimedOut:
        self._outside_step(what)
        ids = child_ids(children)
        timeout_ms = self._wait_args(timeout)
        if not isinstance(cancel, bool):
            raise ValueProfileError("cancel_on_timeout", "must be True or False")
        name = check_text("wait name", name, 255)
        seq = self._run.reserve()
        with self._run.opened(seq):
            return self._call(self._wait_children(seq, mode, name, list(children), ids, timeout_ms, cancel, _line()))

    def continue_as_new(
        self, payload: Any, *, handler_version: int | None = None, delay: float | timedelta | None = None
    ) -> NoReturn:
        """Ends this run and starts the task again; see ``Context.continue_as_new``."""
        plain, options = self._continue_args(payload, handler_version, delay)
        self._call(self._run.continue_as_new(plain, options, _line()))
        raise AssertionError("unreachable")

    def undecodable_payload(self, exc: CodecError) -> NoReturn:
        """Internal: the payload doesn't decode into the handler's type: quarantine this task alone."""
        self._call(self._run.undecodable("payload", exc))
        raise AssertionError("unreachable")


_helpers = concurrent.futures.ThreadPoolExecutor(thread_name_prefix="ripresa-step")


def _sleep_marked(found: Any, wake_at: datetime | None) -> None:
    """A sleep's span: whether its checkpoint answered it, and its wake time when known (a replay's
    from its checkpoint; a first run's ``sleep_until``'s, or the engine's answer, ``Run.suspend``)."""
    span = current_span()
    if not span.recording:
        return
    span.set("ripresa.step.replayed", found is not None)
    value = getattr(found, "value", None)
    if isinstance(value, dict):
        wake = cast("dict[str, Any]", value).get("wake_at")
        span.set("ripresa.sleep.wake_at", wake if isinstance(wake, str) else None)
    elif wake_at is not None:
        span.set("ripresa.sleep.wake_at", wake_at.isoformat())


def _line() -> frozenset[Work]:
    """The piece of the attempt's user code making a durable call, and those waiting for it."""
    here = current()
    return here.line() if here is not None else frozenset()


def _in_helper(run: Run, parent: Work | None, fn: Callable[[], T]) -> tuple[concurrent.futures.Future[T], Work]:
    """A step function in a helper thread, for its timeout: a piece of the attempt until it ends,
    which a timeout gives up rather than kills. It doesn't start once the attempt may no longer act."""
    work = run.lease.start(parent)
    job = _helpers.submit(contextvars.copy_context().run, _helper, run, work, fn)
    job.add_done_callback(lambda _: run.lease.end(work))
    return job, work


def _helper(run: Run, work: Work, fn: Callable[[], T]) -> T:
    run.check()
    enter(work)
    return fn()


def _invoke_sync(run: Run, fn: Callable[[], T], timeout: float | None) -> T:
    if timeout is None:
        result = fn()
    else:
        job, work = _in_helper(run, current(), fn)
        try:
            result = job.result(timeout)
        except concurrent.futures.TimeoutError:
            if not job.cancel():
                work.give_up()  # it runs on in its thread: it has until the lease's present deadline
            raise StepTimeout(f"step timed out after {timeout} s") from None
    if inspect.isawaitable(result):
        raise TypeError("a synchronous handler's step must be synchronous; use an async handler for async steps")
    return result
