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
import contextvars
import inspect
import logging
import random
import time
import uuid
from collections.abc import Awaitable, Callable, Coroutine
from datetime import datetime, timedelta, timezone
from typing import Any, NamedTuple, NoReturn, TypeVar, cast, overload

import psycopg
from psycopg import IsolationLevel

from ._codec import JSON, callable_result_type, decode, encode
from ._conn import log
from ._errors import CodecError, NonRetryable, RipresaError, StepTimeout, ValueProfileError, WorkerStopping
from ._failure import describe
from ._lease import Work
from ._profile import RetryPolicy, check_int, check_text, check_timestamp, duration_ms
from ._run import Run
from ._stepfail import deliver, rebuild
from ._transaction import Isolation, guarded, isolation_level, transact_sync
from ._work import adopt, current, enter

T = TypeVar("T")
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
        """Failed attempts and lost leases so far."""
        return self._run.claimed.failures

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
        for the side effect of step ``step``: ``{task_id}:{seq}:{step}``, where ``seq`` is the step's
        sequence number. It is the same in every attempt of the task (the step's sequence number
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
        return f"{self.task_id}:{seq}:{step}"

    def _outside_step(self, what: str) -> None:
        """Durable calls belong to the handler: one made inside a step's function is refused before
        it takes a number, since a replay returns the step's checkpoint without running it."""
        current = _current_step.get()
        if current is not None and current[0] is self._run:
            raise RipresaError(
                f"{what} can't be called inside the function of step {current[2]!r}: durable calls belong to the"
                " handler, and a replay returns the step's checkpoint without running its function"
            )

    def _step_args(self, name: str, max_attempts: int, reconcile: object = None, what: str = "step") -> None:
        self._outside_step(f"ctx.{what}")
        check_text(f"{what} name", name, 255)
        if name.startswith(RESERVED_PREFIX):
            raise ValueProfileError(f"{what} name", f"names starting with {RESERVED_PREFIX!r} are reserved for the SDK")
        check_int("max_attempts", max_attempts, 1, 1000)
        if reconcile is not None and not callable(reconcile):
            raise ValueProfileError("reconcile", "must be a function")

    def _transaction_args(
        self, name: str, max_attempts: int, connection: object, cls: type, isolation: object, timeout: object
    ) -> IsolationLevel:
        self._step_args(name, max_attempts, what="transaction")
        if connection is not None and not isinstance(connection, cls):
            raise TypeError(f"ctx.transaction: connection must be a {cls.__module__}.{cls.__qualname__}")
        if timeout is not None and (
            isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or not 0 < timeout < float("inf")
        ):
            raise ValueProfileError("timeout", "must be a positive number of seconds, or None for none")
        return isolation_level(isolation)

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
        timeout: float | None = None,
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
        timeout: float | None = None,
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
        timeout: float | None = None,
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
        self._step_args(name, max_attempts, reconcile)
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
        run = self._run
        found = await run.lookup(seq, "step", name)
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
                plain = encode(value, f"step {name!r}")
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
                return decode(inner, tp, f"{kind} {name!r}")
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
        timeout: float | None = None,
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
        timeout: float | None = None,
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
        timeout: float | None = None,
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
        level = self._transaction_args(name, max_attempts, connection, psycopg.AsyncConnection, isolation, timeout)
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
        run = self._run
        found = await run.lookup(seq, "transaction", name)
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
        wake_at = when.astimezone(timezone.utc)
        seq = self._run.reserve()
        return self._run.register(self._sleep(seq, name, wake_at, None), seq, f"sleep {name!r}", suspends=True)

    async def _sleep(self, seq: int, name: str, wake_at: datetime | None, delay_ms: int | None) -> None:
        found = await self._run.lookup(seq, "sleep", name)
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
                    "suspends the run (ctx.sleep, ctx.sleep_until): a race takes only calls that settle within the"
                    " attempt (ctx.step, ctx.race); to race a timeout, give the step a timeout instead",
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
    except asyncio.TimeoutError:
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
        timeout: float | None = None,
        returns: Any = None,
        reconcile: Callable[[], T] | None = None,
    ) -> T:
        """Runs ``fn`` once and checkpoints its result; replays return the checkpoint. See
        ``Context.step``, ``reconcile`` included. ``fn`` must be synchronous; with ``timeout`` it
        runs in a helper thread that is abandoned (not killed) when it times out."""
        self._step_args(name, max_attempts, reconcile)
        run = self._run
        seq = run.reserve(1 if reconcile is None else 2)
        found = self._call(run.lookup(seq, "step", name))
        tp = returns if returns is not None else callable_result_type(fn)
        started = reconcile is not None and self._call(self._started(seq, name))
        if found is not None:
            return self._replay(seq, name, found.value, tp)  # type: ignore[no-any-return]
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
                plain = encode(value, f"step {name!r}")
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
        return self._replay(seq, name, stored, tp)  # type: ignore[no-any-return]

    def _replay(self, seq: int, name: str, value: JSON, tp: Any, kind: str = "step") -> Any:
        outcome, inner = _envelope(value)
        if outcome == "ok":
            try:
                return decode(inner, tp, f"{kind} {name!r}")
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
        timeout: float | None = None,
    ) -> T:
        """A transactional step: ``fn(conn)`` gets a ``psycopg.Connection`` to the engine's database
        in an open transaction, and its SQL commits together with the step's checkpoint, or neither.
        See ``Context.transaction``; ``fn`` and ``connection`` are synchronous here. With ``timeout``
        ``fn`` runs in a helper thread, abandoned (not killed) when it times out."""
        level = self._transaction_args(name, max_attempts, connection, psycopg.Connection, isolation, timeout)
        run = self._run
        seq = run.reserve()
        found = self._call(run.lookup(seq, "transaction", name))
        tp = returns if returns is not None else callable_result_type(fn)
        if found is not None:
            return self._replay(seq, name, found.value, tp, "transaction")  # type: ignore[no-any-return]
        policy = retry or _DEFAULT_RETRY
        stored: JSON = None
        substitute: Exception | None = None
        token = _current_step.set((run, seq, name))
        try:
            try:
                attempt = 1
                while True:
                    run.check()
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
        return self._replay(seq, name, stored, tp, "transaction")  # type: ignore[no-any-return]

    def sleep(self, duration: float | timedelta, *, name: str = "sleep") -> None:
        """Suspends the run for ``duration``; see ``Context.sleep``."""
        self._outside_step("ctx.sleep")
        self._sleep(name, None, duration_ms("duration", duration))

    def sleep_until(self, when: datetime, *, name: str = "sleep") -> None:
        """Suspends the run until ``when``, an aware datetime."""
        self._outside_step("ctx.sleep_until")
        check_timestamp("when", when)
        self._sleep(name, when.astimezone(timezone.utc), None)

    def _sleep(self, name: str, wake_at: datetime | None, delay_ms: int | None) -> None:
        check_text("sleep name", name, 255)
        seq = self._run.reserve()
        found = self._call(self._run.lookup(seq, "sleep", name))
        if found is None:
            self._call(self._run.suspend(seq, name, wake_at, delay_ms, _line()))
        else:
            self._call(self._run.resleep(seq, name, found, _line()))

    def undecodable_payload(self, exc: CodecError) -> NoReturn:
        """The payload doesn't decode into the handler's type: quarantine this task alone."""
        self._call(self._run.undecodable("payload", exc))
        raise AssertionError("unreachable")


_helpers = concurrent.futures.ThreadPoolExecutor(thread_name_prefix="ripresa-step")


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
