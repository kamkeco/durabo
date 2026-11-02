"""Typed task definitions: ``@app.task`` returns a ``Task[P, R]`` handle.

``P`` is the handler's payload type and ``R`` its result type, so ``handle.enqueue(payload)`` and
``await ref.result()`` are checked by mypy and pyright against the handler itself.
"""

from __future__ import annotations

import inspect
import uuid
from collections.abc import Callable, Coroutine, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Generic, TypedDict, TypeVar, cast, overload

import psycopg

from ._codec import JSON, decode, encode, handler_types
from ._encryption import Codec
from ._errors import TaskCancelled, TaskFailed, ValueProfileError
from ._profile import Deadlines, RetryPolicy, check_int, check_name
from ._sql import CancelOutcome, TaskInfo, enqueue_options

if TYPE_CHECKING:
    from typing import Unpack

    from ._app import App
    from ._context import Context, SyncContext
    from ._schedules import Schedule

P = TypeVar("P")
R = TypeVar("R")


class EnqueueOptions(TypedDict, total=False):
    """Options of one enqueue. ``delay`` is in seconds or a timedelta; ``run_at`` must be aware;
    ``deadlines`` are the task's start, run, total and progress deadlines (``Deadlines``)."""

    queue: str
    run_at: datetime
    delay: float | timedelta
    priority: int
    max_attempts: int
    retry: RetryPolicy
    idempotency_key: str
    headers: Mapping[str, str]
    deadlines: Deadlines


ENQUEUE_OPTIONS = frozenset(EnqueueOptions.__optional_keys__)


def check_options(options: Mapping[str, object], known: frozenset[str] = ENQUEUE_OPTIONS) -> None:
    """An option this call doesn't take is refused, never ignored (PY-3): a misspelt one included."""
    unknown = sorted(set(options) - known)
    if unknown:
        raise ValueProfileError("options", f"unknown option {unknown[0]!r}")


@dataclass(frozen=True)
class EnqueueItem(Generic[R]):
    """One validated item for ``enqueue_many``, made by ``Task.item``. It belongs to the App whose task
    made it (``app``), whose encryption sealed its payload: only that App enqueues it (PY13-B1)."""

    task: Task[Any, R]
    queue: str
    payload: JSON
    options: dict[str, JSON]
    app: App | None = field(default=None, repr=False, compare=False)

    def to_json(self) -> dict[str, JSON]:
        return {"queue": self.queue, "task": self.task.name, "payload": self.payload, "options": self.options}


class Task(Generic[P, R]):
    """A registered task. Enqueue it with ``await handle.enqueue(payload)``, or ``handle.sync``."""

    def __init__(
        self,
        app: App,
        name: str,
        fn: Callable[..., Any],
        *,
        queue: str,
        version: int,
        max_attempts: int | None,
        retry: RetryPolicy | None,
    ) -> None:
        self.app = app
        self.name = check_name("task name", name)
        self.queue = check_name("queue", queue)
        self.version = check_int("version", version, 1, 2_147_483_647)
        self.max_attempts = None if max_attempts is None else check_int("max_attempts", max_attempts, 1, 1000)
        if retry is not None:  # refused at registration, naming the member, not at each enqueue
            if not isinstance(retry, RetryPolicy):  # pyright: ignore[reportUnnecessaryIsInstance]
                raise ValueProfileError("retry", "must be a RetryPolicy")
            retry.to_json()
        self.retry = retry
        self.fn = fn
        self.is_async = inspect.iscoroutinefunction(fn)
        self.payload_type, self.result_type = handler_types(fn)

    def __repr__(self) -> str:
        return f"Task({self.name!r}, queue={self.queue!r}, version={self.version})"

    def item(self, payload: P, **options: Unpack[EnqueueOptions]) -> EnqueueItem[R]:
        """Validates one enqueue without sending it, for this task's App's ``enqueue_many``: the
        payload is sealed with that App's encryption, and no other App enqueues the item."""
        check_options(options)
        opts = enqueue_options(
            version=self.version,
            run_at=options.get("run_at"),
            delay=options.get("delay"),
            priority=options.get("priority"),
            max_attempts=options.get("max_attempts", self.max_attempts),
            retry=options.get("retry", self.retry),
            idempotency_key=options.get("idempotency_key"),
            headers=options.get("headers"),
            deadlines=options.get("deadlines"),
        )
        queue = check_name("queue", options.get("queue", self.queue))
        return EnqueueItem(self, queue, self.app.codec.seal(encode(payload, "payload"), "payload"), opts, self.app)

    async def enqueue(
        self, payload: P, *, conn: psycopg.AsyncConnection[Any] | None = None, **options: Unpack[EnqueueOptions]
    ) -> TaskRef[R]:
        """Enqueues one task. With ``conn``, it runs on that connection inside the caller's open
        transaction: rolling it back removes the task."""
        refs = await self.app.enqueue_many([self.item(payload, **options)], conn=conn)
        return refs[0]

    def schedule(self, name: str, **definition: Any) -> Schedule:
        """Declares schedule ``name``, which runs this task: ``app.schedule(name, task, ...)``, with
        ``cron`` or ``every`` and the rest of ``ripresa.Schedule``'s fields (core contract,
        "Schedules (E10)"). Workers reconcile the app's declared schedules at startup."""
        return self.app.schedule(name, self, **definition)

    @property
    def sync(self) -> SyncTask[P, R]:
        """The synchronous facade of this handle."""
        return SyncTask(self)


class SyncTask(Generic[P, R]):
    def __init__(self, task: Task[P, R]) -> None:
        self.task = task

    def enqueue(
        self, payload: P, *, conn: psycopg.Connection[Any] | None = None, **options: Unpack[EnqueueOptions]
    ) -> SyncTaskRef[R]:
        """Enqueues one task; with ``conn``, inside the caller's open transaction."""
        return self.task.app.sync.enqueue_many([self.task.item(payload, **options)], conn=conn)[0]


@dataclass(frozen=True)
class TaskRef(Generic[R]):
    """An enqueued task. ``created`` is False when an idempotency key matched an earlier task."""

    task_id: uuid.UUID
    created: bool
    app: App = field(repr=False, compare=False)
    result_type: Any = field(default=Any, repr=False, compare=False)

    async def result(self, timeout: float | None = None) -> R:
        """Waits for the task to finish; raises TaskFailed, TaskCancelled or ResultTimeout."""
        return cast("R", await self.app.result(self.task_id, timeout=timeout, result_type=self.result_type))

    async def info(self) -> TaskInfo | None:
        return await self.app.info(self.task_id)

    async def cancel(self) -> CancelOutcome:
        return await self.app.cancel(self.task_id)


@dataclass(frozen=True)
class SyncTaskRef(Generic[R]):
    task_id: uuid.UUID
    created: bool
    app: App = field(repr=False, compare=False)
    result_type: Any = field(default=Any, repr=False, compare=False)

    def result(self, timeout: float | None = None) -> R:
        return cast("R", self.app.sync.result(self.task_id, timeout=timeout, result_type=self.result_type))

    def info(self) -> TaskInfo | None:
        return self.app.sync.info(self.task_id)

    def cancel(self) -> CancelOutcome:
        return self.app.sync.cancel(self.task_id)


def outcome(info: TaskInfo, result_type: Any, codec: Codec) -> tuple[bool, Any]:
    """``(finished, value)`` for a task's row, its result decrypted and decoded; raises when it
    failed or was cancelled."""
    if info.state == "succeeded":
        return True, decode(codec.open(info.result, "result"), result_type, "result")
    if info.state == "failed":
        error: object = info.error
        raise TaskFailed(info.task_id, cast("dict[str, Any]", error) if isinstance(error, dict) else None)
    if info.state == "cancelled":
        raise TaskCancelled(info.task_id)
    return False, None


class TaskDecorator:
    """What ``app.task(...)`` returns; applying it to a handler registers it."""

    def __init__(self, app: App, name: str, **settings: Any) -> None:
        self._app = app
        self._name = name
        self._settings = settings

    @overload
    def __call__(self, fn: Callable[[Context, P], Coroutine[Any, Any, R]]) -> Task[P, R]: ...

    @overload
    def __call__(self, fn: Callable[[SyncContext, P], R]) -> Task[P, R]: ...

    def __call__(self, fn: Callable[..., Any]) -> Task[Any, Any]:
        params = list(inspect.signature(fn).parameters.values())
        if len(params) < 2:
            raise TypeError(f"task {self._name!r}: a handler takes (ctx, payload)")
        task: Task[Any, Any] = Task(self._app, self._name, fn, **self._settings)
        self._app.register(task)
        return task
