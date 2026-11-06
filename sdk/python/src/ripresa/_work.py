"""The user code of an attempt the worker tracks (STATUS: SDK durable API, decision 5).

No outcome that ends an attempt (complete, fail, sleep, release) is written while its user code can
still act, and a lease isn't left to another worker while it runs. Each piece of it is a ``Work``
of the attempt's lease: the handler, and what its code starts. The SDK tracks what it starts itself
(the handler, step bodies run on their own for a timeout, ``ctx.race``'s tasks) whatever the loop's
hooks are. Tasks the handler's code creates and jobs it hands the loop's default executor
(``asyncio.to_thread``) are tracked through the task factory and the default executor the worker
installs on its loop: an application that replaces them, schedules callbacks (``loop.call_later``)
or starts its own threads takes that work out of the worker's sight.

A piece's parent is the piece whose code started it. When the attempt ends (a sleep, the handler
settling, a quarantine), the worker aborts every piece but the line of parents of the piece ending
it, which wait for it: their tasks are cancelled, and their durable calls raise ``Abandoned``.

Inside ``untracked()`` neither hook adopts anything: what starts there belongs to the process, not to
the attempt (long-lived infrastructure such as a connection pool's own tasks).
"""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import weakref
from collections.abc import Callable, Generator
from concurrent.futures import Future, ThreadPoolExecutor
from typing import Any, ParamSpec, TypeVar

from ._lease import Lease, Work

P = ParamSpec("P")
T = TypeVar("T")

_tasks: weakref.WeakKeyDictionary[asyncio.Future[Any], Work] = weakref.WeakKeyDictionary()
_thread: contextvars.ContextVar[Work | None] = contextvars.ContextVar("ripresa_work", default=None)
_untracked: contextvars.ContextVar[bool] = contextvars.ContextVar("ripresa_untracked", default=False)


@contextlib.contextmanager
def untracked() -> Generator[None, None, None]:
    """Starts what runs inside it outside the running attempt: tasks created on the worker's loop
    and jobs handed to its default executor, by this code or by the tasks it starts, however deep,
    aren't pieces of the attempt. Use it for long-lived infrastructure that an application creates
    lazily, the first time a handler needs it, and keeps for the life of the process: its own
    connection pool, a client with background tasks. Without it, the worker adopts that object's
    tasks as user code of the first attempt that used it, and cancels them when that attempt ends.

    Never use it for the attempt's own work. What starts inside isn't tracked: it isn't aborted when
    the attempt ends, the attempt's outcome doesn't wait for it, and the lease-deadline exit doesn't
    fence it, so it can outlive the lease and act beside another worker's attempt of the same task.
    It changes nothing else: the code inside is still the handler's, and so are the durable calls it
    makes itself; never make one from a task or job started inside the block. Works in async and
    sync code; outside a worker it does nothing.

    ``with ripresa.untracked(): client = await Client.connect(...)``
    """
    token = _untracked.set(True)
    try:
        yield
    finally:
        _untracked.reset(token)


def track_here() -> None:
    """What the current task starts from now on is tracked again, even if it was created inside
    ``untracked()`` (the testing observer's task: the attempt's code wherever its point is reached).
    The task runs in its own copy of the context, so this changes nothing outside it."""
    _untracked.set(False)


def _adopter() -> Work | None:
    """The piece a task or a job started here belongs to: the current one, unless untracked."""
    return None if _untracked.get() else current()


def current() -> Work | None:
    """The piece of an attempt's user code running here, if any: the current task's, or in a
    thread, the one the worker set for it."""
    try:
        task = asyncio.current_task()
    except RuntimeError:
        task = None
    found = _tasks.get(task) if task is not None else None
    return found if found is not None else _thread.get()


def begin(lease: Lease, parent: Work | None) -> Work:
    """A piece starts in this task or thread (the handler's first frame, say)."""
    work = lease.start(parent)
    try:
        task = asyncio.current_task()
    except RuntimeError:
        task = None
    if task is not None:
        _tasks[task] = work
        work.task = task
    _thread.set(work)
    return work


def adopt(task: asyncio.Future[Any], lease: Lease, parent: Work | None) -> Work:
    """Tracks ``task`` as a piece of ``lease``'s attempt started by ``parent``, once, until it is
    done; returns its piece."""
    found = _tasks.get(task)
    if found is not None:
        return found
    work = lease.start(parent)
    work.task = task
    _tasks[task] = work
    task.add_done_callback(lambda _: lease.end(work))
    return work


def enter(work: Work) -> None:
    """This thread now runs ``work`` (a helper thread's step function, say)."""
    _thread.set(work)


def task_factory(previous: Any) -> Any:
    """The worker loop's task factory: a task an attempt's code creates is a piece of it, however
    deep, and whatever context it is given."""

    def factory(loop: asyncio.AbstractEventLoop, coro: Any, **kwargs: Any) -> Any:
        task: asyncio.Future[Any] = (
            previous(loop, coro, **kwargs) if previous is not None else asyncio.Task(coro, loop=loop, **kwargs)
        )
        parent = _adopter()
        if parent is not None:
            adopt(task, parent.lease, parent)
        return task

    factory.ripresa = True  # type: ignore[attr-defined]  # pyright: ignore[reportFunctionMemberAccess]
    factory.previous = previous  # type: ignore[attr-defined]  # pyright: ignore[reportFunctionMemberAccess]
    return factory


class CountingExecutor(ThreadPoolExecutor):
    """The worker loop's default executor: what an attempt's code hands it (``asyncio.to_thread``,
    ``loop.run_in_executor(None, ...)``) is a piece of the attempt until it ends."""

    def submit(self, fn: Callable[P, T], /, *args: P.args, **kwargs: P.kwargs) -> Future[T]:
        parent = _adopter()
        if parent is None:
            return super().submit(fn, *args, **kwargs)
        lease = parent.lease
        work = lease.start(parent)

        def job() -> T:
            token = _thread.set(work)
            try:
                return fn(*args, **kwargs)
            finally:
                _thread.reset(token)

        try:
            future = super().submit(job)
        except BaseException:
            lease.end(work)
            raise
        future.add_done_callback(lambda _: lease.end(work))
        return future
