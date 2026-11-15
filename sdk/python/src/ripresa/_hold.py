"""How the worker awaits a testing observer (``ripresa.testing``'s ``Boundary``) at one of its points:
the worker's and the run's, never an application's (S10, F3: it was ``ripresa.testing.hold``)."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from ._lease import Lease, Work
    from .testing import Boundary, BoundaryInfo, BoundaryPoint, BoundarySignal


async def hold(
    observer: Boundary,
    point: BoundaryPoint,
    info: BoundaryInfo,
    signal: BoundarySignal,
    lease: Lease | None = None,
) -> BaseException | None:
    """Awaits ``observer`` at ``point`` until it returns or ``signal`` aborts. It always starts, and
    runs until its first ``await`` even when the signal has aborted already (``attempt_ended`` after
    a lost lease, say). Returns what it raised, if anything.

    The observer runs as a piece of ``lease``'s attempt, started by the piece calling (none at the
    runner's own points), so what it starts is tracked too and the watchdog fences all of it (PY12-B1).
    Once the signal has aborted, it and what it started are cancelled, again every 100 ms, and the
    hold returns only when all of it has ended: the attempt's stop handling, its release and the
    keeper's forgetting of its lease come after. At ``worker_ready`` there is no attempt (``lease``
    None): nothing is tracked, and an abort cancels the observer without waiting for it."""
    from ._work import adopt, current, untracked

    parent = current()
    call: asyncio.Future[None] = asyncio.ensure_future(_observing(observer, point, info, signal))
    root = adopt(call, lease, parent) if lease is not None else None
    try:
        await asyncio.sleep(0)
        if not call.done() and not signal.aborted:
            with untracked():  # the SDK's own wait, not the attempt's
                aborted = asyncio.ensure_future(signal.wait())
            try:
                either: set[asyncio.Future[Any]] = {call, aborted}
                await asyncio.wait(either, return_when=asyncio.FIRST_COMPLETED)
            finally:
                aborted.cancel()
        if signal.aborted:
            if root is None:
                call.cancel()
            else:
                await _settle(call, root)
    except BaseException:
        # The attempt's own task is cancelled (the worker is going away): the observer is cancelled
        # too, and what still runs of it is the watchdog's, as any work of the attempt.
        _cancel(call, root)
        raise
    if call.done() and not call.cancelled():
        return call.exception()
    return None


async def _observing(observer: Boundary, point: BoundaryPoint, info: BoundaryInfo, signal: BoundarySignal) -> None:
    """The observer's task. Calling the observer is part of it: what the call raises before it
    returns an awaitable is the observer's error like what the awaitable raises, logged and the
    attempt released, never charged to the task (PY12-S1); and the call's own code is tracked. It is
    the attempt's code even when the point is reached inside ``ripresa.untracked()``: what it starts
    is tracked."""
    from ._work import track_here

    track_here()
    await observer(point, info, signal)


def _descendants(root: Work) -> list[Work]:
    """The pieces of the attempt that ``root`` started, however deep, still running."""
    return [work for work in root.lease.pieces() if work is not root and root in work.line()]


def _cancel(call: asyncio.Future[None], root: Work | None) -> None:
    if not call.done():
        call.cancel()
    for work in _descendants(root) if root is not None else ():
        task = work.task
        if task is not None and not task.done():
            task.cancel()


async def _settle(call: asyncio.Future[None], root: Work) -> None:
    """The hold was aborted: cancels the observer and what it started, again every 100 ms, until
    all of it has ended. A job in a thread can't be cancelled: it is waited for. Whatever still runs
    at the attempt's local lease deadline is the watchdog's: it ends the process
    (``stuck_handler="exit"``) or, with ``"warn"``, runs on and is still waited for, as a handler
    that ignores its cancellation is."""
    while True:
        rest = _descendants(root)
        tasks: list[asyncio.Future[Any]] = [w.task for w in rest if w.task is not None and not w.task.done()]
        if not call.done():
            tasks.append(call)
        if not tasks and not rest:
            return
        _cancel(call, root)
        if tasks:
            await asyncio.wait(tasks, timeout=0.1)
        else:
            await asyncio.sleep(0.01)
