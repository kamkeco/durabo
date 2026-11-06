"""Kill points and handler_done from the Python SDK's own testing observer, ``boundary(point, info,
signal)`` (``ripresa.testing``; conformance/runner-protocol.md, "The SDK testing observer"), when the
SDK has it: conformance.py then passes ``Boundary`` to ``app.worker(boundary=...)`` and installs no
stand-in. Without it, conformance_observer.py stands in from outside the SDK. The stand-in goes once
``boundary()`` is in ``main``.

The SDK awaits the observer on the attempt's own path and cancels it when its signal aborts (a lost
lease, a cancellation, the worker's stop), so a kill point's hold ends there, as the protocol wants.
Mapping, as the stand-in reports them:

- ``worker_ready``: the worker registered (the runner's ``ready`` waits for it);
- ``after_claim``: a new attempt, held;
- ``after_checkpoint``: a step's or a transactional step's (after its COMMIT, the SDK's), held;
- ``before_sleep``, ``after_sleep`` (``suspended`` only), ``before_complete``, ``after_complete``
  (``ok`` only), ``before_fail``, ``after_fail``: held, with the instruction the handler noted;
- ``attempt_ended``: ``handler_done``, with the SDK's outcome; a ``completed`` attempt whose handler
  continued as new is ``continued``, which the SDK's outcomes don't name;
- nothing for a point with ``replayed`` true.

``BoundaryInfo`` names the task and epoch only, so a claimed child's parent (a send to ``"parent"``)
is known from the spawn this runner made, and a handler's run from ``ctx.run``.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any

from conformance_observer import AttemptState, KillPoint

HELD = frozenset({"before_sleep", "after_sleep", "before_complete", "after_complete", "before_fail", "after_fail"})


class Boundary:
    def __init__(self, emit: Callable[[dict[str, Any]], None], kill_point: KillPoint) -> None:
        self.attempts: dict[str, AttemptState] = {}
        self.parents: dict[str, str] = {}  # each child this runner spawned: its parent
        self.registered: asyncio.Event | None = None
        self._emit = emit
        self._kill_point = kill_point

    def install(self) -> None:
        self.registered = asyncio.Event()

    def spawned(self, child_id: str, parent_id: str) -> None:
        self.parents[child_id] = parent_id

    async def __call__(self, point: str, info: Any, signal: Any) -> None:
        if point == "worker_ready":
            assert self.registered is not None
            self.registered.set()
            return
        task_id, epoch = str(info.task_id), int(info.epoch)
        if point == "after_claim":
            state = AttemptState(task_id, epoch, 1, self.parents.get(task_id))
            self.attempts[task_id] = state
            await self._kill_point("after_claim", state, None, None)
            return
        state = self.attempts.get(task_id)
        if state is None or state.epoch != epoch or state.done:
            return
        if point == "attempt_ended":
            outcome = str(info.outcome or "aborted")
            self.done(state, "continued" if outcome == "completed" and state.continuing else outcome)
            return
        if info.replayed:
            return
        if point == "after_checkpoint":
            if info.kind in ("step", "transaction"):
                await self._kill_point(point, state, state.ops.get(str(info.name), (None, None))[0], str(info.name))
        elif point in ("before_sleep", "after_sleep"):
            if point == "before_sleep" or info.outcome == "suspended":
                await self._kill_point(point, state, state.ops.get(str(info.name), (None, None))[0], str(info.name))
        elif point in ("before_complete", "after_complete"):
            if point == "before_complete" or info.outcome == "ok":
                await self._kill_point(point, state, state.complete_op, None)
        elif point in HELD:
            await self._kill_point(point, state, state.fail_op, None)

    def done(self, state: AttemptState, outcome: str) -> None:
        """The attempt is over: report handler_done once."""
        if state.done:
            return
        state.done = True
        self._emit({"event": "handler_done", "task_id": state.task_id, "attempt": state.epoch, "outcome": outcome})
