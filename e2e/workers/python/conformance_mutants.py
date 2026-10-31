"""Mutation controls for the Python runner (e2e/tests/conformance/mutants.e2e.ts): one SDK guard
patched in the runner's own process by monkeypatching, never in the SDK's files, switched on by
``RIPRESA_CONFORMANCE_MUTANT``. Each checks its anchor first, the source text of the code it
replaces: a missing anchor stops the process at once (exit 71), so a refactor can't quietly disable
a control. Each application prints ``conformance mutant <mode>: applied to <what>`` on stderr, which
the control checks before it reads the scenario's verdict.
"""

from __future__ import annotations

import inspect
import json
import logging
import sys
from collections.abc import Callable
from typing import Any


def _anchor(mode: str, target: Callable[..., Any], text: str) -> None:
    try:
        source = inspect.getsource(target)
    except (OSError, TypeError):
        source = ""
    if text not in source:
        sys.stderr.write(f"conformance mutant {mode}: anchor absent in {target.__qualname__}: {text}\n")
        sys.stderr.flush()
        raise SystemExit(71)


def _applied(mode: str, what: str) -> None:
    sys.stderr.write(f"conformance mutant {mode}: applied to {what}\n")
    sys.stderr.flush()


def install(mode: str | None) -> None:
    if mode is None:
        return
    from ripresa import _context, _run
    from ripresa._errors import LeaseLost

    if mode == "sdk-fence":
        # Review B3: the lost-lease guard no longer raises, so the run goes on with its next operation.
        original = _run.Run.check
        _anchor(mode, original, 'exc = LeaseLost(f"task {self.task_id}: the lease is lost ({reason})")')

        def check(self: Any, *, ending: bool = True) -> None:
            try:
                original(self, ending=ending)
            except LeaseLost:
                self.halt = None

        _run.Run.check = check  # type: ignore[method-assign]
        _applied(mode, "Run.check")
    elif mode == "sdk-replay":
        # The replay's kind and name check gone: a renamed step replays another's checkpoint.
        original_lookup = _run.Run.lookup
        _anchor(mode, original_lookup, "if found is not None and (found.kind != kind or found.name != name):")

        async def lookup(self: Any, seq: int, kind: str, name: str) -> Any:
            self.check()
            self._check_spent()
            await self.flush()
            if seq > self._loaded_through:
                await self.load(seq, f"{kind} {name!r}", seq)
            return self._checkpoints.pop(seq, None)

        _run.Run.lookup = lookup  # type: ignore[method-assign]
        _applied(mode, "Run.lookup")
    elif mode == "sdk-error-replay":
        # Review B4: a replayed step failure is raised as another exception than the one recorded.
        _anchor(mode, _context.Context._replay, 'failure = rebuild(cast("dict[str, JSON]", inner))')
        _context.rebuild = lambda record: Exception("wrong replayed error")  # type: ignore[attr-defined]
        _applied(mode, "the replay's rebuild")
    elif mode == "sdk-log":
        # Review B1: the SDK logs each payload it starts a handler with, message and structured field.
        original_init = _run.Run.__init__
        _anchor(mode, original_init, "self.claimed = claimed")

        def init(self: Any, rt: Any, claimed: Any, lease: Any) -> None:
            original_init(self, rt, claimed, lease)
            logging.getLogger("ripresa.worker").warning(
                "payload %s",
                json.dumps(claimed.payload, default=str),
                extra={"sdk_specific": {"payload": claimed.payload}},
            )

        _run.Run.__init__ = init  # type: ignore[method-assign]
        _applied(mode, "Run.__init__")
    else:
        sys.stderr.write(f"conformance mutant: no mutation {mode}\n")
        raise SystemExit(71)
