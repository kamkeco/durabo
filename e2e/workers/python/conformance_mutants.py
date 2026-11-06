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
    elif mode in ("sdk-log-scalar", "sdk-log-number"):
        # Round 8's B1. sdk-log-scalar, Astra's mutant: the payload's ``order`` alone, in the message's
        # text and as an extra field of another name (lifecycle/two-steps). sdk-log-number: the
        # payload's numbers in the message's plain text, nameless, no field
        # (codec/values-stay-out-of-logs: its sentinel amount).
        original_init = _run.Run.__init__
        _anchor(mode, original_init, "self.claimed = claimed")

        def init(self: Any, rt: Any, claimed: Any, lease: Any) -> None:
            original_init(self, rt, claimed, lease)
            log = logging.getLogger("ripresa.worker")
            if mode == "sdk-log-scalar":
                order = claimed.payload["order"]
                log.warning("RV numeric payload %s", order, extra={"payload_order": order})
            else:
                numbers = [
                    v for v in claimed.payload.values() if isinstance(v, (int, float)) and not isinstance(v, bool)
                ]
                log.warning("started with " + " ".join(str(v) for v in numbers))

        _run.Run.__init__ = init  # type: ignore[method-assign]
        _applied(mode, "Run.__init__")
    elif mode == "sdk-log-leaf":
        # Round 8's B1: each short string a step returns in an object, as an extra field of its own
        # name (lifecycle/two-steps: reserve's seat "12A").
        original_store = _run.Run.store
        _anchor(mode, original_store, 'what = f"{kind} {name!r}"')

        async def store(self: Any, seq: int, kind: str, name: str, value: Any, **kwargs: Any) -> Any:
            ok = value.get("ok") if kind == "step" and isinstance(value, dict) else None
            if isinstance(ok, dict):
                fields = {k: v for k, v in ok.items() if isinstance(v, str)}
                logging.getLogger("ripresa.worker").info("step stored", extra=fields)
            return await original_store(self, seq, kind, name, value, **kwargs)

        _run.Run.store = store  # type: ignore[method-assign]
        _applied(mode, "Run.store")
    elif mode == "sdk-log-transaction":
        # Round 10's B1, Astra's round 9 wrapper: each scalar leaf of a transactional step's value,
        # logged as the step's transaction seals it, in the message and as a field of an unrelated
        # name (transactions/values-stay-out-of-logs: the lost COMMIT's and the live step's values).
        # Since Python round 13's encryption hook a transaction seals its value through the App's
        # codec (Codec.step), no longer through a module-level encode.
        from ripresa import _encryption, _transaction

        _anchor(mode, _transaction._attempt, 'plain = run.codec.step(value, f"transaction {name!r}")')
        original_step = _encryption.Codec.step

        def step(self: Any, value: Any, label: str) -> Any:
            if label.startswith("transaction "):
                log = logging.getLogger("ripresa.worker")

                def leaves(v: Any) -> None:
                    if isinstance(v, dict):
                        for item in v.values():
                            leaves(item)
                    elif isinstance(v, (list, tuple)):
                        for item in v:
                            leaves(item)
                    else:
                        log.warning("RV transaction scalar %s", v, extra={"unrelated": v})

                leaves(value)
            return original_step(self, value, label)

        _encryption.Codec.step = step  # type: ignore[method-assign]
        _applied(mode, "the transactional step's Codec.step")
    elif mode == "sdk-log-duration":
        # Round 10's B1: a sleep's duration, logged as the handler hands it to the SDK (the runner's
        # timedelta), in the message and as a field of an unrelated name.
        original_sleep = _context.Context.sleep
        _anchor(mode, original_sleep, 'delay_ms = duration_ms("duration", duration)')

        def sleep(self: Any, duration: Any, *, name: str = "sleep") -> Any:
            logging.getLogger("ripresa.worker").warning("RV duration sleep %s", duration, extra={"unrelated": duration})
            return original_sleep(self, duration, name=name)

        _context.Context.sleep = sleep  # type: ignore[method-assign]
        _applied(mode, "Context.sleep")
    else:
        sys.stderr.write(f"conformance mutant: no mutation {mode}\n")
        raise SystemExit(71)
