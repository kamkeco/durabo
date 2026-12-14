"""The Python SDK's conformance runner (conformance/runner-protocol.md; conformance/runners.json names
it): the suite's commands mapped onto the SDK's public API. The producer side uses the App
(``Task.enqueue``, with a caller's own connection for a transaction; ``app.cancel``); the worker is
``app.worker()`` with the start command's options; each task's handler runs its instruction list
through the Context (conformance_handlers.py). Kill points and handler_done come from the SDK's
testing observer, ``ripresa.testing``'s ``boundary()``, when it has one (conformance_boundary.py),
and from the stand-in otherwise (conformance_observer.py).

    python e2e/workers/python/conformance.py            (the suite starts it, from the repository root)
    python e2e/workers/python/conformance.py <defect>   (broken-runners.e2e.ts: the SDK misconfigured, CONFIG_DEFECTS)

``RIPRESA_CONFORMANCE_MUTANT`` patches one SDK guard in this process (conformance_mutants.py).
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import math
import os
import re
import sys
import threading
import traceback
import uuid
from datetime import date, datetime
from typing import Any

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import conformance_mutants

conformance_mutants.install(os.environ.get("RIPRESA_CONFORMANCE_MUTANT"))

import psycopg
import ripresa
from ripresa import ValueProfileError

import conformance_errors
import conformance_handlers as handlers
from conformance_boundary import Boundary
from conformance_observer import AttemptState, Observer

try:  # the SDK's testing observer (Python round 12): the runner then needs no stand-in
    import ripresa.testing

    HAS_BOUNDARY = True
except ImportError:
    HAS_BOUNDARY = False

PROTOCOL = 1
SUPPORTS = [
    "step",
    "group",
    "sleep",
    "complete",
    "fail",
    "block",
    "keep_going",
    "transaction",
    *(handlers.E06 if handlers.HAS_E06 else ()),
    *(("patch",) if hasattr(ripresa.Context, "patched") else ()),  # E11's ctx.patched
    "wake_ups",  # an API beyond the core (runners.json ships): E07's listener, the worker option wake_ups (T26)
]
# The broken runners' controls that a Python application gets from the SDK's own options or its
# logging configuration, with no patch to the SDK (item 7). Both a1 occurrences end a UUID group.
LOG_WORKER = uuid.UUID("01234567-c4a1-4000-8000-0000000085a1")
CONFIG_DEFECTS: dict[str, dict[str, Any]] = {
    "worker-uuid": {"worker_id": LOG_WORKER},
    "leaky-worker-uuid": {"worker_id": LOG_WORKER},
    "leaky-uuid-key": {"worker_id": LOG_WORKER},
    "serial-worker": {"concurrency": 1},  # one handler at a time, whatever concurrency the suite asked for
    "debug-values": {"debug_values": True},  # diagnostics with the values they name, which by default carry none
    "leaky-logger": {},  # review B1: a logging filter that adds each task's payload to the records naming it
}
UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
STANDARD = set(vars(logging.LogRecord("", 0, "", 0, "", (), None))) | {"message", "asctime"}

defect = sys.argv[1] if len(sys.argv) > 1 else None
if defect is not None and defect not in CONFIG_DEFECTS:
    raise SystemExit(f"no configuration defect {defect}")


class Protocol:
    """JSON lines: commands on stdin, events on stdout (from any thread), logs on stderr."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._waiting: dict[int, asyncio.Future[None]] = {}
        self._next = 0

    def emit(self, event: dict[str, Any]) -> None:
        line = json.dumps(event, ensure_ascii=True, default=plain) + "\n"  # U+2028 and U+2029 escaped with the rest
        with self._lock:
            sys.stdout.write(line)
            sys.stdout.flush()

    async def kill_point(self, point: str, state: AttemptState, op: int | None, name: str | None) -> None:
        """Reports a kill point and waits for the suite's continue (runner-protocol.md, "Kill points")."""
        self._next += 1
        ident = self._next
        future: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._waiting[ident] = future
        event: dict[str, Any] = {
            "event": "kill_point",
            "id": ident,
            "point": point,
            "task_id": state.task_id,
            "attempt": state.epoch,
        }
        if op is not None:
            event["op"] = op
        if name is not None:
            event["name"] = name
        self.emit(event)
        try:
            await future
        finally:
            self._waiting.pop(ident, None)

    def go_on(self, ident: int) -> None:
        future = self._waiting.pop(ident, None)
        if future is not None and not future.done():
            future.set_result(None)


def plain(value: Any, seen: set[int] | None = None) -> Any:
    """A log field as JSON: what JSON can't hold as its text (datetimes, UUIDs, big or special
    numbers), exceptions with their type, message and traceback, cycles cut."""
    seen = set() if seen is None else seen
    if value is None or isinstance(value, (bool, str)):
        return value
    if isinstance(value, int):
        return value if abs(value) <= 2**53 - 1 else str(value)
    if isinstance(value, float):
        return value if math.isfinite(value) else str(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, uuid.UUID):
        return str(value)
    if id(value) in seen:
        return "[circular]"
    if isinstance(value, BaseException):
        seen.add(id(value))
        return {"type": type(value).__qualname__, "message": str(value), "args": plain(list(value.args), seen),
                "traceback": "".join(traceback.format_exception(type(value), value, value.__traceback__))}  # fmt: skip
    if isinstance(value, dict):
        seen.add(id(value))
        return {str(k): plain(v, seen) for k, v in value.items()}
    if isinstance(value, (list, tuple, set, frozenset)):
        seen.add(id(value))
        return [plain(v, seen) for v in value]
    return repr(value)


protocol = Protocol()
observer: Boundary | Observer = (Boundary if HAS_BOUNDARY else Observer)(protocol.emit, protocol.kill_point)
payloads: dict[str, Any] = {}  # each started task's payload: only the leaky-logger defect reads it


class Forward(logging.Handler):
    """The SDK's logs: every record of the ``ripresa`` loggers as a ``log`` event, its message and
    every structured field (its args, its extra attributes, its exception and stack), for the suite's
    log audit (runner-protocol.md, "Events"; review B1), and on stderr for people."""

    def emit(self, record: logging.LogRecord) -> None:
        try:
            fields: dict[str, Any] = {k: v for k, v in vars(record).items() if k not in STANDARD}
            fields["args"] = record.args
            if record.exc_info is not None and record.exc_info[1] is not None:
                fields["exception"] = record.exc_info[1]
            if record.stack_info:
                fields["stack"] = record.stack_info
            message = record.getMessage()
            protocol.emit(
                {"event": "log", "level": record.levelname.lower(), "message": message, "fields": plain(fields)}
            )
            sys.stderr.write(f"{record.levelname.lower()} {record.name}: {message}\n")
        except Exception:  # noqa: BLE001 - a log record the runner can't forward is a runner bug, said on stderr
            sys.stderr.write(f"conformance runner: could not forward a log record: {traceback.format_exc()}\n")


class LeakyFilter(logging.Filter):
    """The leaky-logger defect: the application's logging adds the payload of the task a record
    names, as one adding its request context would."""

    def filter(self, record: logging.LogRecord) -> bool:
        named = UUID.findall(" ".join(str(a) for a in (record.args if isinstance(record.args, tuple) else ())))
        for task_id in named:
            if task_id in payloads:
                record.payload = payloads[task_id]
        return True


def runtime() -> handlers.Runtime:
    def attempt(task_id: str) -> AttemptState | None:
        return observer.attempts.get(task_id)

    async def kill_point(point: str, state: AttemptState, op: int | None, name: str | None) -> None:
        await protocol.kill_point(point, state, op, name)

    def started(task_id: str, payload: Any) -> None:
        if defect == "leaky-logger":
            payloads[task_id] = payload

    def spawned(child_id: str, parent_id: str) -> None:
        if isinstance(observer, Boundary):
            observer.spawned(child_id, parent_id)

    return handlers.Runtime(protocol.emit, kill_point, attempt, started, spawned)


class Runner:
    def __init__(self) -> None:
        self.app: ripresa.App | None = None
        self.worker: ripresa.Worker | None = None
        self.running: asyncio.Task[None] | None = None
        self.url = ""
        self.handles: dict[str, Any] = {}

    async def start(self, command: dict[str, Any]) -> None:
        if command.get("protocol") != PROTOCOL:
            raise RuntimeError(f"runner protocol {PROTOCOL}, suite sent {command.get('protocol')}")
        self.url = command["database_url"]
        log = logging.getLogger("ripresa")
        log.setLevel(logging.DEBUG)
        log.propagate = False
        log.addHandler(Forward())
        if defect == "leaky-logger":
            for name in ("ripresa", "ripresa.worker", "ripresa.client"):
                logging.getLogger(name).addFilter(LeakyFilter())
        observer.install()
        self.app = ripresa.App(self.url)
        conformance_errors.register(command["handlers"])
        o = command["worker"]
        queue = o["queues"][0] if o["queues"] else "default"
        rt = runtime()
        for key, instructions in command["handlers"].items():
            # The definition's queue is only enqueue's default, which every enqueue command overrides.
            # A key name@v is version v of the task (E11: several versions of a task in one App).
            task, _, version = key.partition("@")
            self.handles[key] = self.app.task(task, queue=queue, version=int(version or 1))(
                handlers.handler_for(instructions, rt)
            )
        settings: dict[str, Any] = {
            "queues": o["queues"], "concurrency": o["concurrency"], "lease": o["lease_ms"] / 1000,
            "poll_interval": o["poll_ms"] / 1000, "shutdown_grace": o["shutdown_grace_ms"] / 1000,
            # Poll-only unless the scenario turns E07's listener on (T26): its session adds calls that
            # only scenarios about wake-ups expect; the listener runs through the runner's proxy too.
            "handle_signals": False, "wake_ups": bool(o.get("wake_ups", False)),
        }  # fmt: skip
        settings.update(CONFIG_DEFECTS.get(defect or "", {}))
        if isinstance(observer, Boundary):
            settings["boundary"] = observer
        self.worker = self.app.worker(**settings)
        self.running = asyncio.ensure_future(self.worker.run())
        self.running.add_done_callback(self._ended)
        assert observer.registered is not None
        registered = asyncio.ensure_future(observer.registered.wait())
        await asyncio.wait([registered, self.running], return_when=asyncio.FIRST_COMPLETED)
        if not registered.done():
            raise RuntimeError("the worker stopped before it registered")
        protocol.emit({"event": "ready", "runner": "python", "protocol": PROTOCOL, "supports": SUPPORTS})

    def _ended(self, task: asyncio.Task[None]) -> None:
        if task.cancelled() or task.exception() is None or getattr(self, "stopping", False):
            return
        exc = task.exception()
        protocol.emit(
            {
                "event": "fatal",
                "message": f"the worker stopped: {''.join(traceback.format_exception(type(exc), exc, exc.__traceback__))}",
            }
        )
        os._exit(70)

    async def enqueue(self, command: dict[str, Any]) -> None:
        options = {**handlers.enqueue_options(command.get("options")), "queue": command["queue"]}
        # E11: a version's handle enqueues that version (the SDK's API has no version option on enqueue).
        version = options.pop("handler_version", 1)
        key = command["task"] if version == 1 else f"{command['task']}@{version}"
        handle = self.handles.get(key)
        if handle is None:
            raise RuntimeError(f"no handler for task {key}: the runner enqueues only the tasks it was given")
        try:
            payload = handlers.native(command.get("payload"))
            if defect == "leaky-worker-uuid" and isinstance(payload, dict) and "a" in payload:
                # Include the rejected payload's first scalar next to the same ID in both channels.
                value = payload["a"][0]
                logging.getLogger("ripresa.client").warning(
                    "worker %s a=%s", LOG_WORKER, value, extra={"detail": f"worker {LOG_WORKER} a: {value}"}
                )
            if defect == "leaky-uuid-key" and isinstance(payload, dict):
                for name, value in payload.items():
                    if UUID.fullmatch(name):
                        logging.getLogger("ripresa.client").warning(
                            "%s=%s", name, value, extra={"detail": f"{name}: {value}", name: value}
                        )
            end = command.get("transaction")
            if end is None:
                ref = await handle.enqueue(payload, **options)
            else:
                # A producer call inside a transaction its caller owns (contract section 6, item 17).
                conn = await psycopg.AsyncConnection.connect(self.url)
                try:
                    ref = await handle.enqueue(payload, conn=conn, **options)
                    await (conn.commit() if end == "commit" else conn.rollback())
                finally:
                    await conn.close()
        except (ValueProfileError, psycopg.errors.DataError) as exc:
            protocol.emit({"event": "rejected", "id": command["id"], "error": "value_profile", "message": str(exc)})
            return
        except handlers.DRAINED as exc:  # E11: RP004, a drained (queue, task, version)
            protocol.emit({"event": "rejected", "id": command["id"], "error": "version_drained", "message": str(exc)})
            return
        except (ValueError, TypeError) as exc:
            # Refused with another error than the SDK's value-profile one: said as it is, for the suite to judge.
            protocol.emit({"event": "rejected", "id": command["id"], "error": type(exc).__name__, "message": str(exc)})
            return
        protocol.emit({"event": "enqueued", "id": command["id"], "task_id": str(ref.task_id), "created": ref.created})

    async def send(self, command: dict[str, Any]) -> None:
        """The producer's send (E06): ``app.send``, to a task id or a queue and idempotency key."""
        if not handlers.HAS_E06:
            raise conformance_errors.Unsupported("the Python SDK has no producer send (E06) on this branch")
        target = command["target"]
        to: Any = (
            target["task_id"]
            if "task_id" in target
            else {"queue": target["queue"], "idempotency_key": target["idempotency_key"]}
        )
        app: Any = self.app
        try:
            sent = await app.send(to, command["topic"], handlers.native(command.get("payload")))
        except ripresa.TaskBound as exc:  # type: ignore[attr-defined]
            protocol.emit(
                {
                    "event": "rejected",
                    "id": command["id"],
                    "error": "task_bound",
                    "bound": exc.bound,
                    "message": str(exc),
                }
            )
            return
        protocol.emit(
            {
                "event": "sent",
                "id": command["id"],
                "task_id": None if sent.task_id is None else str(sent.task_id),
                "delivery": sent.delivery,
            }
        )

    async def cancel(self, command: dict[str, Any]) -> None:
        assert self.app is not None
        status = await self.app.cancel(command["task_id"])
        protocol.emit({"event": "cancel_result", "id": command["id"], "status": str(getattr(status, "value", status))})

    async def stop(self, ident: int) -> None:
        """A graceful stop (contract section 6, step 8): the worker's own stop, then the connections closed."""
        self.stopping = True
        if self.worker is not None:
            self.worker.stop()
        if self.running is not None:
            with contextlib.suppress(BaseException):  # the worker's own error was reported when it happened
                await self.running
        if self.app is not None:
            await self.app.close()
        protocol.emit({"event": "stopped", "id": ident})
        logging.shutdown()
        os._exit(0)


async def main() -> None:
    loop = asyncio.get_running_loop()
    runner = Runner()
    lines: asyncio.Queue[bytes | None] = asyncio.Queue()

    def read() -> None:
        # Lines split at \n only (runner-protocol.md, "Framing"); EOF means the suite is gone.
        for raw in sys.stdin.buffer:
            loop.call_soon_threadsafe(lines.put_nowait, raw)
        loop.call_soon_threadsafe(lines.put_nowait, None)

    threading.Thread(target=read, name="conformance-stdin", daemon=True).start()
    pending: set[asyncio.Task[None]] = set()

    async def handle(command: dict[str, Any]) -> None:
        try:
            kind = command.get("type")
            if kind == "start":
                await runner.start(command)
            elif kind == "enqueue":
                await runner.enqueue(command)
            elif kind == "cancel":
                await runner.cancel(command)
            elif kind == "stop":
                await runner.stop(int(command["id"]))
            elif kind == "send":
                await runner.send(command)
        except Exception:  # noqa: BLE001 - the runner can't go on
            protocol.emit({"event": "fatal", "message": traceback.format_exc()})
            os._exit(70)

    while True:
        raw = await lines.get()
        if raw is None:
            os._exit(0)
        try:
            command = json.loads(raw.decode("utf-8"))
        except ValueError:
            protocol.emit({"event": "fatal", "message": f"not a JSON command: {raw[:200]!r}"})
            os._exit(70)
        if command.get("type") == "continue":
            protocol.go_on(int(command["id"]))
            continue
        task = asyncio.ensure_future(handle(command))
        pending.add(task)
        task.add_done_callback(pending.discard)


if __name__ == "__main__":
    asyncio.run(main())
