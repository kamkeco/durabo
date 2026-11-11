"""``python -m ripresa replay``: the application's handlers run against exported histories, with no
database (docs/design/versioning.md, section 2.4, "Replay"; core contract, "Changing workflow code
(E11)").

The histories are ``ripresa export``'s file, format 1: a header line, then each task's lines (``task``,
``attempt``, ``checkpoint``, ``wait_result``) ending with its ``end`` line, whose counts must match
the lines read, or the task is ``skipped`` (a file cut short, or spliced). The first complete copy
of a task id is kept.

Each task runs through the SDK's own replay machinery (``Run``), every durable call answered from
the history exactly as a worker's prefetched history answers it, so the checks are the worker's own:
no connection, no lease, no engine call, nothing written. The first durable call with no checkpoint
at its seq ends the replay there: past it production runs live (or, with checkpoints after it, needs
the call's live result). A recorded sleep is over; a wait without a recorded outcome ends the replay;
``continue_as_new`` ends it; ``ctx.patched`` is decided from the file's patches and highest seq. Code
outside durable calls runs, as on every replay in production.

One status per task: ``compatible`` (the whole recorded history replayed: the handler returned, or
reached the end of the history or a gap, whose seq the report gives), ``diverged`` (the first diverging
seq, with what the code did there and what the history has), ``undecodable`` (a payload or recorded
value the application can't read, named, never quoted), ``raised`` (the handler raised, outside a
replayed step failure, before the end of its history), ``unserved`` (no handler for the task's name
and version), ``skipped``. Exit status 0 when nothing diverged or was undecodable (and, with
``--fail-on``, nothing raised or was unserved), 1 otherwise, 2 for a usage error or a file it can't
read.
"""

from __future__ import annotations

import argparse
import asyncio
import contextvars
import functools
import importlib
import json
import multiprocessing
import os
import sys
import time
import uuid
from collections import Counter
from collections.abc import Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, NoReturn

from ._codec import parse_datetime
from ._errors import NONDETERMINISM, ControlFlow, Quarantined, RipresaError
from ._lease import Lease
from ._otel import Telemetry
from ._run import Checkpoint, Returned, Run
from ._sql import CHECKPOINTS, CONTINUE_AS_NEW, REPLAY_OUTLINE, WAIT_RESULTS, ClaimedTask
from ._work import task_factory

if TYPE_CHECKING:
    from ._app import App

FORMAT = 1
"""The export format this replay reads."""
STATUSES = ("compatible", "diverged", "undecodable", "raised", "unserved", "skipped")
_FAR = datetime(9999, 12, 31, tzinfo=UTC)  # the replay's claim time: every recorded sleep is over


class UsageError(Exception):
    """A usage error, or a file the replay can't read: exit status 2."""


class ReplayEnded(ControlFlow):
    """The replay reached the end of the recorded history (or a gap, or ``continue_as_new``): every
    durable call of the run raises it from now on, as a suspension's does in production."""


@dataclass
class History:
    """One task's lines from the file."""

    task: dict[str, Any]
    checkpoints: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])
    wait_results: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])
    attempts: int = 0
    end: dict[str, Any] | None = None

    @property
    def task_id(self) -> str:
        return str(self.task.get("task_id"))

    def complete(self) -> bool:
        """Its lines end with its ``end`` line, whose counts are the lines read."""
        end = self.end
        return end is not None and (end.get("attempts"), end.get("checkpoints"), end.get("wait_results")) == (
            self.attempts,
            len(self.checkpoints),
            len(self.wait_results),
        )


@dataclass
class Read:
    """What the file held: the complete histories in file order, and the ids skipped."""

    header: dict[str, Any]
    histories: list[History]
    skipped: list[dict[str, Any]]


def read_histories(path: str) -> Read:
    """Reads an export file (format 1). ``UsageError`` for a file it can't read or a format it
    doesn't know."""
    try:
        handle = sys.stdin if path == "-" else open(path, encoding="utf-8")  # noqa: SIM115 - closed below
    except OSError as exc:
        raise UsageError(f"can't read {path}: {exc.strerror}") from None
    try:
        lines = _lines(handle, path)
        header = next(lines, None)
        if header is None or header.get("type") != "export":
            raise UsageError(f"{path}: not an export file (its first line isn't the export header)")
        if header.get("format") != FORMAT:
            raise UsageError(f"{path}: export format {header.get('format')!r}, and this replay reads format {FORMAT}")
        histories: list[History] = []
        skipped: list[dict[str, Any]] = []
        seen: set[str] = set()
        current: History | None = None

        def close(history: History | None) -> None:
            if history is None:
                return
            if not history.complete():
                skipped.append(_brief(history.task) | {"status": "skipped", "why": _incomplete(history)})
            elif history.task_id not in seen:  # the first complete copy wins
                seen.add(history.task_id)
                histories.append(history)

        for line in lines:
            kind = line.get("type")
            if kind == "task":
                close(current)
                current = History(line)
                continue
            if current is None or str(line.get("task_id")) != current.task_id:
                # A line of no open task (its task line was cut off), or another task's in the middle
                # of this one's (spliced): the open task ends here, incomplete.
                close(current)
                current = None
                continue
            if kind == "attempt":
                current.attempts += 1
            elif kind == "checkpoint":
                current.checkpoints.append(line)
            elif kind == "wait_result":
                current.wait_results.append(line)
            elif kind == "end":
                current.end = line
                close(current)
                current = None
        close(current)
        # A task with a complete copy isn't skipped; one without is reported once.
        once: dict[str, dict[str, Any]] = {}
        for s in skipped:
            if s["task_id"] not in seen:
                once.setdefault(s["task_id"], s)
        return Read(header, histories, list(once.values()))
    finally:
        if handle is not sys.stdin:
            handle.close()


def _lines(handle: Any, path: str) -> Iterator[dict[str, Any]]:
    for number, text in enumerate(handle, 1):
        if not text.strip():
            continue
        try:
            line = json.loads(text)
        except ValueError:
            raise UsageError(f"{path}, line {number}: not a JSON object") from None
        if not isinstance(line, dict):
            raise UsageError(f"{path}, line {number}: not a JSON object")
        yield line


def _incomplete(history: History) -> str:
    if history.end is None:
        return "its lines end without its end line"
    return (
        f"its end line counts {history.end.get('attempts')} attempts, {history.end.get('checkpoints')} checkpoints and"
        f" {history.end.get('wait_results')} children's rows, the file has {history.attempts},"
        f" {len(history.checkpoints)} and {len(history.wait_results)}"
    )


def _brief(task: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "task_id": str(task.get("task_id")),
        "queue": task.get("queue"),
        "task": task.get("task"),
        "version": task.get("version"),
        "state": task.get("state"),
    }


# -- one task ----------------------------------------------------------------------------------------


class _Quiet(Telemetry):
    """No spans and no metrics: the replay isn't production work."""

    def __init__(self) -> None:
        self.tracer = None
        self.meter = None
        self.dropped = None


class _Offline:
    """The ``Runtime`` a replayed run gets: every history read answered from the file, and any call
    that would write (the first durable call past the history) ending the replay."""

    checkpoint_page = 1000

    def __init__(self, app: App, history: History) -> None:
        self.app = app
        self.codec = app.codec
        self.telemetry: Telemetry = _Quiet()
        rows = sorted(history.checkpoints, key=lambda c: int(c["seq"]))
        self.recorded = [c for c in rows if int(c["seq"]) >= 0]
        self._patches = [str(c["name"]) for c in sorted(rows, key=lambda c: -int(c["seq"])) if int(c["seq"]) < 0]
        self._results: dict[int, list[dict[str, Any]]] = {}
        for row in sorted(history.wait_results, key=lambda r: (int(r["seq"]), int(r["idx"]))):
            self._results.setdefault(int(row["seq"]), []).append(row)
        self.ended_at: int | None = None  # the seq the replay ended at (the end of the history, or a gap)
        self.continued = False

    async def fetch(
        self, sql: Any, params: tuple[Any, ...], retries: int = 3, *, lease: Lease | None = None
    ) -> list[dict[str, Any]]:
        if sql is CHECKPOINTS:
            _, after, page = params
            rows = [c for c in self.recorded if int(c["seq"]) > int(after)][: int(page)]
            return [{"seq": int(c["seq"]), "kind": c["kind"], "name": c["name"], "value": c["value"],
                     "created_at": c.get("created_at")} for c in rows]  # fmt: skip
        if sql is REPLAY_OUTLINE:
            last = int(self.recorded[-1]["seq"]) if self.recorded else -1
            return [{"last_seq": last, "patches": list(self._patches)}]
        if sql is WAIT_RESULTS:
            _, seq, after, page = params
            rows = [r for r in self._results.get(int(seq), []) if int(r["idx"]) > int(after)][: int(page)]
            return [{"idx": int(r["idx"]), "task_id": _uuid(r.get("child_id")), "state": r.get("state"),
                     "result": r.get("result"), "error": r.get("error")} for r in rows]  # fmt: skip
        if sql is CONTINUE_AS_NEW:
            self.continued = True
            raise ReplayEnded("the handler continued as new: the next run starts empty")
        # A write: the call that makes it has no checkpoint, so the history ends before it.
        seq = params[3] if len(params) > 3 and isinstance(params[3], int) else None
        if seq is not None and (self.ended_at is None or seq < self.ended_at):
            self.ended_at = seq
        raise ReplayEnded(f"the history ends before seq {seq}")

    async def transaction_pool(self) -> NoReturn:
        raise RipresaError("the offline replay has no database")

    def sync_transaction_pool(self) -> NoReturn:
        raise RipresaError("the offline replay has no database")

    async def engine_database(self) -> NoReturn:
        raise RipresaError("the offline replay has no database")

    def refused(self, exc: Exception, where: str) -> None:
        pass


class _OfflineRun(Run):
    """A ``Run`` whose first durable call without a checkpoint ends the replay instead of running."""

    def __init__(self, rt: _Offline, claimed: ClaimedTask, lease: Lease) -> None:
        super().__init__(rt, claimed, lease)
        self.offline = rt

    async def lookup(self, seq: int, kind: str, name: str) -> Checkpoint | None:
        found = await super().lookup(seq, kind, name)
        if found is None:
            if self.offline.ended_at is None or seq < self.offline.ended_at:
                self.offline.ended_at = seq
            ended = ReplayEnded(f"the history ends before seq {seq} ({kind} {name!r})")
            self.halt = ended
            raise ended
        return found


def _uuid(value: object) -> uuid.UUID | None:
    try:
        return uuid.UUID(str(value)) if value is not None else None
    except ValueError:
        return None


def _when(value: object) -> datetime | None:
    try:
        return parse_datetime(value) if isinstance(value, str) else None
    except ValueError:
        return None


async def replay_one(app: App, history: History, executor: ThreadPoolExecutor) -> dict[str, Any]:
    """Replays one task's history; its report line."""
    task = history.task
    out = _brief(task)
    given = task.get("version")
    version = given if isinstance(given, int) and not isinstance(given, bool) else 0
    handler = app.task_versions.get((str(task.get("task")), version))
    if handler is None:
        return out | {"status": "unserved"}
    task_id = _uuid(task.get("task_id"))
    if task_id is None:
        return out | {"status": "skipped", "why": "its task line has no task id"}
    epoch = int(task.get("epoch") or 0) + 1  # a new attempt: above epoch 1 once one ran, so it loads
    claimed = ClaimedTask(
        task_id=task_id, epoch=epoch, lease_token=None, lease_expires_at=None, queue=str(task.get("queue")),
        task=str(task.get("task")), handler_version=version, payload=task.get("payload"),
        headers=task.get("headers") or {}, failures=int(task.get("failures") or 0), max_attempts=1,
        enqueued_at=_when(task.get("enqueued_at")), parent_id=_uuid(task.get("parent_id")),
        root_id=_uuid(task.get("root_id")), deadline_at=None, now=_FAR, run=int(task.get("run") or 1),
    )  # fmt: skip
    rt = _Offline(app, history)
    lease = Lease(task_id, epoch, None, 1e9, time.monotonic())
    run = _OfflineRun(rt, claimed, lease)
    from ._context import Context, SyncContext
    from ._worker import _enter_async, _enter_sync  # pyright: ignore[reportPrivateUsage]

    loop = asyncio.get_running_loop()
    try:
        await run.outline()
        await run.load(0)
        returned: Returned
        if handler.is_async:
            returned = await asyncio.ensure_future(_enter_async(run, handler, Context(run), claimed.payload))
        else:
            entry = functools.partial(_enter_sync, run, handler, SyncContext(run, loop), claimed.payload)
            returned = await loop.run_in_executor(executor, functools.partial(contextvars.copy_context().run, entry))
        run.check()
        await run.returned()  # recorded operations left unreplayed: diverged
    except ReplayEnded:
        return out | _ended(rt)
    except ControlFlow as flow:
        return out | _stopped(run, rt, flow)
    except Exception as exc:  # noqa: BLE001 - whatever the handler raised is the report's
        if run.halt is not None:
            return out | _stopped(run, rt, run.halt)
        left = sorted(seq for seq in (int(c["seq"]) for c in rt.recorded) if seq not in run.replayed)
        if left:
            return out | {"status": "raised", "error_type": _qualname(exc), "seq": run.seq, "history_left": left[0]}
        return out | {"status": "compatible", "ended": "raised", "error_type": _qualname(exc)}
    if returned.error is not None:
        return out | {"status": "raised", "error_type": _qualname(returned.error), "seq": run.seq}
    return out | {"status": "compatible", "ended": "returned"}


def _ended(rt: _Offline) -> dict[str, Any]:
    if rt.continued:
        return {"status": "compatible", "ended": "continued_as_new"}
    seq = rt.ended_at
    gap = seq is not None and any(int(c["seq"]) > seq for c in rt.recorded)
    return {"status": "compatible", "ended": "gap" if gap else "history_end", "seq": seq}


def _stopped(run: Run, rt: _Offline, flow: BaseException) -> dict[str, Any]:
    if isinstance(flow, ReplayEnded):
        return _ended(rt)
    reason = run.pending_quarantine
    if isinstance(flow, Quarantined) and reason is not None:
        if reason.get("type") == NONDETERMINISM:
            return {
                "status": "diverged",
                "seq": reason.get("seq"),
                "replayed": reason.get("replayed"),
                "recorded": reason.get("recorded"),
                "message": reason.get("message"),
            }
        return {"status": "undecodable", "message": reason.get("message")}
    return {"status": "raised", "error_type": _qualname(flow), "seq": run.seq}


def _qualname(exc: BaseException) -> str:
    cls = type(exc)
    return f"{cls.__module__}.{cls.__qualname__}"


async def replay_all(app: App, histories: Sequence[History]) -> list[dict[str, Any]]:
    loop = asyncio.get_running_loop()
    loop.set_task_factory(task_factory(loop.get_task_factory()))
    out: list[dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=4, thread_name_prefix="ripresa-replay") as executor:
        for history in histories:
            out.append(await replay_one(app, history, executor))
    return out


# -- the command ------------------------------------------------------------------------------------


def load_app(spec: str) -> App:
    """``module:attribute``, imported from the current directory too."""
    from ._app import App

    module_name, sep, attribute = spec.partition(":")
    if not sep or not module_name or not attribute:
        raise UsageError(f"--app {spec!r}: expected module:attribute")
    if os.getcwd() not in sys.path:
        sys.path.insert(0, os.getcwd())
    try:
        module = importlib.import_module(module_name)
    except Exception as exc:  # noqa: BLE001 - the application's import failing is a usage error here
        raise UsageError(f"--app {spec!r}: importing {module_name} failed: {type(exc).__name__}: {exc}") from None
    app = getattr(module, attribute, None)
    if not isinstance(app, App):
        raise UsageError(f"--app {spec!r}: {module_name}.{attribute} isn't a ripresa.App")
    return app


def _chunk(spec: str, histories: list[History]) -> list[dict[str, Any]]:
    """A worker process's share (``--workers``): the app imported again there."""
    return asyncio.run(replay_all(load_app(spec), histories))


def replay(spec: str, histories: list[History], workers: int) -> list[dict[str, Any]]:
    """Every history's report line, in file order; ``workers`` processes, tasks dealt in turn."""
    if workers <= 1 or len(histories) <= 1:
        return asyncio.run(replay_all(load_app(spec), histories))
    shares = [histories[i::workers] for i in range(workers)]
    with multiprocessing.get_context("spawn").Pool(workers) as pool:
        results = pool.starmap(_chunk, [(spec, share) for share in shares])
    out: list[dict[str, Any]] = []
    for i in range(len(histories)):
        out.append(results[i % workers][i // workers])
    return out


def summary(lines: Sequence[Mapping[str, Any]], header: Mapping[str, Any]) -> dict[str, Any]:
    statuses = Counter(str(line["status"]) for line in lines)
    by_task: dict[tuple[str, Any], Counter[str]] = {}
    for line in lines:
        by_task.setdefault((str(line.get("task")), line.get("version")), Counter())[str(line["status"])] += 1
    return {
        "type": "summary",
        "tasks": len(lines),
        "statuses": {status: statuses.get(status, 0) for status in STATUSES},
        "by_task": [
            {"task": task, "version": version, "statuses": dict(sorted(counts.items()))}
            for (task, version), counts in sorted(by_task.items(), key=lambda kv: (kv[0][0], str(kv[0][1])))
        ],
        "snapshot": header.get("snapshot"),
    }


def _text(line: Mapping[str, Any]) -> str:
    head = f"{line.get('task_id')}  {line.get('task')} v{line.get('version')}  {line['status']}"
    status = line["status"]
    if status == "diverged":
        replayed: dict[str, Any] = line.get("replayed") or {}
        recorded: dict[str, Any] = line.get("recorded") or {}
        did = "returned" if replayed.get("kind") == "return" else f"ran {replayed.get('kind')} {replayed.get('name')!r}"
        return f"{head}: at seq {line.get('seq')} the code {did}; the history has {recorded.get('kind')} {recorded.get('name')!r}"
    if status == "compatible":
        ended = line.get("ended")
        where = {
            "returned": "the handler returned",
            "raised": f"the handler raised {line.get('error_type')} at the end of its history",
            "continued_as_new": "the handler continued as new",
            "gap": f"replayed to seq {line.get('seq')}, a call the recorded attempt didn't finish",
            "history_end": f"replayed to the end of its history (seq {line.get('seq')})",
        }.get(str(ended), str(ended))
        return f"{head}: {where}"
    if status == "undecodable":
        return f"{head}: {line.get('message')}"
    if status == "raised":
        return f"{head}: {line.get('error_type')} before seq {line.get('history_left', line.get('seq'))} of its history"
    if status == "unserved":
        return f"{head}: the application registers no handler for this task and version"
    return f"{head}: {line.get('why')}"


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m ripresa replay", description="Replays exported histories against the application's handlers."
    )
    parser.add_argument("--app", required=True, help="module:attribute of the ripresa.App")
    parser.add_argument("--histories", required=True, help="ripresa export's file (- for stdin)")
    parser.add_argument("--task", action="append", help="only this task name (repeatable)")
    parser.add_argument("--workers", type=int, default=1, help="processes, tasks dealt in turn (default 1)")
    parser.add_argument("--json", action="store_true", help="a JSON line per task, then a summary line")
    parser.add_argument("--fail-on", default="", help="also exit 1 on these statuses: raised, unserved")
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:
        return 0 if exc.code == 0 else 2
    fail_on = {s.strip() for s in args.fail_on.split(",") if s.strip()}
    unknown = sorted(fail_on - {"raised", "unserved"})
    if unknown or args.workers < 1:
        print("ripresa replay: --fail-on takes raised and unserved, --workers 1 or more", file=sys.stderr)
        return 2
    try:
        read = read_histories(args.histories)
        histories = [h for h in read.histories if not args.task or h.task.get("task") in args.task]
        skipped = [s for s in read.skipped if not args.task or s.get("task") in args.task]
        load_app(args.app)  # a usage error before any process starts
        lines = replay(args.app, histories, args.workers) + skipped
    except UsageError as exc:
        print(f"ripresa replay: {exc}", file=sys.stderr)
        return 2
    total = summary(lines, read.header)
    if args.json:
        for line in lines:
            print(json.dumps(line, default=str))
        print(json.dumps(total))
    else:
        for line in lines:
            print(_text(line))
        counts = ", ".join(f"{s} {n}" for s, n in total["statuses"].items())
        print(f"{total['tasks']} tasks: {counts}")
        for row in total["by_task"]:
            print(f"  {row['task']} v{row['version']}: " + ", ".join(f"{s} {n}" for s, n in row["statuses"].items()))
        if read.header.get("snapshot") != "whole":
            print("(each task was exported under its own snapshot: the file isn't one point in time)")
    statuses = total["statuses"]
    failed = statuses["diverged"] or statuses["undecodable"] or any(statuses[s] for s in fail_on)
    return 1 if failed else 0
