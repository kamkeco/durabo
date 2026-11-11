"""Reading a task's history in tests: ``history`` and ``assert_once`` (``ripresa.testing``)."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, cast

import psycopg

from .._clock import sync_fake_now

if TYPE_CHECKING:
    from .._app import App
    from .._codec import JSON

__all__ = ["Record", "assert_once", "history"]

_HISTORY = "select seq, kind, name, value from ripresa.checkpoints where task_id = %s order by seq"
# With the history layout (E17), a finished task's checkpoints are in ripresa.finished_checkpoints,
# and some may still be live while tick moves them: both places, each row in one.
_HISTORY_BOTH = (
    "select seq, kind, name, value from ("
    "select seq, kind, name, value from ripresa.checkpoints where task_id = %(id)s "
    "union all select seq, kind, name, value from ripresa.finished_checkpoints where task_id = %(id)s"
    ") as c order by seq"
)
_LAYOUT = "select to_regclass('ripresa.finished_checkpoints') is not null"


@dataclass(frozen=True)
class Record:
    """One durable call of a task's history: its ``seq``, ``kind`` (``step``, ``transaction``,
    ``sleep``, ``receive``, ...), ``name``, and ``value`` as stored with its ``ok`` member opened
    through the app's codec (decrypted with its encryption, if it has one)."""

    seq: int
    kind: str
    name: str
    value: JSON


async def history(app: App, task_id: uuid.UUID | str | Any) -> list[Record]:
    """The task's recorded durable calls in order, read as the test install's owner."""
    tid = getattr(task_id, "task_id", task_id)
    async with await psycopg.AsyncConnection.connect(app.dsn, autocommit=True) as conn:
        await sync_fake_now(app.clock, conn)  # asks for a test install too (PY15-B1, PY16-B2)
        layout = await (await conn.execute(_LAYOUT)).fetchone()
        if layout is not None and layout[0]:
            rows = await (await conn.execute(_HISTORY_BOTH, {"id": str(tid)})).fetchall()
        else:
            rows = await (await conn.execute(_HISTORY, (str(tid),))).fetchall()
    out: list[Record] = []
    for seq, kind, name, value in rows:
        stored: JSON = value
        if isinstance(stored, dict) and "ok" in stored:
            members = cast("dict[str, JSON]", stored)
            stored = {**members, "ok": app.codec.open(members["ok"], f"checkpoint {seq} ({name})")}
        out.append(Record(int(seq), str(kind), str(name), stored))
    return out


async def assert_once(app: App, task_id: uuid.UUID | str | Any, name: str, *, kind: str | None = None) -> Record:
    """Asserts the task's history holds exactly one durable call named ``name`` (of ``kind``), which
    the engine's first-write-wins checkpoints make its effect's single record; returns it."""
    found = [r for r in await history(app, task_id) if r.name == name and (kind is None or r.kind == kind)]
    if len(found) != 1:
        raise AssertionError(f"task {getattr(task_id, 'task_id', task_id)}: {len(found)} records named {name!r}, not 1")
    return found[0]
