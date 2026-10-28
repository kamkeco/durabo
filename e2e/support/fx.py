"""Record side effects in the e2e ledger (the e2e.fx table) from a Python process.

Each call opens its own autocommit connection, so the record lands even while the caller's own
connections are partitioned or its transaction rolls back, the way an external API call would.
Pass the ledger URL (the `fx` fixture's `url`, the test database reached directly) separately
from the URL the worker itself uses, which may go through a fault proxy.

    import fx
    fx.record(fx_url, f"{task_id}/charge")                     # phase "done"
    fx.record(fx_url, f"{task_id}/s2", "start", task_id=task_id, attempt=epoch)
    await fx.record_async(fx_url, f"{task_id}/s2", "end")

Command line, for any other process: python fx.py <url> <effect> [phase]
Needs psycopg 3 (`uv run --with 'psycopg[binary]' python fx.py ...`).
"""

from __future__ import annotations

import json
import os
import sys
from typing import Any

import psycopg

_SQL = "select e2e.fx_record(%s::text, %s::text, %s::text, %s::bigint, %s::int, %s::jsonb)"


def _params(effect: str, phase: str, task_id: str | None, attempt: int | None, detail: Any) -> tuple[Any, ...]:
    return (effect, phase, task_id, attempt, os.getpid(), None if detail is None else json.dumps(detail))


def record(url: str, effect: str, phase: str = "done", *, task_id: str | None = None,
           attempt: int | None = None, detail: Any = None) -> int:
    """Records one effect and returns its fx.id."""
    with psycopg.connect(url, autocommit=True, connect_timeout=10) as conn:
        row = conn.execute(_SQL, _params(effect, phase, task_id, attempt, detail)).fetchone()
        assert row is not None
        return int(row[0])


async def record_async(url: str, effect: str, phase: str = "done", *, task_id: str | None = None,
                       attempt: int | None = None, detail: Any = None) -> int:
    """Records one effect from asyncio code and returns its fx.id."""
    async with await psycopg.AsyncConnection.connect(url, autocommit=True, connect_timeout=10) as conn:
        cursor = await conn.execute(_SQL, _params(effect, phase, task_id, attempt, detail))
        row = await cursor.fetchone()
        assert row is not None
        return int(row[0])


if __name__ == "__main__":
    if len(sys.argv) not in (3, 4):
        sys.exit("usage: python fx.py <url> <effect> [phase]")
    fx_id = record(sys.argv[1], sys.argv[2], sys.argv[3] if len(sys.argv) == 4 else "done")
    print(f"recorded {sys.argv[2]} as fx {fx_id}", flush=True)
