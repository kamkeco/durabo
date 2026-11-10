"""A producer script that exits without closing its App (Python round 16, item 4): it enqueues
through ``task.sync.enqueue`` (or, with ``async``, ``await task.enqueue`` in ``asyncio.run``), prints
the moment it is done, and returns from the module. Before round 16 the sync pool was left to
psycopg_pool's ``__del__`` at shutdown: 20 s at exit and four "couldn't stop thread" warnings.

exit_unclosed.py sync | async
"""

from __future__ import annotations

import asyncio
import json
import sys
import time
from typing import Any

import ripresa

app = ripresa.App()


@app.task("exit_unclosed", queue="exit-unclosed")
async def exit_unclosed(ctx: ripresa.Context, p: dict[str, Any]) -> None:
    return None


if sys.argv[1] == "sync":
    ref = exit_unclosed.sync.enqueue({})
else:
    ref = asyncio.run(exit_unclosed.enqueue({}))
print(json.dumps({"task_id": str(ref.task_id), "done_at": time.time()}), flush=True)
