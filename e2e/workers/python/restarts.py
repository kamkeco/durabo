"""Workers started and stopped one after the other in one process (Astra's audit, PYA-S1): each
stopped worker's lease keeper must leave no thread behind, its logging thread included, which before
the fix waited on its queue for good.

restarts.py N     runs N workers in turn (queue restarts), each until it has run one task, then stops
                  it; prints the keeper threads still alive after each stop, by name
"""

from __future__ import annotations

import asyncio
import json
import logging
import sys
import threading
import time
from typing import Any

import psycopg
import ripresa

app = ripresa.App()
KEEPER_THREADS = ("ripresa-renewer", "ripresa-watchdog", "ripresa-watchdog-log")


@app.task("restarts_noop", queue="restarts")
async def restarts_noop(ctx: ripresa.Context, p: dict[str, Any]) -> int:
    return 1


def alive() -> dict[str, int]:
    names = [t.name for t in threading.enumerate() if t.is_alive()]
    return {name: names.count(name) for name in KEEPER_THREADS if name in names}


async def main(rounds: int) -> None:
    async with await psycopg.AsyncConnection.connect(app.dsn, autocommit=True) as db:
        for n in range(rounds):
            worker = app.worker(queues=["restarts"], concurrency=1, lease=10.0, poll_interval=0.1, handle_signals=False)
            runner = asyncio.ensure_future(worker.run())
            cur = await db.execute("select task_id from ripresa_v1.enqueue('restarts', 'restarts_noop', '{}')")
            row = await cur.fetchone()
            assert row is not None
            for _ in range(600):
                state = await (
                    await db.execute("select state from ripresa_test.tasks where id = %s", (row[0],))
                ).fetchone()
                if state is not None and state[0] == "succeeded":
                    break
                await asyncio.sleep(0.05)
            worker.stop()
            await asyncio.wait_for(runner, 30.0)
            until = time.monotonic() + 3.0  # a thread may take a moment to end after its stop
            while alive() and time.monotonic() < until:
                await asyncio.sleep(0.05)
            print(json.dumps({"round": n, "alive": alive()}), flush=True)


if __name__ == "__main__":
    ripresa.enable_logging(logging.INFO)
    asyncio.run(main(int(sys.argv[1])))
