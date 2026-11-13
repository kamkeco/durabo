"""The maintenance loop honours a tick report's due-now (Python round 18, item 4): a worker whose every
slot is busy ticks from its maintenance loop only; ``tick`` reports ``due_in`` 0 while a job stopped
at its bound with more to do (here ``promote``, 500 rows a batch for about 100 ms, behind 30,000
delayed tasks that came due at once). Before, the loop waited about a second between ticks whatever
the report said; now it ticks again at once, after a 10 ms floor.

tick_due_now.py   prints one JSON line: each tick's start, end and due_in while the backlog lasts
"""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any

import psycopg
import ripresa

app = ripresa.App()
release = asyncio.Event()
BACKLOG = 30_000


@app.task("dn_hold", queue="dn")
async def dn_hold(ctx: ripresa.Context, p: dict[str, Any]) -> str:
    await release.wait()  # the only slot stays busy: no idle tick of the claim loop
    return "done"


@app.task("dn_backlog", queue="dn-nobody")
async def dn_backlog(ctx: ripresa.Context, p: dict[str, Any]) -> str:
    return "never runs"


async def scheduled(db: psycopg.AsyncConnection[Any]) -> int:
    row = await (await db.execute("select count(*) from ripresa.tasks where state = 'scheduled'")).fetchone()
    return int(row[0]) if row else 0


async def main() -> None:
    for start in range(0, BACKLOG, 1_000):
        await app.enqueue_many([dn_backlog.item({"n": n}, delay=2.0) for n in range(start, start + 1_000)])
    hold = await dn_hold.enqueue({})
    worker = app.worker(queues=["dn"], concurrency=1, lease=30.0, poll_interval=0.05, handle_signals=False)
    ticks: list[list[float | None]] = []
    tick = worker._tick  # pyright: ignore[reportPrivateUsage]

    async def counted() -> float | None:
        began = time.monotonic()
        due_in = await tick()
        ticks.append([began, time.monotonic(), due_in])
        return due_in

    worker._tick = counted  # type: ignore[method-assign]  # pyright: ignore[reportPrivateUsage]
    runner = asyncio.ensure_future(worker.run())
    out: dict[str, Any] = {}
    try:
        async with await psycopg.AsyncConnection.connect(app.dsn, autocommit=True) as db:
            give_up = time.monotonic() + 30.0
            while (
                await (
                    await db.execute("select state from ripresa_test.tasks where id = %s", (hold.task_id,))
                ).fetchone()
            ) != ("running",) and time.monotonic() < give_up:
                await asyncio.sleep(0.05)
            first = len(ticks)
            await asyncio.sleep(2.5)  # the backlog's run_at passes: promote has 30,000 rows to move
            give_up = time.monotonic() + 60.0
            while await scheduled(db) > 0 and time.monotonic() < give_up:
                await asyncio.sleep(0.05)
            out["left"] = await scheduled(db)
            out["ticks"] = ticks[first:]
    finally:
        release.set()
        worker.stop()
        await asyncio.wait_for(runner, 30.0)
        await app.close()
    print(json.dumps(out), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
