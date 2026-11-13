"""RP005 is ``ripresa.WaitDeadlock`` (Python round 18, item 4; core contract, "Flow control (E09)"): a
parent on a queue whose limit is 1 and keeps slots spawns a child on the same queue and waits for it
without a timeout. The engine refuses the wait before storing anything; the SDK raises
``WaitDeadlock``, a workflow's programming error, so the task fails without retrying (it has three
attempts), stored with the type ``wait_deadlock``; a handler may catch it instead.

wait_deadlock.py   prints one JSON line: both tasks' state, attempts and error, and what was caught
"""

from __future__ import annotations

import asyncio
import json
from typing import Any

import psycopg
import ripresa

app = ripresa.App()
caught: list[str] = []
# Looked up so this script runs on an SDK from before round 18 too (the fails-before run): nothing is
# caught there, and the database error goes up as it is.
DEADLOCK: Any = getattr(ripresa, "WaitDeadlock", ())


@app.task("wd_child", queue="wd")
async def wd_child(ctx: ripresa.Context, p: dict[str, Any]) -> str:
    return "child"


@app.task("wd_parent", queue="wd", max_attempts=3)
async def wd_parent(ctx: ripresa.Context, p: dict[str, Any]) -> str:
    kid = await ctx.spawn(wd_child, {})
    try:
        await ctx.wait_all([kid])  # no timeout: the child needs the only slot, which the parent keeps
    except DEADLOCK as exc:
        caught.append(f"{type(exc).__name__}: {exc}")
        if p.get("catch"):
            return "caught"
        raise
    return "waited"


async def main() -> None:
    with psycopg.connect(app.dsn, autocommit=True) as db:
        db.execute("select * from ripresa_v1.put_queue('wd', '{\"max_running\": 1, \"keep_slots\": true}')")
    uncaught = await wd_parent.enqueue({})
    handled = await wd_parent.enqueue({"catch": True})
    worker = app.worker(queues=["wd"], lease=10.0, poll_interval=0.05, handle_signals=False)
    runner = asyncio.ensure_future(worker.run())
    out: dict[str, Any] = {}
    try:
        for name, ref in (("uncaught", uncaught), ("caught", handled)):
            try:
                out[name] = {"result": await asyncio.wait_for(app.result(ref.task_id), 30.0)}
            except ripresa.TaskFailed as exc:
                out[name] = {"failed": str(exc)}
            with psycopg.connect(app.dsn, autocommit=True) as db:
                row = db.execute(
                    "select state, epoch, failures, error->>'type' from ripresa_test.tasks where id = %s",
                    (ref.task_id,),
                ).fetchone()
            out[name]["row"] = list(row) if row else None
    finally:
        worker.stop()
        await asyncio.wait_for(runner, 30.0)
        await app.close()
    out["messages"] = caught
    print(json.dumps(out, default=str), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
