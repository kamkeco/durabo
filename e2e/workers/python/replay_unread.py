"""A replay that leaves a recorded checkpoint unread (final review B1): epoch 1 records ``charge``,
``fee`` and ``total``, then fails; epoch 2, by ``mode``, reads the history or leaves ``charge``
unread, and returns. Leaving it unread is nondeterminism (core contract, section 6, item 14),
however the code got past it:

  omit      the replay makes no durable call at all
  cancel    it reserves seq 0 for another step and cancels that call's task before it starts,
            then replays seqs 1 and 2
  close     it reserves seq 0 for another step and closes the call's coroutine unstarted, then
            replays seqs 1 and 2
  replay    it replays all three (the control: succeeds)
  deferred  it reserves all three first and awaits them in reverse order (succeeds)

Usage: replay_unread.py <mode> <checkpoint page>. Prints the task's row and history as JSON."""

import asyncio
import contextlib
import json
import sys

import psycopg
from psycopg.rows import dict_row

import ripresa
from ripresa import testing

app = ripresa.App()
mode, page = sys.argv[1], int(sys.argv[2])


@app.task("replay_unread", queue="replay_unread")
async def handler(ctx: ripresa.Context, payload: dict) -> str:
    if ctx.epoch == 1 or mode == "replay":
        await ctx.step("charge", lambda: "paid")
        await ctx.step("fee", lambda: 1)
        await ctx.step("total", lambda: 2)
        if ctx.epoch == 1:
            raise RuntimeError("fail after the checkpoints, so that epoch 2 replays them")
        return "replayed"
    if mode == "deferred":
        charge, fee, total = ctx.step("charge", lambda: "x"), ctx.step("fee", lambda: 0), ctx.step("total", lambda: 0)
        got = [await total, await fee, await charge]
        return f"deferred {got}"
    if mode == "cancel":
        pending = asyncio.create_task(ctx.step("renamed", lambda: "must not run"))
        pending.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await pending
    elif mode == "close":
        ctx.step("renamed", lambda: "must not run").close()
    if mode == "omit":
        return "history skipped"  # nothing reserved: the reservation counter still sees seq 0
    await ctx.step("fee", lambda: "must not run")
    await ctx.step("total", lambda: "must not run")
    return "history skipped"


async def main() -> None:
    ref = await handler.enqueue({}, max_attempts=2, retry=ripresa.RetryPolicy.fixed(0))
    async with testing.worker(app, queues=["replay_unread"], lease=10, concurrency=1, checkpoint_page=page):
        async with await psycopg.AsyncConnection.connect(app.dsn, autocommit=True, row_factory=dict_row) as db:
            for _ in range(3000):
                cur = await db.execute("select state, epoch, result, error from ripresa_v1.task(%s)", (ref.task_id,))
                row = await cur.fetchone()
                if row and row["state"] in ("succeeded", "quarantined", "failed"):
                    cur = await db.execute("select seq, kind, name from ripresa_v1.checkpoints(%s)", (ref.task_id,))
                    print(json.dumps({"task": row, "history": await cur.fetchall()}, default=str), flush=True)
                    return
                await asyncio.sleep(0.01)
            raise RuntimeError("the task did not settle")
    await app.close()


asyncio.run(main())
