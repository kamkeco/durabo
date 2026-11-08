# Waits and child workflows

A workflow that waits (for a person's approval, for a webhook, for the twenty tasks it started)
can wait for days. Holding a worker, a connection or a thread for that long would make every crash
during the wait lose it, and every waiting workflow cost a worker slot. A Ripresa wait holds
nothing: the task is suspended in the database, and the message or the child that ends the wait
makes it ready again, for any worker.

## One wait, resolved once

A task waits on one thing at a time: a message on a topic (`ctx.receive`) or its children
(`ctx.wait_all`, `ctx.wait_first`). The wait resolves once, with one of three outcomes, recorded
as its checkpoint in the transaction that resolves it: a value (the message, or the children's
outcomes), a timeout, or a cancellation. Every replay sees that same outcome
([1,000 waiters, sends from 8 sessions, many before the wait registers: each gets its own message](../../../e2e/tests/waits/races.e2e.ts)).

- **Messages wait for their receiver.** A task's mailbox keeps messages per topic in send order,
  and a `receive` takes the oldest, so a message sent before anyone waits is never lost
  ([messages queue in send order per task and topic, and each receive takes the oldest](../../../e2e/tests/waits/mailbox.e2e.ts)).
  A message to a task that has finished isn't stored. `app.send` sends from outside any workflow
  (with `conn=`, in your transaction); `ctx.send` from a workflow, as a durable operation that a
  replay doesn't send again
  ([a durable send: delivered to a waiting receive, and not sent again when the sender's replay passes it](../../../e2e/tests/sdk-python/waits.e2e.ts)).
- **Children are tasks.** `ctx.spawn` enqueues a child and records it, so a replay returns the
  same child, and a worker killed during the spawns leaves each child existing once
  ([a worker killed during the spawns: after the takeover every child exists exactly once](../../../e2e/tests/sdk-python/waits.e2e.ts)).
  `wait_all` resolves once every child is final, with their outcomes in spawn order; `wait_first`
  with the first to finish, whatever the others do later
  ([wait_first: the first child to finish wins, with its index, whatever the others do later](../../../e2e/tests/sdk-python/waits.e2e.ts)).
- **A wait with no deadline that nothing resolves stays open.** Give a wait a `timeout` (seconds):
  it then returns `TimedOut()`, and a child wait cancels the children not final yet, unless
  `cancel_on_timeout=False`
  ([a timeout ladder on a message that never arrives climbs every rung](../../../e2e/tests/waits/timeouts.e2e.ts)).

```python {data-test="publish" title="publish.py"}
import asyncio
import sys

import ripresa

app = ripresa.App("postgresql://ripresa:ripresa@localhost:5432/ripresa")


def resize(size: int) -> str:
    print(f"resized to {size}", flush=True)
    return f"cat-{size}.png"


@app.task("thumbnail", queue="images")
async def thumbnail(ctx: ripresa.Context, size: int) -> str:
    return await ctx.step("resize", lambda: resize(size))


@app.task("publish", queue="images")
async def publish(ctx: ripresa.Context, name: str) -> list[str]:
    children = [await ctx.spawn(thumbnail, size) for size in (128, 512)]
    done = await ctx.wait_all(children)  # suspends: no worker holds the task meanwhile
    files = [c.result for c in done.children if isinstance(c, ripresa.ChildSucceeded)]
    approval = await ctx.receive("approval", timeout=86400)
    if isinstance(approval, ripresa.TimedOut):
        raise ripresa.NonRetryable(f"nobody approved {name} within a day")
    return files


async def main() -> None:
    await app.migrate()
    ref = await publish.enqueue("cat")
    await app.send(ref, "approval", "ok")  # kept in the mailbox until the receive takes it
    print(await ref.result(timeout=120))


if __name__ == "__main__":
    if sys.argv[1:] == ["worker"]:
        asyncio.run(app.worker().run())
    else:
        asyncio.run(main())
```

With `python publish.py worker` running, `python publish.py` prints
`['cat-128.png', 'cat-512.png']`. The approval was sent before the workflow asked for it, and was
waiting in its mailbox. The children ran on the parent's queue: a waiting parent holds no worker
slot, so they can, even with a single slot.

## Ownership and bounds

A parent owns its children: once it is final, maintenance cancels the children still open, one
level at a time, however deep the tree
([cancelling the root of a 10,000-level chain cancels every level, iteratively](../../../e2e/tests/waits/cascade.e2e.ts)).
Cancelling a waiting task resolves its wait as cancelled. A task holds at most its queue's
`max_task_messages` unread messages and `max_task_children` children that aren't final (10,000
each by default); beyond them `send` and `spawn` raise `ripresa.TaskBound`. A workflow that lives
for ever bounds its history with `ctx.continue_as_new`, which starts the task afresh and keeps its
mailbox.

## Where this is specified

- The core contract's [Waits, mailboxes and child workflows (E06)](../reference/core-contract.md#waits-mailboxes-and-child-workflows-e06).
- Guarantee G5 of [the failure model](../failure-model.md), and the Python SDK's
  [durable API](../reference/python-sdk.md#durable-api).
- [spawn and wait_all: each child once, its outcome in spawn order (a failure included), and the replay across the suspension runs nothing twice](../../../e2e/tests/sdk-python/waits.e2e.ts)
