# Queues and flow control

Producers fail too: one can crash after its enqueue committed and before it heard so, and enqueue
again. And a fleet of workers can overwhelm what it calls: forty workers each running ten tasks
make four hundred calls at once to an API that takes five. Queues decide where work goes; idempotency
keys make an enqueue safe to repeat; flow control bounds how much runs at once, across every worker.

## Queues and enqueues

Every task is enqueued on a queue, and a worker claims from the queues of the tasks it serves, in
batches. An enqueue is one transaction: a crash before its commit made no task, and a crash after
it made the task whether or not the producer heard. A producer that retries gives the enqueue an
`idempotency_key`, and a repeat gets the original task back, scoped to its queue
([a repeated key returns the original task, scoped to its queue](../../../e2e/tests/engine/admin.e2e.ts)).
With `conn=`, the enqueue runs in your own transaction, and a rollback leaves no task
([enqueue inside the caller's transaction: a rollback leaves no task](../../../e2e/tests/sdk-python/producer.e2e.ts)).

```python {data-test="welcome" title="welcome.py"}
import asyncio
import sys

import ripresa

app = ripresa.App("postgresql://ripresa:ripresa@localhost:5432/ripresa")


def send_welcome(address: str, key: str) -> None:
    print(f"welcome sent to {address}, key {key}", flush=True)


@app.task("welcome", queue="emails", max_attempts=3)
async def welcome(ctx: ripresa.Context, address: str) -> str:
    await ctx.step("send", lambda: send_welcome(address, ctx.idempotency_key("send")))
    return address


async def main() -> None:
    await app.migrate()
    first = await welcome.enqueue("ada@example.com", idempotency_key="welcome:ada")
    again = await welcome.enqueue("ada@example.com", idempotency_key="welcome:ada")  # a retry
    print(f"same task: {first.task_id == again.task_id}, created: {first.created}, {again.created}")
    print(await first.result(timeout=60))


if __name__ == "__main__":
    if sys.argv[1:] == ["worker"]:
        asyncio.run(app.worker().run())
    else:
        asyncio.run(main())
```

`python welcome.py` prints `same task: True, created: True, False`, then, with
`python welcome.py worker` running, `ada@example.com`: one task, one welcome. Without a key, a
retried enqueue makes a second task.

An idle worker is woken by the enqueue that gives it work, through PostgreSQL's notifications, and
polls besides. A notification is only a hint: a lost one costs latency up to the poll interval,
never a task ([the specification's failure model, Notifications](../reference/spec/failure-model.md#notifications)).

## Flow control

Limits are settings of a queue, enforced in SQL by the claim itself, so they hold across every
worker of every SDK. Set them with `put_queue`:

```sql {data-test="limits"}
select name, max_running, max_running_per_key, max_outstanding
from ripresa_v1.put_queue('emails', '{"max_running": 5, "max_running_per_key": 1, "max_outstanding": 10000}');
```

- `max_running`: no slot of the queue's own limit is granted while this many of its tasks hold
  one, so a claim starts at most this many at once.
- `max_running_per_key`: the same for the tasks with one concurrency key (an enqueue's
  `concurrency_key`; tasks without a key aren't limited by it). The Python SDK's `enqueue` doesn't
  take a concurrency key yet; SQL's `enqueue` does.
- `max_outstanding`: admission. `enqueue` refuses a task with `RP001` while the queue has this
  many tasks in any state but succeeded, failed and cancelled: backpressure for producers.
- A limit is removed with JSON `null`.

A limit governs the slots granted from the change on, not the tasks already running. Lowering it
preempts nothing: tasks holding slots above the new limit keep running, and the limit owes the
difference, a debt the slots they free pay as they finish, so no slot is granted until the tasks
running under it are below the new limit. A limit set on a queue whose tasks are running doesn't
count them at all: they hold no slot of it, and claims fill its slots beside them. So a limit set or
lowered to protect a downstream service bounds its load only once the tasks running before the
change have finished. A raised or removed limit takes effect for the next claim, but tasks it already
holds may wait for the next maintenance pass (`tick`'s `flow` job) to be admitted
([a lowered limit takes slots back as tasks finish, and a raised one's held tasks are admitted by the next tick](../../../e2e/tests/flow/limits.e2e.ts);
the core contract's [Flow control (E09)](../reference/core-contract.md#flow-control-e09), and
invariant [I7](../reference/spec/invariants.md): never granted at the limit in force).

A task over a limit is *held*: it leaves the ready tasks, costs claims nothing, and is admitted
when a slot frees. A slot comes back however the attempt ends (complete, fail, release, a
cancellation, a sleep, a lost lease once maintenance reaps it), so a crash never leaks one
([a key runs at most its limit of tasks at once; the rest are held, and each freed slot admits one](../../../e2e/tests/flow/limits.e2e.ts),
[a slot is freed however the attempt ends: complete, fail, release, cancellation, sleep, a lost lease](../../../e2e/tests/flow/limits.e2e.ts),
[random claims, exits, sleeps and kills never over-allocate a slot or leak one past an eligible reaper pass](../../../e2e/tests/flow/crashes.e2e.ts)).

A sleeping or waiting task gives its slot back unless the queue says to keep it (`keep_slots`,
`keep_slots_per_key`). Keeping slots while a parent waits for children under the same limit can
stall that limit for good, once waiting parents hold all of its slots: give such children another
key or queue.

## Where this is specified

- Producers and workers in the SQL protocol: [sections 4 and 5](../reference/spec/sql-protocol.md#4-producers).
- Flow control: the core contract's [Flow control (E09)](../reference/core-contract.md#flow-control-e09),
  the TLA+ model [`FlowSlots.tla`](../../../specs/FlowSlots.tla), and guarantee G7 of
  [the failure model](../failure-model.md).
- The Python SDK's [producers](../reference/python-sdk.md#producers) and
  [workers](../reference/python-sdk.md#workers).
