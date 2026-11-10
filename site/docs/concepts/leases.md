# Leases and fencing

A worker can stop without dying: a long garbage-collection pause, a frozen VM, a network partition.
To the rest of the fleet that looks like a crash, and another worker takes the task over. Then the
first one wakes up, still in the middle of the task. Two workers running one task is the failure
leases and fencing exist for: only one of them may change the task.

## Leases

A worker that claims a task gets a **lease**, numbered by the task's *epoch*, which goes up with
every claim. The Python worker renews every lease it holds every third of the lease (`lease`, 30
seconds by default) on a connection of its own, and a watchdog aborts any handler whose lease
hasn't been renewed for two thirds of it, whether or not the renewal returned. A lease that runs
out is lost: the task is reaped by the first maintenance pass after the expiry that can lock it,
and retried; the lost lease is charged to the task's recovery budget (`max_losses`), never to
`max_attempts`
([with a ticker calling tick every second, each expired lease is reaped by the first tick after it expires](../../../e2e/tests/maintenance/recovery.e2e.ts),
[a lost lease charges losses, never failures: max_attempts 1 with retry none runs again](../../../e2e/tests/engine/recovery.e2e.ts)).

A claim whose reply came late runs nothing: before the handler's first line the worker checks that
at least half of the lease is left, and drops the task otherwise, to be recovered when its lease
runs out
([a claim reply that arrives with less than half the lease left is dropped unrun and not released: its lease runs out, then the task is recovered (PY-4)](../../../e2e/tests/sdk-python/late-claim.e2e.ts)).
The worker counts the lease from when it sent the claim; the engine's lease runs from when the claim
took the task, which is never earlier, so the worker's count errs on the safe side
([a late claim mints a lease that runs from when it took the task](../../../e2e/tests/claims/late.e2e.ts)).

## Fencing

Every write a worker makes for a task (a checkpoint, a renewal, the outcome) is checked against its
lease in the same transaction, under the task's row lock: the task must be running, at the
worker's epoch, with its lease token, and the lease must not have expired by the database's clock,
sampled once the lock is held. A call that fails the check writes nothing and gets `lease_lost`
(`renew` answers `lost`), with one exception that writes nothing either: an exact repeat of the call
that ended the attempt (the same task, epoch, token and operation, its arguments equal as JSON),
which is a retry after a lost reply, gets that call's original answer, an acknowledgement that
grants no authority
([each call that ends an attempt answers a repeat with its original response, and changes nothing](../../../e2e/tests/engine/replies.e2e.ts)).
So a worker whose lease ran out, or was taken over, writes nothing: not after a pause, not after a
partition, not when its call waited behind a lock while the takeover happened
([an expired lease that tick has not reaped can neither renew nor complete](../../../e2e/tests/engine/fencing.e2e.ts),
[a call that waited for the row computes and records its times from when it got the lock](../../../e2e/tests/engine/fence-clock.e2e.ts),
[SIGSTOP past the lease, then SIGCONT: the paused worker writes nothing after the takeover](../../../e2e/tests/sdk-python/fencing.e2e.ts)).

The lock fences; the clock only decides who wins between the holder and maintenance near the end
of the lease, and never lets two epochs write
([the state machine, section 5](../reference/spec/state-machine.md#5-fencing)).

## What fencing can't do

Fencing covers the engine's database. What a worker does *outside* it can still happen twice, and
at the same time: the first worker may be in the middle of an HTTP call when its lease runs out. The
SDK aborts the handler at its local deadline, before the database can consider the lease expired,
so a process that is merely slow stops first; one that is frozen runs on when it resumes, until its
next database call. Behind a silent partition the local deadline aborts the handler too
([a hanging renew: the local deadline aborts the handler before the lease expires](../../../e2e/tests/sdk-python/fencing.e2e.ts)).
Three tools narrow or close the gap:

```python {data-test="charge" title="charge.py"}
import asyncio
import sys

import ripresa

app = ripresa.App("postgresql://ripresa:ripresa@localhost:5432/ripresa")


def charge_card(order_id: str, key: str, token: str) -> str:
    # Your payment provider: it keeps one charge per idempotency key, and
    # refuses a token older than the highest epoch it has seen for the task.
    print(f"charging {order_id} with key {key}, token {token}", flush=True)
    return f"ch-{order_id}"


@app.task("charge", queue="payments", max_attempts=5)
async def charge(ctx: ripresa.Context, order_id: str) -> str:
    key = ctx.idempotency_key("charge")  # the same in every attempt
    token = str(ctx.fencing_token)  # "<task id>:<epoch>": this attempt's
    ctx.ensure_lease()  # raises LeaseLost if this attempt may no longer act
    return await ctx.step("charge", lambda: charge_card(order_id, key, token))


async def main() -> None:
    await app.migrate()
    ref = await charge.enqueue("o-1")
    print(await ref.result(timeout=60))


if __name__ == "__main__":
    if sys.argv[1:] == ["worker"]:
        asyncio.run(app.worker(lease=30).run())
    else:
        asyncio.run(main())
```

- `ctx.idempotency_key(step)` is `{task_id}:{seq}:{step}` in the task's first run, and
  `{task_id}:r{run}:{seq}:{step}` in each run after a `continue_as_new` (`ctx.run`). It is the same
  in every attempt of the run, so a provider that keeps one result per key charges once however many
  attempts call it
  ([ctx.idempotency_key is the same in every attempt, outside the step and in its function, and differs for a later step of the same name](../../../e2e/tests/sdk-python/transactions.e2e.ts),
  [review 7's rv_again: three runs of continue_as_new give three distinct keys, each the run's own](../../../e2e/tests/sdk-python/keys.e2e.ts)).
- `ctx.fencing_token` is the task id and this attempt's epoch. An external system that keeps the
  highest epoch it has seen per task and refuses older ones fences out an attempt that outlived its
  lease, which nothing on the worker's side can do.
- `ctx.ensure_lease()` raises `LeaseLost` once the attempt may no longer act: called right before
  an effect, after a long pause it fails before the effect. It narrows the window but can't close
  it, so the effect still needs the key or the token.

`python charge.py`, with `python charge.py worker` running, prints `ch-o-1`, and the worker's line
shows the key and the token, epoch 1.

## Where this is specified

- The fence: the core contract's [section 3](../reference/core-contract.md#3-fencing) and the state
  machine's [section 5](../reference/spec/state-machine.md#5-fencing), checked by the TLA+ model
  [`LeaseFencing.tla`](../../../specs/LeaseFencing.tla).
- Lost leases and partitions: the specification's [failure model](../reference/spec/failure-model.md#lost-leases)
  and guarantee G1 of [the failure model](../failure-model.md).
- What the Python worker does about leases: [Workers](../reference/python-sdk.md#workers).
