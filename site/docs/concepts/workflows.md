# Workflows and steps

A process that runs your code can die at any line: `SIGKILL`, an out-of-memory kill, a lost host.
Whatever it did in memory is gone. A Ripresa workflow is code written so that this doesn't matter:
what it has done is recorded in PostgreSQL as it goes, and another worker carries on from there.

## What a crash costs

A workflow is a task handler: a function you register with `@app.task`, run by a worker. Its
durable record is a list of checkpoints, one for each step it finished. Every engine call is one
transaction, so a crash before a checkpoint commits recorded nothing, and a crash after it recorded
all of it ([the failure model](../failure-model.md#crashes-boundary-by-boundary)):

| Where the worker dies | What happens next |
|---|---|
| inside a step, before its checkpoint commits | the lease runs out, the task is retried, and the replay **runs that step again** |
| after a checkpoint commits | the replay returns the stored result; the step doesn't run again |
| while the workflow sleeps or waits | nothing is lost: no worker holds it, and any worker picks it up when it's due |
| after the outcome commits | nothing to redo |

So a step's *result* is recorded once, but the code inside a step runs **at least once**: an email,
an HTTP call or a payment made in a step happens again if the worker dies after making it and
before its checkpoint commits. Give such an effect an idempotency key, `ctx.idempotency_key(step)`,
which is the same in every attempt; or, for writes to the engine's own database, make the step a
transactional step (`ctx.transaction`), whose SQL commits together with its checkpoint.

## A workflow

```python {data-test="fulfil" title="fulfil.py"}
import asyncio
import sys

import ripresa

app = ripresa.App("postgresql://ripresa:ripresa@localhost:5432/ripresa")


def reserve_stock(order_id: str) -> str:
    print(f"reserved {order_id}", flush=True)
    return f"r-{order_id}"


def ship(reservation: str) -> str:
    print(f"shipped {reservation}", flush=True)
    return f"parcel-{reservation}"


@app.task("fulfil", queue="orders", max_attempts=5)
async def fulfil(ctx: ripresa.Context, order_id: str) -> str:
    reservation = await ctx.step("reserve", lambda: reserve_stock(order_id))
    return await ctx.step("ship", lambda: ship(reservation))


async def main() -> None:
    await app.migrate()  # installs the engine, or migrates it to this SDK's bundle
    ref = await fulfil.enqueue("o-1")
    print(await ref.result(timeout=60))


if __name__ == "__main__":
    if sys.argv[1:] == ["worker"]:
        asyncio.run(app.worker().run())
    else:
        asyncio.run(main())
```

Run `python fulfil.py worker` in one terminal and `python fulfil.py` in another: the second
enqueues the task, the worker runs it, and the second prints `parcel-r-o-1`. Each step's function
runs once. Had the worker died between the two steps, the next worker's replay would have returned
`r-o-1` from the checkpoint without reserving stock again, and gone on to ship
([followed literally, a SIGKILLed worker's workflow finishes on another worker with each effect once](../../../e2e/tests/docs/quickstart.e2e.ts)).

## Steps

`await ctx.step(name, fn)` runs `fn` once and checkpoints its result; a replay returns the
checkpoint without running `fn`, and the first run returns the value decoded from its checkpoint
too, so both see the same thing. The value goes through the SDK's JSON codec and must fit the
engine's value profile ([the Python SDK's durable API](../reference/python-sdk.md#durable-api)).

- **Failures.** A step that raises fails just that step, by default once (`max_attempts=1`; give it
  more, and a `retry` policy, to retry the step in place). A failure the handler catches is
  checkpointed too, and a replay raises it again without running `fn`, so `except` takes the same
  branch every time. A failure that ends the handler fails the attempt, and the task's retry runs
  the step again.
- **Attempts.** A task's `max_attempts` counts failed attempts only; a lost lease is charged to the
  recovery budget (`max_losses`) instead, and sleeping, waiting and a graceful release cost nothing
  ([a lost lease charges losses, never failures: max_attempts 1 with retry none runs again](../../../e2e/tests/engine/recovery.e2e.ts),
  [release and sleep use up no attempts](../../../e2e/tests/engine/retries.e2e.ts)). Raise
  `ripresa.NonRetryable` to fail a task at once.
- **Names.** A step is identified by its place in the workflow, not only its name: a name may repeat
  ([repeated step names get distinct identities, across a replay](../../../e2e/tests/sdk-python/flow.e2e.ts)).
  Names starting with `ripresa:` are the SDK's own.

What makes the replay safe is the subject of [replay and determinism](replay.md); who may write a
checkpoint at all, of [leases and fencing](leases.md).

## Where this is specified

- The task's states and transitions: [the state machine](../reference/spec/state-machine.md).
- What an SDK's worker does with a claimed task, step by step: the core contract's
  [section 6](../reference/core-contract.md#6-what-an-sdk-worker-does).
- Crashes at each boundary: the specification's
  [failure model](../reference/spec/failure-model.md#crashes-at-each-boundary).
- [SIGKILL mid-step: another worker resumes from the checkpoint within the lease plus 1.5 s](../../../e2e/tests/sdk-python/fencing.e2e.ts)
