# Replay and determinism

A worker that picks up a task another worker left (it died, its lease ran out, the workflow slept)
has no memory of what ran before. It has the task's checkpoints. So it runs the handler again from
its first line, and every durable call the handler makes returns what was recorded for it instead
of running again: that's the replay. It is correct only if the handler, given the same records,
makes the same calls in the same order.

## What runs again, and what doesn't

On every attempt the handler's own code runs again; the functions of recorded steps don't. A
durable sleep ends the attempt, so the code after it always runs in a replay:

```python {data-test="greet" title="greet.py"}
import asyncio
import sys

import ripresa

app = ripresa.App("postgresql://ripresa:ripresa@localhost:5432/ripresa")


def compose(name: str) -> str:
    print(f"composed for {name}", flush=True)
    return f"Hello, {name}!"


def deliver(text: str) -> None:
    print(f"delivered {text}", flush=True)


@app.task("greet", queue="greetings")
async def greet(ctx: ripresa.Context, name: str) -> str:
    print("handler starts", flush=True)  # every attempt: it isn't a step
    text = await ctx.step("compose", lambda: compose(name))
    await ctx.sleep(1)  # durable: this attempt ends here, and the next one replays
    await ctx.step("deliver", lambda: deliver(text))
    return text


async def main() -> None:
    await app.migrate()
    ref = await greet.enqueue("Ada")
    print(await ref.result(timeout=60))


if __name__ == "__main__":
    if sys.argv[1:] == ["worker"]:
        asyncio.run(app.worker().run())
    else:
        asyncio.run(main())
```

With `python greet.py worker` running, `python greet.py` prints `Hello, Ada!`. The worker prints
`handler starts` once for each attempt (twice at least: before the sleep and after it), but
`composed for Ada` once: the second attempt got the composed text from the checkpoint.

## The rules a handler keeps

- **Durable calls are numbered in program order.** `ctx.step`, `ctx.sleep`, `ctx.race` and the
  waits take their sequence number when they are called, not when they finish. A replay that meets
  a different operation at a number quarantines the task, with the difference in its error
  ([a replay that meets another step at a seq quarantines the task with the difference](../../../e2e/tests/sdk-python/flow.e2e.ts)).
  So does a handler that returns while its history still holds operations it didn't replay (code
  that dropped its last operations): it is quarantined, not completed.
- **Decide inside steps.** Anything that can differ between two runs (the time, a random number, a
  value read from another service or the environment) is read inside a step, whose result the
  replay returns as recorded. Code outside steps must make the same calls from the same records.
- **Order-dependent combinators are unsupported.** `asyncio.wait(return_when=FIRST_COMPLETED)` may
  pick another winner on a replay, where recorded calls settle at once, and `asyncio.as_completed`
  may yield them in another order: use `ctx.race`, which records its winner. `asyncio.gather` and
  `TaskGroup` don't depend on order and are fine.
- **Durable calls belong to the handler.** One made inside a step's function raises `RipresaError`,
  since a replay returns the step's checkpoint without running it.
- **Control flow can't be swallowed.** `Suspended`, `Cancelled`, `LeaseLost`, `Nondeterminism` and
  `WorkerStopping` are `BaseException` subclasses: `except Exception` doesn't catch them.

A quarantined task stops where an operator sees it, with its reason, and nothing else of the batch
it was claimed in is held up
([a payload the handler type rejects quarantines that task alone; the rest of the batch runs](../../../e2e/tests/sdk-python/flow.e2e.ts)).
A long replay reads its history in pages
([a replay prefetches checkpoints in pages and runs none of them again](../../../e2e/tests/sdk-python/flow.e2e.ts)).

## Changing the code of running workflows

A deploy that changes what a handler calls, or in what order, changes what a replay meets. How code
changes while tasks are in flight (patches, versions and drains) is the core contract's
[Changing workflow code (E11)](../reference/core-contract.md#changing-workflow-code-e11).
`ctx.continue_as_new` starts a task's history afresh, which also bounds how long a replay gets
([continue_as_new starts a fresh history and keeps the mailbox: messages queued before it reach the next runs, in order](../../../e2e/tests/sdk-python/waits.e2e.ts)).

## Where this is specified

- The Python SDK's [durable API](../reference/python-sdk.md#durable-api): numbering, step failures,
  what a replay checks.
- What an SDK worker does with the history it replays: the core contract's
  [section 6](../reference/core-contract.md#6-what-an-sdk-worker-does).
