# Python quickstart

In about ten minutes you'll write a workflow of three steps and a sleep, run it on a worker, kill
that worker with `SIGKILL` in the middle of the workflow, and watch a second worker finish it, with
each step's effect made exactly once. You need [uv](https://docs.astral.sh/uv/), a checkout of the
Ripresa repository, and a PostgreSQL 15 to 18 you can create tables in.

## What a crash can and can't do

Read this first: it is what the rest of the page shows.

- **A crash can't lose a recorded step.** Each step's result is written to the database (its
  *checkpoint*) when the step returns. Whichever worker runs the workflow next *replays* it: a step
  that has a checkpoint returns it at once, and its code doesn't run again.
- **A crash can't lose a workflow.** A committed enqueue survives any crash. A task a dead worker
  held comes back after its *lease* runs out (30 seconds by default), and another worker takes it.
  A sleeping workflow is held by no worker at all, so a crash during a sleep costs nothing.
- **A crash can make a step run twice.** If a worker dies after a step has done its work but before
  the step's checkpoint is written, the next attempt runs that step again. Delivery is at least
  once, and so is every effect a step has outside the database: give such an effect an idempotency
  key (`ctx.idempotency_key`) the outside system deduplicates on, or, for writes to the same
  database, use a transactional step (`ctx.transaction`), whose writes commit with its checkpoint.
- **Code outside steps runs on every replay.** Keep it free of effects, and deterministic: the
  workflow must make the same steps in the same order every time it runs.

The [failure model](../failure-model.md) has every guarantee, every exception, and the test that
proves each one.

## 1. Get Ripresa

Nothing is published yet: install from a checkout of the repository. The commands below expect it
in a directory named `ripresa`, and work in a directory beside it.

```{.sh data-illustrative="placeholder: the repository's address"}
git clone <repository> ripresa
```

## 2. Get a PostgreSQL

Any PostgreSQL 15 to 18 works, as a role that may create tables. Without one at hand, start one in a
container:

```{.sh data-illustrative="needs-docker: the tests bring their own PostgreSQL"}
docker run -d --name ripresa-pg -e POSTGRES_PASSWORD=ripresa -p 5432:5432 postgres:17
```

Tell Ripresa where it is. Every program on this page reads `RIPRESA_DSN`:

```{.sh data-test="dsn"}
export RIPRESA_DSN=postgresql://postgres:ripresa@localhost:5432/postgres
```

## 3. Make a project

```{.sh data-test="project"}
mkdir quickstart && cd quickstart
uv init --bare --python 3.13
uv add --editable ../ripresa/sdk/python
uv add 'psycopg[binary]'
```

## 4. Install the engine

The engine is SQL in the database: tables, and the functions workers and producers call. This
installs it in a database that doesn't have it yet, then runs the migrations of the bundle this SDK
ships; in a database that has the engine already, it runs only the migrations it lacks. Running it
again is safe: it finds nothing left to do.

```{.sh data-test="migrate"}
uv run python -m ripresa migrate
```

In the database of step 2, which has no Ripresa yet, it says what it did:

```{.text data-test="migrate-output" data-output="migrate"}
installed the engine
migration 1 (base: the protocol 1 install): installed
schema version 1
```

## 5. Write the workflow

Save this as `workflow.py`. The table `effects` stands in for the outside world: a payment
provider, a warehouse, a carrier. Each step writes one row there, with the step's idempotency key,
the key a real provider would deduplicate on.

```{.python title="workflow.py" data-test="workflow"}
"""A checkout workflow: three steps and a sleep. Run this file to start a worker."""

import asyncio
import os
from pathlib import Path

import psycopg

import ripresa

app = ripresa.App()  # connects to RIPRESA_DSN


def effect(order_id: str, step: str, key: str) -> None:
    """The step's work, outside the workflow: one row in public.effects."""
    with psycopg.connect(os.environ["RIPRESA_DSN"], autocommit=True) as conn:
        conn.execute(
            "insert into public.effects (order_id, step, idempotency_key) values (%s, %s, %s)",
            (order_id, step, key),
        )
    print(f"{order_id}: {step}", flush=True)


@app.task("checkout", queue="quickstart")
def checkout(ctx: ripresa.SyncContext, order_id: str) -> None:
    key = ctx.idempotency_key("charge")
    ctx.step("charge", lambda: effect(order_id, "charge", key))
    key = ctx.idempotency_key("reserve")
    ctx.step("reserve", lambda: effect(order_id, "reserve", key))
    ctx.sleep(30)  # durable: no worker holds the workflow while it sleeps
    key = ctx.idempotency_key("ship")
    ctx.step("ship", lambda: effect(order_id, "ship", key))
    print(f"{order_id}: done", flush=True)


if __name__ == "__main__":
    with psycopg.connect(os.environ["RIPRESA_DSN"], autocommit=True) as conn:
        conn.execute(
            "create table if not exists public.effects ("
            " order_id text not null, step text not null, idempotency_key text not null,"
            " at timestamptz not null default now())"
        )
    Path("worker.pid").write_text(str(os.getpid()))  # so another terminal can kill this worker
    ripresa.enable_logging()  # the worker's log, on stderr
    asyncio.run(app.worker().run())
```

`ctx.step(name, fn)` runs `fn` once and records what it returned; `ctx.sleep(30)` hands the workflow
back to the database until 30 seconds have passed by the database's clock, and any worker picks it
up then. The `print` after the last step is outside every step, so it would run again on a replay:
it runs once here only because nothing comes after it.

## 6. Start a worker

```{.sh data-test="worker-1"}
uv run workflow.py
```

It logs that it has started, and waits for work. Leave it running.

## 7. Start the workflow

In a second terminal, in the `quickstart` directory, set `RIPRESA_DSN` again (the `export` of step
2), and save this as `enqueue.py`:

```{.python title="enqueue.py" data-test="enqueue-py"}
"""Starts the checkout workflow for an order."""

import sys

from workflow import app, checkout

order_id = sys.argv[1]
with app.sync:  # closes the producer's connections when done
    checkout.sync.enqueue(order_id)
print(f"enqueued checkout for {order_id}")
```

Then run it:

```{.sh data-test="enqueue"}
uv run enqueue.py order-1
```

```{.text data-test="enqueue-output" data-output="enqueue"}
enqueued checkout for order-1
```

The worker in the first terminal runs the first two steps, then the workflow sleeps for 30 seconds:

```{.text data-test="worker-1-output" data-output="worker-1"}
order-1: charge
order-1: reserve
```

## 8. Kill the worker

While the workflow sleeps, kill the worker, with no chance to clean up:

```{.sh data-test="kill"}
kill -KILL "$(cat worker.pid)"
```

## 9. Start another worker

In the first terminal, start a new worker, the same way:

```{.sh data-test="worker-2"}
uv run workflow.py
```

Once the 30 seconds are up, it takes the workflow over. It replays the first two steps from their
checkpoints, without running them, and runs the rest:

```{.text data-test="worker-2-output" data-output="worker-2"}
order-1: ship
order-1: done
```

## 10. Count the effects

In the second terminal, save this as `effects.py`, and run it:

```{.python title="effects.py" data-test="effects-py"}
"""How many times each step's effect happened."""

import os

import psycopg

with psycopg.connect(os.environ["RIPRESA_DSN"]) as conn:
    rows = conn.execute(
        "select step, count(*) from public.effects group by step order by min(at)"
    ).fetchall()
for step, count in rows:
    print(f"{step}: {count}")
```

```{.sh data-test="effects"}
uv run effects.py
```

```{.text data-test="effects-output" data-output="effects"}
charge: 1
reserve: 1
ship: 1
```

Each effect happened once. The first worker died holding nothing: the workflow was asleep, its
first two steps recorded. Kill a worker in the middle of a step instead and that step may run
again once its lease runs out (see the top of this page), which is what its idempotency key is for.

## Where next

- The [Python SDK's guide](../reference/python-sdk.md): producers, every durable call, workers,
  retries, and what the logs say.
- The [Python API](../reference/python.md), generated from the code.
