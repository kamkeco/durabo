# Moving from DBOS

[DBOS Transact](https://github.com/dbos-inc/dbos-transact-py) and Durabo both make Python durable
on PostgreSQL alone: workflows made of steps, whose results are recorded, with queues, messages,
sleeps and transactions that commit with their step. The decorated functions move nearly as they
are. What changes is where they run: a DBOS workflow runs in the process that calls it, and a
Durabo task runs on whichever worker claims it, so a crashed process's work is taken over by any
other worker once its lease runs out, with nothing to configure.

This page maps DBOS's concepts and API to Durabo's, says what's stricter, and then moves one real
DBOS application, the starter app `dbos init` makes from DBOS's repository, to Durabo. The moved
application is tested: its test kills its process in both halves of a transaction and checks the
greeting was counted once (below). Durabo's Python package, environment variables, CLI and SQL
schemas still carry its former name, `ripresa`.

## Move new work, not live workflows

Don't convert workflows in flight: Durabo can't read DBOS's system database. Install Durabo's
engine (its own schemas, `ripresa` and `ripresa_v1`, in your application's database or another),
port one workflow, start Durabo workers for it, and send new work there. Keep the DBOS process
running, or launching on restart, until its last workflow of that kind is final: DBOS recovers a
process's pending workflows when it launches. Then remove the DBOS code.

## What maps to what

| DBOS | Durabo | Notes |
|---|---|---|
| `DBOS(config=...)`, `DBOS.launch()`, `system_database_url` | `ripresa.App()`, `RIPRESA_DSN`, `app.worker(...).run()` | The worker claims and runs tasks; producers only need the App |
| `@DBOS.workflow()` | `@app.task("name", queue=...)` | A task has a name and a queue; its handler takes the context first |
| calling a workflow, `DBOS.start_workflow(fn, ...)` | `task.enqueue(payload)`, then `ref.result(timeout=)` | It runs on a worker, never in the caller |
| `SetWorkflowID(id)` | `enqueue(..., idempotency_key=id)` | The same key returns the same task (`created` is false) |
| `@DBOS.step()` | `ctx.step(name, fn)` | Its result is recorded, and a replay returns it without running `fn` |
| `@db.transaction`, `@DBOS.transaction()` | `ctx.transaction(name, fn)` | `fn(conn)` runs on a psycopg connection to the engine's database, in the transaction that records the step |
| `DBOS.register_queue(name, ...)`, `DBOS.enqueue_workflow(queue, fn, ...)` | `@app.task(..., queue=name)`; `ctx.spawn` from a task, `enqueue` from outside | A queue exists from its first task; `ripresa_v1.put_queue` sets its limits |
| `handle.get_result()` on enqueued workflows | `ctx.wait_all(children)`, `ctx.wait_first` | The parent suspends, holding no worker, until its children are final |
| `worker_concurrency`, `global_concurrency`, `limiter` | the worker's `concurrency=`; the queue's `max_running`, `rate_limit` | Limits are the queue's, enforced by the claim in SQL for every worker |
| partitions, `queue_partition_key` | concurrency keys, `max_running_per_key`, `rate_limit_per_key` | SQL's `enqueue` takes a concurrency key; the Python SDK's doesn't yet |
| `DBOS.send(id, message, topic)`, `DBOS.recv(topic, timeout_seconds=)` | `ctx.send(target, topic, payload)`, `app.send`, `ctx.receive(topic, timeout=)` | The same model: a mailbox per task, taken in order. A timeout returns `TimedOut` |
| `DBOS.set_event`, `DBOS.get_event` | the task's result, or a message to the reader | No key-value events |
| `DBOS.sleep(seconds)` | `ctx.sleep(seconds)`, `ctx.sleep_until(when)` | On the database's clock; the sleeping task holds no worker |
| `DBOS.apply_schedules`, `@DBOS.scheduled` | `task.schedule(name, cron=...)` | The engine computes fire times and creates each occurrence once |
| `DBOS.cancel_workflow`, `resume_workflow`, `fork_workflow` | `app.cancel(id)`; the CLI's `tasks cancel`, `tasks resume`, `tasks rerun` | Resume keeps the checkpoints; rerun starts a new task from the beginning. Nothing forks from a step |
| `dbos migrate`, the template's migrations | `python -m ripresa migrate`, `app.migrate()`, and your own migrations | |
| `dbos start`, `dbos workflow list` | your worker's command; the [`ripresa` CLI](../reference/cli.md)'s `tasks list` | |

## What's stricter

**Any worker recovers.** A DBOS workflow is recovered when a process with its executor ID launches
again. A Durabo task's lease expires 30 seconds (the worker's `lease=`) after its worker stopped
renewing it, and the next `tick` makes it ready for any worker. While the lease holds, nobody else
can run the task, and once it's gone, the old attempt can't write: every checkpoint and transition
is checked against the attempt's epoch and lease under the task's row lock (`LeaseLost`).

**Effects outside the database.** A step that calls an API can run twice: the worker can die after
the call, before the step's result is recorded. DBOS's advice and Durabo's are the same, an
idempotency key; Durabo gives each step one that's stable across attempts,
`ctx.idempotency_key(name)`, and a fencing token, `ctx.fencing_token`, for an API that keeps the
highest epoch it has seen.

**Transactions share the engine's database.** A transactional step commits its SQL with the step's
record, so it runs on the database the engine is installed in. DBOS keeps the application's tables
(the datasource) and its system database apart; in Durabo, keep your tables in a schema of their
own in the engine's database, or use a plain step and an idempotency key for another database.

**Replay determinism.** Every durable call (step, transaction, sleep, receive, spawn, wait) is
numbered in program order, and a replay must make the same calls in the same order. One that meets
another call at a number, or returns while its history holds calls it didn't make, is quarantined
for an operator, with the difference in its error, rather than run on.

**Retention.** A finished task, its history included, is deleted by `tick`'s retention job once its
queue's `retention_ms` has passed (7 days by default): plan reads of old results with that in mind.

## Running it

- **The engine** is SQL in the database: `python -m ripresa migrate` installs it, or migrates it to
  the bundle the SDK ships, as the owner of Durabo's schemas. Running it again does nothing.
- **The tick** promotes due tasks, reaps lost leases, wakes timed-out waits and runs retention. Idle
  workers call it; nothing else needs to run.
- **Workers** run your tasks, in your process or in processes of their own: as many as you like, on
  any machine, each claiming from the queues it serves
  ([the Python SDK's workers](../reference/python-sdk.md#workers)).
- **The CLI** shows tasks, queues and workers, and makes the operator's changes, audited
  ([the CLI's reference](../reference/cli.md)).

## Moving DBOS's starter app

`dbos init` makes a project from the template `dbos/_templates/dbos-db-starter` in [DBOS's
repository at
`718d066`](https://github.com/dbos-inc/dbos-transact-py/tree/718d06613d9b7dc4c935e098e4608b6745267760/dbos/_templates/dbos-db-starter)
(3.3.0, MIT): a FastAPI app that greets visitors and counts the greetings in a table of its own.
Its core, as DBOS has it:

```{.python data-illustrative="other-library: the template's main.py, its workflow and transaction, shown for comparison"}
from dbos import DBOS, DBOSConfig, SQLAlchemyDatasource

from .schema import dbos_hello

DBOS(config=dbos_config)
db = SQLAlchemyDatasource.create(database_url)


@app.get("/greeting/{name}")
@DBOS.workflow()
def greeting_endpoint(name: str) -> str:
    return insert_greeting(name)


@db.transaction
def insert_greeting(name: str) -> str:
    query = dbos_hello.insert().values(name=name).returning(dbos_hello.c.greet_count)
    greet_count = db.sql_session().execute(query).scalar_one()
    greeting = f"Greetings, {name}! You have been greeted {greet_count} times."
    DBOS.logger.info(greeting)
    return greeting
```

Moved to Durabo, as `main.py`. One process serves the routes and runs the worker, as DBOS's does;
the routes use the standard library's HTTP server here, and FastAPI's would call the same two lines.

```{.python title="main.py" data-test="main"}
"""DBOS's starter app (dbos init's dbos-db-starter template), moved to Durabo.

It displays greetings to visitors and keeps track of how many times visitors have been greeted.
"""

import asyncio
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote

import psycopg

import ripresa

app = ripresa.App()  # RIPRESA_DSN: the engine's database, which holds dbos_hello too


# The workflow, now a task. Its transactional step runs its SQL in the transaction that records
# the step, so the greeting is counted exactly once, however the process dies.
@app.task("greeting", queue="greetings")
def greeting_workflow(ctx: ripresa.SyncContext, name: str) -> str:
    return ctx.transaction("insert-greeting", lambda conn: insert_greeting(conn, name))


def insert_greeting(conn: psycopg.Connection, name: str) -> str:
    row = conn.execute(
        "insert into dbos_hello (name) values (%s) returning greet_count", (name,)
    ).fetchone()
    greeting = f"Greetings, {name}! You have been greeted {row[0]} times."
    print(greeting, flush=True)
    return greeting


README = """<!DOCTYPE html>
<html lang="en">
<head><title>Welcome to Durabo!</title></head>
<body>
<h1>Welcome to Durabo!</h1>
<p>Visit the route <code>/greeting/{name}</code> to be greeted!<br>
For example, visit <a href="/greeting/ripresa">/greeting/ripresa</a>.<br>
The counter increments with each page visit.</p>
</body>
</html>
"""


class Routes(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        if self.path.startswith("/greeting/"):
            name = unquote(self.path.removeprefix("/greeting/"))
            ref = greeting_workflow.sync.enqueue(name)
            self.reply(200, "text/plain; charset=utf-8", ref.result(timeout=60))
        elif self.path == "/":
            self.reply(200, "text/html; charset=utf-8", README)
        else:
            self.reply(404, "text/plain; charset=utf-8", "not found")

    def reply(self, status: int, content_type: str, body: str) -> None:
        data = body.encode()
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


if __name__ == "__main__":
    server = ThreadingHTTPServer(("127.0.0.1", int(os.environ.get("PORT", "8000"))), Routes)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    print(f"serving http://127.0.0.1:{server.server_port}", flush=True)
    ripresa.enable_logging()  # the worker's log, on stderr
    asyncio.run(app.worker(queues=["greetings"]).run())
```

What changed:

- `@DBOS.workflow()` on the route becomes a task, and the route enqueues it and waits for its
  result. A worker in this process runs it; so would one anywhere else.
- `@db.transaction` becomes `ctx.transaction`, whose function gets the connection. The SQL is the
  same insert, written out: the step hands you a psycopg connection, not a SQLAlchemy session.
- `DBOS.logger.info` is a `print`, so you see when the insert runs: a replay doesn't run it again.

`dbos migrate` ran the template's `migrations/create_table.py`. Its job moves to `migrate.py`, which
also installs the engine:

```{.python title="migrate.py" data-test="migrate"}
"""dbos migrate's job, moved to Durabo: the engine, then the template's dbos_hello table."""

import os

import psycopg

from main import app

with app.sync:
    result = app.sync.migrate()
print(f"schema version {result.schema_version}", flush=True)

with psycopg.connect(os.environ["RIPRESA_DSN"], autocommit=True) as conn:
    conn.execute(
        "create table if not exists dbos_hello ("
        " greet_count serial primary key, name text not null)"
    )
print("dbos_hello is there", flush=True)
```

Run `python migrate.py`, then `python main.py` (DBOS's `dbos start`), and visit
`http://localhost:8000/greeting/dbos`.

## Moving a queue

DBOS's README fans work out to a queue and waits for each handle:

```{.python data-illustrative="other-library: DBOS's README, Durable Queues, shown for comparison"}
from dbos import DBOS

# Register your queues after calling DBOS.launch()
DBOS.register_queue("example_queue")


@DBOS.step()
def process_task(task):
    ...


@DBOS.workflow()
def process_tasks(tasks):
    task_handles = []
    # Enqueue each task so all tasks are processed concurrently.
    for task in tasks:
        handle = DBOS.enqueue_workflow("example_queue", process_task, task)
        task_handles.append(handle)
    # Wait for each task to complete and retrieve its result.
    # Return the results of all tasks.
    return [handle.get_result() for handle in task_handles]
```

In Durabo, each piece of work is a child task on the queue, and the parent waits for them all
without holding a worker. Saved as `fanout.py` and run as `python fanout.py a b c`, it runs a worker
in its own process, as DBOS does, and prints the results:

```{.python title="fanout.py" data-test="fanout"}
"""DBOS's durable queue example, moved to Durabo: fan out to a queue, then fan in."""

import asyncio
import sys

import ripresa

app = ripresa.App()  # connects to RIPRESA_DSN


@app.task("process-task", queue="example_queue")
async def process_task(ctx: ripresa.Context, task: str) -> str:
    return await ctx.step("process", lambda: task.upper())


@app.task("process-tasks", queue="workflows")
async def process_tasks(ctx: ripresa.Context, tasks: list[str]) -> list[str]:
    # Enqueue each task so all tasks are processed concurrently.
    children = [await ctx.spawn(process_task, task) for task in tasks]
    # Wait for each task to complete and retrieve its result.
    done = await ctx.wait_all(children)
    results = []
    for child in done.children:
        if not isinstance(child, ripresa.ChildSucceeded):
            raise ripresa.NonRetryable(f"task {child.task_id} ended {child.state}")
        results.append(child.result)
    # Return the results of all tasks.
    return results


async def main(tasks: list[str]) -> None:
    async with app:
        worker = app.worker(queues=["workflows", "example_queue"])
        running = asyncio.create_task(worker.run())
        ref = await process_tasks.enqueue(tasks)
        print(await ref.result(timeout=60), flush=True)
        worker.stop()
        await running


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1:]))
```

`max_running` on `example_queue` (set with `ripresa_v1.put_queue`) is DBOS's `global_concurrency`,
and `rate_limit` with `rate_interval_ms` its `limiter`.

## What the test shows

The tests, [DBOS's starter app, moved: its process dies before and after the greeting's commit, and the greeting is counted once](../../../e2e/tests/docs/migrate-dbos.e2e.ts)
and [DBOS's queue example, moved: fanned out to child tasks and fanned in, its results in order](../../../e2e/tests/docs/migrate-dbos.e2e.ts),
take `main.py`, `migrate.py` and `fanout.py` from this page as they are and run them on a real
database:

- `migrate.py` finds the engine installed and makes the table;
- a visit to `/greeting/dbos` starts the workflow, and the process dies inside the transaction,
  before its commit (the SDK's own fault point, which ends the process like `SIGKILL`): nothing is
  counted, the visit gets no answer;
- once the lease has run out, a new process takes the task over and dies again, this time after the
  commit, before the worker heard back: the greeting is counted, with the step's record;
- a third process replays the transaction from its record without running it, and the task
  finishes: one greeting, counted once, after two crashes;
- the next visit is the second greeting row. Its count is the row's `serial` key, as in DBOS's
  version, so the insert the first crash rolled back left a gap in it: count the rows, not the key,
  for an exact number;
- `fanout.py a b c` prints `['A', 'B', 'C']`.
