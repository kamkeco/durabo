# ripresa (Python SDK)

Durable execution on plain PostgreSQL: producers and workers for the Ripresa engine, in plain
Python on psycopg 3. Async first, with a synchronous facade. CPython 3.11 or later: Ripresa 1.0
supports the versions still supported upstream at its release (3.10's support ended in October
2026), and CI runs each, 3.11 to 3.14; 3.15 runs too while in beta, allowed to fail, and is required
from 3.15.0. The engine contract is
[`docs/design/core-contract.md`](../../docs/design/core-contract.md); the plan is
[E12](../../epics/E12-python-sdk.md).

Stable for 1.x ([versioning](../../docs/versioning.md), release gate 2): every name `ripresa`,
`ripresa.encryption`, `ripresa.testing`, `ripresa.adapters.*` and the pytest plugin export, their
signatures and the behaviour this page documents, with `python -m ripresa`'s commands and flags, as
[docs/stable/python.md](../../docs/stable/python.md) lists them. Names and modules starting with
`_` are internal, and so are the few members whose docstring starts "Internal" (the SDK's own,
called across its modules). Experimental: `ripresa.testing`'s fault points (`arm` and the rest of the fault
injection), which name points inside the SDK's own steps.

```python {data-test="overview"}
import asyncio
from dataclasses import dataclass

import ripresa

app = ripresa.App("postgresql://user:pass@host/db")  # or RIPRESA_DSN


@dataclass
class Order:
    order_id: str
    cents: int


@app.task("charge", queue="orders", max_attempts=5)
async def charge(ctx: ripresa.Context, order: Order) -> int:
    key = ctx.idempotency_key("charge")  # stable across retries
    charged = await ctx.step("charge", lambda: call_payment_api(order, key))
    await ctx.sleep(60)  # durable: the worker lets go of the task
    await ctx.step("email", lambda: send_receipt(order))
    return charged


async def main() -> None:
    async with app:  # closes the app's pool on the way out
        await app.migrate()  # installs the engine, or migrates it to this SDK's bundle
        ref = await charge.enqueue(Order("o-1", 1250))  # checked against the handler's types
        print(await ref.result(timeout=120))


# In a worker process:  asyncio.run(app.worker(concurrency=16).run())
```

Synchronous handlers take a `ripresa.SyncContext` and run in the worker's thread pool; the
producer API has a synchronous facade: `charge.sync.enqueue(...)`, `app.sync.result(...)`, on a
pool of its own, which `with app.sync:` closes on the way out:

```python {data-test="sync"}
with app.sync:
    ref = charge.sync.enqueue(Order("o-2", 990))
    print(ref.result(timeout=120))
```

A script that never closes it still exits at once: the SDK closes open synchronous pools at
interpreter exit.

## Migrations

`await app.migrate()` (or `app.sync.migrate()`, or `python -m ripresa migrate [DSN]` from the
command line) runs the migration loop of the core contract's "Upgrades and history (E17)" as the
owner of Ripresa's schemas: the engine plans and records every step, and the SDK runs what it hands
out. A database without Ripresa gets the install first, in one transaction under a lock, so of two
`migrate()` calls racing on an empty database one installs and the other only runs the loop. The
bundle (`sql/migrations/bundle.json`)
and the install files ship inside the package, byte for byte. It returns a `MigrateResult`:
`installed`, `adopted`, `migrations` (each `(version, name, status)`), `ran` (each step it ran and
the engine's answer) and `schema_version`.

- It runs on a connection of its own, in autocommit, closed on every exit (an error, a deadline, a
  cancellation): that ends the session and releases the migration lock, however far it got.
- Cancelled (an `asyncio` deadline included), the async `migrate()` cancels the statement in flight
  and sends no other one, not even a batch's next run. It returns only once its session is closed
  and its backend gone, terminating the session if it doesn't close within 5 s. Cancelling it again
  meanwhile doesn't cut that short.
- `role=` (`--role`): connect as a member of the owner and `SET ROLE` to it.
- Another session holding the migration lock is waited for, the engine's advice logged, for up to
  `lock_wait` seconds (`--wait`, 60 by default), then `MigrationLockHeld` (with `.advice`).
  `takeover=True` (`--takeover`) ends a stuck session of the owner, or one of this same login role
  that set its role to the owner, instead; never another login's. The deadline holds while such a
  session takes its time to end: the engine waits about 1 s for it, then answers that it is still
  there (logged as the advice), and `migrate()` asks again until `lock_wait`. Each call that takes the
  lock runs under a `statement_timeout` of the time left (at least 50 ms), set before it as its own
  statement and set back after, so a takeover the engine waits on can't run past the deadline: a
  call canceled by it releases what it took (`migrate_unlock()`), closes the session and raises
  `MigrationLockHeld` (SQLSTATE `55P03`) naming the session that holds the lock.
- `dry_run=True` (`--dry-run`) writes nothing and returns the plan, `migrate_plan()`'s rows.
- A step that fails is recorded by the engine; a lock timeout, serialization failure or deadlock is
  tried again after a back-off, up to 20 in a row. Anything else raises `MigrationError`, naming
  the call or the step, its SQLSTATE and message; the next run resumes where this one stopped.
- The engine's refusals each add their own fix after its message: a step's report refused (`42501`)
  for an object in Ripresa's schemas another role owns (give it to the owner, and keep steps from
  giving objects away) or for a step that changed role memberships (the operator's: a release
  reaches roles through the role map); `track_counts` off at `migrate_begin` (turn it on for the
  session) or turned off by a step (`55000`: take that out of the statement); a nontx `REINDEX ...
  CONCURRENTLY` refused at load (`22023`: rebuild an index as a new one, or keep the `REINDEX` as a
  cleanup); and any `migrate_*` call at REPEATABLE READ or SERIALIZABLE (`25000`: the loop runs at
  READ COMMITTED, so a step changed the session's level). Only the first call's `42501` says that
  only the owner migrates.
- An install from before migrations, or a partial or damaged one, is refused, saying what to do.
  Once migrated, a database that doesn't speak this SDK's protocol raises `ProtocolMismatch`. A
  worker that meets one on any connection of its own (its pool's, the listener's, the renewal
  connection or a transaction pool's) stops as at shutdown, and `run()` raises it.
- `--json` prints the result, or the error, as one JSON object.

## Producers

- `await handle.enqueue(payload, *, conn=None, queue=, run_at=, delay=, priority=, max_attempts=,
  retry=, idempotency_key=, headers=, deadlines=)` returns a `TaskRef` (`task_id`, `created`). With
  `conn`, the enqueue runs on your psycopg connection, inside your transaction: a rollback removes
  the task. An option it doesn't take raises `ValueProfileError`, as every invalid argument does.
- `deadlines=Deadlines(start=, run=, total=, progress=)`, each in seconds or a timedelta, on the
  database's clock: `start` from `run_at` to the first claim and `total` from the enqueue fail the
  task for good; `run` (each attempt) and `progress` (between two checkpoints) fail the attempt as
  `deadline_exceeded`, which the retry policy may run again. `ctx.spawn` takes it too.
- `await app.enqueue_many([handle.item(payload, ...), ...], conn=None)`: all or nothing.
- A task handle, an item, a task reference and a `Child` belong to the App that made them, whose
  encryption policy their values are stored under: `app.enqueue`, `enqueue_many` and `send`, on
  `app` and `app.sync`, refuse another App's with `ValueProfileError` naming it (`task`,
  `items[i]`, `target`) and saying it belongs to another App, before any database call, so a batch
  holding one writes nothing. An item must come from `Task.item`. `cancel`, `info` and `result`
  take a task id and read it with the App you call; a reference's own methods use its App.
- `await app.cancel(id)`, `await app.info(id)`, `await ref.result(timeout=)` (polls; raises
  `TaskFailed`, `TaskCancelled` or `ResultTimeout`).
- Without `conn`, calls run on the app's pool (`app.sync` has its own), in autocommit. A pooled
  connection the server ended while it was idle (`pg_terminate_backend`, `idle_session_timeout`, a
  restart) is found so before the call is sent on it, without a round trip (its socket already
  holds the server's goodbye), and the call is made on another connection. A call that fails once
  sent raises: its outcome is unknown (an enqueue may have committed), so whether to make it again,
  with an `idempotency_key` say, is yours.
- Payloads, results and step values go through a JSON codec: JSON types, dataclasses, pydantic
  models (pydantic is optional), enums, datetimes (aware ones in UTC), dates and UUIDs. The
  engine's value profile is checked before any round trip and raises `ValueProfileError` naming
  the field: no NUL and no lone surrogate in any string or key; every number finite and within
  ±(2^53 − 1), fractions too (send larger exact numbers as strings); nesting depth 64; and sizes
  measured on jsonb's text, which writes numbers out in plain decimal (`1e-300` takes 302 bytes).
  Timestamps the engine reads (`run_at`, `sleep_until`) are sent in UTC.
- Durations are seconds (an int, a float or a timedelta): delays, sleeps, leases, receive and wait
  timeouts, deadlines, retry delays, and step and transaction timeouts. They become whole
  milliseconds, a fraction rounded up, on the decimal you wrote: `0.0015` is 2 ms, `2.007` is 2007
  ms, and a 1.5 ms timedelta is 2 ms. The arithmetic is exact: your `decimal` context plays no part.
  The waits that stay in the process (`result(timeout=)`, `migrate(lock_wait=)`, and the worker's
  `poll_interval`, `arm_delay`, `shutdown_grace` and `liveness_bound`) take a number of seconds, at most 100
  years. Every numeric argument out of range, NaN, infinite, a bool, or of the wrong type raises
  `ValueProfileError` naming it, however large it is.
- A stored value read back outside that profile (written into the rows by other means) quarantines
  its task as `undecodable_checkpoint` before your code sees it, whether it's a payload, a
  checkpoint, a received message or a child's outcome. Numbers are read exactly: a fraction beyond
  ±(2^53 − 1) is never rounded into range (`9007199254740991.4` isn't read as `9007199254740991`).
- What the engine still refuses raises `ValueProfileError` too: its `22023`, and PostgreSQL's
  input-decoding errors (`22P02`, `22P05`, `22021`, `22003`, `22007`, `22008`), whose messages
  quote the offending value: those give the SQLSTATE and a description of the SDK's own
  (`value: a value is not valid input for its type (SQLSTATE 22P02)`). A serialization
  failure (`40001`) or deadlock (`40P01`) runs the SDK's own call again, up to 5 times with a
  jittered backoff (`migrate()` runs its install again; its steps back off as the loop says); with `conn=` the transaction is
  yours, so it is raised for you to retry.

## Durable API

- `await ctx.step(name, fn, *, max_attempts=1, retry=None, timeout=None, returns=None)`: runs `fn`
  once and checkpoints its result; a replay returns the checkpoint without running `fn`. The first
  run also returns the value decoded from its checkpoint, so both see the same thing. The value must
  fit the value profile inside its checkpoint's `{"ok": value}`: 1,048,568 bytes and 63 levels (with
  encryption, its envelope). A larger one fails the step with a `ValueProfileError` naming it, before
  the round trip; so does a transactional step's, its transaction rolled back.
- Durable calls take their sequence number **when they are made**, in program order: `ctx.step`,
  `ctx.sleep` and `ctx.race` check their arguments, take the number and return a coroutine, which
  runs the call when awaited or scheduled (`asyncio.gather`, `create_task`, `TaskGroup`). A call
  its checks refuse takes no number. Durable calls belong to the handler: one made inside a step's
  function raises `RipresaError` (a replay returns the step's checkpoint without running it). Step
  names starting with `ripresa:` are reserved for the SDK's own checkpoints and refused.
- `await ctx.race(call, ...)`: settles like the first of these durable calls to settle (what
  `ctx.step` or `ctx.race` of the same context returned, not started yet, or a task running it),
  and records the winner's index as a step checkpoint named `ripresa:race`,
  `{"ok": index}`, at its own number, taken at the call after its calls' numbers. A replay waits for
  the recorded winner, whatever settles first then; code that passes fewer calls than the recorded
  index is nondeterministic. A failed winner raises its exception. The race runs coroutines as
  tasks; the losers run on and checkpoint as usual (pass a task to await a loser afterwards). A call
  that suspends the run (`ctx.sleep`, `ctx.sleep_until`) is refused at the race with a
  `ValueProfileError`, before the race takes its number: the engine keeps one wait per task, so
  race a timeout with the step's own `timeout` instead.
- **Order-dependent combinators over durable calls are unsupported:**
  `asyncio.wait(return_when=FIRST_COMPLETED)` may pick another winner on a replay, where replayed
  calls settle at once, and `asyncio.as_completed` may yield them in another order; use `ctx.race`.
  `asyncio.gather` and `TaskGroup` don't depend on order and are fine.
- **Step failures.** A step's checkpoint is `{"ok": value}` or `{"error": error}`. A failure the
  handler survives (it catches what the step raised) is checkpointed before the handler's next
  durable operation or its completion, and a replay raises it again without running `fn`, so
  `except SomeError` takes the branch it took the first time. The record keeps the importable class,
  the message, the args, the instance attributes and the data descriptors the class defines
  (`OSError.filename`, `__slots__`), in order, its `__cause__` and its implicit `__context__` (8
  links on any path, 16 exceptions in all), each when it is plain JSON. A replay builds an instance
  of exactly the recorded class, from its args, or, when the constructor doesn't take them back,
  without calling `__init__`, and raises it with the recorded context, never the exception the
  handler happens to be handling then. **Exact replay is checked when the failure is recorded:** the
  worker rebuilds the exception from the record at once, as jsonb gives it back, and compares the
  class itself, `str()`, args, attributes, data descriptors, cause and context, with exact types. If
  anything differs (args holding a tuple, bytes or a `-0.0`; an exception shared within the chain; an
  attribute holding an object; a class defined inside a function; a message too big to record), or
  the exception can't even be read (a `__str__` or an `args` getter that raises), the handler gets a
  `ripresa.StepError` (`type_name`, `message`, cut at 2,000 characters) instead, on the first run
  already and on every replay, with a warning in the log, so both runs take the same branch. A
  recorded class that is gone since (removed or renamed) quarantines the task as nondeterministic. A
  failure that ends the handler isn't checkpointed: a retry runs the step again. A `StepError`
  standing for a `NonRetryable` is non-retryable too (`retryable=False`). The fields beyond `type`
  and `message` (`module`, `args`, `attrs`, `slots`, `cause`, `context`, `suppress_context`,
  `traceback`) are
  this SDK's own encoding; conformance compares type, message and retryability only. A database
  error the server sent (psycopg's errors with an SQLSTATE) is recorded as both SDKs record one,
  `{"type": "DatabaseError", "message", "sqlstate"}` and nothing more (contract section 6, item 17),
  and the handler gets a retryable `StepError` whose `type_name` is `DatabaseError` and whose
  `sqlstate` is the code (`"23505"`), on the first run as on every replay, without a warning.
- `await ctx.transaction(name, fn, *, connection=None, max_attempts=1, retry=None, returns=None,
  isolation="read committed", timeout=None)`: a transactional step. `fn(conn)` runs its SQL on a connection to the
  engine's database inside a transaction, and that SQL commits together with the step's checkpoint,
  or neither commits; a replay returns the stored result without running `fn`. `isolation` is the
  transaction's level, which the SDK puts in its `BEGIN`: `"read committed"` (the default, whatever
  the session's default is), `"repeatable read"` or `"serializable"`. A serialization failure or a
  deadlock runs `fn` again in a new transaction, a few times, so `fn` must not make effects outside
  the database. `connection` is an idle connection of your own to the engine's database (its
  isolation setting is left as it was). `timeout` (seconds) bounds each try's `fn`, as a step's
  does: at its expiry the try fails with `StepTimeout`, retried like any failure, and the
  transaction rolls back (a sync handler's `fn` then runs in a helper thread). An `fn` that ignores
  the cancellation runs on, given up, but nothing it does commits: the worker's connection is
  closed under it; yours is rolled back once `fn` settles, never before, and the next step on it
  waits for that. Failing to get one of the worker's connections (its pool's 10 s checkout) is the
  step's failure too, retried and recorded like any other. Core contract, "Transactional steps (E08)".
- `await ctx.sleep(seconds_or_timedelta)`, `await ctx.sleep_until(aware_datetime)`: the database
  clock decides when the task wakes, on any worker. A sleep is a suspending call, and suspending
  calls (sleeps, `ctx.receive`, `ctx.wait_all`, `ctx.wait_first`) abort nothing (contract section 6,
  item 9): before it asks the engine, a sleep waits until every durable call that started before it
  has settled and been recorded (a step it didn't await included, and a step function its timeout
  gave up on), and checkpoints the failures survived meanwhile; durable calls made while it is in
  flight wait for its answer, so when it suspends the attempt they never start (they raise the
  suspension). Only then is the attempt's other code (a task the handler started that isn't a
  durable call) aborted. Its `Suspended` unwinds the handler; one
  that catches it and runs on gets a second before the process ends (exit status 70), and
  unguarded external effects made in that second may overlap the next attempt. Nothing after a sleep runs before its wake
  time: a replay that meets the sleep earlier (a task cancelled while asleep and resumed, say),
  judged by the database's time at the claim, suspends again until that same time, unless the
  engine's clock says that time has come, when the sleep is over and the handler goes on.
- Waits, mailboxes and child workflows (contract, "Waits, mailboxes and child workflows (E06)"),
  each a durable call that takes its sequence number when called, and the same in a sync handler
  without `await`:
  - `await ctx.spawn(task, payload, *, name=None, **options)` starts a child workflow and returns a
    `Child` (`task_id`, `created`); `task` is a task you define (its queue, version and result type)
    or a task's name (another app's: the queue is this task's unless `queue=` says, version 1 unless
    `handler_version=`). `options` are `enqueue`'s. A replay returns the same child.
  - `await ctx.wait_all(children, *, name="wait", timeout=None, cancel_on_timeout=True)` and
    `await ctx.wait_first(...)` suspend the run, like a sleep, until every child (or the first) is
    final: `AllDone(children=[ChildSucceeded | ChildFailed | ChildCancelled, ...])` in the order
    given, or `FirstDone(index, child)`, each child's result decoded into its task's result type and
    recorded once. With `timeout` (seconds) they may return `TimedOut()`; the children not final
    then are cancelled unless `cancel_on_timeout=False`.
  - `await ctx.receive(topic, *, name=None, timeout=None, returns=None)` takes the oldest message on
    `topic` from the task's mailbox, or suspends until one comes: `Received(value)`, or `TimedOut()`
    with a `timeout` (0 doesn't wait).
  - `await ctx.send(target, topic, payload, *, name=None)` sends as a durable operation (a replay
    doesn't send again) and returns `SendResult(task_id, delivery)`, the delivery being `delivered`,
    `queued`, `finished` or `not_found`. `target` is a task id, a `Child` or a task reference, or
    `{"queue": ..., "idempotency_key": ...}`. A message must fit the value profile inside its outcome
    envelope: 1,048,545 bytes and 63 levels.
  - `await ctx.continue_as_new(payload, *, handler_version=None, delay=None)` ends the run (the
    attempt succeeds; the old run's open children are cancelled) and starts the task again with the
    payload and an empty history, `ctx.run` one higher. Like a completion, it aborts the attempt's
    other code first. It takes no sequence number, so it may follow a call that failed.
  - `await app.send(target, topic, payload, *, conn=None)` (and `app.sync.send`) is the producer's
    send, from outside any workflow; with `conn=` it runs in your transaction.
  - `TaskBound` (stored type `task_bound`): a spawn beyond its queue's `max_task_children`, or a send
    beyond the target's `max_task_messages` (`bound` says which, read from the error's CONSTRAINT
    field); no durable call may follow it in that attempt. `WaitCancelled` (`wait_cancelled`, not
    retried): a replayed wait that recorded a cancellation (the task was cancelled while it waited,
    then resumed). `WaitDeadlock` (`wait_deadlock`, not retried; `RP005`): `wait_all`/`wait_first`
    without a timeout by a task that keeps the only slot of a concurrency limit, for a child that
    needs that slot, which could never end; the engine refuses it before storing anything, and no
    durable call may follow it in that attempt. Give the wait a timeout, or the child a deadline or
    another key.
- `ctx.idempotency_key(step)`: `{task_id}:{seq}:{step}` in the task's first run,
  `{task_id}:r{run}:{seq}:{step}` from its second (`ctx.run`), for calls to external systems.
- `ctx.fencing_token`: `FencingToken(task_id, epoch)` (`str()` gives `"<task_id>:<epoch>"`). An
  external system that keeps the highest epoch it has seen per task id and refuses older ones
  fences out an attempt that outlived its lease, which nothing on the worker's side can do.
- `ctx.ensure_lease()`: raises `LeaseLost` once this attempt may no longer act. Call it right before
  an external side effect: after a long pause it fails *before* the effect. It narrows the window
  but can't close it (the effect can still be in flight when the lease runs out), so external
  effects need an idempotency key, or the fencing token, to be safe.
- Raise `ripresa.NonRetryable` to fail a task without retrying.
- Durable operations are numbered in program order. A replay that meets a different operation at
  a number quarantines the task, with the difference in its error. So does a payload or a
  checkpoint the handler's types can't decode: only that task, the rest of a claimed batch runs.
  A handler that returns while its history still holds operations it didn't replay (code that
  dropped its last operations) has diverged too: it is quarantined, not completed. Diagnostics
  name the seq, kinds, names and fields, never values: no payload, result or checkpoint value
  reaches a task's error or the logs.
- Control flow (`Suspended`, `Cancelled`, `LeaseLost`, `Nondeterminism`, `WorkerStopping`) are
  `BaseException` subclasses: `except Exception` can't swallow them, and after one has been raised
  every further durable call in that attempt raises it again without running anything.
- **When the SDK's own database call fails inside a durable call** (a checkpoint write, a page of
  history, a sleep; core contract, section 6, item 19). With no answer, past the worker's retries (a
  lost connection, say), the record may be stored without the handler knowing: the attempt ends
  without recording anything, as after a lost lease (`LeaseLost`), and once the lease expires the
  task runs again, while its attempts last, and replays what was recorded. A call one of whose tries
  got no answer has none, whatever a later try's error, unless a later try succeeded: that try may
  have written the record. A page of history that fails ends the attempt the same way, whatever its
  error: it didn't return what the history holds, which may be the call's outcome. A write refused
  with an SQLSTATE wrote nothing: the error reaches the handler, and every later durable call of
  that attempt raises `RipresaError` at once (a call that has already begun looking its `seq` up
  runs to its end), so the handler can only return or raise, and the task's retry makes the call
  again. A cancellation of the handler's own (`asyncio.timeout` or `wait_for` around any durable
  call, `ctx.step`, `ctx.transaction`, `ctx.sleep`, `ctx.sleep_until` or `ctx.race`, or a cancelled
  task running one) never interrupts a record write: once the write has its answer, it is delivered
  in place of what the call would have given (a sleep that answers `elapsed` included).
  Landing anywhere else in the call (in its function, in a page of history), it is delivered at
  once. Wherever it lands, no durable call of that attempt follows it: the handler can only return
  or raise, and the task's retry replays the call. To bound a step's time, give it a `timeout`: its
  failure is recorded, and a replay raises it again.

## Schedules

Recurring tasks, declared in code beside the tasks they run (core contract, "Schedules (E10)"). The
engine computes every fire time, with PostgreSQL's time-zone database, and `tick` creates each
occurrence once, as an ordinary task.

```python {data-test="schedules"}
app = ripresa.App(dsn, owner="billing")  # the application's name for its schedules


@app.task("report", queue="reports")
async def report(ctx: ripresa.Context, payload: dict) -> None: ...


report.schedule("nightly-report", cron="0 3 * * *", time_zone="Europe/Paris", payload={"kind": "daily"})
report.schedule("hourly-sync", every=3600, overlap="skip", missed="latest")
```

- `task.schedule(name, ...)` (or `app.schedule(name, task, ...)`) takes exactly one of `cron` and
  `every` (seconds or a timedelta, from `anchor`), and `time_zone`, `payload`, the policies
  (`missed`: `skip`, `latest` or `catch_up` with `catch_up_max`; `grace`; `overlap`: `allow`,
  `skip` or `queue_one`) and each occurrence's options (`priority`, `max_attempts`, `retry`,
  `headers`, `deadlines`). It's checked when declared; what only the engine knows (a cron
  expression it refuses) raises `ValueProfileError` at the reconcile, naming its place.
- Every worker reconciles the declared schedules at startup, before its first claim
  (`reconcile_schedules=False` opts one out), and so does `await app.reconcile_schedules()` (or
  `app.sync.reconcile_schedules()`), which returns what happened to each (`Reconciled`). The
  owner's schedules in the database become exactly the declared ones: a new one is created, a
  changed one updated, and one the code no longer declares is deleted (its occurrences stay, as
  tasks). Every process of the application must declare the same set.
- An operator's pause stays: a reconcile changes definitions, never states, so a paused schedule
  stays paused, through a definition change too, until it's resumed. A name another owner holds is
  left alone, and the worker logs it as an error.
- Workers starting at once reconcile one after the other (the engine serializes on the owner's row):
  the first creates, the others find the schedules unchanged, and nothing is created twice.
- A reconcile with nothing changed (every schedule `unchanged`) changes no schedule, task or audit
  row. It writes one row only: the owner's row in `ripresa.schedule_owners`, which every reconcile
  locks and writes before it reads the set, so concurrent reconciles queue up and a REPEATABLE READ
  transaction whose snapshot predates another's change fails with `40001` rather than act on it.

## Workers

`app.worker(queues=None, concurrency=10, lease=30.0, poll_interval=1.0, arm_delay=0.25,
shutdown_grace=30.0, pool_size=None, threads=None, stuck_handler="exit", debug_values=False,
wake_ups=True, listener_dsn=None, reconcile_schedules=True)`:

- **Claims:** free slots are filled with one batch claim per queue, a freed slot is refilled at
  once, and one worker serves several queues. When nothing is claimed it calls `tick` and waits
  for a wake-up, the next due time or the poll interval, each wait a uniformly random 0.8 to 1.2
  times the interval, so a fleet started together doesn't poll in step. It also ticks at least once
  a second when busy.
- **Wake-ups** (`wake_ups=True`, the default; core contract, "Notifications (E07)"): an idle worker
  is woken by the enqueue that gives it work, instead of finding it at its next poll. Its listener,
  one connection of its own, LISTENs on the wake channels of the worker's queues (the engine's
  `queue_channels` says which) and, once claims return nothing, arms: the first idle worker of a
  shard holds its arm and producers notify it at their commit; others rely on it, and it hands over
  to them when it leaves. A worker gives up every key before it runs a task, so producers of a busy
  shard notify nobody. After its last task an idle worker doesn't arm at once: for `arm_delay`
  seconds (0.25 by default) it claims again about every 10 ms, and arms only once that time has
  passed with nothing claimed. A worker that gets its next task within it never arms between tasks,
  so producers that a fleet keeps up with notify nobody (each notifying commit takes PostgreSQL's
  cluster-wide NOTIFY lock), and a task enqueued meanwhile starts at one of those claims, within
  about 12 ms. Its cost is those claims: an idle worker claims about 100 times a second for up to
  `arm_delay` after its last task, so at a steady load (a task at least every `arm_delay`) it polls
  every 10 ms all the time. `arm_delay=0` arms at once. A wake-up has a cost that grows with the
  fleet: each notification reaches every worker process listening on the shard, and every one it
  covers claims, and arms again if it finds nothing. When tasks come further apart than `arm_delay`,
  every idle worker arms between them, so each enqueue wakes all of them. On a development machine
  (docs/performance/envelope-draft.md, "The fan-out, swept"), 16 worker processes at 8 tasks a second
  made about 190 `wake_arm` calls and 430 empty claims a second, 39 times the work's own claims and
  `complete`s; the overhead peaks near `processes / arm_delay` tasks a second (about 2,400 calls a
  second at 64 tasks a second for 16 processes), and falls to 4 times at 256. 4 processes at 8 tasks
  a second made about 200 overhead calls a second. To keep it down: run fewer worker processes with
  more `concurrency` each; run poll-only workers (`wake_ups=False`) where a start within the poll
  interval is fast enough; and size `arm_delay` so the fleet's tasks come closer together than it,
  as then no worker arms. Waking one worker per notification is planned for 1.1. The poll interval
  stays as the safety poll, and what no notification announces (a crashed worker's covered peers, a
  suppressed notification) waits for it. The listener needs a direct or session-pooled connection: through a transaction pooler (PgBouncer in
  transaction mode, RDS Proxy, Supavisor), LISTEN and the arm's session locks don't work, so give
  `listener_dsn`, a connection string that reaches the server directly or through a session pooler,
  while the pool uses the app's DSN. Its role should be the pool's role, or one the pool's role can
  see and signal: a lost listener's backend may still hold its arm, and the pool ends it (by its PID
  and start time) before the worker hands over. When the pool can't see it, the worker says so once,
  and a handover owed after a loss waits for the old backend to go, up to 2 minutes. A listener that
  can't connect, or is lost, is reconnected while the worker polls; one whose health ping never
  arrives three times in a row (a pooler in the way) is given up with a warning, and the worker only
  polls, sending the handovers it still owes from the pool. A stopping worker sends the handovers it
  owes before it gives up its keys. `wake_ups=False` only polls: an idle worker finds new work within
  about the poll interval.
- **Behind PgBouncer** (transaction mode, or any pooler that drops startup options): run workers
  with `wake_ups=False` (poll-only mode), or give `listener_dsn` a direct or session-pooled route,
  and put the session settings on the role: PgBouncer refuses the `options` startup parameter the
  SDK sends them in unless `ignore_startup_parameters` lists `options`, and then drops them. For the
  shortest lease of the workers on that role (3 s here):
  `ALTER ROLE app SET default_transaction_isolation = 'read committed'`,
  `ALTER ROLE app SET statement_timeout = '800ms'` (0.8 of a third of the lease, at most a third)
  and `ALTER ROLE app SET idle_in_transaction_session_timeout = '10s'` (four times that, at least
  10 s); `.github/scripts/pgbouncer-role.sh` does it for a lease you give. psycopg prepares the
  statements it reuses, which needs PgBouncer 1.21 or later with `max_prepared_statements` above 0.
  A worker, and a producer client at its first call, reads what its session runs with and refuses
  to start with `SessionSettingsError` (its `found` holds the values) unless all three hold: read
  committed, a statement timeout above 0 and at most a third of the lease (30 s for a producer
  client), and an idle-in-transaction timeout above 0 and at most four times that bound or 10 s.
  The message names each setting and the `ALTER ROLE` that fixes it. `migrate()` needs a direct or
  session-pooled connection: it holds a session lock.
- **Leases:** a renewal thread renews each held lease `lease / 3` after its claim or last renewal,
  in one `renew` call with every other lease at least half way there, on its own connection, so
  neither a handler that blocks the event loop nor a CPU-bound one stops renewal. A task shorter
  than `lease / 3` is never renewed, though the renewal connection opens (and says hello) when the
worker first holds a lease. Once the call that ends the attempt is sent (its `complete`,
  `fail`, a sleep or wait that suspends it), that call's answer decides: a renewal answered after
  it committed doesn't report the lease lost. A watchdog thread aborts any handler whose lease hasn't been renewed for `2/3` of the
  lease, measured from when the last successful claim or renew was sent, even when `renew` hangs;
  it also shuts down the renewal socket of a call that hangs longer than its timeout. A `busy`
  answer (another transaction holds the task's row; `renew` never waits for it) keeps the lease
  and asks again within 0.5 s, without counting as a renewal. A lost lease,
  a cancellation request and the local deadline all abort the handler (cancelled `cancel_requested`
  tasks are acknowledged). An async handler is cancelled again every 100 ms until it ends, so
  catching `CancelledError` once doesn't keep it running.
- **Late claims run nothing:** right before a handler's first line (and before its payload is
  decoded), the worker checks that at least half of the lease is left, measured from before the
  claim or the last renew was sent. A claim whose reply came late (another worker may have taken
  the task over meanwhile), or a sync handler that waited long in the thread pool's queue, is
  dropped without running. It isn't released: its lease runs out and `tick` recovers the task, so
  the next attempt can't start while the dropped one's lease still holds (contract, section 6,
  item 5).
- **No outcome while the attempt's code can still act.** The worker tracks the user code of each
  attempt: the handler, the step bodies it runs on their own (for a timeout), `ctx.race`'s tasks,
  and, through the task factory and default executor it installs on its loop, every task the
  handler's code creates (however deep, whatever context it is given) and every job it hands the
  default executor (`asyncio.to_thread`, `run_in_executor(None, ...)`). Payload decoding counts too
  (pydantic validators, `__post_init__`), and so do encoding the result (`model_dump`) and describing
  the handler's exception (`__str__`). An outcome that ends the attempt (complete, fail, release,
  the cancellation's acknowledgement, a quarantine, a sleep) first aborts all of it but the code
  that ends the attempt and the code waiting for that: its tasks are cancelled (again every 100 ms),
  its durable calls raise `ripresa.Abandoned`, and the lease is no longer renewed for it. Only steps
  whose function still runs are aborted: one whose function has returned still has its checkpoint
  written (the engine's fenced write, while the lease is held), so a replay doesn't run its effect
  again, and the next durable call of that code raises `Abandoned`. The
  outcome is written once that code has ended, after the step failures survived meanwhile are
  checkpointed; a thread ends only when its code returns. Not tracked: callbacks scheduled with
  `loop.call_later` and the like, threads
  and executors the application starts itself, and tasks created while the application had
  replaced the loop's task factory (the worker installs its own again, with a warning, at the next
  claim).
- **Long-lived objects: `with ripresa.untracked(): ...`.** Since the worker adopts every task a
  handler's code creates, an object that a handler creates lazily and the process keeps (a
  connection pool of your own, a client with background tasks) would belong to the first attempt
  that used it, and its tasks would be cancelled when that attempt ends. Create it inside
  `ripresa.untracked()`: the tasks created on the worker's loop and the jobs handed to its default
  executor inside the block, or by the tasks started there, however deep, aren't the attempt's.
  The SDK opens its own producer pool that way. **For long-lived infrastructure only, never for the
  attempt's own work:** what starts inside isn't tracked, so it isn't aborted when the attempt ends,
  the outcome doesn't wait for it, and the lease-deadline exit doesn't fence it. It can outlive the
  lease and act beside another worker's attempt of the same task. The code inside the block is
  still the handler's, and so are the durable calls it makes itself; never make one from a task or
  job started inside the block.
- **What runs on is fenced by ending the process.** A lease is renewed only while its attempt may go
  on: not once the attempt is aborted (a lost lease, a cancellation, a shutdown after its grace) or
  ending (see above). A step body its timeout gave up on keeps the deadline the lease had
  then, however long the handler keeps the lease. If user code of an attempt is still running at
  its *local lease deadline* (the lease, measured from before the last successful claim or renew
  was sent, less 5 % of it, 0.1 s to 1 s), or a second after the engine let go of the attempt (it
  suspended, or was cancelled or quarantined, and the handler caught that and ran on), the watchdog
  ends the process at once with `os._exit(70)` (`ripresa.EXIT_STUCK_HANDLER`): no `finally` blocks,
  no atexit handlers. The database can't let another worker take the task over before that
  deadline, so no code of the old attempt runs once another worker can, except in that second
  after a suspension: unguarded external effects made in it may overlap the next attempt. The cost:
  every other attempt in the process ends too, mid-flight, and its lease expires (it runs again
  elsewhere); run workers under a supervisor that restarts them. Some code can only be stopped this
  way: a sync handler (a thread), an async handler that blocks the event loop or swallows every
  `CancelledError`, a step body that ignores its timeout. `stuck_handler="warn"` logs CRITICAL
  instead and lets the code run on, at your risk; the outcome is then given up at the deadline, and
  `run()` returns at the deadline of what still runs, saying it runs on unguarded. The watchdog is
  a Python thread, which C code holding the GIL stops: as a backstop, while user code runs it keeps
  `faulthandler.dump_traceback_later(..., exit=True)` armed for half the margin after its own exit
  time, so faulthandler's thread, which needs no GIL, dumps every thread's traceback (files, lines
  and functions, no values) and ends the process with status 1 if the watchdog couldn't. That uses
  the process's one faulthandler timer; after SIGSTOP and SIGCONT past the deadline it may beat the
  watchdog.
- **Exit statuses**, shared with the TypeScript SDK: **70** (`ripresa.EXIT_STUCK_HANDLER`) when user
  code of an attempt is still running at its local lease deadline or a second after the engine let
  go of it; **71** (`ripresa.EXIT_KEEPER_FAILED`) when the lease keeper fails: if its renewal or
  watchdog thread dies, whatever the reason (a log handler that raises, say), the process exits at
  once, since nothing would renew or fence its leases any more; **1** when the faulthandler backstop
  ended it (C code held the GIL past the deadline). The watchdog itself never logs: its
  messages go through a queue to a logging thread, so a log handler that blocks or raises can't
  hold it. Your log handlers are user code: while one runs for a record of an attempt (the
  renewer's records included, for every attempt its renew call is for), it counts as that attempt's
  running code, so one that blocks holding up renewals ends the process at the local lease deadline
  (70).
- **Failures:** a handler's exception fails the attempt (retried unless it is a `NonRetryable`, a
  `ValueProfileError` or a `CodecError`), reported as an error object with its type, message,
  module and as much of its traceback as fits. Reports never fail: the object is cut to the
  engine's 64 KiB (UTF-8 bytes of its JSON) with a "…" marker, NUL and lone surrogates in the
  module and traceback become U+FFFD, and should the engine still refuse it, a minimal one is
  reported. A result outside the value profile (over 1 MiB, say) fails the task without a retry
  (spec issue OI-12), and so does an exception whose type or message holds a NUL or a lone
  surrogate: it's reported as `value_profile`, quoting nothing of it, never under its own type.
- **Shutdown:** SIGTERM or SIGINT stops claiming, gives running handlers `shutdown_grace` seconds,
  renewing their leases meanwhile, then aborts them and releases their leases without using up
  attempts. A second signal skips the grace period. The release aborts the attempt's other tracked
  code and waits for it, unrenewed: if it hasn't ended by
  the local lease deadline, the lease isn't released, and the process ends there (exit status 70),
  or with `stuck_handler="warn"`, `run()` returns then.
- **Connections, bounded and fixed:** one pool of `pool_size` connections (default
  `min(concurrency, 4) + 1`) on the event loop for claims, ticks, checkpoints and transitions, plus
  one dedicated connection in the renewal thread, and with wake-ups the listener (on `listener_dsn`
  if given). The producer API has its own small pool (4), opened on first use and kept by the
  process, even when a handler's enqueue opens it.
- **Timeouts on every connection:** connect timeout, TCP keepalives, TCP user timeout and a
  statement timeout. A worker's own connections derive them from the lease, shorter than
  `lease / 3` where libpq allows it (its connect timeout can't go below 2 s and keepalive settings
  are whole seconds; TCP user timeout only exists on Linux). The renewal connection is also bounded
  client-side by the watchdog. The listener has no statement timeout (it sits idle between calls)
  but keepalives, a TCP user timeout, a 5 s client-side timeout on each call, and its health ping
  every 10 s. Exactly, with `t = lease / 3`:

  | Connections | connect | keepalives: idle, interval, count | TCP user timeout | statement timeout | idle in transaction |
  |---|---|---|---|---|---|
  | the worker's pool, the renewal connection, both transaction pools | max(2 s, ⌈0.8 t⌉) | max(1 s, ⌊t / 2⌋), max(1 s, ⌊t / 4⌋), 2 | max(500 ms, 0.8 t) | max(200 ms, 0.8 t) | max(10 s, 4 × statement timeout) |
  | the producers' pools (async and sync), `migrate()`'s session | 10 s | 10 s, 5 s, 3 | 30 s | 30 s | 120 s |
  | the listener | 5 s | 10 s, 5 s, 3 | 30 s | none | none |

  A 10 s lease gives the first row 3 s, 1 s, 1 s, 2, 2,666 ms, 2,666 ms and 10,664 ms.
- **READ COMMITTED on the SDK's own connections:** every connection the SDK opens for its engine
  calls (the producer pools, the worker's pool, the transaction pools, the renewal connection, the
  listener and `migrate()`'s session) sets `default_transaction_isolation = read committed` at
  connection start, after your DSN's own options, so it wins over the DSN's, the role's and the
  database's defaults: engine calls are single-statement transactions, and a stronger level only
  adds serialization retries (core contract, section 6, item 21). Your own connection keeps your
  level: the producer API with `conn=`, and a transactional step's `connection` (whose driver
  setting the step gives back as it found it). A transactional step's level is its `isolation`
  option, stated in its `BEGIN`.

### Health

`worker.health()` returns a `ripresa.Health`: `live` and `ready`, with `live_reasons` and
`ready_reasons` saying why not (empty when all is well). It reads the worker's state and asks the
database nothing, so it is cheap and thread-safe.

- **Live:** the worker's loops run (the claim loop, the tick loop and lease renewal's threads), and
  no pass of the claim loop has spent more than `liveness_bound` seconds outside its waits (for
  work, a free slot, the poll or a back-off). The default bound is 60 s, or twice the lease if
  that's longer. A worker that is starting, draining or stopping is live. A supervisor restarts a
  worker that isn't live.
- **Ready:** live, registered, its pool answered within the last `max(5 s, lease / 3)` (the tick
  loop calls it every second), lease renewal connected (it connects at the first lease, and after a
  failed renewal it isn't ready until it connects again), and not draining or stopping (after
  SIGTERM or `stop()`).
- **`health_port=`** (0: any free port, then `worker.health_address`) serves both over HTTP, on
  127.0.0.1 unless `health_host=` says otherwise, from the start of `run()` to the end of its
  shutdown. It uses the standard library on the worker's event loop. `GET /livez` and `GET /readyz`
  answer 200 or 503 with `health()` as JSON, plus the worker's id. The body holds no payload value:
  the reasons are fixed words and durations. For Kubernetes, point the liveness probe at `/livez`
  and the readiness probe at `/readyz`. An event loop blocked by a handler doesn't answer at all,
  which a probe's timeout counts as a failure.

## Logging

Through the standard `logging` module, under `ripresa` (`ripresa.worker`, `ripresa.client`,
`ripresa.listener`). Lost
leases, retries, permanent failures, quarantines and renewal reconnections are warnings or errors,
so they reach stderr even when the application configures nothing. `ripresa.enable_logging()` adds
a stderr handler at INFO; `ripresa.enable_logging(json=True)` writes one JSON object a line instead.
The connection pools log reconnections under `psycopg.pool`.

Every record carries attributes a formatter or a collector can index (identifiers only, never
values): an attempt's records `ripresa_task_id`, `ripresa_epoch`, `ripresa_queue`, `ripresa_task`
and `ripresa_version`; a worker's records, its attempts' included, `ripresa_worker_id`; and every
record of a Ripresa logger `otelTraceID`, `otelSpanID` and `otelTraceSampled`, the current span's,
named as OpenTelemetry's logging instrumentation names them (`"0"`, `"0"`, `False` outside a span),
unless the record has them already.

What the logs say, by default:

- A handler's error: its type, its message cut at 2,000 characters, and its traceback, causes and
  contexts included. That text is your own code's, and the main thing to debug with. The task's
  stored error keeps the whole message (within the engine's 64 KiB).
- A database error (psycopg's), in the logs and in what a task stores: its primary message and
  SQLSTATE only, never its DETAIL, HINT, CONTEXT or statement, which can quote the values sent; also
  when it is the cause of another exception. A task's error, a step's record and a transactional
  step's record store one with an SQLSTATE as `{"type": "DatabaseError", "message", "sqlstate"}`
  (a task's error adds its traceback, frames without their source). PostgreSQL's input-decoding errors quote the value in
  their primary message too: those show the SQLSTATE and the SDK's own words instead, wherever
  they come from (your connection, the SDK's, a handler's own). A mapped `ValueProfileError`
  carries none of it: not as its cause, not as its context.
- Never payloads, results or checkpoint values. Messages the SDK makes (`ValueProfileError`,
  `CodecError`, nondeterminism, quarantine reasons) name fields, JSON paths (cut at about 200
  characters, since a path holds a payload's keys), seq numbers, kinds and names, never values; a
  pydantic validation error is reported as each error's location and type (`int_parsing`,
  `value_error`), because a custom validator's message can quote the rejected value.
- `app.worker(..., debug_values=True)` shows what's otherwise held back: database errors in full
  and validators' messages. For debugging only: they may carry payload values.

## OpenTelemetry

`pip install ripresa[otel]` adds `opentelemetry-api`, and the SDK then makes spans through it.
Without it nothing changes: no code path imports or calls OpenTelemetry. With it and no
OpenTelemetry SDK configured, the API's tracer is a no-op, and Ripresa computes attributes only for
spans that record. `App(..., tracer_provider=, meter_provider=)` and `app.worker(...,
tracer_provider=, meter_provider=)` override the global providers. The tracer (scope `ripresa`)
carries the schema URL of the semantic-conventions release Ripresa follows,
`https://opentelemetry.io/schemas/1.45.0` (`ripresa._otel.SEMCONV_VERSION`).

| Operation | Span | Kind | Parent |
|---|---|---|---|
| `enqueue`, `enqueue_many`, `ctx.spawn` | `send {queue}` (`send` for a batch over several queues) | PRODUCER | the current span |
| an attempt | `process {queue}` | CONSUMER | the `send` span, through the task's headers; a root without one, or for a run after `continue_as_new` (linked to it) |
| `ctx.step` | `step {name}` | INTERNAL | the attempt |
| `ctx.sleep` | `sleep {name}` | INTERNAL | the attempt |
| `ctx.receive`, `ctx.wait_all`, `ctx.wait_first` | `receive {name}`, `wait {name}` | INTERNAL | the attempt |
| `ctx.transaction` | `transaction {name}` | INTERNAL | the attempt |
| `ctx.send` | `message {name}` | INTERNAL | the attempt |

A receive or a durable send named by its topic (the default) is `receive` or `message` alone: a topic
can carry business identifiers, so it is an attribute, `ripresa.wait.topic`. Every span carries
`messaging.system = "ripresa"`, `messaging.destination.name` (the queue), `ripresa.task.id`,
`ripresa.task.name` and `ripresa.task.version`; the full list of attributes is in
[observability](../../docs/design/observability.md) 2.6 and 2.8, and [versioning](../../docs/versioning.md)
covers them. A replayed step, sleep, wait or transaction is still a span, with
`ripresa.step.replayed = true`. One task's attempts are siblings under its producer's `send` span, and
a child's attempts are under its parent's spawn: a workflow and its children are one trace.

The trace context crosses processes in the task's headers, W3C's `traceparent` and `tracestate`,
written with W3C's own propagator (never `baggage`). A producer that sets either header itself keeps
its own. The context never fails an enqueue and is never cut: when it would take the headers over the
engine's 16,384 bytes, `tracestate` is left out whole, then `traceparent`, with a warning on
`ripresa.client` and a count in the metric `ripresa.client.trace_context.dropped`.

No span holds a value: no payload, header value, result, checkpoint, message, error message or
traceback, whatever `debug_values` says. A failed span has the status error with no description,
`error.type` (the exception's class), `ripresa.error.code` for Ripresa's own errors (`lease_lost`,
`nondeterminism`, `undecodable_checkpoint`, `value_profile`, `step_timeout`, `unknown_task`, a
database error's SQLSTATE), and one `exception` event with `exception.type` alone.

## Encryption

`App(dsn, encryption=...)` encrypts values end to end (E20): the SDK encrypts each value once it
has encoded it, and decrypts it before decoding it, so the database, its backups and its operators
hold ciphertext only.

```python {data-test="encryption"}
from ripresa.encryption import AesGcmSiv  # pip install 'ripresa[encryption]'

keys = {"2026-11": key}  # 32 bytes each (os.urandom(32)), from your secret store
app = ripresa.App(dsn, encryption=AesGcmSiv(keys, current="2026-11"))
```

- **Encrypted:** every payload (enqueued, sent as a message, spawned, continued as new, a
  schedule's), every result and every step's and transactional step's value. Each is stored as
  `{"encrypted": "ripresa/1", "key": "<key id>", "data": "<base64>"}`, one JSON value like any
  other, so the engine's limits apply to it: with base64, a nonce and a tag, about three quarters of
  the 1 MiB is left for the value's JSON (a message's and a step's a little less, inside their
  envelopes). A value whose envelope doesn't fit is refused before the round trip, naming it.
  The envelope is stored bare, under no codec envelope, and its plaintext is your value's JSON
  exactly (a `$codec` member included, never escaped); a stored value with a top-level `$codec`
  member is read as a codec envelope first and never decrypted ("Stored values" below).
  An App takes only its own handles, items and references ("Producers"), so another App's,
  encrypted differently or not at all, never stores a value under the wrong policy.
- **Not encrypted, so visible to the engine, its operators and its backups:** queue, task, schedule,
  step and topic names, headers, idempotency keys, the error objects of failed tasks and steps (an
  exception's message is your code's text: keep secrets out of it), each value's size, the timing of
  everything, which schedules' payloads are equal (they're encrypted deterministically, below), and
  the SDK's control metadata, the records the engine and replays read: `ctx.race`'s winner index (its
  `ripresa:race` step), the started marker of a step with a reconcile function (`ripresa:started`:
  the step's name and the attempt's epoch), sleep records (when the task wakes), wait records (a
  receive's or a child wait's outcome kind, value, timeout or cancelled, and a child wait's mode,
  count and children: their ids and states), spawn and send records (the task reached, and whether
  it was created or the message delivered), and a transactional step's transaction id. None holds a
  value of yours: messages, children's results and every other value in them are envelopes.
  A ciphertext isn't bound to the row it was written for: whoever can write the tables can move one
  to another task or checkpoint, though not read or change it.
- **Reading:** an envelope is decrypted with the key it names. One the keys can't decrypt (a key
  the application doesn't have, another key under that id, a changed ciphertext) is undecodable:
  the worker quarantines its task (`undecodable_checkpoint`), and `ref.result()` raises
  `CodecError`. An application with encryption reads encrypted values only (so a task enqueued or
  a message sent from SQL, in plaintext, is undecodable too), unless `App(..., read_plaintext=True)`,
  for the values stored before encryption was turned on; one without it refuses envelopes. Every process of the application, producers included, needs the
  keys. `info()` shows the stored value: `TaskInfo.result` is the envelope.
- **Rotation:** `AesGcmSiv` encrypts with the key named `current` and decrypts with whichever key a
  value names. Add the new key to every process first, then make it current, and drop the old one
  once nothing it encrypted is still to be read (a task still to run, a result still to be
  fetched). Schedules' payloads are encrypted deterministically, so that a reconcile finds an
  unchanged schedule unchanged; under a new current key each declared schedule is `updated` once.
- **Your own keys** (a key management service): implement `ripresa.Encryption`,
  `encrypt(plaintext, *, deterministic=False) -> (key_id, ciphertext)` and
  `decrypt(key_id, ciphertext) -> plaintext`. With `deterministic` (schedules' payloads only), equal
  plaintexts under one key must give equal ciphertexts. `decrypt` raises `ripresa.CodecError` when
  its keys can't decrypt the value (its task is then quarantined); anything else it raises (a key
  service out of reach) goes to the call that read the value, like an exception of your own code's,
  and fails the attempt, which is retried.
- **The reference cipher:** AES-256-GCM-SIV (RFC 8452), from `cryptography` 42 or later built with
  OpenSSL 3.2 or later; a random 12-byte nonce for each value, and the envelope's format and key id
  authenticated as associated data. GCM-SIV rather than AES-GCM because a repeated nonce then shows
  only that two values are equal: the fixed nonce of schedules' payloads relies on it, and a busy
  deployment's random nonces need it, where AES-GCM's would limit a key to about 2^32 values.
- **The format** is the core contract's section 6, item 22: a 1.0 promise, since encrypted data
  outlives a release. The TypeScript SDK adopts it in 1.1, to read and write the same values.

## Changing workflow code

Deployed code must replay the histories of the tasks it finds (docs/design/versioning.md; core
contract, "Changing workflow code (E11)"). Every durable call takes the run's next sequence number in
program order, and a replay checks each call's kind and name against its record: a reordered, renamed
or removed step quarantines the task with exactly `{"type": "nondeterminism", "message", "seq",
"replayed": {"kind", "name"}, "recorded": {"kind", "name"}}` (`{"kind": "return"}` for a handler that
returned with recorded operations left), never running it down another path.

- **`ctx.patched("change-id")`**, synchronous on both contexts, for a change made in place:
  `if ctx.patched("charge-in-cents"): <new code> else: <old code>`. A task that had already passed
  that point when the change was deployed answers `False` on every replay and keeps the old path; a
  new one, or one that hadn't reached it, answers `True`, and the SDK records the change for the run
  before its next durable call, so its replays answer `True` too. A patch takes no sequence number,
  so patches can be added, nested and retired freely: retire one by deleting the call and the old
  branch once no live task can still need the old path, and never reuse an id. The id follows the
  queue-name rule (ids starting `ripresa:` are the SDK's); like every durable call it is refused inside
  a step's function. A run holds at most 1,000 patches (`TaskBound`, bound `patches`).
- **Versions.** `@app.task("checkout", version=2)` beside version 1's handler: one worker serves both,
  each claim running the handler of the claimed task's version. A handle enqueues and spawns its own
  version; `app.tasks[name]` is the handle of the highest version registered (so enqueuing through it
  sends that version), `app.task_versions` every one. A spawn by a bare name (`ctx.spawn("checkout",
  ...)`) sends version 1 unless `handler_version=` says otherwise, never the highest registered (the
  contract's E06 SDK rule 4): a replay of the spawn then sends what the first run sent, whatever a
  later deploy registers.
- **Drains.** Once an administrator drains a version (`ripresa versions drain`), every enqueue,
  `enqueue_many` (the whole batch), spawn and `continue_as_new` into it raises **`VersionDrained`**
  (RP004), never retried; a repeated idempotency key still returns its task. A handler may catch it and
  continue as new into another version. A spawn that raises it leaves its sequence number without a
  record, so no durable call follows it in that attempt.
- **Stored values** are plain JSON or a codec envelope at their top level, `{"$codec": "<name>/<version>",
  "data": ...}`: the SDK writes plain JSON and escapes a value whose top level has a `$codec` member as
  `{"$codec": "plain/1", "data": <value>}`, and reads `plain/1`; a value another codec wrote (or a
  malformed envelope) quarantines its task as `undecodable_checkpoint`, naming the codec, never the
  data (conformance/vectors/codec-envelopes.json). With encryption the codec envelope stays the
  outer layer: a value with a top-level `$codec` member is read by this rule first, so a `plain/1`
  envelope's data is never decrypted and an unknown codec is refused before any decryption; an
  encryption envelope is read next, and its decrypted plaintext is returned exactly, never read for
  a codec envelope (the vectors' `layers` section).
- **The offline replay.** Before a deploy, replay production's histories against the new code, with
  no database: `ripresa export --live --out histories.jsonl` (the CLI), then
  `python -m ripresa replay --app myproject.tasks:app --histories histories.jsonl`. Each task is
  `compatible`, `diverged` (the seq, and what the code did there against what the history has),
  `undecodable`, `raised` (the handler raised before the end of its history), `unserved` (no handler
  for its version) or `skipped` (its lines are cut or don't match their `end` line's counts). Exit 0
  when nothing diverged or was undecodable (with `--fail-on raised,unserved`, those too), 1 otherwise,
  2 for a usage error; `--json` writes a line per task and a summary, `--workers N` deals the tasks
  over N processes, `--task NAME` keeps one task's.

## Testing

`ripresa.testing` is the testing kit: virtual time, an in-process worker, named fault points, a
pytest plugin and history helpers. Everything in it is for tests; none of it costs a production
process more than a `None` check.

```python {data-test="testing"}
import pytest
from ripresa import testing
from myproject.tasks import app, place_order


@pytest.mark.asyncio
async def test_an_order_ships_a_day_later(ripresa_app, ripresa_worker):
    ref = await place_order.enqueue({"id": "A1"})
    await ripresa_worker.drain(auto_advance=True)  # a day of ctx.sleep in milliseconds
    await ripresa_worker.until(ref, "succeeded")
    await testing.assert_once(ripresa_app, ref, "charge")
```

### Virtual time

`testing.VirtualClock(start=None)` is **the engine's clock**, moved only by the test: `await
clock.advance(seconds or timedelta)` and `await clock.set(when)`. Time skips only while nothing
runs, as in Temporal's test server. `testing.install_clock(app, clock)` puts one app on it, never
the process (two apps can differ), before the app opens a connection.

What moves with it, on a test install: before an engine call, each of the app's own connections
(its producer pools, the worker's pool and transaction pools, the renewal connection and the
listener's session) sets `ripresa.fake_now` to the clock's instant if the clock moved since that
connection last set it, so durable sleeps, receive and wait timeouts, start and total deadlines,
schedules and `tick` see the clock's time. A connection you pass as `conn=` is yours: set it there
yourself.

What never moves with it: **the SDK's own timers are always real time** (monotonic): the lease
renewal cadence, the local lease deadline and its abort, the stuck-handler exit (and
`testing.StuckHandler`), the late-claim rule, a suspension's grace, step and transaction retry
back-offs, `result()`'s `timeout`, claim polling and back-offs, the listener's reconnects, health,
and step and transaction `timeout=`. A task's steps run in real time.

It never moves while an attempt runs. `advance` and `set` hold back new claims of every worker of
the clock's apps in this process, wait for claims in flight to come back (`timeout=30` real seconds),
and raise `testing.AttemptRunning`, naming the attempts, if any holds a lease or still runs code
(one that is just ending gets half a second); otherwise they move the engine's time and let claims
go on. So no lease is ever held when the engine's time jumps, and an attempt's code always sees real
time. `w.drain(auto_advance=True)` advances only when nothing is ready or running. The clock never
moves backward either: a `set` to an earlier instant raises `ValueError` and moves nothing.

The contract, plainly:

- **One VirtualClock per database, and every worker on that database runs in this process under
  that clock.** A worker in another process, or on an app with another clock, would see the
  engine's time jump under its leases: the clock can't hold it back.
- **A test may** move the clock between attempts: to wake a durable sleep, time a receive or wait
  out, pass a start or total deadline, fire a schedule, or let `drain(auto_advance=True)` do all of
  that. Moves while workers sit idle and poll are fine.
- **A test may not** move the clock while a handler runs (it raises `AttemptRunning`), nor use
  virtual time to expire or renew a lease: a worker under a stopped clock renews in real time
  against an engine whose time stands still, so its leases never expire. Test lease expiry and
  renewal with a short real lease on the real clock (`app.worker(lease=2.0)`), or with the fault
  points (`renew.answer_lost` to lose every renewal, `claim.sent` to hold a claim).
- **A test install only:** the engine ignores `ripresa.fake_now` anywhere else. An app on a virtual
  clock asks on every connection of its own, in the same statement that sets `ripresa.fake_now` (so
  a pooler can't route the two apart, and a reinstall is seen at that connection's next sync), and
  once more before each worker start's first claim, before `migrate` and before a call on a
  connection you pass as `conn=`; the answer is never cached. On a database that isn't a test
  install (one installed with `ripresa.install_test=on`, as the pytest plugin's template is) it
  raises `NotATestInstall` (a `RipresaError`) naming the reason, and a worker stops. This tells you
  that a test points at a production database; it isn't what keeps a lease safe (the real-time
  lease timers are). An app on the real clock never asks: no check, no setting, no cost per
  statement.

### The in-process worker

`async with testing.worker(app, queues=..., clock=..., **settings) as w:` runs the production worker
(`app.worker(..., handle_signals=False)`, a 0.05 s poll by default, `boundary=testing.fault_boundary`)
on the test's own event loop.

- `await w.drain(auto_advance=False, timeout=30)`: claims and ticks until no task of its queues is
  due or running. With `auto_advance=True` (a virtual clock), it then moves the clock to the next
  due moment of those queues (a task's `run_at`, a wait's timeout, a start or total deadline, a
  schedule's next fire), only while nothing is ready or running, and goes on until nothing is due.
  A step's retry back-off is real time: the drain waits for it.
- `await w.until(ref, "succeeded", timeout=30)` and `w.stop()`; leaving the block stops the worker.
- One difference from production: user code still running past a limit (the local lease deadline,
  a suspension's grace) doesn't end the process with 70; the worker stops and the test gets
  `testing.StuckHandler` from its next `drain`/`until` or at the block's exit.

The helpers read as the test install's owner: `drain` reads `ripresa.tasks`, and
`testing.history(app, ref)` returns a task's records (`Record(seq, kind, name, value)`, the `ok`
value opened through the app's codec, decryption included); `testing.assert_once(app, ref, name)`
asserts exactly one record of that name. Replaying a finished task's handler against its history
isn't in the kit yet.

### Fault points

`testing.arm(point, action, at=1, times=1, seconds=0.0, error=None)` arms one point for the process;
`testing.release(point)`, `testing.disarm(point=None)`, `testing.fired(point)`. The points
(`testing.FAULT_POINTS`): `claim.sent` (a claim answered, before the SDK reads it),
`checkpoint.before_write`, `checkpoint.committed_unanswered` (put_checkpoint committed, before its
answer is read), `transaction.before_commit`, `transaction.commit_unanswered` (the step's COMMIT
succeeded, before the SDK learns so), `renew.answer_lost`, `complete.before_send`, `listener.dropped`,
and the ten boundary points below, which fire through `testing.fault_boundary` (a testing observer;
`testing.worker` passes it). The actions: `hold` (until released, or until the attempt may no longer
act at a boundary point), `raise` (`error`, by default a lost connection), `drop_answer` (a lost
connection after the server did the work: the in-doubt paths), `delay` (real seconds) and `kill`
(`os._exit(137)`, as a SIGKILL).

Only `ripresa.testing` arms faults: the SDK never reads an environment variable for them, so a
production process with a stray `RIPRESA_FAULTS` arms nothing. A runner script that wants it (E15's
workbench) calls `testing.arm_from_env()` itself, which reads `point:action[@at][*times][=seconds]`
entries separated by commas, `transaction.commit_unanswered:drop_answer@3` say.

### The pytest plugin

Opt-in, never a `pytest11` entry point, so installing ripresa changes no project's pytest run:
`pip install 'ripresa[testing]'` (pytest, pytest-asyncio), then `pytest_plugins =
["ripresa.testing.pytest"]` in a conftest or `pytest -p ripresa.testing.pytest`. Settings: ini
`ripresa_app = myproject.tasks:app` (or `RIPRESA_APP`) and `ripresa_dsn` (or `RIPRESA_TEST_DSN`): a
server and a login that may create databases. Fixtures:

- `ripresa_template` (session): a template database installed by this SDK's own `migrate()` as a
  test install, named by a hash of the engine it ships, made once and kept.
- `ripresa_db`: a database copied from it for the test, dropped at teardown; its DSN.
- `ripresa_app`: the app under test, on `ripresa_db`.
- `ripresa_clock`: a `VirtualClock` installed on it.
- `ripresa_worker`: `testing.worker(ripresa_app, clock=ripresa_clock)`.
- `ripresa_faults`: `ripresa.testing`, every fault disarmed at teardown.

The plugin never creates a role: roles are cluster-wide.

### Testing observer

`app.worker(..., boundary=observer)` awaits `observer(point, info, signal)` at fixed points of
each attempt, on that attempt's own path, so a test can hold an attempt at a point (and let its
lease run out, say). It's for tests only; without it the worker awaits and allocates nothing.
`ripresa.testing` types it (`Boundary`, `BoundaryPoint`, `BoundaryInfo`, `BoundarySignal`) and
lists the points in order: `worker_ready`, `after_claim`, `after_checkpoint`, `before_sleep`,
`after_sleep`, `before_complete`, `after_complete`, `before_fail`, `after_fail` and
`attempt_ended`.

- `info` has the task id and epoch, and where they apply the operation's `seq`, `kind`, `name`,
  `replayed` and an `outcome`. It never holds a payload, a value, a result or an error's content.
- `signal` aborts when the attempt may no longer act: its lease is lost, its task's cancellation
  reaches the worker, or the worker stops. The hold then ends: the observer is cancelled if it's
  still running, and the worker goes on with its stop handling once it has ended, never with the
  operation that came next.
- The observer is user code of the attempt, like its handler, and so is every task or
  `asyncio.to_thread` job it starts. Once the signal aborts, all of it is cancelled (again every
  100 ms), and the attempt doesn't release or forget its lease until it has ended. Whatever still
  runs at the attempt's local lease deadline gets `stuck_handler`'s treatment: with `"exit"`, the
  default, the process ends; with `"warn"`, it runs on unguarded, and the attempt still waits for it.
- An observer that raises, when it's called or when what it returned is awaited, is logged, and
  the attempt stops as at a shutdown: its task is released, and no failure is charged.

## Known limits of this slice

- An async handler that blocks the event loop (or spins the CPU) can't be interrupted until it
  yields; its lease stays renewed while renewals succeed, and it delays every other handler on that
  worker. Without renewals, the process ends at the local lease deadline (see above).
- The tracking of an attempt's code covers what the worker or its loop hooks start (see above):
  callbacks scheduled on the loop, threads and executors the application starts itself, and tasks
  created under a replaced task factory run unseen, so outcomes don't wait for them and the
  watchdog doesn't fence them.
- A worker runs at most 1,000 handlers at once and 1,000 task types: the engine's batch limits.
- Not yet: patches (they come with E11's Python round), the listener's state and last ping in the
  health endpoint, OpenTelemetry, replaying a task's handler against its history in tests, and
  packaged SQL files. Send, receive, child workflows (`ctx.spawn`) and `ctx.continue_as_new` are
  described above.

## Development

```sh {data-illustrative="own-checks: the SDK's checkers and test suite, which scripts/lint.sh and CI run"}
uv sync                      # Python 3.13
uv run mypy && uv run pyright   # strict, on src/ and examples/
uv run ruff check && uv run ruff format --check
scripts/e2e.sh tests/sdk-python  # from the repository root: the SDK's end-to-end tests, 3.11 included
RIPRESA_PYTHON=3.14 scripts/e2e.sh tests/sdk-python  # the same on another CPython, as CI runs 3.11 to 3.15
```
