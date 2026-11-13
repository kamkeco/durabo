# ripresa (TypeScript SDK)

Durable execution on plain PostgreSQL: producers and workers for the Ripresa engine, in TypeScript
on node-postgres. ESM, strict types, Node 22.22+ and 24. Node runs the sources directly through type
stripping (`erasableSyntaxOnly`); `npm run build` emits `dist/` for publishing later. The engine
contract is [`docs/design/core-contract.md`](../../docs/design/core-contract.md); the plan is
[E13](../../epics/E13-typescript-sdk.md). This is the first slice of E13, mirroring the Python SDK's.

```ts
import { connect, NonRetryableError } from 'ripresa';

const app = connect(process.env.DATABASE_URL);          // or RIPRESA_DSN

interface Order { orderId: string; cents: number }

const charge = app.task<Order, { charged: number }>('charge', { queue: 'orders', maxAttempts: 5 }, async (ctx, order) => {
  const charged = await ctx.step('charge', async ({ signal, idempotencyKey }) => {
    const res = await fetch(PAYMENTS, { method: 'POST', signal, headers: { 'Idempotency-Key': idempotencyKey } });
    if (res.status === 402) throw new NonRetryableError('card declined');
    return order.cents;
  }, { retry: { maxAttempts: 3, delayMs: 500 }, timeoutMs: 10_000 });
  await ctx.sleep(60_000);                              // durable: the worker lets go of the task
  await ctx.step('email', ({ signal }) => sendReceipt(order, signal));
  return { charged };
});

await app.migrate();                                    // installs the engine if absent
const ref = await charge.enqueue({ orderId: 'o-1', cents: 1250 });   // checked by tsc against Order
console.log(await ref.result(120_000));
// In a worker process: await app.worker({ concurrency: 16 }).run();
```

[`examples/orders.ts`](examples/orders.ts) shows the typed API, with the wrong calls tsc rejects.

## Producers

- `handle.enqueue(payload, { client?, queue?, runAt?, delayMs?, priority?, maxAttempts?, retry?,
  idempotencyKey?, headers?, deadlines? })` returns a `TaskRef` (`taskId`, `created`, `result()`,
  `info()`, `cancel()`). With `client` (a `pg.Client` or `PoolClient`), the enqueue runs on your
  connection, inside your transaction: a rollback removes the task.
- `app.enqueueMany([handle.item(payload, options), ...], { client? })`: all or nothing, at most 1,000.
- `app.cancel(id)`, `app.info(id)`, `app.result(id, timeoutMs)` (polls; throws `TaskFailedError`,
  `TaskCancelledError` or `ResultTimeoutError`).
- Payloads, results and step values are JSON. The value profile is checked before any round trip,
  with a `ValueProfileError` naming the path (`payload.items[3].price: ...`): numbers finite and within
  ±(2⁵³ − 1) (`BigInt`, `NaN` and larger numbers are refused, never rounded: encode them as strings),
  strings without NUL or lone surrogates, no `Map`, `Set` or functions, valid `Date`s (they become ISO
  text with Z), at most 64 levels and 1 MiB as PostgreSQL writes the jsonb (`1e-300` counts as its
  302 decimal characters). As in `JSON.stringify`, `undefined` is dropped from objects and an array's
  holes and `undefined`s are stored as `null`; an own `__proto__` key stays a key. A getter, a
  `toJSON` method or a proxy trap that throws is a `ValueProfileError` naming the path. Timestamps in
  options are a `Date` or ISO text with an offset (a real date and time, an offset within ±15:59),
  from 1970-01-01T00:00:00Z to 9999-12-31T00:00:00Z inclusive, fraction included; sent in UTC.
  A task's `codec: { encode, decode }` can map or validate payloads (a throwing `decode` quarantines
  the task).
- Engine errors: input the engine or PostgreSQL rejects (SQLSTATE 22023, 22P02, 22P05, 22021, 22003,
  22007, 22008) is a `ValueProfileError` with its `sqlstate`. PostgreSQL's decoding errors (all but
  22023) quote the value they refused, so their error and log lines carry the SQLSTATE and a fixed
  description instead of PostgreSQL's message (a worker's `debugValues` keeps the message). A serialization failure or deadlock
  (40001, 40P01) reruns the SDK's own call (its own transaction) up to 5 times, 50 ms to 800 ms
  apart, in the producer API, the worker, the lease thread and `migrate`; with `client`, it's raised
  at once: your transaction is aborted, and rerunning all of it is yours to do.
- `app.migrate()` installs `sql/ripresa` (read from the repository for now, or `RIPRESA_SQL_DIR`) when
  the database has no Ripresa; refuses a partial or foreign install and an unsupported protocol.

## Durable API

- `ctx.step(name, fn, { retry?, timeoutMs? })`: runs `fn({ signal, attempt, idempotencyKey })` once
  and checkpoints its value as `{"ok": value}`; a replay returns it without running `fn`. The first
  run also returns the value as stored (a `Date` comes back as text), so both see the same thing.
  `retry: { maxAttempts, delayMs, factor, maxDelayMs, jitter }` retries in-process; `NonRetryableError`
  is never retried; `timeoutMs` fails an attempt with `StepTimeoutError` and aborts its signal.
- A step failure the handler survives (catches and goes on) is checkpointed as `{"error": {...}}`
  before the handler's next durable operation or its completion; a replay throws it again without
  running the step, and the handler sees what it saw the first time. A thrown string, safe number,
  boolean or `null` stays itself. Built-in errors, Ripresa's and classes registered with
  `registerError(Class, name?)` keep their class, name, message, own enumerable properties (exact
  JSON values only), `cause` and `errors`. A replay rebuilds them as native errors of their class
  without running its constructor, so private fields (`#x`) and other state the constructor sets
  don't come back: keep what a handler reads in public properties. Anything else (an unregistered
  class, a symbol, a `Date` property, a getter, a cycle, an object two properties share, `-0`,
  over 64 KiB) reaches the handler as a `StepError` (`type`, `message`; not retried if the original
  was a `NonRetryableError`) on the first run too, with a warning naming the class to register. A checkpointed
  failure whose class isn't registered any more quarantines the task (nondeterminism). A failure
  that propagates out of the handler isn't checkpointed: the task's retry runs the step again.
- A step's value comes back as jsonb stores it, on the first run too: object keys in jsonb's order.
- `ctx.sleep(ms)`, `ctx.sleepUntil(dateOrIso)`: the database clock decides when the task wakes. A
  sleep aborts nothing: it waits until every durable call made before it has settled and been
  recorded (and step functions given up on after a timeout have settled), then suspends the run.
  Durable calls made while it's in flight wait for it: they never start if it suspends, and go on
  in order if it's over (a replayed sleep whose wake time has passed).
- Durable calls belong to the handler: `ctx.step`, `ctx.sleep`, `ctx.race` and the calls of the next
  section inside a step's function throw (a replay returns the step's checkpoint without running its
  function).
- Step names starting with `ripresa:` are reserved for the SDK's own checkpoints and refused.
- `ctx.race([call, ...])`: settles like the first of these durable calls to settle (`ctx.step` or
  `ctx.race` promises of the same context, each once), and records the winner's index as a step
  checkpoint named `ripresa:race`, `{"ok": index}`, at its own number, taken at the call after its
  calls' numbers. A replay waits for the recorded winner, whatever settles first then. The losers
  run on and checkpoint as usual, unless the attempt ends first (the handler settling) and aborts
  them. Only steps and races can race: a sleep or a wait (`ctx.sleep`, `ctx.sleepUntil`,
  `ctx.receive`, `ctx.waitAll`, `ctx.waitFirst`) suspends the run instead, so the race refuses it at
  the call (a `ValueProfileError`, before the race takes a number), and refuses a spawn or a send too.
  To bound a step's time, give it `timeoutMs`.
- `ctx.idempotencyKey(step)`: `<task id>:<seq>:<step>` in the task's first run, and
  `<task id>:r<run>:<seq>:<step>` once it continued as new (`ctx.run`: 1, then one more per
  `continueAsNew`), so a later run never repeats an earlier run's key. The same holds for a step's
  `idempotencyKey`. `ctx.taskId` and `ctx.epoch` together are a fencing token for external systems.
- `ctx.signal` aborts when the attempt must stop; `ctx.ensureLease()` throws unless the lease still
  holds by the local deadline: call it right before an external effect.
- Durable operations are numbered in program order, at the call (calls started together with
  `Promise.all` keep their order). A replay that meets another operation at a number quarantines the
  task (nondeterminism), and so does a handler that returns while recorded history remains
  unreplayed; an undecodable payload or checkpoint quarantines it too.
- Errors the SDK makes are stored with the shared snake_case `type`: quarantine reasons say
  `nondeterminism`, `undecodable_checkpoint` or `unknown_task`, and a task error or step failure
  record says `value_profile` (a `ValueProfileError`) or `step_timeout` (a `StepTimeoutError`). The
  classes keep their names, and a replay throws them again; your errors keep their class name.
- **Native race combinators over durable calls are unsupported:** `Promise.race` and `Promise.any`
  may pick another winner on replay, where replayed calls resolve at once; use `ctx.race`.
  `Promise.all` and `Promise.allSettled` don't depend on order and are fine.

## Waits, mailboxes and child workflows

The engine's E06 (core contract, section "Waits, mailboxes and child workflows (E06)", whose SDK
rules this follows):

- `ctx.spawn(task, payload, { name?, queue?, runAt?, delayMs?, priority?, maxAttempts?, retry?,
  idempotencyKey?, headers?, deadlines?, handlerVersion? })` starts a child workflow and returns a
  `Child<R>` (`taskId`, `created`). The child and its checkpoint are made in one transaction, so a
  replay gets the same child and never makes another. `task` is a definition of this app (tsc checks
  the payload; its codec, queue and version apply, as for `enqueue`, and tsc refuses
  `handlerVersion`) or a task's name (another app's or SDK's: version `handlerVersion` or 1, queue
  this task's unless `queue` names one; its options are a `SpawnByNameOptions`). An
  `idempotencyKey` another task holds returns that task (`created: false`), a child only if this task
  spawned it.
- `ctx.waitAll(children, { name?, timeoutMs?, cancelOnTimeout? })` resolves once every child is
  final, with `{ outcome: 'value', children }`: each child's outcome in the order given, typed per
  child, `{ taskId, state: 'succeeded', result }`, `{ taskId, state: 'failed', error }` or
  `{ taskId, state: 'cancelled', error }` (the stored error, or null). `ctx.waitFirst(children, ...)`
  resolves with the first child to finish, `{ outcome: 'value', index, child }`. With `timeoutMs` (on
  the database clock, from the call; 0 doesn't wait) either can return `{ outcome: 'timeout' }`, and
  the children that aren't final are cancelled unless `cancelOnTimeout: false`. Outcomes are recorded
  once, when the wait resolves: a replay gets the same ones, whatever the children do later. A
  quarantined child isn't final, so it doesn't resolve a wait. 1 to 1,000 children per wait, each
  this task's own and named once; the outcomes are read in pages of `checkpointPage`. A task whose
  run ends (it returns, fails or continues as new) has its open children cancelled. The outcome's
  type includes `{ outcome: 'timeout' }` only when the options may have `timeoutMs`: options typed
  as the exported `WaitOptions` (or `ReceiveOptions` for `receive`), as a helper forwards them, are
  accepted and give the outcome with the timeout.
- `ctx.receive(topic, { name?, timeoutMs? })` takes the oldest message on the topic, or waits for one:
  `{ outcome: 'value', value }`, the engine's envelope, or `{ outcome: 'timeout' }` with `timeoutMs`.
  Messages sent before anyone receives are kept, in order, also across `continueAsNew`.
- `ctx.send(target, topic, payload, { name? })` sends as a durable operation (a replay doesn't send
  again), and `app.send(target, topic, payload, { client? })` from outside any task, inside your
  transaction with `client`. Both return `{ taskId, delivery }`: `delivered` (it woke a receive on the
  topic), `queued`, `finished` (the task is final: nothing is stored) or `not_found`. `target` is a
  task id, anything with a `taskId` (a `TaskRef`, a `Child`) or `{ queue, idempotencyKey }`. A
  payload must fit the value profile wrapped in its outcome: at most 1,048,545 bytes and 63 levels.
- `ctx.continueAsNew(payload, { handlerVersion?, delayMs? })` ends the run and starts the task again
  with the payload (through its codec) and an empty history; it keeps its id, mailbox, parent and
  idempotency key, and the next run's steps get keys of their own (`ctx.idempotencyKey`). It never
  returns: it throws `ContinuedAsNew`.
- **Suspension:** a wait (`receive`, `waitAll`, `waitFirst`) with no checkpoint yet is made like a
  sleep: it aborts nothing, waits until every durable call made before it has settled and been
  recorded, records the step failures the handler survived, then asks the engine. Durable calls
  made while it's in flight (another wait included) wait for its answer. A message already queued,
  children already final or a timeout of 0 resolve at once: the attempt goes on, and so do those
  calls, in order, so `Promise.all` of a step and a wait loses nothing. Otherwise the task
  waits and the worker lets go of it (the calls made after the wait never start: they throw
  `Suspended`); once a send, the children, the timeout or a cancellation resolves the wait, any
  worker resumes it, and the replay reaches the wait, which returns the recorded outcome. A wait
  called while a cancellation is pending cancels the task instead. `continueAsNew`, like a
  completion, aborts the attempt's other work first.
- Default names in the history: a spawn takes the task's name, a send and a receive the topic, a
  child wait `wait`. Kinds and names are checked on replay, as for steps.
- **Errors:** `TaskBoundError` (RP003, with `bound` `children` or `messages`, from the error's CONSTRAINT
  field, `max_task_children` or `max_task_messages`) when a spawn would give
  this task more children that aren't final than its queue allows, or a send would queue more
  unconsumed messages than the target's queue allows (10,000 each by default). A durable call that
  fails after taking its number (RP003, a refusal, a lost connection) leaves no record there, so the
  attempt makes no durable call after it (each throws, naming it): let the error propagate, and the
  task's retry makes the call again from a replay. A replay that finds a wait's outcome `cancelled`
  (the task was cancelled while it waited, then resumed by an administrator) throws
  `WaitCancelledError`, which isn't retried.

## Schedules

Recurring tasks from cron expressions or intervals (core contract, section "Schedules (E10)"),
declared by the application from whichever process starts it (producer or worker) and fired by
`tick`, which any worker calls. The engine computes every fire time with PostgreSQL's time-zone
data; the SDK never does.

- `app.putSchedule(name, { cron | everyMs, anchor?, timeZone?, task, queue?, payload?, options?,
  missed?, catchUpMax?, graceMs?, overlap? }, { client? })` returns `{ name, status, nextFireAt }`,
  `status` being `created`, `updated`, `unchanged` or `conflict` (another owner has it). `task` is a
  definition of this app (tsc checks the payload; its queue, version and codec apply) or a task's
  name with its `queue`. `options` are each occurrence's `priority`, `maxAttempts`, `retry`,
  `handlerVersion`, `headers` and `deadlines`.
- `app.reconcileSchedules(owner, { [name]: definition }, { client? })` makes the owner's schedules
  exactly these (at most 1,000), all or nothing; the owner's others come back `deleted`.
- `app.deleteSchedule(name, { onBehalfOf?, reason?, client? })`: `deleted` or `not_found`; its
  occurrences stay.
- `app.schedule(name)` (or null) and `app.schedules(owner?)`: `{ name, owner, state, spec, nextFireAt,
  pendingFireAt, lastFireAt, lastTaskId, fired, overlapped, dropped, missedThrough, handledThrough,
  error, createdAt, updatedAt }`. `spec` (a `ScheduleSpec`) is the stored definition, normalized with
  every default, in the shape `putSchedule` takes: camelCase, the task by its name with its `queue`,
  and the payload as stored (through the task's codec, if it has one). Passed back to `putSchedule`
  (to copy a schedule, or to compare it with the one you'd declare), it's `unchanged`.
- `app.previewSchedule({ cron | everyMs, anchor?, timeZone?, ... }, { count?, after? })` and
  `app.nextFireTimes(name, count?)`: `[{ fireAt, localTime }]`, `localTime` in the schedule's zone
  with its offset at that instant.
- Pausing and resuming are an operator's (the administrator role), not the SDK's. Definitions the
  engine refuses (a cron expression it reads ambiguously, an unknown zone) are a `ValueProfileError`.

## Control flow

JavaScript can't make an error uncatchable. `Suspended` (and `ContinuedAsNew`), `Cancelled`, `LeaseLost`, `WorkerStopping`,
`Quarantined`, `Nondeterminism` and `Abandoned` extend `ControlFlow`; once one has happened, every further durable
call throws it again without running anything, and whatever the handler returns or throws afterwards
is ignored. A `catch` can't run a later step early or turn a suspension into a failure. Rethrow them
anyway: `catch (err) { rethrowControlFlow(err); ... }`, or test with `isControlFlow(err)`.

## Workers

`app.worker({ queues, concurrency = 10, leaseMs = 30_000, pollIntervalMs = 1000, shutdownGraceMs =
30_000, abandonAfterMs = 5000, poolSize, stuckHandler = 'exit', checkpointPage = 500, debugValues = false })`, then
`await worker.run()`:

- **Claims:** free slots are filled with one batch claim per queue, a freed slot is refilled at once,
  and one worker serves several queues. When nothing is claimed it ticks and waits until the next due
  time *on the database clock* (from `tick`'s report, so `ripresa.fake_now` works) or the poll
  interval. It also ticks at least once a second while busy, and heartbeats every 5 s.
- **The lease thread:** a `worker_thread` with its own connection renews every held lease in one
  `renew` call every `lease / 3`, so a handler that blocks the event loop with synchronous CPU work
  doesn't stop renewal. Its watchdog aborts a handler whose lease hasn't been renewed for `2/3` of
  the lease (measured from when the last renew or the claim was *sent*), even while `renew` hangs; a
  renew without an answer after `0.9 × lease / 3` has its socket destroyed. A `busy` answer (another
transaction holds the task's row; `renew` never waits for it) keeps the lease and asks again within
0.5 s, without counting as a renewal. Lease states live in a
  `SharedArrayBuffer`, so the main thread checks them synchronously before every durable call, even
  when the thread's messages wait behind a blocked event loop. The thread failing (an uncaught
  exception, an exit nobody asked for) ends the process at once with status 71, from the thread
  itself if the main thread is blocked: nothing else would renew leases or stop a stuck handler.
- **Before user code starts**, at least half the lease must remain (a late claim reply, a slow
  prefetch); otherwise the task is dropped unrun and the reaper retries it.
- **The attempt's user code** is everything the SDK starts or runs for it: the handler, every step
  function it started (including attempts a step gave up on and steps the handler didn't await),
  the payload codec's decode, and whatever of yours runs while the SDK reads what that code returned
  or threw: a result's `toJSON`, getters and `then`, and the getters and `Proxy` traps of an error
  from the handler, a step or the decoder while it's classified, recorded, logged or written into a
  quarantine reason, and of a registered error class while a replay rebuilds it. Each counts as
  running until it returns or its promise settles. So do the listeners you add to the handler's or a
  step's `AbortSignal` while the SDK fires them (whenever it aborts, even once nothing else of the
  attempt runs), and the application's logger while the SDK calls it: the worker's `logger`, and the
  App's (`connect({ logger })`) when its producer pool reports an idle connection's failure or
  `migrate` reports the install. A call holds up every attempt in the process, so it counts for each
  one whose lease a running worker of the process still holds by its local deadline (a record made
  after that only reports the past). A logger that throws loses that record and can't break the
  worker. The task isn't completed, failed or handed back while any of these runs, and its lease slot
  isn't reused.
- **Ending an attempt:** the handler settling (a completion, a failure), `continueAsNew` and a
  quarantine abort the attempt's other work with `Abandoned` (step functions see their signal fire;
  durable calls and new step attempts throw it), stop renewing the lease for it, and are written
  once it has settled. A step whose function had already returned still checkpoints. A sleep or a
  wait aborts nothing: it waits for the durable calls made before it (see Suspension).
- **Renewal stops for aborted and abandoned work:** a lease is renewed for the handler until it's
  aborted (a step timeout aborts only that attempt; a lost lease, a cancellation or a stop abort the
  handler) or settles, and for the step functions it starts meanwhile. Aborted code, and step
  functions a settled handler left behind (one that outlived its step's timeout, a step nobody
  awaited), keep no lease alive: they have until the current lease deadline to settle. A step
  function given up on by its timeout gets the deadline the lease had then, even while the handler
  goes on and keeps the lease renewed.
- **Stuck handlers:** a handler or a step function can ignore its `AbortSignal`, and synchronous code
  can't be preempted. If such code still runs at its local lease deadline, the process exits with
  status 70, so none of it runs once another worker can take over, and the task is retried
  elsewhere once its lease expires. A suspension (a sleep) hands the task back at once, and another
  worker may resume it right away: if the handler catches the suspension and still runs 1 s later,
  the process exits the same way. External effects in that second that `ctx.ensureLease()`, an
  idempotency key or the fencing token don't guard may overlap the next attempt. `stuckHandler:
  'warn'` only logs, at your risk. Short of an exit, every durable call of an aborted or suspended
  attempt fails without running anything.
- **Exit statuses,** shared with the Python SDK: 70 when user code still runs at its local lease
  deadline or 1 s after a suspension (`stuckHandler: 'exit'`), 71 when the lease thread fails; let
  your supervisor restart the worker. A worker thread can't end the process itself: the lease
  thread asks the main thread and, at the same moment, has the inspector run `process.exit` there
  through an in-process session, which never opens a network port (it interrupts synchronous code;
  stderr then also says `Waiting for the debugger to disconnect...`). The exit gets the exit margin
  before the lease deadline: 5% of the lease, at least 100 ms and at most 1 s. A process still there
  just before the deadline (a loaded machine may not run the main thread in time) is killed with
  `SIGKILL`, logged first: the deadline holds, but the status is a signal instead of 70 or 71. When
  the process runs with `--inspect`, a debugger may hold the main thread, so the lease thread skips
  the inspector.
- **Shutdown:** SIGTERM or SIGINT stops claiming, gives handlers `shutdownGraceMs` (their leases are
  renewed meanwhile), aborts the rest
  and releases their leases without using attempts. A second signal skips the grace period. Code
  that ignores the abort for `abandonAfterMs` isn't released (another worker could run the task
  beside it): its lease runs out, and `run()` doesn't return while it runs. The lease thread stays
  up and ends the process (status 70) at that lease's deadline unless the code stops first (with
  `stuckHandler: 'warn'`, `run()` returns at the deadline, logging that the code runs on unfenced).
- **Connections:** a pool of `poolSize` (default `min(concurrency, 4) + 1`) plus one in the lease
  thread; the producer API has its own pool (4). Every connection has a connect timeout, a client-side
  query timeout, `statement_timeout`, `idle_in_transaction_session_timeout` and TCP keepalives, all
  below `lease / 3` for workers. node-postgres measures connect and query timeouts in milliseconds,
  with no 2 s floor; Node can set only the keepalive idle time, not the probe count or TCP user timeout.
- **The password goes in the URL** (or in `PGPASSWORD` or `~/.pgpass`, which node-postgres reads when
  the URL has none). The URL names the server, database, user and password, and node-postgres takes
  its values over the same settings in `connect({ pg })`, even ones the URL leaves out, so `connect`
  refuses `host`, `port`, `database`, `user` and `password` there (`ValueProfileError`; the
  `PgSettings` type leaves them out). A `password` callback couldn't work in any case: the lease
  thread renews over its own connection in a worker thread, a function can't cross threads (other
  function-valued settings, `types` and `stream` are dropped there, with a warning), and without the
  password the lease thread renews nothing, so every claim would lose its lease. Every connection,
  the lease thread's included, reconnects with the same password: credentials that expire while the
  worker runs, such as cloud IAM tokens, aren't supported yet.
- At most 1,000 handlers and 1,000 task types per worker: the engine's batch limits.

## Logging

A `Logger` (`debug`, `info`, `warn`, `error`, each `(message, fields?)`); the default `ConsoleLogger`
writes one line per record to stderr at `RIPRESA_LOG_LEVEL` (default `info`). Lost leases, retries,
permanent failures, quarantines, reconnections and stuck handlers are warnings or errors.

A handler's or step's error is logged with its type, the first 2,000 bytes of its message and its
stack's frames (the `stack` field; `ConsoleLogger` prints it on the lines after the record); the
task's stored error keeps the message too. Otherwise diagnostics carry no values by default: logs,
nondeterminism errors and quarantine reasons name the task, seq, kind and step name, never
checkpoint values, payloads or results, nor a database error's DETAIL, HINT, CONTEXT or statement,
nor the message of a PostgreSQL decoding error (22P02, 22P05, 22021, 22003, 22007, 22008).
The worker option `debugValues: true` adds those database fields and messages to logs, decoder messages to
quarantine reasons, and a preview of the checkpoint a diverging replay met. An error message can
quote whatever your code put in it.

## Known limits of this slice

- Not yet: transactional steps, spawn and send inside them (the outbox), patches, push wake-ups,
  liveness endpoints, OpenTelemetry, the testing kit, postgres.js, Bun and
  Deno, a lint rule for swallowing `catch` blocks, packaged SQL files and poolers in transaction mode.
- `result()` polls.
- The attempt's user code, for renewal and the exit rules, is what the SDK starts or runs for it
  (see Workers). Timers, promises outside steps that nobody awaits, and threads or processes your
  code starts aren't tracked: none of them keeps a lease alive or delays an exit, and nothing stops
  them. Neither is what runs after a listener or the `logger` has returned (a promise it left, a
  timer), nor node-postgres's own callbacks in the `pg` options (type parsers, TLS callbacks), which
  run inside the SDK's database calls.

## Development

```sh
npm ci && npm run typecheck          # tsc strict on src/ and examples/
scripts/e2e.sh tests/sdk-typescript  # from the repository root: the SDK's end-to-end tests
```
