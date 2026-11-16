# Ripresa's end-to-end suite and fault-injection workbench

Ripresa is tested end to end only, with the [e2e framework](https://e2e.tester.army): no unit tests,
no other runner. A test drives the engine the way users do (`ripresa_v1` functions, an SDK, worker
processes), injects a fault, and checks what happened in the database and in the outside world.
This directory holds the suite and the workbench (epic E15) that makes those faults easy to inject.

## Running it

```sh
scripts/e2e.sh                        # everything
scripts/e2e.sh tests/engine           # one directory
scripts/e2e.sh --grep "fenced"        # by title
cd e2e && npm run typecheck           # type-check the tests and fixtures
```

`scripts/e2e.sh` switches to Node 24, finds the shared server, and runs a preflight: it names the
server, or stops the run with one line when the server can't be reached, and drops stale test
databases. Any other argument goes to `e2e run`. The server is whatever answers at 127.0.0.1:55440,
wherever it runs: a PostgreSQL installed on the machine, or a container. Only when nothing answers
there and Docker is available does `scripts/dev-postgres.sh` start the `ripresa-dev-pg` container
(PostgreSQL 17, user and password `ripresa`); with neither, the run stops and says so. Tests are
never retried: in a correctness project a flaky pass is a bug report.

| Variable | Effect |
|---|---|
| `RIPRESA_TEST_ADMIN_URL` | An admin URL for another PostgreSQL 16+ server; nothing is looked for, or started, at 127.0.0.1:55440 |
| `RIPRESA_DEV_PG_PORT` | Look for the default server on this port of 127.0.0.1 instead of 55440 (the container, when it's started, listens there) |
| `RIPRESA_TEST_POOLER_URL` | A pooler (PgBouncer) in front of that server: `db.url`, which processes under test get, goes through it. Administration and the test's own connections stay direct |
| `RIPRESA_E2E_KEEP_DB=1` | Keep each test's database after the test, for inspection; its name is printed. Its lease is given up, so the stale cleanup drops it after 6 hours |
| `RIPRESA_E2E_LOGS=1` | Echo the output of every process a test starts, live |
| `RIPRESA_E2E_SEED=<n>` | Replay a randomised scenario with this seed (decimal or `0x` hex) |
| `RIPRESA_E2E_STEPS=<n>` | Run randomised scenarios for this many steps (soaks) |
| `RIPRESA_E2E_HEAVY=1` | Also run the heavy variants: tests that build more than about 100k rows or run longer than about 60 s, such as the claim backlogs at 1M rows (`tests/claims`) and the idle `tick` at 2M (`tests/maintenance`). By default each of them checks the same property at a small scale. Run heavy files one at a time and never beside another heavy run: `RIPRESA_E2E_HEAVY=1 scripts/e2e.sh tests/claims/backlogs-due.e2e.ts --workers 1` |

Every test gets a fresh database cloned from a template with `sql/ripresa` installed. A run holds a
lease on every database it uses: a shared advisory lock keyed by the database's name, on a
connection to the admin database (`leaseDatabase` in `fixtures/db.ts`). A test database is leased
from before it's created until it's dropped, and so is its template, from the check before the
clone; a run that dies loses its leases with its connection. The preflight drops a test database
once it's 6 hours old, no live run holds its lease and nobody is connected to it, and a template
once no live run holds its lease and no run has used it for 6 hours; never the current template.
So a live run's database is never dropped for being idle, nor for a fault having cut its sessions.

A live run can lose its lease connection too, and it fails closed. Each test database names its
owner (pid and host) in its comment, and the cleanup keeps one whose owner is a live process on its
host, lease or not. The run's handles on its databases wait while it takes the leases back on a new
connection, and it checks each database is still the one it leased (by oid): one that was dropped,
or replaced by another of the same name, fails every later use of its handle, and the test with
it at teardown, with an `e2e: lost the lease on database ...` error; and that name is never
dropped. Teardown checks the database and drops it on the lease connection itself, so no cleanup
can take the lease between the check and the drop, and a lease connection lost in between can't
send the drop at all: the drop is never sent from any other connection. When the connection is
lost after the drop was sent, whether it ran is unknown: teardown fails, and doesn't send it again.
`db.pool` is fenced the same way: acquiring a connection (`pool.query`, `pool.connect`) waits while
the leases are taken back and fails once the lease is lost; a lost lease ends the pool, cuts the
connections checked out, and fails at once the acquisitions still waiting. A client you build
yourself from `db.url` or `db.directUrl`, like every process under test, connects by name, and the
harness can't revoke it: after a lost lease it may reach whatever database has that name by then.

## Layout

| Path | What |
|---|---|
| `fixtures/` | The fixtures, one file each, chained in `fixtures/index.ts` |
| `support/` | What the fixtures are built on, plus helpers tests import directly (`random.ts`, `clock.ts`, `wait.ts`, `invariant-catalog.ts`) |
| `support/scripts/` | Small generic programs the harness tests launch |
| `support/fx.py` | Records side effects from Python processes |
| `tests/<area>/*.e2e.ts` | The tests. `tests/harness/` proves the workbench itself |

## Writing a scenario

Import `test` and `expect` from `fixtures/index.ts`, never from `e2e`, and ask for the fixtures you
need. A typical fault scenario starts workers, waits until they're doing the thing, injects a
fault, waits for the system to react, and asserts on the database, the ledger and the invariants:

```ts
import { expect, test } from '../../fixtures/index.ts';

test('a worker partitioned mid-step loses its lease and the step runs once', async ({ db, procs, network, fx, invariants }) => {
  const proxy = await network.proxy();
  const env = { DATABASE_URL: proxy.url, FX_URL: fx.url };
  const a = await procs.spawn('worker-a', ['uv', 'run', 'worker.py'], { env, ready: /^ready$/ });
  await db.query("select * from ripresa_v1.enqueue('q', 'job', '{}')");
  await fx.waitFor('job/s2', { phase: 'start' });
  proxy.blackhole();                                       // A goes silent, its lease runs out
  await procs.spawn('worker-b', ['uv', 'run', 'worker.py'], { env: { ...env, DATABASE_URL: db.url }, ready: /^ready$/ });
  await fx.waitFor('job/done', { timeoutMs: 30_000 });
  proxy.pass();                                            // A comes back: it must write nothing
  await fx.expectExactlyOnce('job/s2', { phase: 'end' });
  await invariants.expectHold();
  expect(a.output()).toContain('lease lost');
});
```

Rules of thumb:

- Every wait has a deadline well under the test timeout (300 s), and says what it waited for.
  Use the fixtures' waits (`waitForLine`, `fx.waitFor`, `expectBlocked`, `waitUntil` from
  `support/wait.ts`) or `expect.poll`, never a bare `sleep` to let something happen.
  `waitUntil` keeps its deadline even when a probe is stuck (on a lock, behind a blackhole): the
  probe is abandoned at the deadline, the error gives the time that really passed, and the
  `AbortSignal` handed to the probe aborts, so pass it on to cancel the probe's statement:
  `waitUntil((signal) => db.query(sql, params, { signal }), 'what it waits for')`.
- A failing test's error carries what the fixtures saw: the tail of every process's output (the
  full logs are written under `e2e/.e2e/logs/` and named in the message), proxy modes and traffic,
  each session's lock waits, the virtual clock, and the latest ledger entries. A test that hits
  the test timeout gets none of this, which is one more reason to give every wait its own deadline.
- Qualify the tables a test creates for itself (`create table public.orders`). The test role is
  named `ripresa`, so the default search path (`"$user", public`) would put an unqualified table
  in the engine's own schema, where it can collide with the engine's tables: each test database
  is created with `search_path = public` (for the test's connections and for processes alike),
  but a qualified name still says what you mean, and a process may set a path of its own.
- No agent steps (`agent.*`): they need a model.
- Fixtures aren't lazy: every fixture is set up for every test, so each one costs nothing until
  used (only `db` and `fx` touch the database up front).

## The fixtures

### `db`: a fresh database

```ts
test('enqueue returns a task id', async ({ db }) => {
  const row = await db.one<{ task_id: string }>("select task_id from ripresa_v1.enqueue('q', 'job', '{}')");
  const session = await db.session();     // a dedicated pg.Client, closed at teardown
  await session.query('begin');
});
```

`db.url` is the database's URL for worker processes, `db.query` and `db.one` run on a small pool.
Given `{ signal }` as a third argument, a statement is cancelled on the server when the signal
aborts (pg_cancel_backend from a separate connection, with a 2 s deadline of its own), and half a
second later its connection is dropped, never returned to the pool. When that cancel can't get
through (the database refuses connections, say), the statement's backend is stopped from the admin
database instead: named by pid, database and start time, cancelled, terminated if it must be, and
watched until it's gone; when even that fails, the database is poisoned and every later use of it
fails, teardown included. Cancellation is best-effort, and an abort is no evidence of rollback:
what came back by then is the outcome, a result (the call can succeed) or an error such as the
cancel's 57014; with nothing back, the call rejects with an `OutcomeUnknownError`
(`outcomeUnknown: true`, the signal's reason as its `cause`): the statement may have run, or
committed, anyway, so check its effects independently. Aborted while it waits for a pool
connection, nothing was sent, and the call rejects at once with the signal's reason.
Every pool connection has an error listener, checked out or not, and teardown closes the
connections a test still has checked out before its forced drop, so neither crashes the worker.

With `RIPRESA_TEST_POOLER_URL` set (for example a PgBouncer in transaction mode), `db.url` reaches
the test database through the pooler: the pooler URL with the database name substituted, so the
pooler must route any database name to the server (PgBouncer: `* = host=... port=...`). The admin
work (template build and its advisory lock, CREATE and DROP DATABASE) always uses
`RIPRESA_TEST_ADMIN_URL`, and the test's own connections (`db.query`, `db.one`, `db.session()`, the
`sessions`, `fx` and `invariants` fixtures) use `db.directUrl`, so session semantics keep working.
Without the variable, `db.url` and `db.directUrl` are the same. The preflight checks the pooler too.
A test that compares the two must allow for both kinds of run: `tests/harness/pooler.e2e.ts` reruns
the harness's pooler test in a nested run behind a stand-in pooler.

Behind PgBouncer in transaction mode (CI's required `pgbouncer` job: `tests/conformance` and
`tests/harness/suite.e2e.ts`), four things differ. PgBouncer drops the startup options the SDKs
send their session settings in, so the processes connect as a role that carries them
(`.github/scripts/pgbouncer-role.sh <admin-url> <role> <password> <shortest-lease-ms>`, then
`.github/scripts/start-pgbouncer.sh <postgres-port> <role> <password>`; `PGBOUNCER_BIN`,
`PGBOUNCER_PORT` and `PGBOUNCER_DIR` run it on a machine of your own), and the Python SDK refuses to
start without them (core contract, section 6, item 2). The conformance harness's recording proxy
carries the virtual clock at the head of each transaction instead of once per connection
(`pooled`, `tests/conformance/harness/wire.ts`). And the TypeScript runner is left out
(`transaction_pooler` in `conformance/runners.json`): its SDK's route through a pooler is 1.1. And
no runner listens for wake-ups there: E07's listener needs a session of its own, so the scenarios
that need it (`needs: ["wake_ups"]`) are outside every runner's suite behind a transaction pooler
(`unroutedApis` in `tests/conformance/harness/scenario.ts`), and the direct runs play them. The
rest of the suite isn't run behind a pooler: its TypeScript workers send startup parameters PgBouncer
refuses, and many tests share session state with the processes they watch through `db.url`.

`db.keep(name)` keeps the database after the test for inspection, renamed to `name` (which the
stale cleanup never takes: it drops only `t_...` and template names), after ending whatever is
still connected to it; drop it yourself when done. The soak keeps the database of a run that
found a violation.

### `procs`: processes and process groups

```ts
test('a SIGKILLed worker is replaced', async ({ db, procs }) => {
  const worker = await procs.spawn('worker', ['uv', 'run', 'worker.py'], {
    env: { DATABASE_URL: db.url },
    ready: /^ready$/,                      // spawn resolves on this line, or fails with the output
  });
  const claimed = await worker.waitForLine(/^claimed (\S+)$/);
  worker.pause();                          // SIGSTOP to the whole group: a stalled VM
  worker.resume();                         // SIGCONT
  await worker.kill();                     // SIGKILL to the group, waits until it's all gone
  const next = await procs.node('replacement', 'support/scripts/ticker.ts', ['--interval', '50']);
  await next.terminate({ timeoutMs: 2_000 }); // SIGTERM, then SIGKILL; tells which in `forced`
  expect(claimed.match[1]).toBeDefined();
});
```

Every process starts in its own process group, so signals reach its children too (`uv run` is uv
plus Python). Output is kept per line with its stream and time (`lines`, `output()`, `tail()`); pass
`after: proc.cursor` to `waitForLine` to wait only for lines printed from now on. `PYTHONUNBUFFERED=1`
is set for every process, so Python prints arrive when they're printed. Whatever a test leaves
running is killed at teardown; if the e2e worker itself dies, a reaper process kills the groups.

### `network`: partitions between processes and PostgreSQL

```ts
test('a silent partition', async ({ network, procs }) => {
  const proxy = await network.proxy();     // in front of the test database's server
  const worker = await procs.spawn('worker', ['uv', 'run', 'worker.py'], { env: { DATABASE_URL: proxy.url } });
  proxy.blackhole();                       // no bytes, no errors: the peers see silence
  proxy.pass();                            // what was held is delivered
  proxy.reset();                           // RST every connection, and every new one
  expect(proxy.stats.reset).toBe(1);
});
```

One mode per proxy, switched at once; start one proxy per worker to partition them separately.
A blackhole lets nothing cross, not even a close: a client that gives up leaves its backend open,
holding its transaction and locks, until the partition heals. PostgreSQL never notices a blackhole
by itself (the proxy's kernel answers its keepalives); use `reset` when the server must see the
client vanish. `network.proxy({ url })` proxies another server; by default the proxy fronts
`db.url`, so with a pooler it sits between the processes and the pooler.

### `sessions`: forced interleavings

```ts
test('a stalled statement resumes after a takeover', async ({ db, sessions }) => {
  // Hold a session at a lock it will need: a row lock, or an uncommitted insert of the same key.
  const holder = await sessions.holding('holder', 'select 1 from ripresa.tasks where id = $1 for update', [id]);
  const stale = await sessions.open('stale');
  const call = stale.start('select * from ripresa_v1.complete($1, $2, $3, $4)', [id, epoch, token, '{}']);
  await stale.expectBlocked({ by: holder, on: 'transactionid' });   // pg_stat_activity + pg_blocking_pids
  // ... expire the lease and claim again on db ...
  await holder.rollback();
  expect(await call).toEqual([{ complete: 'lease_lost' }]);

  // Or hold any session, or any process, at a gate (an advisory-lock barrier).
  const gate = await sessions.gate('before-commit');
  const runner = await sessions.open('runner');
  const run = runner.start(`${gate.sql}; select ripresa_v1.tick()`);
  await gate.waitForWaiters(1);
  await gate.open();                       // every waiter passes at once
  await run;
});
```

`gate.sql` is `select pg_advisory_xact_lock_shared(15015, <id>)`: a process can run it at the
point it should wait. `expectBlocked(db, pid, { by, on })` from `support/sessions.ts` asserts the
same about any backend, such as a worker process's, and `sessions.adopt(client, label)` wraps a
`db.session()` client the test already has. Gates use two-key advisory locks (15015, and the
reservation (15017, id) a gate's holder keeps for its whole life), which never collide with the
engine's single-key ones. Each session is named in `pg_stat_activity.application_name`,
and a failing test shows what each one was running and waiting on.

To find a process's backend, give it a name of its own and look in the test database only: every
worktree shares the server and runs the same scenarios under the same names, so a lookup by
`application_name` alone can pick another run's backend.

```ts
const name = uniqueApplicationName('claimer');            // claimer-4f2a9c
const url = new URL(db.url);
url.searchParams.set('application_name', name);
await procs.node('claimer', script, [], { env: { DATABASE_URL: url.toString() } });
const pid = await waitForBackend(db, name);               // where datname = current_database()
await expectBlocked(db, pid, { by: holder, on: 'transactionid' });
```

Any query of your own on `pg_stat_activity` or `pg_locks` needs the same filter
(`datname = current_database()`, or `database = ...` for `pg_locks`).

A gate's key is one no other live gate has, made at the same time (`Promise.all`), by another
`Sessions` or by another process: ids come from a counter shared per database, and each gate's
holder reserves its key for the gate's whole life. `open()` and `close()` are safe to repeat and to
call at the same time (they apply one at a time, in call order), and each gives up after
`{ timeoutMs }` (default 10 s) counted from the call: one still waiting for an earlier call then
never runs. `close()` waits for participants still inside a transaction past the gate
(`gate.inside()` lists them); at its deadline it throws, naming them (asked of the holder itself,
so a busy pool can't hold the call up), and the gate stays open. `sessions.gate(label, { timeoutMs })`
has one deadline for all of its work, connecting, reserving a key and naming the holder: a step
that misses it cuts the holder off and terminates its backend, since what it took is unknown. A
holder that doesn't answer at all (its connection is in a blackhole) fails the call half a second
past its deadline, since whether it happened is unknown, and is replaced before the next call: its
backend is terminated, which gives its locks up, so the gate is open then, as `isOpen` says. A
holder whose connection ends or fails by itself (a test terminated its backend, say) took its locks
with it: the gate is open from then on, `isOpen` says so at once, and the next `open()` or `close()`
fails saying so, even one with nothing to change, while the holder is replaced the same way. A call
with nothing to change still asks the holder what it holds, so one that died behind a blackhole
gives no answer and fails it too.

### `clock`: virtual time

```ts
test('a retry waits for its backoff', async ({ clock, db, procs }) => {
  const session = await clock.session();   // a db session on the virtual clock
  await clock.set('2030-01-01T00:00:00Z'); // every attached session follows
  await clock.advance(60_000);             // a minute later; negative values jump back
  await procs.spawn('worker', ['uv', 'run', 'worker.py'], {
    env: { DATABASE_URL: db.url, ...clock.env() }, // PGOPTIONS='-c ripresa.fake_now=2030-01-01T00:01:00.000Z'
  });
  await clock.followDatabase();            // also the default of every session opened later
});
```

The engine reads time only from `ripresa.now()`, which returns `ripresa.fake_now` when the session
sets it (`docs/design/core-contract.md`, section 1). `support/clock.ts` has the same operations for
one session (`setFakeNow`, `advanceFakeNow`, `clearFakeNow`, `readFakeNow`) and for URLs
(`fakeNowUrl`). Virtual instants are UTC with millisecond precision. A process keeps the instant its
connection started with: to move a running process's time, it must set it itself, or reconnect.
Attached sessions must be idle when the clock moves. A pooler may refuse the `options` startup
parameter that `clock.url()` and PGOPTIONS use; `followDatabase()` works through any pooler.

### `fx`: the side-effect ledger

```ts
test('the email is sent once', async ({ fx, procs }) => {
  await procs.spawn('worker', ['uv', 'run', 'worker.py'], { env: { FX_URL: fx.url } });
  await fx.waitFor('email:order-42');
  await fx.expectExactlyOnce('email:order-42');
  await fx.expectAtLeastOnce('webhook:order-42');              // external effects are at least once
  await fx.expectExactlyOnce('task-1/s2', { phase: 'start' });
  await fx.expectNoDuplicates();
});
```

The fixture creates `e2e.fx` and `e2e.fx_record()` in the test database (in their own schema, so
a table a test makes for itself never collides with them). Workers record each effect on
their own autocommit connection to `fx.url` (the test database, directly: never through a proxy,
never inside the worker's transaction), so the record lands the way an external API call would:

- SQL, from anything: `select e2e.fx_record('email:order-42')`, or with phase, task, attempt, pid
  and detail: `select e2e.fx_record('task-1/s2', 'start', 'task-1', 3, 4242, '{"try": 1}')`;
- Python: `fx.record(url, 'email:order-42')` or `await fx.record_async(...)` from `support/fx.py`;
- Node: `recordEffect(url, 'email:order-42')` from `support/ledger.ts`.

Assertions count phase `done` unless told otherwise (`{ phase: 'start' }`, or `'*'` for any), and a
failure lists every matching entry with its time, attempt, pid and source. An assertion over several
effects counts them all on one snapshot (one statement). `expectExactlyOnce` and `expectNever` are
terminal checks: stop or drain the writers first, since a record that lands later can still make
them false. `expectAtLeastOnce` can run while writers run: the ledger is append-only, so once it
holds it keeps holding.

### `invariants`: SQL invariants, now or all along

```ts
test('the invariants hold under faults', async ({ invariants }) => {
  invariants.add({ id: 'T-1', title: 'no task runs twice', violations: 'select ... returning the bad rows' });
  const watch = invariants.watch({ intervalMs: 50 });   // checks in the background
  // ... the scenario ...
  await watch.stop();                                    // throws if any check failed
  await invariants.expectHold();                         // and once more at the end
});
```

An invariant is a query returning the rows that violate it. All the invariants of one check judge
the same snapshot (one repeatable-read transaction). The registered set is the specification's
catalog, `docs/spec/invariant-catalog.ts` (the SQL form of `docs/spec/invariants.md`), which
`support/invariant-catalog.ts` re-exports; during a test, `requires` skips an invariant while its
tables don't exist. A watch still running at teardown fails the test if it saw a violation.

**Every test is checked against the catalog at teardown.** Once every other fixture is torn down
(processes stopped, sessions closed), the fixture runs the catalog on the test's database, and a
violation fails the test, naming the invariant, where the spec states it, each query that returned
rows, and the rows. The test's own invariants (`add`) aren't part of it. An invariant it can't
check fails it too, as "could not be checked": a relation it reads is missing, say. A test that
leaves such data on purpose (it writes corrupt rows to see them refused or quarantined, or drops
engine relations, say) opts out, saying why, of the invariants it breaks or, failing that, of the
whole catalog:

```ts
invariants.optOut('writes a sleep with a malformed wake_at to see it quarantined', ['I4']);
invariants.optOut('installs a hand-edited engine whose tables the catalog does not know');
```

Each query of that check has 10 s, cut to what is left of a 25 s budget counted from the start of
the fixture's teardown, and waits at most 5 s for a lock (a `db.session()` the test left holding one
is closed only later, by the db fixture: the first query that waits fails, and the rest aren't
run). So the check ends inside the framework's 30 s cleanup budget, and fails naming each invariant
it couldn't check. `RIPRESA_E2E_CATALOG_LOG=<file>` appends each check's time to the file, one JSON
line per test.

Every query of a check has a deadline (`{ statementTimeoutMs }`, default 30 s): one still running
after it, blocked on a lock say, makes its invariant fail as "could not be checked" instead of
hanging. A watch connects with a 10 s timeout, and neither `watch.stop()` nor teardown waits on a
lock, or on the network: the check in flight is cancelled from another connection (its backend
terminated if that isn't enough), each such connection has a 2 s deadline on our side, and then
the watch's own connection is dropped on our side; the cancelled check counts for nothing. So a
failed scenario whose session still holds a lock tears down at once, although the db fixture ends
that session only after the invariants fixture, and `watch.stop()` returns within about 9 s even
with every connection in a blackhole.

### `python`: Python SDK workers and scripts

```ts
test('a step runs once', async ({ db, fx, python }) => {
  const worker = await python.worker(['--queues', 'fencing', '--lease', '2']); // ready once claiming
  const run = await python.run('producer.py', ['tx']);                          // to completion
  worker.pause();                                                               // a procs process
});
```

It runs the scripts in `e2e/workers/python` with the SDK's own virtualenv (`sdk/python/.venv`, made
with `uv sync` on first use) through `procs`, with `RIPRESA_DSN` set to `db.url` and `FX_URL` to
`fx.url`. `tasks.py` records effects as `<task_id>/<step>`, with the epoch as the attempt. Pass
`{ python: '3.10' }` to run a script on another Python, in its own virtualenv under `e2e/.e2e`.

### `typescript`: TypeScript SDK workers and scripts

```ts
test('a step runs once', async ({ db, fx, typescript }) => {
  const worker = await typescript.worker(['--queues', 'basic', '--lease', '2000']); // ready once claiming
  const id = await enqueue(db, 'basic', 'add', { a: 1, b: 2 });
  const run = await typescript.run('producer.ts', ['results']);                    // to completion
  await typescript.worker([...], { env: { NODE_OPTIONS: '--import=<preload>' } });   // extra env
});
```

Runs the scripts in `workers/typescript` (`worker.ts`, `producer.ts`, the tasks in `tasks.ts`)
with this Node, which strips the SDK's TypeScript types itself, as `procs` processes: logs,
signals, partitions through `network` and cleanup are the `procs` fixture's. Each gets
`RIPRESA_DSN` (the test database, or a proxy URL passed in `env`) and `FX_URL`; `tasks.ts` records
its effects as `<task id>/<step>` with the epoch as the attempt (`tests/sdk-typescript/support.ts`
reads them back). The first use runs `npm ci` in `sdk/typescript` when its modules are missing or
older than its lock file. `workers/typescript/crash-keeper.ts`, preloaded with `NODE_OPTIONS`, makes
the SDK's lease thread fail on purpose.

### Randomised scenarios

```ts
import { runScenario } from '../../support/random.ts';

test('random operations keep the model and the database in step', async ({ db, invariants }) => {
  await runScenario({
    name: 'random operations keep the model and the database in step',   // used in the replay command
    steps: 200,
    state: { db, model: new Model() },
    operations: [
      { name: 'enqueue', weight: 3, run: async ({ rng, state, note }) => { /* ... */ note('queue q2') } },
      { name: 'kill a worker', enabled: (s) => s.model.workers > 0, run: async ({ rng, state }) => { /* ... */ } },
    ],
    check: async ({ state }) => { await state.model.compare(db); await invariants.expectHold(); },
  });
});
```

The seed is printed when the scenario starts. A failure names the seed, the step and the last
steps with their notes, and the command that replays it:
`RIPRESA_E2E_SEED=<seed> scripts/e2e.sh --grep "<name>"`. Each step gets its own generator, so the
choices replay exactly even when an operation draws a different number of values.

### The randomised soak

E15's soak (Done-when line 2, release gate 3), in `tests/soak/`: both SDKs' workers and producers
run seeded programs over every 1.0 feature (`plan.ts`; each task's program is its payload, run by
`workers/python/soak.py` and `workers/typescript/soak.ts`) while seeded faults strike (`faults.ts`:
kills, stops, partitions and resets of workers' connections, the Python SDK's fault points,
notification faults, sessions holding task rows, racing ticks, killed producers) and the checks run
all along (`checks.ts`: the invariant catalog, the ledger, recounted metrics, the engine's bounds,
table sizes and growth, errors in the logs), then a quiet period lets everything settle and every
check runs once more. The soak itself is heavy:

```sh
RIPRESA_E2E_HEAVY=1 RIPRESA_SOAK_SECONDS=1800 scripts/e2e.sh --workers 1 tests/soak/soak.e2e.ts
```

`RIPRESA_SOAK_SECONDS` (default 300; the release gate's run is 86,400), `RIPRESA_E2E_SEED` (printed
at the start and in the report) replays a run, `RIPRESA_SOAK_FAULT_SCALE` multiplies every fault's
rate, `RIPRESA_SOAK_CLOCK_JUMPS=1` adds clock jumps (the catalog's I2 and I4 are left out then: they
hold only on a clock that never runs backwards), `RIPRESA_SOAK_QUIET_SECONDS` bounds the quiet
period (default 240) and `RIPRESA_SOAK_OUT` names the report's directory (default
`e2e/.e2e/soak/<time>-<seed>/`). The report, `report.json` and `report.md`, has the seed and the
command that replays it, the counts by feature, fault, kill point and outcome, every check's runs
over time, the table sizes, and each violation with its evidence; it is rewritten every minute, so
a killed run still leaves one. A violation stops the soak at once: the workers are killed where
they stand, and the database is kept as `soak_<seed>_<yyyymmddhhmm>` on the test server, named in
the report. The population stays bounded by the queues' retention (60 s), so the catalog's checks
stay fast; the report says the most tasks the engine held at once.

## Adding a fixture

Write `fixtures/<name>.ts` exporting its definitions (`FixtureDefinitions<TestFixtures & DbFixture,
{ name: Type }>`) and its type, then add one `.extend<...>(...)` line to the chain in
`fixtures/index.ts`; a fixture sees the ones above it, and teardown runs bottom-up. To show up in a
failing test's error, its value implements `[Symbol.for('ripresa.e2e.evidence')](context)`
(`EVIDENCE` in `support/evidence.ts`) and returns a few lines.

## Not here yet

- Kill points inside the TypeScript SDK wait for its testing kit; the Python SDK's are armed by the
  soak (`testing.arm_from_env`).
- Pooler restarts, connections lost mid-transaction at a chosen statement, serialisation failures
  and failover are E15's next slices.
