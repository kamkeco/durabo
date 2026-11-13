# Upgrades and history (E17): design

**Status in `main`:** section A (the migration mechanism) and protocol P4 are built (`sql/ripresa/970`–`974`, ADR 0009, the contract's "Upgrades and history (E17)"), and so are section C's retention semantics for `retention_ms`, in today's layout: `expire_at` fixed at the final transition, and retention deleting by it (the contract's section 8, Retention, and its subsection "Retention fixed when a task finishes, in 0.1"). Sections B to F, protocols P1 to P3, D and the decisions list are the third design round's text (`ws/e17-design`), revised for the first round's review and the decisions in [epics/STATUS.md](../../epics/STATUS.md) ("E17's design, decided after its review"), and in the third round for Astra's review of the second (B1 to B3, S1, S2 and its follow-ups), with P1 to P3 modelled in `specs/TaskMove.tla`, `specs/BucketRetire.tla` and `specs/KeepMove.tla`; the layout (L2) is the beta's, not yet built.

**Status:** A and P4 accepted and built; B to F and P1 to P3 revised in the third round, for its review · **Epic:** [E17](../../epics/E17-schema-upgrades-and-retention.md) · **ADRs:** [0009](../../adr/0009-migrations.md) (migrations), [0010](../../adr/0010-history-layout.md) (history layout), 0009 accepted, 0010 proposed

E17 is the last large change to the engine's storage before 1.0. This note settles its design and
measures it: one section per question of the design round (A to F), the concurrency protocols to
model in TLA+ before the build, and the decisions needed. Every number comes from a prototype in
[`research/e17/`](../../research/e17/README.md), named beside it with its result file. They were
taken on the shared dev machine (8 cores, load average 16 to 45 during the runs, PostgreSQL 17.11):
timings on the durable server under the bench lock, behaviour on the test server. They are
indicative: buffers, locks and WAL compare well, latencies less so. Nothing here needs more than
PostgreSQL 15 offers: `DETACH ... CONCURRENTLY` and `client_connection_check_interval` arrived in
14, and the one setting from 17 (`transaction_timeout`) is advice to operators.

## Summary

- **A. Migrations.** The engine decides and a thin client executes. A migration is a list of steps
  in a checksummed bundle every SDK and the CLI ship byte for byte. `ripresa.migrate_next()` hands
  the client the next statement with its kind (in a transaction, outside one, or in repeated
  batches), its `lock_timeout` and its `statement_timeout`; the client runs it as the owner, under
  a session-level advisory lock, and reports with `migrate_done`, in the same transaction when the
  step is transactional. A step outside a transaction is marked started first and checked by a
  postcondition afterwards, so a crash is followed by a cleanup and a rerun. Every migration ends
  with the install's lock-down and the role map's convergence. The prototype migrated a live
  install while the previous release's workers ran, with a `CREATE INDEX CONCURRENTLY` killed twice
  and resumed: no call failed, no task ran twice, no enqueue waited past the 300 ms budget.
- **B. History.** Decided: L2, an unpartitioned active table, and finished tasks with their history
  in tables partitioned by expiry (`expire_at` = `finished_at` plus the queue's retention, fixed at
  the final transition, which moves the task there, its history bounded at 1 MiB and 500 rows and
  the rest moved by `tick` in 8 MiB batches). `tick` creates partitions ahead and drops detached
  ones; the owner's maintainer, the migration client's twin, detaches expired ones `CONCURRENTLY`
  after P2's barriers. At 2M finished tasks, removing an expired day row by row took 376 s and
  1.8 GiB of WAL, plus a 42 s vacuum and 1.6 GiB more; as a partition, 69 ms and 121 KiB. A pass
  with nothing to delete reads one buffer, against 187 for today's job on 10 queues. Reads under a
  lease stay off the partitions, and the partition cap follows the full lock footprint of a read
    (round 3: no fast-path promise; the 16- and 32-reader benchmark is the acceptance).
  L3 (history partitioned by creation) was rejected: its stragglers are the long-lived tasks with
  the largest histories, and it would undo retention fixed at finish.
- **C. Retention policies** per queue: finished tasks, idempotency keys, unreceived messages and
  schedule occurrences, each fixed when the task finishes, so a change applies to tasks finishing
  afterwards; tasks that waits or children still need are moved out of a partition before it goes.
- **D. 0.1** ships the migration machinery and today's layout with `expire_at` (both built); L2
  lands in the beta as an online expand-and-contract migration from 0.1, under the upgrade CI job
  from its first run. The layout's build has its file list and order.
- **E. The upgrade CI job** installs the previous release, runs a mixed fleet with a ledger, migrates
  under it, and compares the migrated schema with a fresh install: about 6 minutes a pair.
- **F. Vacuum.** On today's engine, 40,000 tasks drained behind a long REPEATABLE READ snapshot
  make every idle claim on that queue read about 5,000 buffers instead of 7, and no vacuum helps
  until the snapshot ends; without one, the claims' own scans kill the dead entries (336 buffers)
  and vacuum restores 7. The active tables get absolute autovacuum thresholds, finished partitions
  early freezing, and operators a list of what holds the horizon back and how to bound it.

## A. One migration mechanism for every SDK and the CLI

### The loop

Design rule 1 keeps logic in SQL, but `CREATE INDEX CONCURRENTLY`, `DROP INDEX CONCURRENTLY` and
`DETACH PARTITION ... CONCURRENTLY` can run neither in a transaction block nor in a function or
procedure. So the engine holds the plan and the state, and the client only executes. The engine
side is a few tables and functions installed with the engine, `sql/ripresa/970`–`974` (prototype:
[`migrate/machinery.sql`](../../research/e17/migrate/machinery.sql)); the contract section
"Upgrades and history (E17)" specifies every call, and `e2e/support/migrate.ts` is the reference
client:

| Object | Role |
|---|---|
| `ripresa.migrations (version, name, checksum, steps, recorded_by, registered_at, applied_at)` | one row per migration this database has: recorded by its install, by `migrate_adopt`, or registered from a bundle |
| `ripresa.migration_steps (version, step, kind, statement, verify, cleanup, cleanup_effect, cleanup_if, message, locks, lock_budget_ms, timeout_ms, estimate, started_at, attempts, cleanups, done_at, last_error)` | the steps and their progress |
| `migrate_lock(takeover)`, `migrate_unlock()` | take keys 70 and 71 for the session without waiting, or name the session holding one and what to do; release them |
| `migrate_adopt(bundle jsonb)` | records an install from before E17 as the bundle's base, after checking it is the install the base describes |
| `migrate_load(bundle jsonb)` | registers the bundle's migrations; refuses a missing or wrong checksum, a registered migration whose checksum differs, a gap, and an older bundle while a newer one's migration is unfinished |
| `migrate_next()` | the next thing to run: `(version, step, kind, phase, statement, lock_timeout_ms, statement_timeout_ms)`, phase `run` or `cleanup`, or no row |
| `migrate_begin(version, step)` | the first statement of a tx, batch or check step's transaction: marks it as the step's, with a transaction-local setting that ends with it |
| `migrate_started(version, step)` | before a step outside a transaction, committed on its own |
| `migrate_done(version, step, rows)` | after the statement; for a tx, batch or check step only in the transaction `migrate_begin` marked as the step's. Checks the postcondition; for a batch step answers `again` until a run changes no row; a check fails with its message when its query returns no row |
| `migrate_cleaned(version, step)` | after a cleanup ran to its end: `undone`, or `done` for a cleanup that completes the step |
| `migrate_failed(version, step, error)` | records an error before the client backs off and asks again, or stops |
| `migrate_plan()` | the dry run |
| `migration_finish()` | the end of every migration, as `990_finish.sql` ends every install |
| `schema_version()`, `machinery_version()`, `migration_base()` | what is applied; which machinery is installed; the base migration the install records |

Step kinds:

- **`tx`**: `migrate_begin`, the statement and `migrate_done` in one transaction under the step's
  `lock_timeout` and `statement_timeout`. A crash rolls back both. `migrate_begin` marks the
  transaction as the step's (`ripresa.step`, a transaction-local setting), and `migrate_done`
  refuses where the mark doesn't name the step, so a report never commits apart from its
  statement, whatever messages the client splits the transaction into (review R3: the first
  build compared the transaction's and the statement's start times, which caught a report in
  autocommit only). The statement itself must not end the transaction (review S2: a `COMMIT` in
  it committed what ran before it without the report): format 1 refuses a statement in which a
  statement starts with a transaction-control command, found after removing comments, strings,
  quoted identifiers and dollar-quoted bodies, and `migrate_begin` arms an exact backstop, a
  deferred constraint trigger on a one-row table it updates, which fails a `COMMIT` or `PREPARE
  TRANSACTION` while the mark is unused. The backstop costs `migrate_begin` 5 more shared buffer
  hits (15 instead of 10, warm) and one 78-byte WAL record, a HOT update; only the parser stops a
  `ROLLBACK` followed by more statements, which would run them outside the step.
- **`batch`**: the same, repeated until a run changes no row (a backfill of 500 rows at a time,
  taking rows `FOR UPDATE SKIP LOCKED` so it never waits for a worker). Each run commits its
  progress with its record, so a crash loses at most one batch's work.
- **`check`**: a query in a transaction that must return a row, or the run stops with the step's
  message: it gates contract phases on data (D below).
- **`nontx`**: `migrate_started` commits; the statement runs outside any transaction; `migrate_done`
  checks the step's postcondition. The step stays started until it is done, or until the client
  reports a cleanup that undoes it (`migrate_cleaned`). For a started step, `migrate_next` reads
  the postcondition: when it holds (the index is valid, the partition detached) the step is done;
  otherwise it hands out the step's cleanup, and the step declares what that does. A cleanup that
  **undoes** the step (`DROP INDEX CONCURRENTLY IF EXISTS` the invalid index) leaves it not
  started, and the postcondition is read again before the statement goes out; one that
  **completes** it (`ALTER TABLE ... DETACH PARTITION ... FINALIZE`) must leave the postcondition
  true, and the step is done. `cleanup_if` skips a cleanup the interruption left nothing for:
  FINALIZE fails on a detach whose first transaction never committed, so a detach step's cleanup
  runs only while `detach_pending` holds, and otherwise the statement runs again.

The prototype handed the cleanup out with `started` cleared, and the statement next without
reading the postcondition (review F3): a client killed during the cleanup's `DROP INDEX
CONCURRENTLY` left a step that looked never started and rebuilt over the invalid index ("already
exists"), and a `DETACH` finished by `FINALIZE` was run again, on a table no longer a partition,
on every later run. Both reproductions are e2e tests (`e2e/tests/migrations/recovery.e2e.ts`), and
both fail with the prototype's handling put back in `973_migrate_steps.sql`.

Postconditions and `cleanup_if` are conditions from a fixed vocabulary (`relation`, `index_valid`,
`column`, `function`, each with its negation, `detached` and `detach_pending`), and duration
estimates (`rows_of` a table times microseconds per row, plus fixed milliseconds) another; the
engine checks both from the catalogs with static SQL, every name schema-qualified in `ripresa` or
`ripresa_v1`, never through `search_path` (review F12). The engine never executes SQL text it is
given: only the client runs statements, as the owner, so ADR 0002 and `check-sql` stand.

The client (prototype [`migrate/client.py`](../../research/e17/migrate/client.py); reference
[`e2e/support/migrate.ts`](../../e2e/support/migrate.ts), under 300 lines with its retries and
logging) is the same in Python, TypeScript and the CLI:

```text
connect as the owner (or SET ROLE to it); set client_connection_check_interval = 1s and
  default_transaction_isolation = read committed (every migrate_* call but migrate_unlock refuses
  the other levels, 25000)
machinery_version()                 -- 42883: an install from before E17 (below); 3F000: nothing
                                    -- installed: a client carrying the install files installs
                                    -- them in one transaction and starts again here
migrate_lock(): acquired; held: show the holder and the advice, ask again each second
  (takeover, held by your login role: set role none; pg_terminate_backend(pid), no timeout;
   look for it every 50 ms until it is gone or the deadline passes; set role to the owner; ask again)
  (every one of these calls under statement_timeout = the time left on the one deadline, set back
   after it; 57014 or no time left: migrate_unlock(), stop with 55P03 naming the holder)
migrate_adopt(bundle)               -- adopted, or not needed
migrate_load(bundle)                -- each migration: installed, adopted, applied, in progress,
                                    -- replaced, registered
loop: row := migrate_next(); stop when none
  tx/batch/check run: begin; migrate_begin; set local lock_timeout, statement_timeout; run;
                      migrate_done(rows); commit (batch: again while it answers again;
                      a lock that blocks writes: run, migrate_done and commit in one message)
  nontx run:          migrate_started; set lock_timeout, statement_timeout; run; reset; migrate_done
  cleanup:            set lock_timeout, statement_timeout; run; reset; migrate_cleaned
  on any error: roll back, reset, migrate_failed;
    on 55P03, 40001, 40P01: back off (0.2 s doubling to 5 s, jittered), then migrate_next again
      (at most 20 in a row; a step reported resets the count)
    on anything else: stop with the step, its SQLSTATE and message
a call outside a step fails: stop with the call, its SQLSTATE and message
schema_version(); migrate_unlock()
-- every call, statement and cleanup on the one session that holds the lock
```

The client never reruns a statement itself: after a retried error it asks `migrate_next`, which
may hand out the cleanup first (the prototype's client reran the statement in place, which TLC
catches as `MigrationLoopRetryInPlace`).

The loop runs at READ COMMITTED (round 7, Astra's S2-R6), where each statement reads what
committed before it started. Under REPEATABLE READ or SERIALIZABLE a call would read the catalogs
and the migrations through a snapshot older than the migration lock and than a grant:
`migrate_lock` and a step's converging report missed a `GRANT CREATE ON SCHEMA ripresa_v1`
committed after the snapshot, and the step committed while that role kept `CREATE`. Round 5
guarded `migrate_adopt`, `migrate_load` and `migrate_next` with a one-row table each updated first
(`40001` on a stale snapshot), which a plain `GRANT` never writes. So every `migrate_*` function but
`migrate_unlock` refuses those levels with `25000` before it reads anything, a dry run's included, as `patched` and
`drain_status` do (E11), and round 5's table and the adoption's `FOR SHARE` lock, which served only
those levels, are gone. `machinery_version()` and `schema_version()` only read a version and answer
at any level. So does `migrate_unlock()` (round 8): it reads only the session's own rows of
`pg_locks` and releases its own advisory keys, so a finalizer releases the lock whatever level it
has set back. Every client already runs the loop at READ COMMITTED.

Because the client decides nothing, the three implementations can't drift: the conformance suite
(E14) runs the same scenario against each (the prototype's probe is that scenario). The loop holds
a session-level lock and runs statements outside transactions, so it connects to PostgreSQL directly
or through a pooler in session mode, never in transaction mode; workers are unaffected.

### The bundle and checksums

A bundle is JSON: `{"format": 1, "migrations": [{"version", "name", "checksum", "steps": [...]}]}`,
`sql/migrations/bundle.json` for the engine, built at release time from `sql/migrations/` and
shipped byte for byte in each SDK and the CLI, which pass its text to the engine as it is. The
engine reads it strictly: format 1, and no member it doesn't know, so a newer format is refused
rather than half understood. A migration's checksum is mandatory (review F11: the prototype passed
a bundle without one as undamaged, edits and all): the SHA-256 of the migration without its
checksum, as `jsonb` text, computed by the engine at release time, so no SDK's JSON encoder can
change it, and covering every member, `version` and `name` included. `migrate_load` refuses a bundle
whose stated checksum doesn't match its content (damaged), a registered migration whose checksum
differs (this database was migrated by a different bundle), a migration the database lacks below
its highest (a gap), and, while a migration a newer bundle registered is unfinished, any older
bundle: only the newer release's client may run steps it ships. A database ahead of the bundle is
fine: an older SDK has nothing to run, and works if the protocol range allows it.

A recorded migration that can never complete (a gate on data that never clears, a unique index
meeting duplicates, a `DETACH` of a table an operator renamed) stops every later one, since steps
run in order, and a repair path added to a later machinery couldn't reach it, since the machinery is
upgraded only by migrations. So format 1 has it (review R5, decided by the coordinator): a release
replaces such a migration with a corrected one whose optional `replaces` member lists the recorded
checksum, and which its own checksum covers. `migrate_load` accepts it only while the recorded
migration isn't applied and every step done or started is the same, member for member, at the same
position in the replacement; it takes the replacement's steps for the rest, and its checksum and
name, and keeps a row in `ripresa.migration_replacements`, with the deleted steps as they were
recorded, attempts and last errors included (review N2). A batch step with committed runs is
neither done nor started: a replacement may change it, and its step at that position runs over the
rows those runs changed (counting it started would leave a stuck batch unrepairable). An older
bundle refused afterwards is told which checksum replaced its migration, and to run that later
release's client. An applied migration is never replaced: a release fixes it forward with a new
migration. Only a release, which vouches for the replacement by naming the old checksum, repairs: no
operator edits the records, and no call is added.

A bundle's first migration may be a **base**: no steps, and an `adopt` member describing the install
it stands for (its protocol, and conditions that must hold). A fresh install runs `sql/ripresa` as
today and records itself as the base (`migration_base()`, which `bundle.json` repeats, checksum
included), and a release that adds a migration adds it to the install and to what the install
records. The upgrade CI job (E) checks that a migrated schema and a fresh install of the same
version are the same, so the two paths can't drift.

Clients install no machinery (review F11: the prototype's client installed `machinery.sql` when it
found none, outside every checksum and lock budget, and never upgraded it). A later machinery ships
as a migration's steps and keeps every call of the contract's loop. An install from before E17 is
adopted by running `970`–`974` on it once, as the owner, which records nothing on a database that
already has an installation row; the next client run's `migrate_adopt` then records it as the base,
but only after checking that it is the install the base describes: its installation record's
protocol and `protocol_range()` against `adopt.protocol`, and every condition of `adopt.requires`
(the prototype adopted any install).

### Locks and budgets

Every step declares the strongest lock it takes on a table the workload uses, as `pg_locks` names
it, and its lock budget. When that lock conflicts with `RowExclusiveLock`, which every enqueue,
claim and transition takes (`ShareLock` and stronger), the step runs with `lock_timeout` = its
budget, so a statement queued behind a long reader gives up before the workload queued behind it
has waited longer than the budget, and the client retries after a back-off. What `lock_timeout`
bounds is the wait for the lock; once the step has it, the workload also waits out its hold. So a
step that blocks writes is a `tx` step and a catalog-only change (no table rewrite, no scan; the
engine refuses a batch, check or nontx step whose lock blocks writes), and the client sends its
statement, `migrate_done` and `COMMIT` in one message, so the lock is held across no round trip
(review R4). The budget bounds the lock queue: the workload then waits at most the budget, plus
how late `lock_timeout`'s timer fires on a loaded server, plus the step's hold, which such a step
keeps to milliseconds. A step whose lock lets writes through (`ShareUpdateExclusiveLock`: building
or dropping an index concurrently, `VALIDATE CONSTRAINT`, `DETACH ... CONCURRENTLY`) gets no
`lock_timeout`: those statements wait for older transactions by design and must not give up
because of it. Its `statement_timeout` bounds it.

Measured ([`results/migrate_probe.json`](../../research/e17/results/migrate_probe.json)): an
`ALTER TABLE ripresa.tasks ADD COLUMN` with a 300 ms budget, against an analytics reader holding
`ripresa.tasks` for 1.2 s in every 2 s, timed out twice (303 and 306 ms) and passed on the third try
in 92 ms. The slowest enqueue of the whole run took 292 ms, the slowest claim 297 ms: within the
budget. Lowering the budget lowers both and raises the retries. The e2e suite holds it
(`e2e/tests/migrations/online.e2e.ts`): with the reader holding the table until the ALTER has timed
out twice, each enqueue first takes its lock on `ripresa.tasks`, timed on the server apart from its
work, and that wait must stay within the budget plus the ALTER's hold plus 50 ms for the timer's
lateness under load. The hold is its successful attempt's one message (statement, `migrate_done`
and `COMMIT`), timed alone on the migrator's side: the BEGIN, `migrate_begin` and `SET LOCAL` round
trips come before the lock request (review N1). In review 2's five runs on the shared machine, with
the hold still timed from BEGIN, the slowest lock wait was 296.7 to 315.0 ms; the 315.0 ms run was
8.1 ms past the budget plus its 6.9 ms hold, the timer firing late under load. A second test checks
that the client holds no lock that blocks writes at any point between its messages, and that the
hold counts nothing before the message. A lock that
blocks writes needs a budget of at least 1 ms, since a `lock_timeout` of 0 would wait for ever.

### Who may migrate, and how grants and the role map survive

Only the owner of Ripresa's schemas migrates, as it is the only role that may install
(contract, "Roles, privileges and audit"): every `migrate_*` function checks `current_user` against
the schema's owner and raises `42501`, even for a role someone granted the schema and every
function in it (review F12: the prototype's `migrate_started`, `migrate_done` and `migrate_failed`
didn't check), and no other role has any privilege in `ripresa`, so a worker connecting with the
CLI fails at the schema (`permission denied for schema ripresa`). Every call that changes something
also checks that its session holds the migration lock, so a client that skipped it can't race
another.

Any role that can connect can take the lock's advisory key, though, and block migrations (review
F12): advisory locks need no privilege. The engine doesn't try to prevent it. PostgreSQL has no
session-level lock a privilege guards; revoking `pg_advisory_lock` from PUBLIC takes a superuser and
breaks other users of advisory locks; the locks a privilege does guard last a transaction, which a
`nontx` step can't run in; and any role that can connect can stop a migration anyway with an old
snapshot, which `CREATE INDEX CONCURRENTLY` waits for. So `migrate_lock()` never waits and, when a
key is held, names the session holding it and says what to do: for a session of the owner, wait,
end it, or take over (`migrate_lock(true)`: the owner may end its own sessions); for one whose login
role is a member of the owner, that it is likely a migration client that set its role to the owner,
which its login role itself, a superuser or a member of `pg_signal_backend` can end, and a client
logged in as that same role takes over on the client, as its login role (`held by your login
role`: `SET ROLE NONE`, `pg_terminate_backend`, `SET ROLE` again; review R1); for another role's,
that it isn't a migrator and its own role, a superuser or a member of `pg_signal_backend` can end
it (ADR 0009, "Who may hold the lock"). The engine's own takeover waits at most about 1 s (round
7): `pg_terminate_backend(pid)` without a timeout, which would make the server wait up to that long
whatever the client's deadline (it was 5 s), then a look for the pid in `pg_stat_activity` every
50 ms, since only its absence proves the session ended; a session still there after about 1 s (one
blocked in a write, or in a program that ignores the signal) is answered `held`, saying so, and the
client's one deadline decides whether to ask again.

Grants survive because every migration ends with `migration_finish()`, the same lock-down every
install ends with: revoke everything from PUBLIC on both schemas, run the convergence of
`configure_grants` with the stored mapping (`ripresa.role_grantees`, which no migration touches),
and assert that PUBLIC holds nothing. It updates `configure_grants`' lock row first, so an
administrator's concurrent `configure_grants` runs wholly before or after it. So:

- a function replaced in place (`CREATE OR REPLACE`, same signature) keeps its privileges anyway;
- a new function gets its rows in `ripresa.role_functions` in the same step that creates it, and the
  convergence grants it to the roles mapped onto those Ripresa roles;
- a dropped function's rows are deleted with it (in 1.x no `ripresa_v1` function is dropped).

The probe checked it: after the migration the mapped worker role called the new function, both
mapped roles kept calling the old ones, and PUBLIC held no `EXECUTE` on any of Ripresa's functions.

The finish alone isn't enough (Astra's E17 B2): a migration's steps commit one by one, and a
function a step creates has PUBLIC `EXECUTE` (PostgreSQL's default, which stays the operator's
choice: a schema's `ALTER DEFAULT PRIVILEGES` can't take it away), while every mapped role holds
`USAGE` on `ripresa_v1`. So every report converges too, in the step's own transaction
(`migration_converge`, 973): `migrate_done`, a batch's `again` included, and `migrate_cleaned`.
It refuses while another role holds `CREATE`, takes `configure_grants`' lock (a write-blocking
step's report waits for it only within the step's `lock_timeout`; the step's transaction is READ
COMMITTED, so the statements after the lock read what a `configure_grants` that held it committed),
and runs `apply_grants` when `privilege_changes` isn't empty. A nontx statement
or cleanup commits before its report, so format 1 allows there only one statement that can't create
or alter a routine, a type or a privilege: `CREATE [UNIQUE] INDEX CONCURRENTLY`, `DROP INDEX
CONCURRENTLY`, `REINDEX ... CONCURRENTLY` and `ALTER TABLE ... DETACH PARTITION ... CONCURRENTLY`
or `FINALIZE` (`migration_nontx_problem`, 971, which reads the text with the transaction-control
lexer), and `migrate_next` hands one out only where `standard_conforming_strings` is on, as the
lexer read it. `REINDEX` is allowed in a cleanup only (round 6): it changes nothing a condition
reads but an invalid index's validity, so as a statement its postcondition would hold before it ran
wherever its indexes are valid, and `migrate_next` would record the step done without running it.
Every other allowed form changes what its postcondition reads: `CREATE INDEX` makes `relation` and
`index_valid` true, `DROP INDEX` `no_relation` and `no_index`, `DETACH ... CONCURRENTLY` and
`FINALIZE` `detached`.

Converging costs: on the timing server (round 5), a report with nothing to change read about 1,050
buffers in 3 to 6 ms, against 13 to 17 before, and one that granted a new function about 4,200 in
20 to 50 ms. Each run of a 500-row backfill took about 10 ms, so converging at every `again` would
make a long batch about half again as slow. A batch's `again` report therefore converges only when
its transaction wrote a row in `pg_proc`, `pg_class`, `pg_attribute`, `pg_type`, `pg_namespace`,
`pg_authid`, `ripresa.role_functions` or `ripresa.role_grantees`, by the backend's own counts for the
transaction (`pg_stat_get_xact_tuples_*`), which include subtransactions, committed or not, and which
nothing flushes inside a transaction; `TRUNCATE` of the role map rewrites `pg_class`. Such counts
can be dodged only by turning `track_counts` off, so where it is off, or the owner or a role it can
become may set it (a superuser, or one granted `SET` or `ALTER SYSTEM` on it), every report
converges. Every other report
converges always.

Two more facts hold after every committed step (round 6), so the database after it matches the role
map exactly. **Every object in `ripresa` and `ripresa_v1` belongs to the schemas' owner.** A step
that gives an object away (`ALTER ... OWNER TO`) can leave every ACL as it found it, and the object
is then the other role's to replace or alter. So every converging report runs `owner_check` (960)
before `privilege_changes`' fast path, over every kind of object a schema holds that has an owner,
and fails with `42501` naming each object another role owns: the step's transaction rolls back.
**The cluster-wide catalogs are what they were before the step** (round 6 for role memberships,
round 7 for the rest, after Astra's S1-R6): roles and their attributes (`pg_authid`), memberships
(`pg_auth_members`), role-wide and per-database settings (`pg_db_role_setting`), tablespaces
(`pg_tablespace`), parameter privileges (`pg_parameter_acl`), databases (`pg_database`), and comments
and security labels on any of them (`pg_shdescription`, `pg_shseclabel`). They are the operator's,
memberships through its own `GRANT`s of roles (`configure_grants` maps Ripresa's roles onto the roles
it chose), and a release never changes them; other sessions change them at any moment, so the bundle
test can't compare them. `migrate_begin` records how many rows of each its transaction has written,
by the backend's own counts, and a report in that transaction where a count is higher fails with
`42501` ("a migration step changed the cluster's roles, role settings, tablespaces, parameter
privileges or databases, which belong to the operator", naming the catalogs). All eight are shared
catalogs on 15 to 18, changed row by row (`CatalogTupleInsert`, `CatalogTupleUpdate`,
`CatalogTupleDelete`), and each row counts in the backend's statistics for the relation, which
`pg_stat_get_xact_tuples_*` read for a shared relation too: round 7's probe ran `ALTER ROLE ... SET`,
`... IN DATABASE ... SET`, `CREATE ROLE`, `COMMENT ON ROLE` and `ON DATABASE`, `GRANT SET ON
PARAMETER`, `ALTER DATABASE ... SET`, `GRANT` on a tablespace and on a database, `GRANT` of a role,
`ALTER ROLE ... CONNECTION LIMIT` and an `ALTER ROLE` rolled back to a savepoint on 15, 16, 17 and
18, and each raised its catalog's count, while `CREATE TABLE`, `CREATE FUNCTION` and `ALTER TABLE
... OWNER TO`, which write `pg_shdepend`, raised none. `pg_shdepend` is left out on purpose: every
`CREATE` of an owned object writes it. A nontx statement or cleanup commits before its report, and
none that format 1 allows there (index builds, drops and rebuilds, partition detaches) writes these
catalogs; `CREATE` and `DROP` of a database or a tablespace, which write them and can't run in a
transaction block, aren't allowed there either. The counts are the backend's own, so an operator's
change in another session during the step never counts against it, and an earlier transaction's
unflushed counts are in the recorded start; comparing the catalogs themselves would instead charge
the step with an operator's concurrent change at READ COMMITTED. They are kept only while
`track_counts` is on, so `migrate_begin` refuses (`55000`) where it is off, and the report refuses
(`55000`) a step that turned it off. The `again` gate counts every catalog these checks read: the
eight, and the catalogs recording the owners of operators, operator classes and families,
collations, conversions, text search configurations and dictionaries, statistics objects and
extensions, besides those above.

The other catalogs that record who may execute or use something, and what a report does about each:

| Catalog | The gate counts it | Can a change to it alone change who may execute or use an object in the schemas? | The report |
|---|---|---|---|
| `pg_default_acl` | no | no: default privileges reach only objects created later, and the `CREATE` that applies them writes `pg_proc`, `pg_class`, `pg_type` or `pg_namespace`, which the gate counts | converges the new object, at the `CREATE`'s report |
| `pg_init_privs` | no | no: only `pg_dump` reads it (an extension object's initial privileges); access checks read the object's own ACL | nothing |
| `pg_cast` | no | no: a cast has no owner and no ACL; one with a function runs it only for a caller that may execute it, checked as for a direct call, and a binary-coercible or `WITH INOUT` cast runs no function `EXECUTE` guards | nothing |
| `pg_operator` | yes, for the owner check | no: an operator has no ACL, and running one checks the caller's `EXECUTE` on its function; the planner runs its estimators unchecked, but an estimator takes `internal`, which no SQL or PL/pgSQL function can | checks that an operator in the schemas belongs to the owner |
| `pg_aggregate` | through `pg_proc`, which every change to an aggregate writes too | not alone. An aggregate runs its support functions under its owner's `EXECUTE`, not its caller's, so whoever may call it runs them: one in the schemas is converged as a function | converges and owner-checks an aggregate in the schemas, as any function |
| `pg_language` | no | no: `USAGE` on a language lets a role create functions in it, and calling one needs none | nothing |
| `pg_largeobject_metadata` | no | no: large objects belong to no schema, and Ripresa has none | nothing |
| `pg_seclabel` | no | only under a label provider (`sepgsql`), whose labels add a mandatory check to the privileges, so a relabeling can narrow or restore access within what the role map grants, never beyond it; without one, `SECURITY LABEL` fails and no label means anything | nothing: the provider checks every relabeling against the operator's policy itself (`sepgsql`'s `relabelfrom` and `relabelto`), and labels every object a step creates, so refusing a step that writes labels would refuse every step that creates an object there |

The role map covers the objects in the two schemas. An object a step created elsewhere that runs a
function of the schemas under its owner's rights, a `SECURITY DEFINER` function or an aggregate,
would let its callers run that function; a release creates nothing outside its schemas, and no
report looks there.

### Crash recovery

| Where it stops | What happens next |
|---|---|
| between steps | the next run continues with `migrate_next` |
| inside a `tx` step | the transaction rolls back with its record; the step runs again |
| inside a `batch` run | that run rolls back; the step continues from the rows not yet done |
| inside a `nontx` step | the next run finds it started: postcondition true, recorded done; false, the cleanup (unless `cleanup_if` says there is nothing to clean), then the statement again or, for a cleanup that completes it, done |
| inside a cleanup | the step is still started: the next run reads the postcondition and hands the cleanup out again |
| after a cleanup, before `migrate_cleaned` | the same: an undoing cleanup runs again (and finds nothing), a completing one finds the postcondition true |
| the client dies mid-statement | `client_connection_check_interval` (PostgreSQL 14 and later) aborts the statement; the session's advisory lock goes with it |
| a server-side session lingers (network partition) | the next client finds the lock held, names the holder's pid and statement, and waits; `--takeover` terminates it (a role may signal its own sessions) |

Measured: the index build's backend terminated on the server left an invalid index and its step
started; a client SIGKILLed while its next build waited for an old snapshot lost its server session
within 0.34 s, which released the lock and left an invalid index again; the run after that dropped
it (737 ms, waiting for the workload's transactions) and built it again (16 ms). The e2e suite
kills the reference client before and after every call, and while statements wait, at a step of
each kind and at a cleanup (`e2e/tests/migrations/loop.e2e.ts`), and resumes it each time.

### Workers on the previous release keep working

A migration never stops the fleet. Old workers keep calling `ripresa_v1` throughout, and see
either the old or the new function body, each self-consistent: a replaced function takes effect
for every call that starts after the step commits. That's what makes the history layout's change
an online one: the new bodies read what the old ones wrote (D). In the probe, three old-release
workers and a producer ran through every step and both kills: 1,532 tasks completed, none twice,
no attempt lost, no error. `e2e/tests/migrations/online.e2e.ts` holds the same: mapped workers
calling `hello(1)`, `claim` and `complete` and a producer enqueueing through every expand step of
the demo migration, no call failing, no task run twice, then the new function reaching the mapped
worker, `hello(2)` answered and `hello(3)` refused with `RP002`.

### What 1.x may change

- **May:** add functions (new names, or overloads that can't make an existing call ambiguous);
  add option keys to a `jsonb` options argument, ignored by older callers; add internal tables,
  columns and indexes, as a compatible migration may (below); change internal storage by expanding
  it; add `tick` jobs; drop an internal object the release before no longer uses, as a declared
  contraction (below); raise `protocol_range().max`.
- **Never:** drop or rename a `ripresa_v1` function; change an argument's type, order, default or
  meaning; change a returned column's type or meaning, or add a column to a function's returned row
  (`RETURNS TABLE` can only change by dropping the function); return a status, state or SQLSTATE an
  existing call never returned (an old SDK can't interpret it), unless the caller opted in through a
  new option or function; raise `protocol_range().min`.

A behaviour an old SDK can't handle arrives behind a new protocol version that only new SDKs ask
for (below), never by changing what an old call does.

Every migration of a 1.x release is a **compatible 1.x migration** (round 8; the contract's text,
"What 1.x may change", decided at the Python SDK's round 13 review): it only expands what an SDK
touches, and runs online.

1. What an SDK calls only gains: new functions and optional option keys; no changed signatures,
   result columns or result types.
2. No new value in a set an SDK decodes strictly (states, statuses, outcomes, checkpoint shapes,
   error objects, SQLSTATEs), except to a caller that asked for it.
3. `protocol_range()`'s minimum is fixed within 1.x.
4. Its storage changes are new tables, nullable or defaulted columns, concurrent indexes, batched
   backfills and declared contractions, and only these: no table rewritten, no column renamed or
   retyped, nothing in `ripresa_v1` dropped.
5. It runs online, under E17's lock budgets ("Locks and budgets", above).

**Declared contractions** (round 9, the coordinator's decision; round 8 had read rule 4 as
expansion only). Expand, then contract one release later: a 1.x migration may drop a table, a
column, an index or a function in `ripresa`, never in `ripresa_v1`, when no function of the
release before it reads or writes it, that is, one release after the expand that stopped using
it. Checking only the new release's bodies isn't enough (Astra, round 8): workers of the previous
release keep calling through the migration, and a database may upgrade across several releases in
one run, so the drop's step comes after every earlier release's expand steps and is safe only if
the release just before it no longer reaches the object. The drop is catalog-only, in a step of
its own, without `CASCADE`, within its lock budget: `drop table`, `alter table ... drop column`
(which marks the column dropped and rewrites nothing) and `drop function` as `tx` steps that
declare `AccessExclusiveLock` and a budget, so they run under `lock_timeout` and are retried while
an in-flight call still holds the object; an index by `drop index concurrently` as a `nontx` step.
Each verifies its absence (`no_relation`, `no_column`, `no_index`, `no_function`).

How a migration states it: the release lists each contraction in `sql/migrations/contractions.json`,
next to the bundle, as `{"version", "step", "kind", "object", "unused_since"}`: the migration's
version and the step's position, the object's kind (`table`, `column`, `index`, `function`) and its
identity as `pg_identify_object` prints it (`ripresa.tasks.e17_bucket`,
`ripresa.old_claim(uuid,integer)`), and the release whose expand stopped using it, which must be
the dropping release's predecessor or earlier. The bundle doesn't carry it: format 1's members are
exact ("The bundle and checksums"), and the machinery a database has today must load the bundle
that upgrades it, so a new member would need a new format. The declaration is a release-time
property, checked when the release is built: the `compat` check (E) verifies each against the
previous release's functions and refuses a drop no declaration names. No test yet: there is no
earlier release to drop anything from.

The `compat` check, the upgrade CI job's first part, enforces these (E, "The compat check").

### How `protocol_range` moves

`protocol_range()` is `(min, max)`. A migration that adds what a new protocol version needs raises
`max` in the same step (the probe's demo raised it to `(1, 2)`); `min` stays 1 for all of 1.x and
rises only in a major release. An SDK supports a range of its own, and on every connection:

1. calls `protocol_range()`, picks the highest version both support and calls `hello(version)`;
2. when there is none, stops at once, naming both ranges: below the SDK's minimum, "this database
   speaks protocols 1..1, this SDK needs 2..3: run `ripresa migrate`" (the SDK's own bundle, as the
   owner); above its maximum, "upgrade the SDK" (only across a major);
3. speaks the version it picked: a new SDK on an old schema runs as the old protocol until the
   migration lands, so deploying workers before or after migrating both work.

`hello` raising `RP002` stays the backstop for a client that skips step 1.

### Dry runs

`migrate_plan()` lists every step not yet done: its kind, what `migrate_next` would do with it now
(for the first, run it, clean up first, or record it done; for every later one, run it, since its
postcondition is read only once the steps before it have run: review N1 found a detach shown done
before the step creating its tables had run), its declared lock, its lock budget (none for a lock
that lets writes through) and `lock_timeout`, its `statement_timeout`, an estimated duration from
the planner's row counts, and its attempts, cleanups and last error so far. The CLI's
`ripresa migrate --dry-run` takes the lock, then adopts and loads the bundle in a transaction it
rolls back, so a dry run writes nothing, and releases the lock after (a `ROLLBACK` doesn't). The upgrade guide (Done-when 4) prints each release's plan
against a reference dataset.

### Alternatives rejected

| Alternative | Why not |
|---|---|
| Today's install as the upgrade: every file in one transaction | can't build an index concurrently, and holds every lock it takes to the end: Absurd's blocking migrations (#115) |
| A procedure that commits between steps (`CALL ripresa.migrate()`) | `CREATE INDEX CONCURRENTLY` and `DETACH ... CONCURRENTLY` are refused inside any function or procedure |
| `dblink` or `pg_background` to run them from SQL | extensions (ADR 0007) |
| Migration logic in each SDK | three implementations of the same decisions drift, and design rule 1 keeps logic in SQL |
| An external tool (Flyway, Sqitch, pgroll) | a dependency in every SDK's install path, paid features (Flyway's dry runs), and none knows Ripresa's lock budgets, role map or protocol range |
| One checksum for the whole bundle | can't say which migration differs, or let an older bundle run against a newer database |
| A migration lock no other role can take | PostgreSQL has none at session level; see "Who may migrate" |
| The client installing the machinery it carries | outside every checksum and lock budget (review F11); the install has it, and a later one ships as migration steps |

## B. The history layout

### What was compared

Three layouts, each built as a model of the engine's storage in its own schema
([`layouts_sql.py`](../../research/e17/layouts_sql.py)): today's task row with its columns and
partial indexes, leases, attempts and checkpoints, and the same functions written for each layout
(claim, complete, cancel of a ready task, `task(id)`, a task's checkpoints, the retention check),
leaving out what every layout shares (fencing, the value profile, triggers).

- **L1, today:** one `tasks` table; a final transition updates the row in place; retention deletes
  a finished task's checkpoints and attempts, then the task, in batches of 100 tasks (430's shape).
- **L2, by expiry:** an unpartitioned active table, with the live tasks' attempts and checkpoints
  beside it; finished tasks, their attempts and their checkpoints in tables partitioned by range of
  `expire_at`. The final transition fixes `expire_at` and moves the task and its history there.
- **L3, by creation:** an unpartitioned active table; attempts and checkpoints partitioned by the
  task's creation bucket (from its UUIDv7) from the start, so history never moves; a finished task's
  row moves at the final transition into the finished table, partitioned the same way. A bucket
  goes once every task created in it is final, expired and not kept; stragglers (still running or
  waiting, or kept) have their history moved to a late bucket first. As the brief states it, L3's
  active table would keep finished rows and stop being small, so the finished row moves: the one
  move L3 makes.

Each was loaded with 100,000 ready tasks, 2,000,000 finished over the last 8 days on 10 queues (one
attempt and two checkpoints each, 2.2 to 2.4 GiB a layout), and 100 stragglers created 8 days ago,
still waiting, with five checkpoints each; retention is 7 days, so the oldest day has expired.
Partitions are daily: 10 per table for L2, 12 for L3 (with the late bucket and two days ahead).
Results: [`results/layouts_l1_2m.json`](../../research/e17/results/layouts_l1_2m.json), `_l2_`, `_l3_`;
each layout ran alone under the bench lock (load average 16 to 27).

### Results

Timings are client-side over TCP on a loaded machine and vary by run; buffers (shared hits and
reads, nested statements included) and WAL are the robust comparison.

| | L1 today | L2 by expiry | L3 by creation |
|---|---|---|---|
| claim (rolled back) | 44 buffers, 0.26 ms | 41 buffers, 0.50 ms | 36 buffers, 0.11 ms |
| `task(id)` of an active task | 4 buffers, 3 locks | 31 buffers, 23 locks (7 past the fast path) | 13 buffers (10 generic), 15 locks (17 generic) |
| `task(id)` of a finished task | 4 buffers | 31 buffers | 13 buffers (10 generic) |
| a finished task's checkpoints | 5 buffers | 31 buffers | 9 buffers (8 generic) |
| complete, 2 checkpoints | 0.54 ms, 979 B of WAL | 0.80 ms, 2.0 KB | 0.12 ms, 1.0 KB |
| complete, 50 checkpoints | 0.34 ms, 1.0 KB | 2.29 ms, 21.9 KB (166 WAL records) | 0.12 ms, 1.0 KB |
| cancel of a ready task (full-page images dominate) | 13.2 KB, 1.7 images | 6.0 KB, 0.7 | 7.2 KB, 0.9 |
| retention check, nothing due | 83 buffers, 0.79 ms (10 queues) | 1 buffer, 0.35 ms | 5 buffers, 0.05 ms |
| removing the expired day | 250,205 tasks: 376 s, 1,823 MiB of WAL; then VACUUM 42 s, 1,594 MiB | 97,357 tasks: 69 ms, 121 KiB | 96,545 tasks: 35 ms, 112 KiB, after moving 100 stragglers (600 rows: 34 ms, 404 KiB) |
| retention check right after that | 3,114 buffers, 12 ms median, 136 ms p95, until VACUUM | unchanged | unchanged |

`fail` is `complete` with an error instead of a result: the same rows move or change. The tasks
removed differ because each layout removes what it can: L1 the full 24 hours past the cutoff, L2
the expiry bucket wholly past (one calendar day's part of it), L3 the oldest creation bucket.
Per removed task, L1 wrote 14 KB of WAL (deletes and vacuum, full-page images of cold pages
dominating) against about a byte for L2 and L3.

What the numbers say:

- **Claims don't care.** The same statement on the same live set; the differences are noise and
  where the claimed queue's head fell. Claims never touch history in any layout.
- **Row-by-row retention is the cost E17 exists to remove.** At this scale a day of history took 7
  minutes and 3.4 GiB of WAL to delete and vacuum, and until the vacuum ran, a pass with nothing to
  delete walked 250,000 dead index entries (3,114 buffers): Absurd's #145 in today's design. Both
  partitioned layouts remove the same day in milliseconds and kilobytes, and their check costs one
  to five buffers whatever the history's size.
- **L2 pays at the final transition and on reads by id.** Moving the history costs WAL in proportion
  to it (22 times L1's at 50 checkpoints), and a lookup by id can't be pruned, so it probes every
  partition and takes a lock on each (23 relation locks at 10 partitions, 7 past PostgreSQL's 16
  fast-path slots). At 40 partitions: see "Partitions and reads" below.
- **L3 pays nothing at the final transition and little on reads,** because the id gives the bucket.
  Its costs are elsewhere: stragglers (every long-running, far-scheduled or kept task, whose history
  must move before its bucket can go, under the live task's row lock), and retention per queue,
  which a creation bucket can't honour: it goes when its longest-lived task has expired.

### Partitions and reads

A read by id in L2 can't be pruned, so it plans and locks every partition. Written as the model
writes it (one `UNION ALL`), it also probes every partition; written to stop at the first hit
(the active table first, then the partitions newest first: an ordered Append under `LIMIT 1` over
an index on `(id, expire_at)`), it probes only until it finds the task. Measured on the test server
with 200,000 finished tasks ([`l2_reads.py`](../../research/e17/l2_reads.py),
[`results/l2_reads.json`](../../research/e17/results/l2_reads.json)); buffers and locks don't depend
on load:

| Partitions | Task | `UNION ALL`: buffers, relation locks | newest first: buffers, relation locks |
|---|---|---|---|
| 10 | active | 21, 23 | 3, 24 |
| 10 | finished a minute ago | 21, 23 | 7, 24 |
| 10 | finished 6 days ago | 21, 23 | 23, 24 |
| 37 | active | 69, 74 | 3, 78 |
| 37 | finished a minute ago | 69, 74 | 13, 78 |
| 37 | finished 6 days ago | 69, 74 | 77, 78 |

So the newest-first read makes reads of live and recently finished tasks, the common ones (a
producer reads a result soon after its notification), as cheap in buffers as L1's or L3's. The
locks remain one per partition and index: past PostgreSQL 15 to 17's 16 fast-path slots per backend
they go to the shared lock table, a contention point under many concurrent readers. The review
measured it (its `lockbench.py`: 200,000 finished tasks, 20,000 active, 16 expiry partitions, the
newest-first read, pgbench `-M prepared` reading random finished tasks by id): on 17.11, L1 served
66.2k reads/s at 16 clients and 54.5k at 32, L2 33.0k and 21.8k, with 28% and 75% of backend samples
waiting on `LWLock:LockManager`; on 18.6 all 36 locks took the fast path (18 sizes the fast-path
slots by `max_locks_per_transaction`, 64 by default), the waits vanished, and L2 still cost about
twice L1's CPU a read (review F7). So:

- **Reads under a lease never touch the partitions.** A worker's replay of its running task and
  every lease-owned call read only the live tables: the task can't finish while its lease holds
  (P1, Read). Only reads of finished tasks (`result`, `task(id)`, children's outcomes, the
  dashboards' reads) pay per partition.
- **The partition cap follows a read's full lock footprint, and promises no fast path** (round 3;
  Astra's S1). Round 2 counted two locks a partition and promised that six partitions kept a
  read by id in 15 to 17's 16 fast-path slots, and that 18's slots held `(max_locks_per_transaction
  - 8) / 2`. Both were wrong. A custom plan (a PL/pgSQL statement's first five runs, and any run
  `plan_cache_mode` forces) locks every relation the statement names **and every index on each**:
  Astra's six partitions with the id and `parent_id` indexes P2's child lookup needs took 23
  locks, 7 outside the fast path. Counted for this design (`/tmp/e17d3/e17d3_probe.py`, case
  `read_by_id_footprint`, 17.11): `ripresa.tasks` with its primary key and the 13 indexes `main`
  has on it (15), the finished table's parent with its id, `parent_id` and due indexes (4), the
  overflow table likewise (4), and each partition with its three (4 a partition): **23 + 4P**
  relation locks, 47 at six partitions, 31 of them outside 17's fast path. And 18's fast path is
  16 slots in each of `max_locks_per_transaction / 16` groups (rounded to a power of two), a
  relation's group chosen by a hash of its oid (`proc.h:87-100`, `lock.c:217-218` and
  `:2751-2785` of REL_18_STABLE, from Astra's sources; no 18 server was run), so the locks of one
  group spill however many groups are empty: no count of partitions guarantees fast-path
  residency on any version. What the cap bounds instead is the shared lock table, sized
  `max_locks_per_transaction × (max_connections + max_prepared_transactions)`: a read whose
  footprint exceeds `max_locks_per_transaction` can, with every connection reading, exhaust it
  (`53200`). So the cap is the largest P whose widest read path fits, with 16 locks left for the
  rest of the caller's transaction: `F0 + f·P ≤ max_locks_per_transaction − 16`, F0 and f taken
  from every supported read path, each counted with its custom plan.
- **Every index and every history read counted** (round 4; Astra's S1-R3). Round 3 took
  `task(id)` as the widest path and left out the new `history_from` index; Astra's fixture with
  it gave 25 + 5P, so P = 4 at 64. Measured for round 4 (`/tmp/e17d4/e17d4_locks.py`, 17.11 on
  :55440: `main`'s engine installed, so `ripresa.tasks` with its primary key and 14 more indexes
  and the live history tables as they are, and L2's tables added as specified; every path cold,
  in a new connection, under `plan_cache_mode = force_custom_plan`, running `main`'s function on
  a finished task and then the statements L2 adds; locks on `ripresa` relations in `pg_locks`):

  | Read path | round 3 as written | round 4 |
  |---|---|---|
  | `task`, `result`, `watch_result`, children's outcomes by `parent_id` | 26 + 5P | 22 + 3P |
  | `checkpoints`, the OI-15 lookup (`attempts`) | 36 + 5P | 28 + 3P |
  | `wait_results` (two indexes on the live table) | 37 + 5P | 29 + 3P |
  | E22's `stream_read`, the log's read | 46 + 5P (heads and chunks; directory and entries) | 28 + 3P |
  | `task_detail` (the CLI's, an operator read) | 64 + 5P | 52 + 3P |

  (P ≥ 2; each member's history read in the task's bucket and `history_from`'s. Round 3's column
  is the design as written, its twins pruned at planning; round 4's `checkpoints`, OI-15,
  `wait_results`, E22 and `task_detail` rows sum two measured parts, the lookup's 22 + 3P and the
  named partitions' 2 each with the live table's own locks. Raw counts in
  `e17d4_locks_round3.out` and `_round4.out`.) At the default 64 round 3's text allowed P = 2
  for `checkpoints` and none for E22's reads, below the three buckets retention by partition drop
  needs. Round 4 brings the hot paths back to the cap round 3 claimed, by four changes:
  - **No list index on the partitions.** The due list and the moves under way leave the finished
    tables: `ripresa.retention_due (expire_at, task_id)`, a row per `row_delete` task written by
    its final transition or keep-move and deleted with it, replaces the partial `finished_due`
    index, and `ripresa.history_moves (task_id, bucket, from_bucket)`, a row while a task has
    history pending or a keep-move's batches under way, written by the transaction that leaves
    history behind and deleted by the batch that moves the last (or, for a task being deleted,
    the cursor's batch that deletes the last: round 5, B1-R4), replaces the partial index on
    `history_from` (the column stays on the finished row, which readers read). No read names
    either, so a finished partition carries only its id and `parent_id` indexes: f = 3 (the
    partition and two indexes) instead of 5. The cursor's seek is then one descent of one index,
    not one per partition.
  - **An overflow task's history stays in the live tables.** The overflow table has no history
    twins: P1's step 5 moves nothing for a task routed there (it is never dropped, only row-deleted,
    so nothing is orphaned), readers already read the live tables, and the cursor deletes it
    there. Two locks a member fewer in F0.
  - **History reads name their partitions.** A member's finished rows are read from the task's
    bucket's partition and `history_from`'s, named in a statement composed from the bucket ids
    (`format('%I', ...)`, as `tick`'s DDL is, decisions 2), so a read locks those partitions and
    their index (2 each) and never the twin's parent or its other partitions; a generic plan of
    the same statement over the parent would lock every partition before pruning on 15 to 17
    (measured: 13 locks at P = 8 against 6 named).
  - **E22's reads name one member each:** `stream_read` reads the chunks (its `first_position` is
    their minimum), the log's read its entries; the head, the directory and the count are written
    and moved, not read by observers.
  - **As built (round L2-B2r).** Naming partitions needs the bucket's id, so the finished row's
    lookup (6 + 3P of the 22 + 3P), and pays only where a path reads that row anyway: OI-15's
    repeat (10 + 3P, from 10 + 5P by the parent) and `task_detail` (48 + 3P) name theirs.
    `checkpoints` and `wait_results` read no finished row, and reading the twin through its parent
    costs them 2 + 2P (`checkpoints` 19 + 2P, `wait_results` 5 + 2P, measured) against 27 + 3P and
    about 33 + 3P with the lookup and named partitions, so they keep the parent; every path stays
    within the table above, and F0 = 29 stands. The `parent_id` index of the finished tables is
    `(parent_id, id)`, still two indexes, so the operator reads list a parent's children by id over
    both places. The finished tables have no state or queue index, so the operator reads check
    those row by row within their budget, `task_counts` counts the three final states in one pass
    (failed and cancelled exact when it isn't capped, with no minimum of their own otherwise), and
    `oldest_finished_at`, once a queue's final tasks have moved, is estimated from the oldest bucket
    still held (its start less the queue's retention, one probe of `history_buckets`; the
    coordinator's decisions 2 and 3 on round L2-B2r; contract, "The history layout").
- **E22's budgets in `task_detail`.** A task inside a budget tree, an owner of budgets or a
    descendant (whose detail shows its root's tree budgets), also reads `ripresa.budgets` by
    `budgets_owner`: 4 more locks, the table and its three indexes, so **56 + 3P**; a root without
    budgets reads nothing of it and stays at 52 + 3P. A descendant reads it whether or not its root
    owns budgets (the detail reads no root row to find out). Measured cold at P = 12 and 15 (PG17 and
    18): 86 and 95 for a root without budgets, 90 and 99 for a budget-owning root, its child and a
    child of a root without budgets (`tests/layout/reads.e2e.ts`, the budget tree's case). An
    operator read, so the cap below is unchanged.

  So `F0 + 3P ≤ max_locks_per_transaction − 16` with F0 = 29 (`wait_results`, the widest hot
  path): the cap is **6** at the default 64 (29 + 18 = 47), **27** at 128 and **49** at 192, the
  same on every version. `task_detail` and the dashboards (`930` to `940`) exceed it at any P
  (`task_detail` takes 38 on `main` today, live tables only): the shared lock table is sized for
  the average backend, so a few operator sessions above `max_locks_per_transaction` don't exhaust
  it, and the cap bounds the paths every connection may run at once. A new index on the finished
  tables, or a member a hot path reads, costs one lock a partition or two a read and lowers the
  cap; the build's test reads each path cold and asserts its `pg_locks` count against these
  formulas, so it can't happen unseen. Buckets widen until the longest retention plus two
  buckets fits: for a 7-day retention, 2-day buckets; for 90 days, 23-day ones at the default,
  4-day ones at 128 and 2-day ones at 192. **On 15 to 17** the fast path is 16 slots: a
  long-lived session's generic plan of the lookup by id locks each partition and the one index it
  uses (measured: 21 at P = 8, 5 + 2P), so at the cap of 6 a hot read takes 17 locks, one past the
  fast path, and a history read 6 more (23); the cold, custom-planned first runs take 40 to 47,
  24 to 31 outside it. The review's 36 locks at 16 partitions cost 28% `LockManager` waits at 16
  clients on 17.11; at the cap the steady-state reads are half that, which is what the acceptance
  benchmark (below) must show. Retention by partition drop stays as specified on 15 to 17: three
  to six buckets a table at the default, the longest queue going within its bucket's width,
  shorter queues beside it by the row-delete cursor; what the cap costs a 90-day install at the
  default is 23-day buckets and row deletes for its short queues, and the operator docs advise
  `max_locks_per_transaction = 128` (4-day buckets) for installs with long retentions beside
  short ones. Short queues beside long ones pay for the width in row deletes, not in lateness
  (B3: the row-delete cursor).
- **The acceptance is the benchmark, on 17 and 18** (decided at round 1): the review's read
  benchmark at 16 and 32 readers, with L1's numbers beside L2's, at the cap's default. It passes
  when lock-manager waits (`LWLock:LockManager` and `Lock:*` samples) stay under about 10% of
  active time at the target concurrency on both versions, and reads of finished tasks aren't
  halved against L1 on 17; above that the layout decision reopens (STATUS).
- **E17's Done-when gains the review's read benchmark** at 16 and 32 clients on 17 and 18, in the
  bench suite, with L1's numbers beside L2's, as the acceptance above states.
The layouts' run at six-hour buckets (500,000 finished tasks: 37 partitions a table for L2, 42 for
L3; [`results/layouts_l2_500k_ppd4.json`](../../research/e17/results/layouts_l2_500k_ppd4.json),
`_l3_`) shows the other side: L2's model read takes 69 buffers and 74 relation locks, 58 of them
outside the fast path, with custom or generic plans alike, since nothing prunes it. L3's read stays
at 10 buffers and 15 locks with custom plans, which prune at planning, but a generic plan takes 47
locks (31 outside the fast path): PostgreSQL 15 to 18 lock every partition of a generic plan before
pruning, so L3's functions would have to force custom plans and pay for planning on each call.
Final transitions, the retention check and the claim didn't change with the partition count in
either layout.

### Lock behaviour of removing a partition

[`partition_locks.py`](../../research/e17/partition_locks.py) runs a workload of final transitions
(an update of the active table and an insert into the history table's current partition), reads
by key with a plan pruned to one partition, the same reads through a generic plan (as `tick`'s jobs
and `claim` plan theirs, which lock every partition before pruning), and claims on the active table;
an analytics query holds the history table for 3 s from the first second, and half a second later
a partition is removed or added ([`results/partition_locks.json`](../../research/e17/results/partition_locks.json)):

| Statement | Lock on the parent | Slowest call meanwhile (final transition / pruned read / generic read / claim) | Statement took |
|---|---|---|---|
| `DROP TABLE` the partition | ACCESS EXCLUSIVE, queued behind the reader | 2,528 / 2,521 / 2,518 / 45 ms | 2.53 s |
| the same, `lock_timeout = 100ms`, retried every 400 ms | the same, for 100 ms at a time | 139 / 107 / 111 / 105 ms | 2.61 s, 6 tries |
| `DETACH PARTITION ... CONCURRENTLY`, then `DROP TABLE` | SHARE UPDATE EXCLUSIVE | 101 / 62 / 74 / 57 ms (load noise) | 2.59 s |
| `TRUNCATE` the partition (a ring of fixed partitions) | none (ACCESS EXCLUSIVE on the partition) | 31 / 10 / 2,516 / 6 ms | 2.53 s |
| `CREATE TABLE ... PARTITION OF` (adding one ahead) | ACCESS EXCLUSIVE | 2,563 / 2,558 / 2,552 / 11 ms | 2.56 s |
| `CREATE TABLE (LIKE ...)`, then `ATTACH PARTITION` | SHARE UPDATE EXCLUSIVE | 13 / 6 / 8 / 6 ms | 4 ms |

A waiting ACCESS EXCLUSIVE request is a convoy: every call on the table queues behind it for as long
as the oldest reader lives. `lock_timeout` bounds each convoy to the timeout but repeats it on every
try. Only `DETACH ... CONCURRENTLY` (and `ATTACH`, to add one) stall nothing; the detach simply
finishes when the reader does. `TRUNCATE` spares pruned plans but not generic ones, which is every
`tick` job and `claim`.

### Where the drop runs, and with what privileges

Decided after the review (decision 3, revised; review F8): **`tick` creates partitions ahead and
drops detached ones, and the owner's maintainer only detaches.**

- **`tick`'s bucket job** (after `retention`; only at READ COMMITTED, skipped and reported
  otherwise) creates the buckets a horizon ahead (the longest retention plus two buckets) with
  `CREATE TABLE (LIKE ...)` and `ATTACH PARTITION`, which take SHARE UPDATE EXCLUSIVE on the
  parent (measured above: 4 ms, nothing stalled), harmless even when held until `tick`'s caller
  commits: it blocks only DDL and the detach. It drops a detached table, which no plan reaches any
  more, taking its lock with `NOWAIT` in one of the job's exception scopes (rule (a)) and leaving
  it for the next tick when something still holds it. `tick`'s entry points run as the owner
  (`490_tick_api.sql`), so nothing new needs owner credentials. It also closes buckets, moves kept
  tasks and marks buckets retiring (P2). The overflow table stays only for a clock that jumps past
  every bucket created ahead, and for the cap reached without a maintainer (below).
- **The owner's maintainer** detaches, the one step that needs a client outside any transaction:
  the migration client's loop (A) over a second function, `ripresa.maintenance_next()`, which runs
  P2's barriers and hands out `DETACH PARTITION ... CONCURRENTLY` (the task table first, then each
  history table) or, for a detach the catalog shows pending, `DETACH ... FINALIZE`, so every step
  is idempotent by construction (review F3). It records its last run in `history_buckets`' row
  zero. `ripresa maintain` runs it from the CLI, as a sidecar or a scheduled job, or an SDK worker
  given an owner connection for it; it takes `(lock_space, 71)`, one maintainer at a time, and
  skips while a migration holds `(lock_space, 70)`.
- **Composed statements.** `tick`'s DDL and the maintainer's detach are built by one function from
  a bucket's id and bounds only (`format('%I', 'finished_' || id)`, `%L` of timestamps the engine
  computed), no client text; `tick`'s are executed by the engine, ADR 0002's second exception
  after the role map's grant helper, allow-listed by name in `check-sql` (review F12; decisions,
  2).
- **Without a maintainer** nothing breaks: `tick` still seals and moves, and its retention job
  empties retiring buckets row by row in bounded batches (rule (g)), marking a bucket `emptied`
  when a batch finds nothing, and never reading it again; the overflow table is sought from a
  stored `expire_at` cursor. So a pass with nothing to delete reads no dead rows, and the Done-when
  below holds without VACUUM. A maintainer started later detaches emptied buckets like any other.
  **The cap on that path** (round 3; Astra's follow-up): emptied buckets stay attached and count
  against the cap, so `tick` creates a bucket ahead only while attached buckets, emptied ones
  included, stay under it; widening the next buckets can't remove the old ones. Once the cap is
  reached `tick` creates none: a final transition whose bucket doesn't exist goes to the overflow
  table (P1, step 3), which the row-delete cursor empties by `expire_at` ("Retention per queue
  inside a bucket"), so retention still holds, row by row, and every read's footprint stays
  within the cap (the overflow table is counted in F0). `history_status()` reports `cap_reached`
  with the emptied buckets awaiting a detach, E18 exports it with `ripresa_maintainer_missing`,
  and the SDKs' warning names it. Recovery is a maintainer run: it detaches the emptied buckets
  (catalog only, `CONCURRENTLY`), `tick` drops them and creates buckets ahead again, and the
  overflow table's rows leave by the cursor as they expire.
- **The status function** `ripresa_v1.history_status()` (observer role) returns the oldest bucket
  due for detach and how long it has been due, buckets emptied row by row, the overflow table's
  rows, the maintainer's last run, and what a barrier waits for. E18 exports it as
  `ripresa_maintainer_missing` (observability.md 2.8); the SDKs log a warning when a bucket has been
  due for longer than a bucket width; `ripresa migrate --dry-run` prints it.

There is no default partition: it would forbid `DETACH ... CONCURRENTLY`. A plain `DROP` of an
attached partition inside `tick` stays rejected: ACCESS EXCLUSIVE on the parent until the caller
commits, a convoy for every generic plan.

### Retention per queue inside a bucket: the row-delete cursor

Round 3 (Astra's B3). Partition drops stay the path for every bucket that has wholly expired. A
bucket also holds tasks of queues whose retention is much shorter than the longest one, which
would wait for the bucket's end; those are deleted row by row, by a bounded cursor, once due.

- **Which tasks.** The final transition fixes `row_delete` on the finished row: true when its
  bucket's end lies more than the queue's own width after its `expire_at` (C, "Exact to the queue's
  own width"). The queue's own width comes from its `retention_ms` and the cap, both known at the
  transition; nothing else is stored. A keep-move sets it true (the newest bucket ends far past an
  expired task's `expire_at`) and records the task in the deferrals (below). Only these rows are in
  the cursor's due list, `ripresa.retention_due (expire_at, task_id)`, one unpartitioned table
  written in the same transaction (round 4, S1-R3: round 3's partial index `finished_due` on every
  partition cost every read a lock a partition), so tasks that go with their bucket cost the
  cursor nothing, not even an index entry.
- **Two timestamps.** `expire_at` stays the contract's logical expiry. The tables are partitioned
  by `bucket_at`, which equals `expire_at` unless the transition was routed past a closed bucket
  (P1, step 3) or a keep-move moved the task, when it is the start of the bucket the task is in.
  Retention, `purge`, the reservation's countdown and `history_status()` read `expire_at`; only
  routing reads `bucket_at`.
- **The pass** (`tick`'s retention job, `430_tick_retention.sql`, READ COMMITTED, rule (g)): read
  the cursor `(expire_at, id)` from `ripresa.retention_cursor`; probe `retention_due` for the first
  row past it with `expire_at` at or before the pass's horizon (below); take up to a batch of such
  rows by key from `unnest()`, each `FOR UPDATE SKIP LOCKED`; for each, ask E06's keep rule (P2's,
  over both places), then delete its history in every place (the finished history tables of its
  bucket and of the bucket `history_from` names and, if `history_pending`, the live ones; job 72
  takes the same row lock, so nothing is split; each batch updates the task's `history_moves` row
  as those places empty, clearing `history_pending` with the last live row and `history_from`
  with the last row there, and deletes it with the last: round 5, B1-R4) and the row, with its
  `task` and `tree` budgets and its `budget_owners` row in the batch that deletes it (round 5,
  B2-R4), through the retention guard, within the batch's bound (500 rows and 8 MiB, P3's); set the
  task's reservation to run out one retention period after the deletion, as 0.1's contract has it;
  advance the cursor past what it deleted or set aside. A task kept, locked, or whose history
  doesn't fit goes into `ripresa.retention_deferred (task_id, recheck_at)` with its recheck time
  (kept: a minute, doubling to an hour, as 0.1's job; locked: a second; history left: now), and the
  pass first takes due deferrals, oldest first, within the same bound.
- **Deletion is one-way once it starts** (round 4; Astra's B4-R3, the rule ws/tick-jobs round 4
  gives `main`'s engine, `tasks.deleting`). A task whose history doesn't fit one batch would stay
  in its bucket with part of its history between ticks, and a `resume` then would revive it
  without the checkpoints the first batch deleted, repeating their effects (Astra's
  `partial_history_then_resume`: 496 of 501 deleted, `resumed` with 5). So the transaction that
  deletes the first history row of a task without deleting the task sets `deleting` on its
  finished row (the row the batch holds `FOR UPDATE`; the finished tables mirror the column);
  a task deleted whole in one batch is never marked. From that commit the task is gone for every
  action but the cursor's next batches: P1's Resume and `rerun` answer `not_found`, a READ
  COMMITTED one after waiting for the batch's lock and reading the mark, a REPEATABLE READ or
  SERIALIZABLE one whose snapshot predates it with `40001` at the row lock (contract section 3);
  the keep rule isn't asked again (it was asked before the first deletion, and a parent resumed
  later reads its child's recorded result from its own `wait_results`, not from the child's
  history), so neither a keep-move nor job 72 moves it, `tick`'s bucket job doesn't count it as
  kept, **but still counts it as pending while it has history outside its bucket: the mark stops
  keeps, moves and Resume, never the retirement pin** (round 5, Astra's B1-R4: round 4 counted it
  as neither, so the bucket of a task with live pending history and no `history_from` retired
  between two of the cursor's batches, and the cursor could no longer find the task whose 5 live
  checkpoints were left, `marked_pending_then_retire`). Its `history_moves` row stays, naming its
  bucket and its `history_from`, both pinned (P2, step 4), until the cursor's batches have
  deleted its last live row and its last row in `history_from`'s bucket, updated as each empties
  and deleted with the last; a budget owner's bucket stays pinned by its `budget_owners` row
  until the batch that deletes the task (B2-R4, "Budgets" below). Modelled in
  [`specs/RetireCursor.tla`](../../specs/RetireCursor.tla) (P3). The build's test: Astra's
  `marked_pending_then_retire` (501 pending live checkpoints, no `history_from`, a batch of 496
  marking the task) with `tick`'s retiring refused until the next batch deletes the last 5 and
  the task, then retiring, and no orphan; the same with the remaining rows in `history_from`'s
  bucket. And a reservation's countdown starts when the task row
  goes, as for any deletion; reads return its row with `deleting: true` and none of its history
  (`task` and `task_detail` say it is being deleted; `checkpoints`, `wait_results`, the OI-15
  lookup and E22's reads answer as for a deleted task). The mark leaves with the task row. Its
  cost is one HOT update of a task row per task whose history spans batches, in a transaction
  that already deletes 8 MiB. E18's counts don't see it (its trigger watches `state`, `queue`,
  `task` and `handler_version`). Retention by a whole bucket's drop needs none: the task and its
  history go in the detach's catalog steps, history after the task (P2, step 5). On 17.11
  (`/tmp/e17d4/e17d4_probe.py`, case `partial_history_then_resume`, a translation of the cursor's
  batch and P1's Resume): without the mark Resume answers `resumed` with 5 of 501 checkpoints; with
  it, `not_found` at READ COMMITTED and `40001` at REPEATABLE READ and SERIALIZABLE (`not_found`
  on retry), and the next batch deletes the last 5 and the task; a task deleted in one batch is
  never marked. Modelled with the cursor's batches in `specs/KeepMove.tla` (P2, step 3).
- **The horizon: a fence, settled by the barrier, and the transitions' registration** (round 4;
  Astra's B3-R3). A final transition fixes `expire_at` from its transaction's start (`now()`, or
  `tick`'s `v_now`), and can commit much later, so the cursor must never pass a position behind
  which a row can still commit unseen. Round 3 held the cursor at the oldest
  `pg_stat_activity.xact_start`; the installing owner is an ordinary role (core-contract.md:524,
  and no new privilege is asked of it: decided), and an ordinary role sees another login's
  `xact_start`, `state`, `backend_type` and wait events as null, so the cursor passed a late
  final row for good (Astra's `hidden_xact_start_late_commit`: `deleted:[2]`, row 1 left behind).
  What every role sees is `backend_xid`, `backend_xmin` and `pg_prepared_xacts`: in
  `pg_stat_get_activity` both are set under "Values available to all callers", before the
  `HAS_PGSTAT_PERMISSIONS` branch that hides the rest, in REL_15_STABLE
  (`pgstatfuncs.c:592-621`), REL_16 (`:335-364`), REL_17 (`:333-362`) and REL_18 (`:361-390`)
  (read from the source; probed on 17.11 only: `/tmp/e17d4/e17d4_probe.py`, case
  `visibility_to_ordinary_owner`: every field null but those two). E11's `xact_barrier` reads
  exactly those, so the horizon is built on it, as P2's seal is:
  - *The fence.* `ripresa.retention_cursor` holds the cursor `(expire_at, id)`, the **settled
    fence** (a time: the seek deletes nothing past it), and the **published fence** with its
    `mark` and the barrier's `horizon`. When the seek finds a due row past the settled fence,
    `tick` publishes the next fence, its `v_now`, in a transaction of its own whose xid is the
    mark, advancing `ripresa.retention_signal` (a sequence, `CACHE 1`) into the cursor's row, as
    a closing does the bucket signal (P2, step 1). Then `xact_barrier(mark)`, run where the seal's
    runs (first in `tick`, autocommit at READ COMMITTED, resumable from its recorded horizon):
    once it passes, the settled fence becomes the published one, by a compare-and-set on the
    mark.
  - *The registration* (P1, step 3). Every final transition, after its row lock gave it an xid,
    reads the published fence (one row, no lock) and, when its row is `row_delete` and its
    `expire_at` is at or before it, inserts `(task_id, recheck_at = now)` into
    `ripresa.retention_deferred` in its own transaction; at REPEATABLE READ and SERIALIZABLE also
    when `coalesce(pg_sequence_last_value('ripresa.retention_signal'), 0)` differs from the
    signal its snapshot reads in the cursor's row (its snapshot's fence may be stale). No error,
    no retry: a stale reader registers.
  - *Why nothing is left behind.* A transition T with `expire_at` at or before a settled fence
    `f` either (a) read the fence `f` or a later one, or a stale signal, and registered, so its
    deferral commits with its row and the pass takes it; or (b) read an older fence in a
    snapshot taken before `f`'s publication committed. In (b), at READ COMMITTED its xid, taken at
    the row lock before that statement, was assigned before the publication committed, so below
    the barrier's horizon, and the barrier waits for it to commit, abort or, prepared, finish; at
    REPEATABLE READ its own snapshot holds its xmin at or before the mark until it ends or
    prepares (then its xid is below the horizon); a snapshot imported after the barrier read its
    backend is the one case left, and its xid, assigned after the import and so after the
    publication's `nextval`, reads the advanced sequence against its snapshot's older signal and
    registers. So when `f` settles, every such row has committed (visible to the seek, which
    starts from the cursor, behind which it can't lie unless it registered) or registered. A
    transition that began before the fence with no xid, idle in its transaction (an ordinary
    owner sees it with nothing at all), takes its xid after the barrier and is case (a): the
    xids alone, without the registration, would miss it (`idle_no_xid_late_commit`: the barrier
    passes at once and row 1 is left behind; with the registration it leaves by its deferral).
  - *Costs.* At every final transition, one read of the cursor's row (a buffer, no lock, the
    row updated once a fence), and a deferral insert only for a `row_delete` row whose
    transaction began before the last fence (with `tick` every second, those that span a
    tick); at REPEATABLE READ and SERIALIZABLE one `pg_sequence_last_value`. On `tick`, a
    publication (one row update and a `nextval`) and a barrier call (the reads of
    `pg_stat_activity` and `pg_prepared_xacts` that E11's drains make) per fence, only when the
    seek has found something due past the settled fence, so a pass with nothing to do reads
    neither. Deletion trails the clock by a tick and the barrier's wait. A long transaction
    anywhere in the database holds the fence back while it lives, as it holds a seal (P2), and
    progress resumes when it ends, which round 3's text didn't give: conservative, never
    incorrect. `history_status()` reports the fence's `waiting_for`.
  - *Overflow and long queues.* The overflow table's rows are in the same due list and the same
    registration (`hidden_xact_start_late_commit`, overflow case: the barrier waits for the
    writer's xid, then both rows go); a 1-day queue whose finishing transaction stays open past
    its expiry is held for exactly as long (`one_day_queue_late_commit`).
  Modelled: [`specs/RetentionFence.tla`](../../specs/RetentionFence.tla) (below, P1). 0.1's sweep
  restarts from the start every minute, which walks every dead entry behind the cursor until
  vacuum; this cursor never restarts.
- **Idle cost, measured** (`/tmp/e17d3/e17d3_cursor.py`: 10,000,000 finished tasks in 7
  partitions of 23 days, 10% of them `row_delete`, PostgreSQL 17.11 on :55440, load average 18
  to 25; round 3's layout, before the due list left the partitions): the cursor's row and the
  seek past it read 22 buffers (one descent of each partition's partial index and the cursor's
  row) and the deferrals' probe 1, both before and after 100,000
  rows were deleted behind the cursor with no VACUUM; the whole pass, as one PL/pgSQL call, took
  0.044 ms of server time. The same seek without the cursor, from the oldest due row, read 6,074
  buffers (33.5 ms) over the dead entries. So nothing a pass deleted is read again. With the due
  list one table (round 4) the seek is one descent of one index, so at most that; the build's
  idle-pass test measures it.
- **What it costs.** Each row-deleted task costs what L1's retention costs per task: a heap and
  index delete for the task row and every history row (the finished tables' id and `parent_id`
  indexes, its `retention_due` row, the history tables' keys), their WAL (about 14 KB a task in the layouts' model, with
  one attempt and two checkpoints, full-page images of cold pages dominating), and vacuum of the
  partitions it deleted from; the prototype's 100,000 narrow rows took 4.4 s. In proportion to
  the short-retention tasks alone: an install whose queues share one retention deletes nothing
  row by row, and a 1-day queue of 1M tasks a day beside a 90-day queue deletes about 96% of that
  queue's tasks this way (the share of a 23-day bucket more than a day past their expiry), about
  13 GB of WAL a day at the model's 14 KB. A larger cap narrows the global width and the share.
  The open question below asks whether a queue may opt out.
- **Without a maintainer** the same cursor serves the fallback: a retiring bucket's rows are
  emptied as before (emptied marks, B), and the overflow table is read from the same cursor.

### The Done-when target: nothing to delete under 1 ms with 10M finished tasks

Today's engine ([`engine_retention.py`](../../research/e17/engine_retention.py),
[`results/engine_retention_q10.json`](../../research/e17/results/engine_retention_q10.json)): with
2,000,000 finished tasks on 10 queues and nothing due, `ripresa.tick_retention` reads 187 buffers,
about 19 a queue (the next queue along `tasks_finished`, its retention, its cursor, the candidates
past it, its next due time, the deferral probes), and took 5.3 ms under EXPLAIN at load 26; inside
idle ticks the job reported 2.4 ms at the median. Its cost doesn't grow much with the history (the
probes are B-tree descents, and `tasks_finished`, 124.5 MiB at 2M, keeps its depth of three at
10M), but it grows with every queue that has finished tasks, and after every deletion it walks the
dead entries until vacuum runs: the model read 3,114 buffers right after removing a day. So today's
job can't promise under 1 ms at 10M; it only gets there with few queues, an idle machine and a
fresh vacuum.

L2's check reads one row of `ripresa.history_buckets` (the oldest bucket neither emptied nor
detached: 1 buffer), and once a bucket is sealed, one index probe each for pending moves and keep
candidates in it. The row-delete cursor (above) adds its row, one descent of the due list (round
3 measured one of each partition's partial index) and one probe of the deferrals: 23 buffers and
0.044 ms of server time at 10M finished tasks with round 3's per-partition index, before and
after deleting behind the cursor without VACUUM; the fence (round 4) adds nothing to a pass with
nothing due. Without a maintainer the fallback's emptied marks and cursor keep it there: a
bucket it emptied is never read again, so no pass walks what it deleted.
Nothing in it depends on the history's size or the number of queues (round 4: the cursor's seek is
one descent of `retention_due`, whatever the partition count), so it costs the same at 10M as at 2M: microseconds of
server time (the 0.35 ms measured is the round trip on a loaded machine).
What a retention job costs besides is the runner's fixed overhead shared by every job (its
advisory lock and report: a whole idle `tick` reads 41 buffers on `main` today).

### Resume, continue_as_new, keeps, keys, schedules and flow control

| | L1 today | L2 by expiry | L3 by creation |
|---|---|---|---|
| resume of a finished task | update in place | moves the task and its history back, in one transaction under its row lock (P1); `not_found` once its bucket is retiring or its deletion has begun (`deleting`, round 4), as for a task retention deleted | moves the task row back; its history stays in its bucket, which makes it a straggler |
| `continue_as_new` | deletes the run's checkpoints and wait results | the same, in the live tables | the same, in its bucket |
| E06's keeps | asked per row at deletion, under the rows' locks | asked once a bucket is sealed, by a keep rule that reads both places: every task its parent may still need is moved out, once, to the newest bucket, its history in 8 MiB batches (P2) | the same, moved to the late bucket |
| idempotency reservations | expiry set when the task is deleted | the reservation records its task's bucket at the final transition, moves with it at a keep-move, and lives until that bucket is dropped plus the key's retention | the same mechanism; the drop time is less predictable (the bucket goes when its slowest task allows) |
| schedule occurrences | ordinary tasks | ordinary tasks; their own retention is a different `expire_at` | ordinary tasks; no retention of their own without classes |
| flow control's counted tasks | decremented by the final transition | the same, in the transaction that moves the task; resume counts it again | the same |
| per-queue retention | exact | `expire_at` per task; a task goes with its bucket, or, when its bucket ends more than its own queue's width after `expire_at`, by the row-delete cursor (round 3, B3: below), so to within its queue's own width, whatever other queues keep; round 2 called this exact while the global width delayed a 1-day queue's tasks up to 23 days beside a 90-day queue (Astra's B3) | the longest retention in the bucket: 1M tasks a day kept 1 day beside 1,000 a day kept 90 days keeps 90M rows |
| long-running tasks | nothing | nothing: they live in the active table | moved out of their bucket, once |
| `tick_bisections` (hot path) | ids the next tick halves | ids that moved since are skipped by the job's locking select | the same |

### Recommendation

**L2**, built as follows:

- `ripresa.tasks` and the live history tables hold tasks that aren't final; the final transition,
  after setting the final state (so E06's and E07's triggers fire as today), looks its bucket up in
  `ripresa.history_buckets` (the one holding `expire_at` while it is open, else the next open one)
  and moves the task and as much of its history as fits 1 MiB and 500 rows there in the same
  transaction; the rest is marked pending and moved by a `tick` job (job 72) in batches of at most
  8 MiB (P3). A kept task moves once, to the newest bucket (review F6). L2 doubles a history's WAL
  (written once live, once moved; deleting it costs about 2.5%), which E22's sizing counts. The
  move passes the retention guard by naming its task in a transaction-local marker, and the six
  foreign keys to `ripresa.tasks` go, so the delete neither stays undone nor takes pending history
  with it nor, as 0.1's keys without cascade would, fails (P1).
- Readers use one statement over both places, active first and newest bucket first, so a recently
  finished task is found by its first probes; `checkpoints()` and the other history reads read
  the finished row first and then, at the same snapshot, the live tables, the task's bucket and
  the bucket its `history_from` names while a keep-move's batches are under way (P2, step 3;
  round 3). Reads under a lease read only the live tables (review F7).
- Buckets are a day by default, widened so a table has at most the cap's partitions, 6 at the
  default `max_locks_per_transaction` on every version ("Partitions and reads"). `tick` creates
  them a horizon ahead (the longest retention plus two buckets) and drops detached ones; the
  owner's maintainer detaches ("Where the drop runs").
- Jobs that today find final tasks through partial indexes on `ripresa.tasks` (E06's cascade of a
  final parent) get a small side table written by the final transition, so no job scans partitions.
- **History tables are a list, not a fixed set** (round 3). Attempts, checkpoints, messages and
  wait results are its first members; the list is a table, `ripresa.history_tables` (the live
  table, its finished twin partitioned by `bucket_at`, its ordering key, its stored-size column,
  and its `kind`, `rows` or `head`, round 4: below),
  which the move (P1), job 72 and keep-moves (P3, P2), `tick`'s bucket job (a partition of each
  twin per bucket), the maintainer's detach (each twin after the task table), the row-delete
  cursor and `purge`, and the readers' both-places reads all iterate, so a new member is one
  migration step (the twin, its partitions for the buckets that exist, its row), with no change
  to the protocols. A member must have: a `task_id`, written only by writers that lock T's active
  row first (no foreign key, P1); an ordering key, so moves go oldest first and resume where a
  batch stopped; each row's stored size recorded when it is written, and no row larger than a
  batch; and, for every read path that names it, its indexes counted in the cap's footprint
  ("Partitions and reads"), whose build test then covers it. **E22's tables are the next
  members** (docs/design/agents.md on `ws/e22-design` at eaa36adc, 2.2's "E17's layout" and 2.3,
  round 2; Astra's point 7 at round 3), five of them in two kinds, which `history_tables` records
  (`kind`):
  - *Rows*, many a task, oldest first by their key: `ripresa.log_entries` and
    `ripresa.stream_chunks`. Each moves at the final transition within the transition's shared
    bound (1 MiB and 500 rows over all members), then in job 72's 8 MiB batches (an append is at
    most 8 MiB, a chunk 64 KiB, so a batch always moves at least one).
  - *Heads*, a few rows a task that the next append or log needs: the stream head
    `ripresa.stream_heads` (one row, the next position, never trimmed), the log directory
    `ripresa.logs` (a row per log, 16 at most) and its count `ripresa.log_counts` (one row). A
    head member moves **whole in the transaction that moves the task row**, before any row member
    and inside the same shared bound (at most 18 small rows, counted in it; a transition whose
    heads alone would pass the bound can't exist), so it is never pending and never pins a
    bucket; it moves so even when the task has no other history (a stream whose ring is empty, a
    log directory with no entries left in the transition), and the keep-move's first
    transaction moves it with the task row too. **Resume moves the heads back with the task
    row**, in the statements after its lock (P1), so the head is in `ripresa.stream_heads` with
    its `next_position` before the task is `ready`, and no append, which needs a claim and a
    lease, can allocate a position before it is back: positions continue, and the seventeenth
    log is still refused. Nothing but the task's deletion removes a head: the ring trims chunks
    only.
  - *Deletion with the task only.* The row-delete cursor deletes a task's row members in its
    batches and its heads in the batch that deletes the task row, after every row member is
    gone; `purge` does the same; a bucket's drop takes every member's partition after the task
    table's (P2, step 5). A task marked `deleting` (round 4, above) has no lease, so nothing
    appends while its batches run.
  - *Budgets* (E22's 2.4). The budget rows the task owns (`scope` `task`, and `tree` for a root)
    are not members: `ripresa.budgets` stays one unpartitioned table, since other tasks reserve
    against a tree budget, and a member's writers must lock the owning task's row first. A task
    that owns a budget row is therefore `row_delete` (fixed at its final transition, as a
    keep-move fixes it), so it leaves by the cursor, whose last batch, with the task row,
    deletes its task budgets and, for a root, its tree budgets; a root goes only after its
    descendants (the keep rule keeps a finished task while it has children), so no descendant
    is left to reserve against it. **Shared budgets never move and never leave with one task:**
    a key budget is removed only by an administrator, and a tree budget only with its root.
    What it costs: a budget-owning task pays L1's per-task delete (B, "What it costs") instead
    of leaving with its bucket; open question 11 asks whether to avoid it.
  - *The owner's pin* (round 5, Astra's B2-R4). `row_delete` only puts a task on the cursor's due
    list, and a bounded cursor need not reach an owner before its expired bucket retires: round
    4's gate then let the drop take the task and leave its budget, which no cursor can find
    again (`budget_owner_then_retire_before_cursor`: `orphan_owned_budgets: 1`). **Decided: the
    owner's bucket stays pinned until the cursor has deleted it.** `ripresa.budget_owners (bucket,
    task_id)`, unpartitioned, keyed by both, holds a row per finished task in a bucket that owns a
    `task` or `tree` budget: inserted by the final transition (P1, step 3, in the transaction that
    inserts T into `finished(b)`, from the probe of `budgets` by owner that fixes `row_delete`);
    moved to the destination by a keep-move, in the transaction that moves the task row (a kept
    root, a tree budget's usual case, moves with its pin); deleted by Resume (a live task's
    budgets need no pin) and by the cursor's batch that deletes the task with its budgets. A task
    routed to the overflow table writes none: nothing drops it. P2's retiring requires no row for
    the bucket, one probe of the key, in the statement after the one that locks the bucket's row
    (P2, step 4; round 6). **No budget is created late** (round 6, Astra's S1-R5 and the trigger of
    B1-R5; decided): a `task` or `tree` budget exists only from its task's enqueue or spawn (E22's
    `budgets` option, docs/design/agents.md 2.4: "task and tree budgets exist before the task's
    first claim"), and creating a task or tree budget for a task already final is refused; a
    `key` budget is shared, owned by no task, and never pinned. So an owner's pin is always
    written by its own final transition (or carried by its keep-move), never added to a task that
    finished without one, and never into a sealed bucket (P2, step 4, lists every pin writer).
    Round 5 allowed a 1.x budget created for a finished task, inserting the pin under the task's
    row lock: that pin could commit between the retiring statement's snapshot and its lock on the
    bucket's row, unseen by its check (B1-R5, `late_budget_snapshot_then_pin_commit_then_retire`:
    one orphaned budget), and its task, `row_delete` false since its final transition, was on no
    cursor's due list (S1-R5, `late_budget_cursor_enrollment`). E22's Engine C builds the refusal
    (the handoff, "The handoff to E22's Engine C" below). So a bucket holding an owner retires only
    once the cursor has deleted the owner, budgets and all, or the owner has moved out with its
    pin; nothing runs at detach. *Costs:* an index entry
    inserted at each owner's final transition and deleted in the cursor's batch that deletes it
    (beside the budget rows' own delete), an update per keep-move of an owner, a probe per
    retiring; a row per finished owner not yet deleted. Retirement of a bucket holding owners
    trails the cursor, its backlog and the fence's barrier (B, "The horizon"): conservative, never
    incorrect, and `history_status()` lists the pinned buckets with their owner counts. *Rejected:*
    owners in the overflow table (Astra's other fix): the overflow table has no history twins, so
    an agent workload, where most tasks own a budget, would keep every log entry and stream chunk
    live for its whole retention, growing the live tables L2 exists to keep small, and the
    overflow table would carry those tasks' delete churn unpartitioned.
  - *Not history.* `ripresa.stream_watches` is deleted only by `tick`'s job 100 once `until` has
    passed; nothing runs at the final transition for it (STATUS, "E22's stream watches": a
    finished task appends nothing, so a lingering watch notifies nothing and is gone within its
    `until`, at most ten minutes, and a tick). It never moves, and Resume doesn't restore it (a
    reader watches again). `ripresa.budget_holds` has no row left at the
    final transition: E22's trigger charges and deletes them when the row leaves `running`, on
    the final `UPDATE`, before the move (which is one more reason B2 keeps the triggers on that
    `UPDATE`).
  - *Reads.* Under the lease (the agent's own log reads and stream appends) they stay on the
    live tables; observers read both places at one snapshot, `history_from` included, each read
    naming one row member (`stream_read` the chunks, the log's read its entries: "Partitions and
    reads", whose footprints count them); the stream's ring deletes only on appends, under the
    lease, so a finished stream is frozen and moves like the log. The heads are in no read
    footprint because no observer's read names them; the final transition, which writes every
    member, names the bucket's partitions, so E22's five members add a constant to its lock count
    (a live table, its key, a partition and its key each: E22's 2.2 counts ten for the live side),
    independent of P and outside the read cap; the build's cold `pg_locks` test counts it too.
  - *The handoff to E22's Engine C* (round 6, S1-R5): a `task` or `tree` budget is inserted only
    for the task row its enqueue or spawn creates, in that transaction. A repeat answered
    `exists` (an idempotency key naming an earlier task, finished or not) inserts no budget, and
    any later creation of a task or tree budget (none in 1.0: `put_budget` takes a key only; a
    1.x scope argument would) locks the task's row and is refused, with an error, never a silent
    no-op, when that row is final, wherever it is (live, in a bucket or in the overflow table).
    Its test: an enqueue repeated with the same idempotency key and a `budgets` option after the
    first task finished leaves no budget and no `budget_owners` row; the final task's bucket
    retires and drops with no orphaned budget.
  - *The build's tests* (E22's and the layout's): a stream with an empty ring and a log directory
    finishing, keep-moved over two batches and resumed, its next append taking the head's next
    position; a task with heads deleted over two of the cursor's batches, its heads gone only in
    the last; the orphan checks of every member after each; a task budget and a root's tree
    budget deleted with their task by the cursor, a key budget untouched. Round 5 (B2-R4):
    retirement racing a cursor that ran out of budget, for a task budget and for a tree budget: a
    sealed, expired bucket holding an owner, the cursor's batch bound spent before it reaches the
    owner (and, a second case, the owner's history spanning two batches, so it is marked between
    them), `tick`'s retiring refused while the owner's `budget_owners` row names the bucket, then
    the cursor's next batch deleting the task, its budgets and its pin, and the bucket retiring
    after; the root kept while a descendant reserves against its tree budget, keep-moved with its
    pin (the source retires at once, the destination only after the cursor deletes the root);
    Astra's `budget_owner_then_retire_before_cursor` with no orphaned budget.

Why not L3, although it measured cheaper at the final transition and on reads (decided, with the
review's reasons): its stragglers are E06's and E22's long-lived tasks, the ones with the largest
histories, which it moves anyway under the live task's row lock while the task still writes
checkpoints; a retention class fixed at enqueue would undo retention fixed at finish; its generic
plans lock every partition, so every reader would force custom plans; and classes multiply
partitions. Revisit if, with reads under a lease kept off the partitions, lock-manager waits pass
about 10% of active time on 15 to 17 at the target concurrency, or if E22's histories average over
100 MiB a task.

Rejected outright: splitting the task row into a narrow active row and an immutable record
partitioned by creation (an extra row per enqueue and a probe per claim, and every function of
the engine rewritten for it); a fixed ring of list partitions recycled by `TRUNCATE` (convoys every
generic plan, measured above); dropping inside `tick` with a short `lock_timeout` (a convoy on every
try, and the lock held until the caller commits).

## C. Retention policies per queue

Every policy is a queue option (`put_queue`), fixed into the task when it finishes, and applied by
dropping partitions (B), and for tasks whose bucket would go materially later than their queue's
own width, by the row-delete cursor (B, "Retention per queue inside a bucket"), never by a scan:

| Option | Default | What it keeps |
|---|---|---|
| `retention_ms` (exists) | 7 days | a finished task and its history (attempts, checkpoints, wait results, unreceived messages) at least this long after `finished_at`; they go within the queue's own bucket width after (a day, or wider for a retention past four days at the default cap: B), whatever other queues keep |
| `occurrence_retention_ms` | `retention_ms` | the same, for tasks a schedule enqueued (E10), so a schedule firing every minute doesn't dominate the history |
| `idempotency_retention_ms` | `retention_ms` | how long a key stays reserved after its task is gone, so a producer retrying late still gets the original task id or nothing new |
| `unreceived_messages` | `keep` | `keep`: messages never received go with the task; `drop`: deleted at the final transition |

Rules that hold whatever the policy:

- **Active waits.** A task that isn't final has no expiry: its mailbox, its open wait and its
  history are untouched by retention, however old. Policies start at the final transition.
- **Parents and children.** E06's keep rule decides whether a finished task may go (its parent isn't
  final and hasn't recorded it, it has children, its cascade is pending). Before a partition is
  dropped, every task in it that may be kept, now or after its parent continues as new, is moved to
  the newest partition, and asked again there (P2, step 3). So children always go before their
  parent, and a parent never loses a child it may still wait for.
- **Idempotency keys.** A reservation outlives its task: the final transition records the task's
  bucket in it, every keep-move sets it to the bucket the task moves to, in the move's transaction
  (P2), and it lives while that bucket exists and for `idempotency_retention_ms` after the
  bucket is dropped (`ripresa.history_buckets` keeps a dropped bucket's row, with its drop time,
  until then), so a maintainer running late can't free a key whose task still exists. A keep-move
  that left it behind would start the key's countdown when the old bucket goes, while a child kept
  for a parent's long wait lives on in the new one, and a producer retrying with that key would get
  a second task (review F5). Resume clears the bucket again; job 72 moves history, never tasks; a task whose deletion has begun keeps its reservation's bucket, and the countdown starts when the task row goes (round 4). The reservations stay one unpartitioned table, because `(queue, key)` must be
  unique across every partition; tick drops expired ones in batches of 500, as today. Only keyed
  tasks have one.
- **Schedule occurrences** are tasks: their policy is `occurrence_retention_ms`, and their engine
  keys (`ripresa:`) follow `idempotency_retention_ms`. The schedule's handled-through watermark,
  not the key, is what keeps an occurrence from firing twice, so the key may go before the task.

**A change applies to tasks that finish afterwards.** `expire_at` is fixed at the final transition,
which is what lets a partition drop without looking at its rows. A queue whose retention is
shortened keeps its already finished tasks until their old expiry; a lengthened one doesn't bring
back what is gone. `put_queue` says so in its audit row. When an operator must remove finished
history sooner (a privacy request), `purge` (built, `435_purge.sql`) deletes it row by row through
the guard, from the partitions under L2, the one path that does: it's rare and explicit.

**Exact to the queue's own width** (round 3; Astra's B3). The bucket width is global: the longest
retention and the partition cap set it (B). Round 2 let a task go only with its bucket, so a 1-day
queue beside a 90-day queue was deleted up to 23 days late at the default cap: a policy delay, not
maintenance lag. Now a task whose bucket ends more than its queue's own width after its
`expire_at` is deleted row by row by the cursor once `expire_at` passes (B, "Retention per queue
inside a bucket"), and every other task goes with its bucket, within its queue's own width. A
queue's own width is the width the cap would give an install whose longest retention were the
queue's: a day for a retention up to four days at the default cap, two for 7 days, 23 for 90. So
the 1-day queue's tasks go within a day of their expiry, while the queue's long-retention
neighbours still go by partition. Late only when the engine can't keep up: a maintainer missing
or late (B), a kept task (until its keep ends, then within the deferral's hour), a long
transaction holding the cursor back (B), and a history larger than a batch, which continues
batch by batch.

Rejected: retention computed when the pass runs, as today, from the queue's current setting. It's
what makes today's pass visit rows, and what forces a partition to be read before it is dropped.

## D. The path to 1.0

Decided after the review (decision 12, revised; STATUS, "E17's design, decided after its review").
Before 1.0 the layout may change in any minor; from 1.0 every change is an online migration under
the rules of A. Even so, 0.1 to the beta is migrated online, as the machinery's first real test
before 1.0 freezes its rules, and every upgrade from 0.1 on is tested by the CI job of E from the
previous minor.

**0.1:**

1. The migration machinery (A, built: `970`–`974`) with the Python SDK's client loop; TypeScript and
   the CLI replace their installers with the loop in their next rounds, from the contract.
2. Today's layout with `expire_at` stored at the final transition (C, built: `050`, `400`, `430`),
   so retention's final semantics ship in 0.1 and carry over; `purge` (`435`); retention row by row
   through `tasks_expire`, at 0.1's scale.

**The beta** (0.2 in the review's numbering):

1. The history layout of B, as the worked migration below, from 0.1's layout, with P1 to P3 as
   modelled (`specs/TaskMove.tla`, `specs/BucketRetire.tla`).
2. `tick`'s bucket job and job 72, the owner's maintainer (`maintenance_next()`, `ripresa maintain`
   in the CLI) and `history_status()` (B, "Where the drop runs").
3. The upgrade CI job of E, from its first run: 0.1 to the beta on PostgreSQL 15 and 18.
4. The read benchmark of B ("Partitions and reads") at 16 and 32 clients on 17 and 18, beside L1's
   numbers, in E17's Done-when.

**Can wait, before 1.0:** the other retention policies of C (`occurrence_retention_ms`,
`idempotency_retention_ms`, `unreceived_messages`), the maintainer inside SDK workers, the upgrade
guide's generated tables, and the operator guidance of F (E21).

### Worked example: 0.1's layout to L2, on a live install

Two releases, expand in the beta, contract in the release after it, once 0.1's finished tasks have
left. Every step is a bundle step; locks are those on tables the workload uses, each measured on
17.11 (scratch database `e17d2_locks` on :55440, dropped). Every step that takes ACCESS EXCLUSIVE
changes only the catalog (E's rule), so its budget bounds the hold as well as the wait.

| Release | Step | Kind | Lock (budget) | What it does |
|---|---|---|---|---|
| beta | 1 | tx | none | create `ripresa.history_buckets`, `ripresa.finished` and the finished history tables partitioned by `expire_at` with buckets from today to the horizon, the overflow table and E06's side table; new, unused tables only |
| beta | 2 | tx, one per table | AccessExclusiveLock (300 ms) | add the columns: `tasks.history_pending` (`not null default false`, catalog-only since PostgreSQL 11), the reservation's `bucket` on `ripresa.idempotency_keys`, each history table's stored size (null on 0.1's rows, measured with `pg_column_size` when they move: review F6) |
| beta | 3 | tx, one per key | AccessExclusiveLock on the history table and on `ripresa.tasks` (300 ms) | drop the six foreign keys to `ripresa.tasks` (leases, attempts, checkpoints: `430`; waits, messages, wait results: `500`). They no longer cascade in 0.1, but each would refuse a move's delete while P3 has history pending (`23503`) (P1). Measured: `DROP CONSTRAINT` of a foreign key takes ACCESS EXCLUSIVE on both tables, catalog-only |
| beta | 4 | tx | none | replace the bodies: the retention guard (the marker, P1), every function that finishes, resumes or reads a task (the files of "The layout's build" below), and `tick`'s jobs (the bucket job and job 72 join; job numbers never change), with bodies that read both places and write only the new one. A final transition sets its state on the active row first, as today, so E06's, E07's and E18's triggers fire, then moves its task. 0.1's finished tasks stay where they are: reads find them in `ripresa.tasks`, Resume updates them in place, and 0.1's retention branch deletes them through `tasks_expire` |
| beta | 5 | tx | ShareRowExclusiveLock on `ripresa.tasks` (300 ms) | create `tasks_final_moved`, a constraint trigger `deferrable initially deferred`, after update of `state` when the new state is final, its function `SECURITY DEFINER`: it probes T's row and raises `23514` if `ripresa.tasks` still holds it with a final state, so a Resume in the same transaction passes; every engine path that finishes sets it `DEFERRED` first, so a caller's `SET CONSTRAINTS ALL IMMEDIATE` can't fire it before the move (P1, B2). It replaces the first round's `CHECK (state not in final)`, which every final transition would fail, since it sets the state on the active row before moving it (review F9); it fires only on the update, so 0.1's rows don't trip it |
| beta | 6 | tx | none | the role map rows of `maintenance_next` and `history_status`; `migration_finish()` |
| beta | 7 | batch (optional) | row locks only | move 0.1's finished tasks with their history to their buckets (each looked up as P1's step 3 looks one up, so only into an open bucket: round 6, P2 step 4's pin writers), `FOR UPDATE SKIP LOCKED`, at most 50 tasks and 8 MiB a batch (review F6), through the marker; a task E06's keep rule keeps goes to the newest bucket. A task whose history alone exceeds the batch (round 3; Astra's follow-up) moves as a final transition with history pending: its row and the oldest history up to the batch's bound go to its bucket with `history_pending` set, and job 72 moves the rest in 8 MiB batches (P3), so the step makes progress on every run whatever one task's size; a kept one goes to the newest bucket the same way, its keep asked first. Without it, 0.1's retention removes them by `expire_at` within the longest `retention_ms`, keeps respected (a kept 0.1 task stays until its keep ends, and the contract's check waits for it) |
| next | 1 | check | none | no final task left in `ripresa.tasks` (a walk of `tasks_expire`, which then holds only these); else stop: "0.1's finished tasks remain: they leave by retention by <date>, or run the beta's step 7" |
| next | 2 | tx | none | the same functions without the branches for 0.1's rows, and the row-delete fallback in place of 0.1's retention branch |
| next | 3 | nontx | ShareUpdateExclusiveLock | `DROP INDEX CONCURRENTLY IF EXISTS ripresa.tasks_expire`; cleanup: none needed |
| next | 4 | tx | none | `migration_finish()` |

No `CHECK` and no `VALIDATE` in the contract: from the beta's step 5 every new final transition is
checked at its commit, and the contract's step 1 established it for the rows 0.1 left. Round 3
weighed the plain `CHECK`, added `NOT VALID` and validated in the contract, with a final
transition that never writes a final state into `ripresa.tasks`, and kept the trigger (P1, B2:
the triggers on the final `UPDATE` stay where they are).

Step beta.4 is what makes it online: from its commit, every call, from a worker of 0.1 or the beta,
runs a body that accepts what the old bodies wrote, and no signature changes. The same holds for
`tick`'s state across calls: a halving `ripresa.tick_bisections` keeps for a job resumes with the
job's new body, its ids that have moved to `ripresa.finished` drop out of the job's locking select,
and job numbers never change. No dual writes are needed, because all the logic is in SQL and
switches at one commit. The contract waits for the data, not for the fleet: old SDKs never knew
where history lived.

### The layout's build: files and order

Checked against `main` at 8f15668. The build runs alone over the engine-core and E06 files, after
E11's engine round 1 (`ripresa.xact_barrier`, `855_drains.sql`, in `main` since d23e2fe, merged
into this branch at round 3's end) and E18's provenance columns (`entered_by`, `entered_at`: observability.md
2.1, on `ws/e18-design`) are in `main`, since P1 writes the one and P2 calls the other. New files
are named by range (rules: 000 to 490 the engine, 950 to 999 administration). In order, one commit
each, every one with its e2e tests:

1. **Tables.** New `070_history.sql`: `history_buckets` (with row zero, the maintainer's last
   run), `ripresa.history_tables` with its `kind` and its first four rows (E22's five, two `rows`
   and three `head`, come with E22's build or this one, whichever merges second), `finished` and its history tables
   partitioned by `bucket_at` with the logical `expire_at`, `row_delete` and `history_from`
   beside it (and `deleting`, round 4's B4-R3), only the id and `parent_id` indexes on the finished
   tables, `retention_due` and `history_moves` (round 4's S1-R3, in place of round 3's partial
   indexes), `budget_owners` (round 5's B2-R4), `retention_cursor` with its fence and `ripresa.retention_signal`, and
   `retention_deferred` (round 3's B3, round 4's B3-R3), the overflow table (no history twins), E06's side table for final parents,
   `tasks_final_moved` with its `SECURITY DEFINER` function (D; round 3, B2). `050_tables.sql` and
   `060_constraints.sql`: `history_pending`, the stored sizes, the reservation's bucket, the
   constraints the finished tables mirror. The six foreign keys go (`050`, `430`, `500`).
2. **The move (P1).** Built as triggers on the final `UPDATE` of `ripresa.tasks` (round B1,
   `070_history.sql`): a `BEFORE` trigger sets `tasks_final_moved` deferred (step 0), and the move
   (steps 2 to 6) is the `AFTER ROW UPDATE` trigger whose name sorts last (`tasks_zz_final_move`;
   a catalog test keeps it last), not a call in each writer: it covers every final transition,
   set-based ones and other branches' included, every other trigger on the update fires before the
   row leaves, and the nine writers below needn't change for it. Its statements are static
   functions `history_compile` writes at every install and upgrade (round B2), so a final
   transition runs no `EXECUTE` and reads no catalog. The writers, read and confirmed by the
   build's tests: `200_claim.sql` (a claim fails a task past its deadline, `200:221-232`),
   `300_leases.sql` (the lease-owned transitions; LeaseCall answers from the finished row),
   `410_tick_running.sql` and `420_tick_deadlines.sql` (`tick`'s), `500_waits.sql` (the guard's
   marker, the keep rule over both places), `530_wait_jobs.sql` (E06's cascades),
   `510_mailboxes.sql` (`send` to a finished task; unreceived messages move),
   `520_children.sql` (a child's resolution of its parent), `700_transactions.sql` (E08's),
   `950_admin.sql` (`cancel`, `resume`), `435_purge.sql` (purge from the partitions), and E11's
   `patched` quarantine once it lands. `310_checkpoints.sql` and `700` record each history row's
   stored size.
3. **Reads (P1, Read).** One statement over both places: `055_attempt_responses.sql` (OI-15's
   recorded response), `110_enqueue.sql` (the idempotency lookup, the reservation's bucket),
   `310_checkpoints.sql` (`checkpoints()`; reads under a lease stay on the live tables),
   `520_children.sql` (children's outcomes), `610_notify_api.sql` (`watch_result`), `930` to
   `940` (the dashboards' reads), `950_admin.sql` (`task`).
4. **`tick` (P2, P3).** `400_tick.sql` (the job list, the sealing call first, rule (g) for every new
   statement), new `440_tick_buckets.sql` (create ahead, close, seal through `xact_barrier`,
   keep-moves with their reservations, retire, drop detached), new `445_tick_history.sql` (job 72),
   `430_tick_retention.sql` (the row-delete cursor with its horizon and deferrals, round 3's B3,
   and the fallback with emptied marks; the cap's stop without a maintainer), `490_tick_api.sql`
   (the report).
5. **The maintainer.** New `975_maintenance.sql` (`maintenance_next()`, `history_status()` with
   `cap_reached`, lock key 71; the detach's barrier begun only once it reads the bucket retiring,
   round 3's B1), `960_roles.sql` and the access matrix (`e2e/tests/security/access.e2e.ts`), the
   `check-sql` allow-list line for `tick`'s composed DDL (decisions, 2), and the catalog test that
   every function in `ripresa.role_functions` carries `SET ripresa.moving TO ''` (round 3, S2).
   Round 3's tests, in the commits above: B2's two cases with E18's counts and the forgotten move
   (P1), S2's spoofing calls (P1), each read path's lock footprint against the cap's formula (B),
   the cursor's idle pass reading no dead entry after a batch of deletes (B), and a keep-move
   over two batches read and resumed between them (P2, step 3).
6. **The migration** of D as the beta's bundle, and E's CI job with the pair (0.1, beta).
7. **The read benchmark** of B in `bench/`, at 16 and 32 clients on 17 and 18.

Read and expected unchanged, each confirmed by the build's tests: the parent probe in
`200_claim.sql:226-227`, which reads a moved parent as gone, as a deleted one today;
`405_tick_promote.sql` and `620_wake.sql` (ready tasks only), `600_notify.sql` (its triggers fire on the update, before the
move; Resume reinserts with a final state, which `tasks_notify_ready_insert` skips), `750` to `770`
(`tasks_flow_deleted` skips final rows, and keep-moves and job 72 touch no counts or slots),
`820_schedule_tick.sql` (occurrences are guarded by the watermark). The SDKs (Read under a lease,
the maintainer warning) and the CLI (`ripresa maintain`, the dry run's status) follow in their own
rounds.

## E. The upgrade CI job

Done-when 1: CI upgrades from every earlier release (before 1.0, the previous minor) to the current
code while a mixed-version fleet runs a workload; no task fails or runs twice, and no enqueue is
blocked longer than the declared lock budget.

### The compat check

The job's first part, for the round that builds the job (round 9 writes the design; nothing is
built yet). It enforces A's compatible 1.x migration on each pair before the fleet starts, in about
a minute, and fails the job on its own. It runs the previous release `from` and the current code,
each installed fresh, and `from`'s install migrated by the current bundle one step at a time, the
loop stopped after every committed step (the e2e support client, `e2e/support/migrate.ts`, can stop
there; the CLI needn't).

**What it compares.** Not only the final catalogs: a final diff misses a transient state between
two steps and a rule a step broke and a later one repaired (Astra, round 8).

1. *Per-call protocol-1 shapes and gates*, at every intermediate step and at the end: each
   `ripresa_v1` function of `from` still exists with its argument names, types, order and
   defaults, its result (a `RETURNS TABLE`'s columns and types, or its type), volatility,
   strictness and security; and each call's protocol-1 answer keeps its shape as a checked-in
   manifest states it (the members of each `jsonb` it returns, the enumerations each member and
   column takes, the SQLSTATEs it raises), the manifest written from the contract and from what the
   SDKs, the CLI and the conformance runner decode (Python `_sql.py`, `_run.py`, `_context.py`,
   `_dberrors.py`; the CLI's `errors.ts` and command decoders; the runner's `runner.ts`). A new
   option key, function or protocol version is listed in the manifest with its gate, and the call
   without it answers as `from`'s did (2 and 3 below check that by running it).
2. *Set inventories*: the members of every set an SDK decodes strictly, collected from the catalogs
   and the bodies of `ripresa` and `ripresa_v1` (check constraints and enum labels on states,
   statuses and outcomes; the literal SQLSTATEs of `raise ... using errcode`; checkpoint and error
   envelope keys; `hello`'s and `protocol_range`'s answers), compared with `from`'s: a new member
   fails the check unless the manifest names the gate that alone returns it. `protocol_range()`'s
   minimum stays 1 and its maximum never falls.
3. *Storage, per step*: from the catalogs before and after each step on the seeded install, a
   rewritten existing table (its `relfilenode` changed), a column renamed or retyped, a `not null`
   column added without a default, an index built on an existing table other than concurrently, a
   `tx` step that updates or deletes an existing table's rows (statistics' tuple counts moved)
   instead of a `batch` step, and a lock taken that's stronger than the step declares (the
   sampler's `pg_locks`) each fail it; and so does any dropped object no declaration names.
4. *The previous release's reachability, for each declared contraction*
   (`sql/migrations/contractions.json`, A): the object is in `ripresa`, of the kind declared, and
   dropped by the declared step; `unused_since` is `from` or earlier; and in `from`'s install
   nothing reaches it: no `pg_depend` row from a function, view, default, constraint, trigger or
   policy of `ripresa` or `ripresa_v1`, no function body of `from` naming it (qualified or not,
   after `search_path` is resolved, and through the functions those call), no `tick` job of `from`,
   and no source of `from`'s SDKs, CLI and conformance runner naming it. The current release's
   bodies must not reach it either. The new bodies alone are not the test: the previous release's
   functions are what workers call while the migration runs.
5. *The old clients, at every intermediate step*: `from`'s Python and TypeScript SDKs, its CLI and
   its conformance runner run against the database after each committed step (protocol 1: the
   runner's suite, the CLI's read and admin commands, and a replay of histories `from`'s SDKs
   stored before the migration, resumed by `from`'s SDKs), so a shape the manifest doesn't capture
   still meets the decoders that would reject it.

**What it can't prove.** Meanings: a call that keeps its shape and returns something else, or an
already-known status an old function now returns where it didn't. Nested JSON shapes, types and
bounds below what the manifest lists. SQLSTATEs computed at run time (from a variable or
`format`), and DML or DDL hidden in a function another function calls. Whether a gate is correct:
the check sees that a new value has a gate, not that the gate keeps it from every old caller. The
old clients in 5 cover only what their suites exercise. Those stay with review, which reads every
1.x migration against A's rules; the check makes the mechanical half fail before a reviewer reads.

### The fleet run

**What runs**, per pair (from-release, PostgreSQL version), in one job:

1. Install `from` with its own installer (its SDK's `migrate()`), and seed straight into its tables
   200,000 finished tasks with attempts and checkpoints and a large active set: 200,000 scheduled
   and waiting tasks, a thousand of them with live histories of 100 checkpoints. Under L2 finished
   history lives in partitions, so only the active set makes `ripresa.tasks` and the live tables as
   large as in production, where a step that scans them under a lock would take minutes, not the
   milliseconds of a small CI table (review F10). Then `VACUUM ANALYZE`.
2. Start the fleet: two Python and two TypeScript workers at `from`'s SDK versions, and one of each
   at the current code, all on the same queues, with the conformance suite's workload (E14): plain
   tasks, steps, sleeps, child workflows with waits, messages, a schedule, transactional steps
   (E08), idempotency keys re-enqueued, resumes, cancels that cascade to children, and a few
   handlers that fail on purpose; the clock fixture's `ripresa.fake_now` moves past a bucket's end
   so `tick` seals and retires one and a maintainer pass detaches it across the migration. Every
   handler appends `(task_id, epoch, step)` to a ledger table in its step's transaction (or as its
   effect): a step that runs twice in one epoch shows up as two rows, and a retry after a lost
   lease, which a loaded CI runner will cause, has a new epoch, so the ledger tells the two apart.
   Producers enqueue at a steady rate and record each call's latency; a sampler records, every
   10 ms, every session waiting on a lock the migration's session holds, and how long the
   migration's session held each lock.
3. After 30 s, run `ripresa migrate` from the current CLI: first `--dry-run` (its plan is kept as
   an artifact for the upgrade guide), then the migration. An analytics reader holds
   `ripresa.tasks` for a second in every two, as in the prototype, so steps under `lock_timeout`
   meet a long reader.
4. Keep the mixed fleet running for 60 s after the migration, then stop producers and drain.

**What it asserts:**

- every enqueued task is final, and succeeded except the planned failures, which failed exactly as
  planned; the ledger has one row per `(task_id, step)` outside the planned retries;
- no SDK or producer call raised, apart from the planned failures;
- the slowest enqueue and the longest lock wait the sampler saw are at most the largest declared
  budget of the steps that ran, plus 50 ms for the hold itself; `lock_timeout` bounds only the
  wait, so every step holding ACCESS EXCLUSIVE must be catalog-only (it says so in the bundle, and
  the validator refuses such a step that rewrites or scans), and each hold the sampler measured is
  within its step's budget;
- the migrated database has no step left (`--dry-run` lists nothing), and its schema equals a fresh
  install of the current code: `pg_dump --schema-only`, normalized (ordering, the migration
  tables' rows), compared;
- the access-matrix test and `scripts/check-sql.sh --url` pass on the migrated database: grants,
  the role map and PUBLIC's emptiness survive.

**How long:** install and seed 40 s, fleet warm-up 30 s, migration 30 to 90 s (the seeded history
sets it), mixed run 60 s, drain and assertions 40 s: about 4 to 5 minutes, 6 with installs of two
SDK versions. Each PostgreSQL version is its own parallel job, so a pair costs about 6 minutes of
wall time. Every pull request runs the previous minor (from 1.0: the previous minor and 1.0) on
PostgreSQL 15 and 18; the nightly runs every earlier 1.x on all four versions.

## F. Vacuum

### What a long snapshot does to claims, today

[`vacuum_snapshot.py`](../../research/e17/vacuum_snapshot.py) repeats Opus's measurement of Absurd
(idle claim 2 to 6.6 ms after 40k tasks before autovacuum, 2.4 to 12.5 ms with a long-lived
snapshot) on today's engine, with autovacuum off on its hot tables: 40,000 tasks enqueued, claimed
and completed, then the claim measured, then the same with a REPEATABLE READ snapshot taken before
the drain and held throughout ([`results/vacuum_snapshot.json`](../../research/e17/results/vacuum_snapshot.json)):

| State of queue `v` | idle claim (nothing to claim) | claim with work behind the dead entries | claim on another queue |
|---|---|---|---|
| fresh install | 4 buffers, 1.0 ms | 42 buffers | 42 buffers |
| 40,000 drained, before vacuum (117,812 dead tuples) | 336 buffers, 1.6 ms (first call 4.4 ms) | 382 buffers | 61 buffers |
| the same after VACUUM | 7 buffers, 0.9 ms | 50 buffers | 52 buffers |
| 40,000 more drained with a snapshot held | 4,980 buffers, 95 ms (first call 195 ms) | 5,031 buffers, 68 ms | 61 buffers |
| snapshot held, after VACUUM (120,300 dead tuples left) | 4,994 buffers, 74 ms | 5,043 buffers, 58 ms | 61 buffers |
| snapshot ended, after VACUUM | 7 buffers, 1.9 ms | 50 buffers | 52 buffers |

The first part ran at a load average of 22 to 27, the snapshot part at 40 and more, so the
latencies are inflated and only the buffers compare. Without a long snapshot, the claims' own index
scans mark the dead entries they pass as killed, so before any vacuum a claim behind 40,000
completed tasks reads 336 buffers (the killed entries' index pages) instead of visiting their heap
tuples, and VACUUM brings it back to 7. A snapshot older than the drain prevents both: the entries
can't be killed and VACUUM can't remove them, so every claim on that queue reads about 5,000
buffers, 15 times more, until the snapshot ends, about a buffer for every eight tasks completed
since it began. Claims on other queues don't notice: their part of the ready index is clean. That's
Opus's 2.4 to 12.5 ms in Absurd, in Ripresa's terms: proportional, as the contract states, and
cleared only by ending the snapshot.

### Autovacuum settings

The active tables churn: every task passes through `ripresa.tasks`, `ripresa.leases`, the live
history tables and flow control's slot tables, and is deleted from them at its final transition
(L2). They stay small, so the defaults' scale factor (20% of the table) is wrong for them twice
over: too late when the table is large, too often when it is tiny. Per table, set by the install:

| Table | Setting | Why |
|---|---|---|
| `ripresa.tasks` (active only) | `autovacuum_vacuum_scale_factor = 0`, `autovacuum_vacuum_threshold = 1000`, the same for the insert thresholds, `autovacuum_vacuum_cost_delay = 0` | a fixed number of dead entries before vacuum, whatever the table's size; vacuum of a small table is cheap, so it shouldn't sleep (today: scale factor 0.01, threshold 1,000, in `200_claim.sql`) |
| `ripresa.leases`, `ripresa.flow_free`, `ripresa.flow_slots` | scale factor 0, threshold 500, cost delay 0 | one dead row per claim or renewal; renewals must stay HOT (fillfactor 10 stays) |
| live `attempts`, `checkpoints`, `messages`, `waits`, `wait_results` | scale factor 0, threshold 5,000 | rows leave at the final transition |
| `tick_deferrals`, `cancel_queue`, `abandoned`, `history_buckets` | scale factor 0, threshold 500 | small queues of work |
| finished partitions | `autovacuum_vacuum_insert_scale_factor = 0`, `autovacuum_vacuum_insert_threshold = 100000`, `autovacuum_freeze_min_age = 0` | insert-only until dropped: freeze each page soon after it fills, while it's in cache, so the anti-wraparound vacuum a partition older than `autovacuum_freeze_max_age` transactions must get (two days at 1,000 transactions a second) skips frozen pages instead of rewriting the partition |

The last row is a recommendation from how PostgreSQL freezes, not from a measurement here: the
build should measure it under `RIPRESA_E2E_HEAVY`.

### Guidance for operators on long snapshots

What holds back the cleanup horizon, so vacuum can't remove dead entries and claims walk them (as
measured above), renewals stop being HOT (contract, 050's note on `ripresa.leases`) and `tick`'s
probes read more:

- a long transaction or an idle-in-transaction session in this database (any snapshot), or one with
  an xid in any database of the cluster;
- a long report or a `pg_dump` of this database on the primary (it holds a snapshot throughout);
- a replica with `hot_standby_feedback = on` running long queries; a replication slot's `xmin`;
- a forgotten prepared transaction (`pg_prepared_xacts`).

What to do:

- set `idle_in_transaction_session_timeout` (a minute) for application roles, and
  `transaction_timeout` (PostgreSQL 17 and later) or `statement_timeout` for reporting roles;
- run reports and backups on a replica, with `hot_standby_feedback = off` (accepting the occasional
  cancelled report) or with bounded queries;
- alert on what a snapshot costs claims, which the measurement gives: about one extra buffer for
  every 7 or 8 tasks completed on a queue since the snapshot began (40,000 tasks: about 5,000
  buffers; the review's rerun at 10,000: 1,486), and VACUUM can't help. So alert when the oldest
  snapshot's age in seconds, times the completions per second of the busiest queue, divided by 8,
  exceeds the extra buffers a claim may read, say 400, about ten times an idle claim (at 100
  completions a second: after about 30 s). E18 exports the age and the completion rates (review
  F14). To find the holder:
  `select pid, usename, application_name, state, xact_start, age(backend_xmin) from
  pg_stat_activity where backend_xmin is not null order by age(backend_xmin) desc` (as
  `pg_read_all_stats` for `state` and `xact_start`), `select slot_name, xmin, catalog_xmin from
  pg_replication_slots`, and `select gid, prepared, owner from pg_prepared_xacts order by
  prepared`. A snapshot's xmin holds back the whole cluster, so look in every database;
- keep Ripresa's own transactions short: a transactional step (E08) holds its task's row lock and a
  snapshot until the application commits, and a `tick` called inside an application transaction
  holds its job's locks as long.

## Concurrency protocols to model

Each can lose or duplicate work if built carelessly. P1 to P3 are modelled in TLA+, each with the
broken variants TLC must catch: [`specs/TaskMove.tla`](../../specs/TaskMove.tla) for P1 and P3,
[`specs/BucketRetire.tla`](../../specs/BucketRetire.tla) for P2 (`scripts/check-tla.sh --module
TaskMove`, `--module BucketRetire`; what each models and leaves out is in
[specs/README.md](../../specs/README.md)). P4 is the machinery's.

### P1. A final transition moves a task while others look it up

Variables: per task, its row's place (`active`, `finished(b)`, gone) and its history rows' places.

- **Finish(T)**, one transaction under T's row lock (`FOR UPDATE` of its active row, taken first, so
  the transaction holds an xid before anything below). As built, step 0 is a `BEFORE` trigger and
  steps 2 to 6 the last `AFTER ROW UPDATE` trigger on the final `UPDATE` of step 1 (the build's
  item 2): every final transition moves its task, set-based and future ones included, and E06's,
  E07's, flow control's and E18's triggers see the update on the active row before it leaves:
  0. `SET CONSTRAINTS ripresa.tasks_final_moved DEFERRED` (B2, round 3: below), so a caller's
     `SET CONSTRAINTS ALL IMMEDIATE` can't make the check fire between step 1 and step 6;
  1. set the final state, `expire_at` and E18's provenance (`entered_by`, `entered_at`) on the
     active row in one `UPDATE`, so E06's, E07's and E18's triggers fire as today and E18 counts
     the transition once (observability.md 2.1, its handoff checklist);
  2. under REPEATABLE READ or SERIALIZABLE, read the bucket signal (P2, step 2): `40001` when a
     closing or a retiring committed after the transaction's snapshot;
  3. look T's bucket up in `ripresa.history_buckets`: the bucket holding `expire_at` while it is
     `open`, else the first open bucket after it, with the partition key `bucket_at` raised to its
     start and the logical `expire_at` kept (B3, round 3), else the overflow table (only when the
     clock jumped past every bucket `tick` created ahead, or the cap stopped `tick` creating
     buckets: B); never by the insert's error, and with no exception block; and fix `row_delete`
     (B, "Retention per queue inside a bucket"); for a `row_delete` row, read the cursor's
     published fence (and at REPEATABLE READ or SERIALIZABLE the retention signal) and register
     a deferral when `expire_at` is at or before it or the signal is stale (B, "The horizon";
     round 4, Astra's B3-R3); for a task owning a `task` or `tree` budget routed to a bucket,
     insert its `budget_owners` row (B, "The owner's pin"; round 5, B2-R4);
  4. set the transaction-local marker `ripresa.moving` to T's id (S2, round 3: before the move's
     first INSERT, not only its DELETE), insert T into `finished(b)`, and set its reservation's
     bucket to `b` (C);
  5. move T's `head` members whole (E22's stream head, log directory and count: at most 18 small
     rows, round 4), then its `rows` members' rows, oldest first, while the rows moved, heads
     included, total at most 1 MiB and 500 rows (each row's stored size is recorded when it is
     written, as the value profile already measures it; review F6), inserting into `b`'s history
     tables and deleting from the live ones; mark the rest pending (P3); a head is never pending.
   In a `tick` job's batch the move also stays within what the job reserved for it before
   writing (core-contract section 8, rule f; B2c's finishing round): the job admits each unit
   by its move's rows too (`history_move_writes`: the finished row, the live row's delete, the
   side rows and two rows a history row), the runner hands each slice its reservation
   (`ripresa.move_allowance`, `ripresa.move_hold`), and a unit over the batch's bound alone
   keeps all its history pending (one `history_moves` row), so the lone unit stays bounded
   (1,022 rows). There, and in `claim`'s deadline transition (`ripresa.move_nowait`), the move
   never waits either (rule c): it takes each member's rows it may move with `SKIP LOCKED` first
   and, if another transaction holds one, leaves that member and the later ones pending, within
   the same reservation (in `claim`, within the bound). The task's idempotency key reservation,
   whose bucket the move records and which a producer repeating the key holds while its
   enqueue's transaction lasts, can't be left behind that way: every tick job whose transition
   may end final takes it with `SKIP LOCKED` with the task's other rows (`tick_lock_waits`,
   `400_tick.sql`), and so does `claim` before its deadline transition, and a task whose
   reservation is held stays as it is, due, for a later pass. These are ordinary custom settings any
   role may set, and the guarantee doesn't rest on who can: the bound caps every move whatever
   they hold (an allowance only lowers it and counts only when it is a plain count, never an
   error; the hold counts only with an allowance), only the move of a task the caller's own
   transaction finishes reads them, `tick` clears them on entry and when its slices end, and
   `claim` restores its caller's value. A caller's own setting can only keep that task's history
   pending (one `history_moves` row) or skip rows another transaction holds;
  6. delete T from `ripresa.tasks`, clear the marker; commit. E18 doesn't count the delete of a
     final task, so the move is one transition.
- **`tasks_final_moved`, the check that no final row stays in `ripresa.tasks`** (B2, round 3;
  review F9). A constraint trigger, `deferrable initially deferred`, after update of `state` when
  the new state is final, whose function asks for T's **current** row: it raises `23514` only when
  `ripresa.tasks` holds T *with a final state*. Round 2's probed existence alone, which refused a
  legitimate Finish and Resume in one transaction (the live row is `ready` at commit; Astra's
  `deferred_finish_resume`), and assumed `initially deferred` meant commit time, which a caller's
  `SET CONSTRAINTS ALL IMMEDIATE` undoes (Astra's `immediate_finish`: `23514` at the final
  `UPDATE`, before the move). Each engine path that finishes a task sets the constraint
  `DEFERRED` itself (step 0), inside its `SECURITY DEFINER` body, so the check runs at the
  caller's commit, or when the caller next sets constraints immediate, both after the move: a
  caller can't move the check into the window between the final `UPDATE` and the move. The
  function is `SECURITY DEFINER` with a fixed `search_path`: a deferred trigger runs as whoever
  the session is at commit, and the probe's commit under the caller's role failed with `42501`
  until it was (round 3, `/tmp/e17d3/e17d3_probe.py`). On 17.11 that probe commits a Finish and a
  Resume in one transaction (live row `ready`), a Finish under `ALL IMMEDIATE`, and both together
  under `ALL IMMEDIATE`, and still refuses a final `UPDATE` with no move, at commit (deferred) or
  at the call (immediate). Chosen over the alternative, a final transition that never writes a
  final state into `ripresa.tasks` (it inserts the finished row and deletes the live one, and
  `CHECK (state not in final)` is a plain constraint, `NOT VALID` until 0.1's finished rows are
  gone), because that one moves every trigger that fires on the final `UPDATE` today onto the
  finished table's insert or the live row's delete: E06's cascade and child resolution (`500`,
  `530`), E07's wake and notify triggers (`600`, `620`), flow control's slot release and counts
  (`750`, whose final `UPDATE` frees slots and decrements counts), and E18's counts and
  provenance, which its round 1a is building on `ripresa.tasks` now; each would be rewritten and
  retested, the finished partitions would carry those triggers on every insert, and the
  contract release would add a `VALIDATE` scan. The cost of the choice: one primary-key probe of
  a deleted row at each final transition's commit (two or three buffers), a `SET CONSTRAINTS` per
  final transition (no I/O), an after-trigger event per final `UPDATE` held in the transaction's
  memory until commit, and a check that is a trigger, not a constraint, so a session with
  `session_replication_role = replica` (the owner only) skips it.
- **E18's handoff, for its round 1a** (observability.md 2.1, "Deletes": the first of its two
  ways). The final transition is counted by the deltas trigger on `ripresa.tasks` at the final
  `UPDATE`, with its provenance, exactly as on `main`; the move's delete of the final row is
  skipped by the trigger's existing `WHEN` clause (a final task's delete isn't counted); E18 needs
  no trigger on the finished tables. Resume's reinsertion into `ripresa.tasks` carries the final
  state and must not count as an enqueue: the `WHEN` clause of the insert trigger skips an
  inserted row whose state is final, which only Resume's move back writes (enqueue never inserts
  a final row), and the update to `ready` with `entered_by = 'resume'` is the one transition
  counted. So E18's counts follow from the rows' states, not from the marker, which a caller
  can't spoof into a skipped count (S2); the marker spans the move's INSERT and DELETE all the
  same. A Finish and a Resume in one transaction count one final transition and one resume (the
  probe's `deferred_finish_resume` and `immediate_finish_resume`, E18's counts included). Tests
  for the layout's build: Astra's two cases (a Finish and a Resume in one transaction commits; a
  Finish after `SET CONSTRAINTS ALL IMMEDIATE` commits), each checking E18's counts (one final
  transition with its `entered_by`, one resume), and a final `UPDATE` without the move refused
  under either mode.
- **The retention guard** (`tasks_retention_guard`, BEFORE DELETE on `ripresa.tasks`, which skips
  any delete `retention_keeps` says to keep) lets a delete through when the marker names its row:
  the final transition's delete is a move, not a removal. Without it, a child finishing while its
  parent waits, a task with children or one with a cascade pending stays in `ripresa.tasks` beside
  its copy in `finished(b)`, which a Read then returns twice and a later Resume collides with
  (review F4; on today's engine, [`protocols.py`](../../research/e17/protocols.py) case G: 0 rows
  deleted, the child in both places). Every other delete is asked about as today. In L2 the guard's
  work moves to where removals happen: the same trigger on the finished tables and the overflow
  table (the row-delete cursor and fallback, `purge`), which every move out of a partition (a
  keep-move, Resume) passes with the marker too.
- **The marker can't be spoofed** (S2, round 3; Astra's `caller_marker`). Any role may set a custom
  parameter, `set_config('ripresa.moving', ..., true)` included, so round 2's "only the owner's
  functions delete these rows" didn't make the marker the engine's. So:
  - every public entry (each function with a row in `ripresa.role_functions`, `tick`'s and the
    maintainer's included) carries `SET ripresa.moving TO ''` in its definition: PostgreSQL sets
    it on entry and restores the caller's value on exit, so inside any engine call the marker
    starts empty whatever the caller set, and nothing the engine sets leaks back out;
  - only the internal move functions set it, which no role may execute (the lock-down revokes
    `PUBLIC`'s `EXECUTE`, and the role map grants them to none): set to T's id before the move's
    first INSERT (into `finished(b)`, or into `ripresa.tasks` for Resume), cleared after its DELETE;
  - no deferred trigger reads it: a deferred trigger fires at commit, outside every engine call,
    where the caller's own value is back (`tasks_final_moved` reads states only, and E18's counts
    read states, P1's handoff).
  On 17.11 (`/tmp/e17d3/e17d3_probe.py`, `caller_marker`), an unprivileged role that set the
  marker to its task's id saw `''` inside a public entry, its `purge` deleted nothing (the guard
  kept the task), the internal move function refused it (`42501`), a Finish and a Resume in the
  same transaction counted one final transition and one resume, and its own value was back after
  the calls. The cost is a parameter saved and restored at each public call (no I/O), and a SQL
  function with a `SET` clause is no longer inlined, which none of the public entries relies on.
  Tests for the layout's build: a caller that sets the marker to a kept task's id and then calls
  `purge`, `tick` (retention, the cursor), `resume` and a final transition changes nothing those
  calls wouldn't change without it, and E18's counts match the same calls without the marker; and a
  catalog test that every function in `ripresa.role_functions` has the `SET` clause
  (`pg_proc.proconfig`), so a new entry can't forget it.
- **No foreign keys to `ripresa.tasks`.** The six keys `references ripresa.tasks (id)` (leases,
  attempts, checkpoints, waits, messages, wait results) go. The first round's ground declared them
  `on delete cascade`, and Finish's delete would then cascade to the history rows P3 left pending,
  so a resumed task would replay without those checkpoints and run their steps again (case G in
  round 1: with the keys, the task's pending checkpoint went with it; without them it stayed for
  job 72; since round 3 case G runs against 0.1's refusing keys, below, and records the lone
  task's delete refused with `23503`, the task left in `ripresa.tasks` with both checkpoints,
  where round 2's case aborted on that error: Astra's review). In 0.1
  they no longer cascade (`430_tick_retention.sql:35-45` redeclares the first three, and `500`
  declares E06's that way), so each would instead refuse that delete with `23503`, failing the
  final transition of every task with history pending. Nothing needs them: every writer of those
  tables locks T's active row and finds it first (the lease-owned calls, `send`, a child's
  resolution of its parent), so no orphan can be written, and retention deletes history
  explicitly, as 430's job already does before the task row.
- **Resume(T)**, the reverse: one statement takes T's row lock in `finished(b)`, waiting while a
  batch of job 72 holds it; later statements, which see every batch committed during that wait
  (P3), read what to move back and move T and its history to the live tables under the marker.
  First it records itself in `b`'s row as a move out of `b` (`moved_mark`, P2 step 3), by an update
  that requires `b` not retiring; when `b` is retiring the update finds nothing and Resume answers
  `not_found`, as for a task retention deleted. So it answers when the row it locked carries
  `deleting` (round 4, B4-R3: the cursor's first batch deleted part of T's history), at READ
  COMMITTED after waiting for that batch, and with `40001` at REPEATABLE READ or SERIALIZABLE when
  its snapshot predates the mark; `rerun` likewise. It deletes T's `budget_owners` row, if any
  (round 5, B2-R4). T's row goes back into `ripresa.tasks` with its
  final state, its `head` members back into their live tables in the same statements (round 4,
  E22: the stream head with its `next_position` and the log count, so positions continue and the
  seventeenth log is still refused; nothing appends before them, since an append needs a claim
  and T isn't `ready` yet), an insert E18's trigger skips because the row it inserts is final (a move, not a
  creation: E18's handoff, above), and the ordinary resume update then sets `ready` with
  `entered_by = 'resume'`, the one transition counted. T's children stay where they are: one in a
  retiring bucket goes with it, as an expired child of a finished parent may today.
- **Read(T)** (`task`, `checkpoints`, `wait_results`, `result`, children's outcomes, the OI-15
  recorded-response lookup): one statement, so one snapshot, over both places, active first and
  the partitions newest first; or several statements of a `STABLE` function, which share the
  caller's snapshot. Under REPEATABLE READ or SERIALIZABLE it reads the bucket signal first (P2,
  step 5), before any statement that opens the finished tables; anything may run between the
  check and the read, which P2 allows for since round 3 (Astra's B1). Reads under a lease (a worker's replay of its running task, every lease-owned call)
  read only the live tables: the task can't finish while its lease holds, so they never touch a
  partition (review F7).
- **LeaseCall(T)** (every lease-owned call, `send`, `cancel`): locks T's active row; when it finds
  none, answers from the finished row (`lease_lost`, `finished`, `already_finished`) in the same
  statement; when both miss, T moved between the two lookups, which Finish, Resume and Finish again
  can do more than once, so it looks again until a lookup completes without having waited on a
  row lock (review F13).

Invariants: T is in exactly one place until its partition goes (`OnePlace`); a Read returns T
exactly once, or not at all once its bucket is gone (`ReadOnce`); every history row is in exactly
one place (`HistoryOnce`); a live task's history is all in the live tables, so a resumed task
replays with every checkpoint (`NoSplit`); nothing of a task is left in the live tables when its
bucket goes (`NoOrphan`, P3).

**Modelled:** `specs/TaskMove.tla`, one task with a history row that fits the transition's bound
and one that doesn't, a parent that waits or doesn't, Finish twice and Resume once, job 72's
batch, a reader, and the bucket's retirement collapsed to a step (58 states). TLC catches every
broken variant: a Read in two statements with fresh snapshots, active first (`TwoReads` →
`ReadOnce`: a Resume between them makes T vanish); a guard that skips the move's delete
(`GuardSkips` → `OnePlace`: a kept child in both places, review F4); the cascading keys kept
(`Cascade` → `HistoryOnce`: the delete takes the pending checkpoint, review F4); Resume reading
what to move back in the statement that waited for the lock (`ResumeOneStatement` → `NoSplit`:
the batch committed during the wait stays behind, the review's item 4); job 72 without the row
lock (`NoLock72` → `NoSplit`); a bucket retired with history pending (`RetirePending` →
`NoOrphan`). Its five witnesses are reached: a Resume that waited for a batch, a batch that moved,
a task finished again after a resume, a retirement, a kept task's move through the guard.

**Modelled, the cursor's horizon** (round 4; Astra's B3-R3): `specs/RetentionFence.tla`, a final
transition that fixes `expire_at` when its transaction begins (retention 0) and commits late, at
READ COMMITTED, REPEATABLE READ or REPEATABLE READ importing an exporter's snapshot, preparing
or not, beside another transition's committed row with a later expiry; `tick`'s publication,
`xact_barrier` as `VersionDrain` models it (one backend at a time, a new xid as the horizon, the
backends' xids, then the prepared ones), the settling, and the pass (deferrals, then the seek from
the cursor to the settled fence). `NoLeftBehind`: no committed row behind the cursor without a
deferral naming it (880,784 states). Broken variants caught: round 3's horizon from the
visible `xact_start`, null to an ordinary owner (`XactStart`: Astra's trace, the late row
written, the other committed, the horizon past both, the other deleted, the late row committed
behind the cursor, 341 states); the barrier without the registration (`XidOnly`: a transition
begun before the fence with no xid); the registration without the barrier (`NoBarrier`); no
signal at REPEATABLE READ (`NoSignal`: the import after the barrier read the backend). Its five
witnesses are reached: a late row deleted through its deferral, the barrier waiting for the
transition's xid and for its snapshot, a registration by the signal alone, both rows deleted.
On 17.11 (`/tmp/e17d4/e17d4_probe.py`, two ordinary login roles, owner and writer) Astra's
interleaving now ends with both rows deleted: the writer's registration read no fence, the
barrier waited for its `backend_xid` (`waiting_for` its pid and xid), the pass while it was open
deleted nothing, and after its commit the seek took rows 1 and 2; with the late row in the
overflow table the same. A REPEATABLE READ writer whose snapshot predates the fence was waited
for by its `backend_xmin` and registered by the signal (`stale: true`); one begun before the fence
with no xid was passed over by the barrier and left by its deferral.

### P2. Retiring a partition while tasks in it may still be needed

A bucket `b` (one partition per table: tasks and every member of `ripresa.history_tables`, attempts, checkpoints, wait results, messages and, with E22, logs and streams; and a
row of `ripresa.history_buckets` with an id of its own, never reused: a range needed again after a
clock jump gets a new bucket) goes `open` → `closing` → `sealed` → `retiring` → detached →
dropped. Its two waits are `ripresa.xact_barrier` (docs/design/versioning.md, section 2.6; built
on ws/e11-engine), used as specified, and P2 meets the caller's contract: each mark is an xid
assigned no earlier than its change's own, the barrier runs once that change has committed, every
writer the seal waits for has its REPEATABLE READ and SERIALIZABLE path closed, the detach's
readers can't escape on an imported snapshot, and every result is fenced to its generation.
`DETACH ... CONCURRENTLY` alone doesn't wait for older snapshots, only for transactions holding a
lock on the partitioned table (review F1).

1. **Closing.** `tick`, once `now ≥ b.hi`, marks `b` closing in one transaction that also locks
   the ack row `ripresa.bucket_ack`, takes `nextval('ripresa.bucket_signal')` (a sequence, `CACHE
   1`) and writes it there, and records its own xid as `b`'s `close_mark`. From that commit a final
   transition's lookup (P1, step 3) passes over `b`. A closing is never undone.
2. **Sealing:** `xact_barrier(close_mark)`, with `p_xids`: no other backend of the database with a
   `backend_xmin` at or before the mark, read one backend at a time; then a new xid as the horizon;
   then no backend's xid older than it, then no prepared transaction's. `b` is sealed when it
   passes, and nothing that chose `b` is left:
   - a READ COMMITTED transition looked `b` up at a snapshot taken before the closing committed,
     inside a call whose own snapshot is older still, so the call's `backend_xmin` is at or before
     the mark until the call ends; the xid it took at T's row lock, before the lookup, is then
     below the horizon until its transaction ends, prepared or not (an E08 step's transaction
     outlives its call);
   - a REPEATABLE READ or SERIALIZABLE transition holding its own snapshot keeps its xmin at or
     before the mark until it ends or prepares, and once prepared its xid, taken before, is below
     the horizon;
   - one whose snapshot was imported (`SET TRANSACTION SNAPSHOT`) after the barrier read its
     backend is what the barrier doesn't cover (section 2.6's guarantee 3). So every final
     transition at those levels reads the **bucket signal** right after T's row lock assigns its
     xid: it compares `coalesce(pg_sequence_last_value('ripresa.bucket_signal'), 0)` with
     `ripresa.bucket_ack` as its snapshot reads it, and raises `40001` when they differ, before it
     looks up or writes. If its xid is below the horizon, step 4 waits for it. If above, the xid
     came after the horizon, so after the closing's `nextval` and commit, and the sequence it reads
     is at least the closing's value while its snapshot, older than the closing, reads an older ack
     (section 2.6's "Why it is enough", the closing in the drain's place). READ COMMITTED
     transitions read neither, so workers' calls pay nothing; the costs at the other two levels
     are the drain signal's (section 2.6, round 4), on another sequence. `tick` catches the ack up
     after a closing that rolled back, as it does `drain_ack`. Section 2.6's other two ways were
     weighed: a share lock on `b`'s row at every final transition writes a tuple lock and makes
     MultiXacts on the busiest row, and refusing the levels would refuse E08's transactional steps.

   Sealing by the clock alone doesn't hold: with `retention_ms` 0 (allowed), or shorter than a
   transaction's age, a transition that fixed `expire_at` before `b.hi` can still be open after it,
   and commits into `b` after the keep scan (lost when kept) or fails with `23514` once the detach
   has begun (review F2; [`protocols.py`](../../research/e17/protocols.py) cases B, B2 and E). Nor
   does sealing against the mark alone, round 2's first text: a REPEATABLE READ transition that
   takes its xid after the mark and prepares has no xmin and no xid older than the mark (E11's
   `XidAtMarkRR`).
3. **Keep-moves.** `tick`, once `b` is sealed and none of its tasks has history pending (P3), moves
   out of `b` every task the keep rule may need, now or later: its parent isn't final (whether or
   not it recorded the task, because `continue_as_new` deletes the records), it has children, or
   its cascade is pending. The rule reads both places, unlike today's `retention_keeps`, which
   looks only in `ripresa.tasks`, where L2 keeps neither finished children nor a finished parent:
   the parent's active row (locked `FOR SHARE SKIP LOCKED` as today; a held row keeps), children in
   `ripresa.tasks` or any `finished(b)` by `parent_id`, the finished row's cascade flag. A kept task
   moves once, to the newest bucket, which is open (round 6: looked up as P1's step 3 looks one
   up, after the finished row's lock gave the move its xid, so that bucket's sealing waits for the
   move as for a final transition; when none is open, the clock past every bucket `tick` created,
   the move waits for a later tick), under its row lock: its task row, its history in
   batches of at most 8 MiB (each a short transaction under the finished row's lock, job 72's
   shape), its idempotency reservation's bucket (C), its `budget_owners` row if it owns a budget
   (round 5, B2-R4), the guard passed with the marker (P1).
   **A move in several batches** (round 3; Astra's follow-up), from source `s` to destination
   `d`:
   - *Metadata.* The first transaction moves the task row to `d` and writes `history_from = s` on
     it (null when the whole history fitted that transaction's bound), with its reservation's
     bucket and `s`'s `moved_mark`; each later batch, under the finished row's lock `FOR UPDATE
     SKIP LOCKED`, moves the oldest rows still in `s` to `d`, records its xid in `s`'s
     `moved_mark` by the same update requiring `s` not retiring, and the last clears
     `history_from`. `ripresa.history_moves` lists the moves under way and the pending tasks
     (round 4: a row from the transaction that leaves history behind to the batch that moves the
     last; no partial index on the partitions, S1-R3); job 72 takes both from it.
   - *Readers* read the finished row and then, at the same snapshot (one statement, or a `STABLE`
     function's statements, which share the caller's), the history in the live tables, in the
     task's bucket and in the bucket `history_from` names: both locations, never the task's
     bucket alone, which round 2's text optimized to (:736 at ab7406f). A batch commits its
     inserts and deletes together, so one snapshot sees each row once.
   - *Neither bucket retires mid-move.* `s` doesn't retire while any finished row names it in
     `history_from` (step 4's pending check reads `history_moves` by bucket), and the source's
     `moved_mark` records each batch, so its detach's barrier waits for readers older than the
     last one. `d` holds the task row with `history_from` set, which counts as pending for `d`'s
     own keep-moves and retirement, so `d` can't seal past it either.
   - *Resume* takes the finished row's lock in its first statement (waiting for a batch), and its
     later statements move T and its history back from both `d` and `s`, records itself in both
     buckets' `moved_mark` (each update requiring the bucket not retiring, `not_found`
     otherwise), and clears `history_from`.
   Modelled in [`specs/KeepMove.tla`](../../specs/KeepMove.tla): a kept task with two history
   rows, one batch each, Resume, a reader, both buckets' retirement and, since round 4, the
   row-delete cursor's batches with the deletion mark and the parent resumed once after it
   finished (1,982 states; 222 in round 3); broken
   variants caught: readers of the task's bucket alone (`TaskBucketOnly` → `ReadAll`), Resume
   moving back only the task's bucket (`ResumeOneSide` → `NoSplit`), the source retired mid-move
   (`RetireSource` → `HistoryOnce`), the destination retired with the task mid-move
   (`RetireDest` → `NoOrphan`), the cursor without the mark (`NoMark` → `NoSplit`: Astra's
   `partial_history_then_resume`, a Resume between two of the cursor's batches revives T without
   the row the first deleted); `MarkedStaysGone` (a marked task never live again) holds; its nine
   witnesses reached (the move in two batches, a read and a Resume between batches, Resume waiting
   for a batch, the destination gone with the task, and since round 4 Resume refused between the
   cursor's batches, the task deleted over two batches, a reader finding it marked, the parent
   resumed and the task still deleted). Every
   move out of `b`, a keep-move or a Resume, records its xid in `b`'s row (`moved_mark =
   greatest(moved_mark, pg_current_xact_id())`) by an update that requires `b` not retiring, so a
   mover holds `b`'s row lock until it commits.
4. **Retiring: lock, then check** (round 6, Astra's B1-R5). `tick` retires `b` in one READ
   COMMITTED transaction of two statements, holding `b`'s row lock from the first to its commit:
   - the first only locks `b`'s row: `select id from ripresa.history_buckets where id = $b and
     state = 'sealed' for update skip locked`. No row (a mover still holds it, or another tick is
     retiring `b`): the next tick tries again. It checks nothing.
   - a later statement, whose snapshot is taken after the lock was granted and so sees every
     writer that committed before it, finds no unmarked task the keep rule needs, no
     `history_moves` row naming `b` as a task's bucket or its `history_from`, a marked task's
     included (round 5, B1-R4), and no `budget_owners` row naming `b` (round 5, B2-R4), each one
     probe of a key; only then does it mark `b` retiring (`update ... set state = 'retiring' where
     id = $b and state = 'sealed'`) and advance the bucket signal as the closing does. When a
     probe finds a pin, it writes nothing, and the transaction's end releases the lock.

   Round 5 did all of it in one statement, whose snapshot is taken before `FOR UPDATE SKIP
   LOCKED` reaches the row. A writer that locked `b`'s row, added a pin and committed in between
   left the row unlocked, so the statement locked it and retired `b`, its pin probes still on the
   older snapshot (READ COMMITTED rechecks the locked row's own version, not the subqueries'):
   Astra's `late_budget_snapshot_then_pin_commit_then_retire`, `retired: [[1]]` and
   `orphan_owned_budgets: 1` after the drop. With the two statements the same schedule gives
   `locked: [[1]], retired: []` (Astra's `rv_e17j_fixed_gate.py`; rerun in round 6). The cost is
   one more statement per retiring, once per bucket.

   **Every writer that can add a pin for `b`** (round 6), and why none commits after the check:
   - *The final transition* (P1, step 3) writes T into `finished(b)`, its `history_moves` row
     when history is left pending and its `budget_owners` row, only into an **open** `b`: the
     closing turns the lookup away from `b` and sealing's barrier waits for every transition
     that chose it (step 2), so all of them commit before `b` is sealed, and retiring starts
     from `sealed`. A resumed task's next final transition is one of them, and so is the beta's
     step 7 (D), which moves a 0.1 task as a final transition, choosing its bucket by step 3's
     lookup.
   - *The keep-move's first transaction* (step 3). In the source `s`, it replaces the task's
     keep, which `s`'s check counts, by its `history_moves` row naming `s`, and moves the
     `budget_owners` row out, under `s`'s row lock (its `moved_mark` update requiring `s` not
     retiring). So it either commits before the retiring's first statement gets the lock, and
     the second sees it, or waits for the retiring to commit and then, finding `s` retiring,
     answers `not_found`. In the destination `d` it writes the task row, its `history_moves`
     row and its pin; `d` is open (step 3), and its sealing waits for the move.
   - *Late budgets:* none. Creating a task or tree budget for a final task is refused (B, "The
     owner's pin"; round 6), so no pin is added to a task after its final transition.
   - *Keeps:* a finished task gets no new child and no new cascade. Its parent's Resume after
     the check makes it needed only through the parent's own `wait_results` (P1, Resume: "T's
     children stay where they are"), and the keep rule reads the parent's row `FOR SHARE SKIP
     LOCKED`, so a Resume still in flight counts as a keep.
   - *Only removals otherwise:* the keep-move's later batches and job 72 move pending rows into
     the task's bucket, the cursor deletes them, and Resume takes the task out. Each narrows or
     deletes a `history_moves` or `budget_owners` row, never adds one. A removal that commits
     after the check only leaves `b` refused until the next tick; the batches out of `s` and
     Resume also take the bucket's row lock (step 3).

   So after `b` is sealed, the only writer that can add a pin for `b` is the keep-move out of
   `b`, and it takes `b`'s row lock. The two statements are defence in depth: with late budgets
   refused, round 5's single statement would also have held against every remaining writer (a
   keep-move's `history_moves` row in `s` replaces a keep the stale snapshot already counted),
   but the order no longer depends on that argument. Modelled in
   [`specs/RetireCursor.tla`](../../specs/RetireCursor.tla), round 6 (P3). That commit freezes
   `moved_mark`, the detach's mark: from then on nothing moves into or out of `b`.
5. **Detach.** The owner's maintainer hands out `DETACH PARTITION ... CONCURRENTLY` of `b`'s
   **task** table first, then of each history table, once `xact_barrier(moved_mark, p_xids =>
   false)` (the snapshot step alone) has passed for the frozen mark **in a pass begun after the
   retiring committed**: the call reads `b`'s row, without a lock, in a statement whose snapshot
   sees `b` retiring, and only then reads the first backend. A pass begun while `b` was sealed
   doesn't count, even when its mark equals the frozen one, since retiring doesn't change
   `moved_mark` (round 3; Astra's B1, below). Then every snapshot a backend took itself before
   the last move out of `b` is gone. With nothing moved out of `b` there is nothing to wait for.
   The wait is for a reader whose snapshot predates a move: a statement or transaction that
   reaches the partitioned tables only after the detach plans without `b` and can't see the
   moved copy, inserted after its snapshot, so it finds the task nowhere (review F1;
   `protocols.py` case A). A READ COMMITTED reader's statement snapshot is covered by the barrier;
   a REPEATABLE READ or SERIALIZABLE reader of finished tasks reads the bucket signal first (P1),
   in a statement before the one that opens the finished tables, which the retiring advanced.
   Why the order closes the imported reader (Astra's B1): a reader importing a snapshot older
   than a move either holds it when the pass reads its backend, so its `backend_xmin`, the
   imported snapshot's, is at or before the mark and the pass waits for it; or imports it after
   that read, so after the retiring committed, and its signal check, which can only come after
   the import, compares the advanced sequence with the ack its old snapshot reads and gets
   `40001`. Round 2 let the pass begin while `b` was sealed: an importer the pass had read with no
   xmin then imported, checked the signal before the retiring (equal), paused before opening the
   finished tables, and read after the detach, finding the task nowhere (Astra's trace,
   `imported_reader_split_signal`; `BucketRetireSealedBarrier` below). `tick` drops each
   detached table. An interrupted detach is derived from the catalog
   (`pg_inherits.inhdetachpending`: `DETACH ... FINALIZE`), so it is idempotent by construction
   (review F3).

**Every result belongs to its bucket's generation** (section 2.6, round 3's B4). A call reads `b`'s
row once, without a lock (a lock would assign its xid before the barrier's snapshot step): its id,
state and mark. It writes what it computed by compare-and-set on the id and that mark (`update
ripresa.history_buckets set seal_horizon = $h where id = $b and close_mark = $m and seal_horizon is
null`, then `state = 'sealed' ... and state = 'closing'`). A detach is handed out only for a passed
barrier that began with `b` retiring and whose mark equals the `moved_mark` the retiring froze, read
again in a later statement: a result from a pass begun while `b` was sealed, or for an older mark,
is dropped, and the barrier starts again. So the maintainer starts the detach's barrier only once
it reads `b` retiring; a call that reads it sealed does nothing for `b`. A compare-and-set that finds nothing reads the row again: if another
call wrote first for the same mark, its result stands; otherwise the call drops its own. Marks are
written once and ids are never reused, so no call settles a newer generation.

**Where the barriers run.** `xact_barrier` takes its horizon in a READ COMMITTED transaction
holding no xid. `tick`'s jobs write, so its sealing call comes first in `tick`, before the jobs, and
only when the tick's transaction holds no xid and runs at READ COMMITTED (an SDK's autocommit
`tick`); otherwise the next tick does it, and the report says why. A call that waits records its
horizon (that write's xid is the horizon) and the next resumes at step 4 with `p_horizon`, which
needs neither. The maintainer's `maintenance_next()`, called in autocommit, runs both barriers. A
long transaction anywhere in the cluster keeps a seal waiting, since a snapshot's xmin is
cluster-wide: conservative, as for E11's drains (accepted for 1.0, STATUS), and the status function
(B) names what it waits for from `waiting_for`.

The deletion takes effect when the task table's first detach transaction commits: from then on a
new snapshot doesn't see `b`'s tasks, so a lookup answers `not_found` as for a task retention
deleted, and the detach's second phase waits for every transaction holding the table. History
tables go after the task table, so no task is visible without its history. Invariants: a fresh read
finds a kept task exactly once, never lost with `b` and never in two places (`FreshReadOnce`); a
read finds it exactly once, however old its snapshot (`ReadOnce`); no final transition fails for
want of its partition (`NoTransitionFails`); a reservation names its task's bucket
(`ReservationFollowsTask`), so a key is never freed while its task exists (`KeyHeld`); `b` goes
(`EventuallyDetached`).

**Modelled:** `specs/BucketRetire.tla`, with `xact_barrier` modelled as `specs/VersionDrain.tla`
models it: one kept task whose final transition runs at READ COMMITTED, REPEATABLE READ, or
REPEATABLE READ on an imported snapshot, may prepare, and reads the clock when its transaction
starts; a reader by id at the same three levels, whose signal check and read are two steps
(round 3: Astra's split, so anything may run between them); an exporter; `tick`'s closing, seal,
keep-move and retiring; the maintainer's barrier, begun at any time after sealing, its result
counting only from a pass begun with `b` retiring, and the detach's two transactions (round 3:
3,956,380 states; `BucketRetireLive`, 99,941, checks `EventuallyDetached`). TLC catches every
broken variant: sealing by the clock alone (`ClockSeal`, review F2), every wait against the
closing's mark with no horizon and no signal (`XidAtMark`), the barrier without the transitions'
signal (`NoWriterSignal`), and a guard that skips the keep-move's delete (`GuardSkips`, review F4)
violate `FreshReadOnce`; readers without the signal (`NoReaderSignal`), a detach that doesn't wait
for older snapshots (`NoWait`, review F1), a detach on any result (`NoFence`) and a pass begun
while `b` was sealed counting when its mark is the frozen one (`SealedBarrier`, round 2's text:
Astra's B1, the trace of `imported_reader_split_signal`, 33 states deep) violate `ReadOnce`; a
keep-move that leaves the reservation behind (`LeaveKey`,
review F5) violates `KeyHeld`. Its eight witnesses are reached (a seal waiting for a transition in
`b`, a transition routed past a closed `b`, the signal refusing a transition and a reader, a seal
waiting for a prepared transition, an old-snapshot reader finding the kept task, a result the fence
dropped, now including one from a pass begun while sealed, a kept task's bucket detached). On
PostgreSQL 17.11 the probe (`/tmp/e17d3/e17d3_probe.py`, round 3) stages Astra's three orders: round
2's pass begun while sealed loses the task (the importer reads 0 rows after the detach), and with
round 3's order the importer either is waited for (its `backend_xmin` is the imported snapshot's;
it reads 1 row, and the detach is handed out after it ends) or, importing after the pass read its
backend, gets `40001` at its signal check. Not modelled: history rows and Resume (TaskMove), several
tasks, the history tables' detach, the ack's catch-up.

### P3. History that moves after the final transition

A task whose history exceeds the transition's bound (1 MiB or 500 rows) finishes with
`history_pending`; `tick`'s history job (job 72, at READ COMMITTED only, skipped otherwise) moves its
rows oldest first in batches of at most 8 MiB, each under the finished task's row lock (`FOR UPDATE
SKIP LOCKED`), inserting into `b` and deleting from the live tables in one short transaction, and
clears the flag with the last; it never moves a task whose deletion has begun (`deleting`: the
cursor deletes its rows wherever they are), which stays pending, its bucket pinned, until the
cursor's batches have deleted them (round 5, B1-R4); its statements probe rows by key from `unnest()`, as section 8's
rule (g) requires of every `tick` job. A 1 GiB history moves in about 128 batches, none writing more
than a few milliseconds of WAL. Readers read both places (P1); Resume takes the same row lock in a
statement of its own and reads what to move back in a later one. A bucket is never retired while
one of its tasks is pending (P2, step 4): with no foreign keys left, the task's live rows would be
orphaned when its bucket goes. Invariants, modelled with P1 in `specs/TaskMove.tla`: every history
row is in exactly one place (`HistoryOnce`), never split from a resumed task (`NoSplit`), never left
behind (`NoOrphan`); variants `NoLock72`, `ResumeOneStatement` and `RetirePending`.

**Retirement with the cursor** (round 5, Astra's B1-R4 and B2-R4), modelled in
[`specs/RetireCursor.tla`](../../specs/RetireCursor.tla): a finished task whose two history rows
each start live (pending), in its bucket or in `history_from`'s, every combination, owning no
budget, a task budget or a root's tree budget, kept or not, `row_delete` or not (always for an
owner); job 72, the keep-move with the owner's pin, the cursor's one-row batches with the mark
and its last batch deleting the task, budgets and pin, Resume and a second final transition, and
each of three buckets' retiring and detach as separate steps (round 5: 4,560 states; round 6:
19,728, below). Invariants: no
history left once the task is gone (`NoOrphanHistory`, Astra's `orphan_live_checkpoints`), no
budget outliving its owner (`NoOrphanBudget`, `orphan_owned_budgets`), the pin naming the owner's
bucket (`PinFollowsTask`), a descendant finding its root's tree budget (`TreeHeld`),
`HistoryOnce`, `MarkedStaysGone`; `RetireCursorLive` checks that every bucket goes in every fair
behaviour (`AllRetired`), so no pin holds one for ever. Broken variants caught: round 4's gate
counting a marked task as neither kept nor pending (`R4Exclusion` → `NoOrphanHistory`: the
cursor's batch marks the task with a live row left, the bucket retires and detaches, 4 states:
Astra's trace), round 4's gate without the owner's pin (`NoPin` → `NoOrphanBudget`: Astra's
second trace) and a keep-move leaving the pin behind (`KeepLeavesPin` → `NoOrphanBudget`, the
destination retiring with the owner). Its eight witnesses are reached: a marked task with live
history, such a task drained by the cursor and its bucket gone after, an owner's budget pin alone
holding its bucket, an owner deleted over batches, a kept owner moved with its pin, a root kept
by a descendant then deleted, a resumed owner finishing again with its pin, and a task without
a budget going with its bucket after job 72 moved its pending rows.

**Round 6 (Astra's B1-R5).** The retiring is two steps (P2, step 4): a statement that locks the
bucket's row, then a later one that checks every pin on a fresh snapshot and retires or refuses,
releasing the lock. Every writer that updates the bucket's row (the keep-move out of it, a batch
out of `history_from`, Resume) waits while a retiring holds it, and the newest bucket seals only
once no live task may finish into it, after which nothing finishes or keep-moves into it (19,728
states; `RetireCursorLive` still checks `AllRetired`, with strong fairness for job 72 and the
keep-move, which a refused retiring's lock disables for a step). Broken variant caught:
`OneStatement`, round 5's single statement deciding on a snapshot taken before its lock, with
round 5's late budget committing between the two, violates `NoOrphanBudget` in 5 states with
Astra's trace: the snapshot sees `b2` free, the late budget pins `b2` and commits, the statement
locks the row and retires `b2`, the detach takes the task and leaves its budget. Two controls
pass: `LateLocked`, the late writer kept with the lock-then-check order (27,368 states), and
`StaleNoLate`, round 5's single statement with only the writers round 6 keeps (29,460 states), so
the late budget was the only writer the single statement missed and the two statements are
defence in depth. New witnesses: a retiring holding the row while a pin names the bucket
(`NeverLockedWithPin`), and, in `LateLocked`, a retiring holding the row of the bucket the late
budget pinned (`NeverLateRefused`).
On PostgreSQL 17.11 (`/tmp/e17d6/e17d6_probe.py`, a hand translation; Astra's advisory-lock pause
after the retiring statement's snapshot, before its lock): round 5's gate and late writer still
retire and leave one orphaned budget and one stranded pin (the control); round 6's late writer is
refused and the bucket retires with no orphan; round 5's late writer against round 6's two
statements gives `locked: [[2]], retired: []`; a keep-move out of the bucket committing in the
pause is seen by the second statement (`retired: []`), and the bucket retires once the batches
have drained `history_from`, the task, its two history rows and its pin all in the destination;
round 5's single statement on that schedule refuses too, on the keep its snapshot saw; a keep-move
and a Resume arriving while the retiring holds the row wait for it, the keep-move proceeding after
a refusal and Resume answering `not_found` after a retirement. *The build's test* (P2, step 4):
the same pause in `tick`'s retiring, with a keep-move out of the bucket and a Resume committing
in it and waiting behind its lock, and an enqueue repeated with a `budgets` option for a finished
task (B, "The handoff to E22's Engine C"), each ending with no orphaned task, history, budget or
pin.

### P4. The migration loop

Modelled: [`specs/MigrationLoop.tla`](../../specs/MigrationLoop.tla), checked by
`scripts/check-tla.sh --module MigrationLoop`. A session-level advisory lock serializes migrators,
and every engine call checks it; a `tx` step commits with its record, in the transaction
`migrate_begin` marked as the step's, and a report in a later transaction is refused; a `nontx` step commits
`started`, runs, then commits `done` only if its postcondition holds, and stays started until then
or until a cleanup that undoes it is reported; for a started step `migrate_next` reads the
postcondition, and otherwise hands out the cleanup (when `cleanup_if` holds), which is itself an
interruptible action; after an undoing cleanup the postcondition is read again before the
statement goes out, and a completing cleanup must leave it true. Two clients race for the lock,
and either may crash, or fail with an error it retries through `migrate_next`, at any point; a
client may also report a tx step after its transaction rolled back, in a new one (review R3).
The third step is a batch: each run that changes rows is reported `again` and commits, and the
client begins the step again at once; every report converges the privileges in its own transaction
(Astra's E17 B2), the batch's first run creating a function; a batch run may also, as a fault
bounded with the others, give an object of the schemas away or write a cluster-wide catalog (a
membership in round 6; since round 7 it stands for any of the eight the cluster check reads), which
the report refuses (the owner and cluster checks), rolling the step back; and a client counts its failed
attempts in a row, sets the count back at every committed report, `again` included, and stops when
the `MaxErrors`-th fails (Astra's E17 S1).

Invariants: a `nontx` statement begins only where no earlier run left anything (`CleanStart`: never
twice without its cleanup in between, nor after its effect is in place); no two clients run steps
at once (`MutualExclusion`); a step is done only with its effect in place, in order
(`DoneInPlace`), and when the migration is recorded applied every step's effect is in place, the
batch committed once for each of its runs (`AppliedOnce`); no committed step leaves a function
callable beyond its roles (`NoOpenFunction`), nor an object of the schemas owned by another role or
a cluster-wide catalog written (`RoleMapExact`); a client stops on retried errors only once `MaxErrors`
attempts in a row have failed since its last committed report (`RetryStop`); with crashes bounded
the migration is applied (`EventuallyApplied`). The model has one migration of an undone step
(`CREATE INDEX CONCURRENTLY`), a completed one (`DETACH ... CONCURRENTLY`) and a batch of 2 runs
that change rows; with 2 clients, 3 runs each, 3 faults in all and `MaxErrors` = 2 it has 42,129
states, and reaches an interrupted cleanup, both kinds of cleanup, a skipped one, a race, a stray
report, a retried error after an `again` that the client goes on from, and a run that gave an
object away before its report. It doesn't model the two keys or a lock taken in part, roles beyond
that function, that object and that write, the gate's counts, bundle validation, adoption, dry runs,
snapshots or isolation levels (each call reads the state as it is, as at READ COMMITTED, the only
level the loop runs at since round 7), protocol ranges or timing (specs/README.md). Round 7 changed
only the model's comments, and its 20 checks ran again as expected. Broken variants TLC catches: the cleanup handed out with
`started` cleared, so a client killed during it leaves the statement to be handed out again without
its cleanup (the prototype, review F3; `CleanStart`); the statement handed out after a cleanup
without the postcondition read again (F3's `DETACH`; `CleanStart`); a failed statement retried in
place (`CleanStart`); no lock (`MutualExclusion`); a completing cleanup handed out without
`cleanup_if`, so FINALIZE fails on every run (`EventuallyApplied`); a tx step's report taken
outside the transaction `migrate_begin` marked, as the first build's timing check took one after
`BEGIN` (`DoneInPlace`); privileges converged only by `migration_finish` (round 4; `NoOpenFunction`);
the client's count reset only when a step is done (round 4's reference client; `RetryStop`); owners
checked only by a report that changed privileges, and memberships not at all (round 5;
`RoleMapExact`, each).

## Decisions

### Decided (epics/STATUS.md, "E17's design, decided after its review")

- **The migration mechanism of A** (ADR 0009, accepted and built), lock keys 70 to 72 (70 the
  migration lock, 71 the maintainer, 72 the history mover), the contract section "Upgrades and
  history (E17)", and the ADR numbers 0009 and 0010.
- **The layout is L2** (ADR 0010), with the review's blockers fixed in P1 and P2 (F1, F2, F4, F5),
  moves bounded by bytes (F6: 1 MiB and 500 rows in the final transition, 8 MiB a later batch, a
  kept task moved once), and reads under a lease off the partitions, a partition cap (round 3:
  from a read's full lock footprint, no fast-path promise; open item 3) and the read benchmark in
  E17's Done-when as the acceptance (F7, S1). Not L3; revisit if lock-manager waits pass
  about 10% of active time on 15 to 17 at the target concurrency, or if E22's histories average over
  100 MiB a task.
- **Decision 3, revised:** `tick` creates partitions ahead and drops detached ones; the owner's
  maintainer only detaches; without it, buckets are emptied row by row with emptied marks and a
  cursor; `history_status()` reports a missing maintainer (F8; B, "Where the drop runs").
- **Retention fixed when a task finishes** (`expire_at`), built in 0.1's layout; the reservation
  follows its task's bucket; `purge` for early removal. Under L2, round 2 had deletion up to one
  global bucket width late; round 3 (Astra's B3, its fix as decided in the brief) keeps partition
  drops for wholly expired buckets and adds the row-delete cursor for tasks whose bucket would go
  more than their queue's own width late, so each queue's retention holds to its own width (B, C).
- **The upgrade CI job** of E, from the beta's first run.
- **TLA+:** P1 to P3 before the layout merges (now modelled: `specs/TaskMove.tla`,
  `specs/BucketRetire.tla`), P4 with the machinery (built).
- **Two branches** (decision 7): the machinery (built) and the layout, which runs alone over the
  engine-core and E06 files (D, "The layout's build").
- **0.1's scope** (decision 12): the machinery, the Python SDK's loop, today's layout with
  `expire_at`; L2 lands in the beta as the worked migration from 0.1 (D).

### Open, for the coordinator

1. **The contract release.** The beta expands; the contract (dropping 0.1's branches and
   `tasks_expire`) needs 0.1's finished tasks gone, which takes up to the longest `retention_ms`
   unless the beta's optional batch step runs, so it ships in the release after the beta (D).
   *Recommended: adopt.*
2. **The engine executes `tick`'s composed DDL** (`CREATE TABLE (LIKE ...)`, `ATTACH PARTITION`,
   `DROP TABLE` of a detached partition), built from a bucket's id and bounds only: ADR 0002's second
   exception after the role map's grant helper, allow-listed by name in `check-sql` (review F12).
   The maintainer's detach stays composed by the engine and executed by the client. *Recommended:
   adopt.*
3. **The partition cap from a read's full lock footprint (round 3, S1; round 4, S1-R3):** the
   largest P with `F0 + 3P ≤ max_locks_per_transaction − 16` over every hot read path, history
   reads and every index included, F0 = 29 for `wait_results`, the widest measured (round 3's
   `23 + 4P` for `task(id)` left out `history_from`'s index and the history reads), so 6 at the
   default on every version, 27 at 128 and 49 at 192, kept there by moving the due list and the
   moves under way to side tables, keeping an overflow task's history live and naming the
   partitions a history read reads; operator reads (`task_detail`, the dashboards) above it at any
   P; no promise of fast-path residency on any version, and the
   16- and 32-reader benchmark on 17 and 18 as the acceptance (lock-manager waits under about 10%
   of active time). 18 no longer gets a larger cap of its own (round 2's 28 assumed one fast-path
   array). A 90-day retention then needs 23-day buckets at the default, and a 1-day queue beside
   it pays in row deletes, not lateness (B3). *Recommended: adopt, with the operator docs advising
   a larger `max_locks_per_transaction` for installs with long retentions beside short ones.*
4. **F9's check (B2, round 3):** a deferred constraint trigger, `tasks_final_moved`, in place of
   `CHECK (state not in final)`, which every final transition would fail; it refuses only a row
   still final at its check, and every finishing path sets it `DEFERRED` itself, so a Finish and a
   Resume in one transaction, or a caller's `SET CONSTRAINTS ALL IMMEDIATE`, pass. It costs one
   probe by id at the commit of each final transition and a `SET CONSTRAINTS` per transition (P1).
   The alternative, no final state ever written into `ripresa.tasks` and a `NOT VALID` plain
   `CHECK`, would move every trigger on the final `UPDATE` (E06, E07, flow control, E18) to the
   finished tables. *Recommended: adopt.*
5. **E18's handoff (round 3):** the final transition counted at the final `UPDATE` with its
   provenance, as built; the move's delete skipped by the existing `WHEN` clause on a final row;
   Resume's reinsertion skipped by a `WHEN` clause on an inserted final row, which only Resume
   writes; the update to `ready` counted as the resume. No trigger on the finished tables, and no
   count that depends on the marker (P1, "E18's handoff"; observability.md 2.1). *Recommended: put
   it on E18's round 1a checklist now.*
6. **The barrier waits for any long transaction in the cluster**, as E11's drains do (P2, "Where the
   barriers run"); `history_status()` names the holder. *Recommended: accept for 1.0, as for E11.*
7. **Vacuum settings and guidance** of F into the install and the operator docs (E21), with E18
   exporting the oldest snapshot's age and the queues' completion rates for F's alert rule (review
   F14). *Recommended: adopt; measure early freezing of finished partitions in the build.*
8. **A queue may opt out of the row-delete cursor** (round 3, new). B3's cursor deletes a
   short-retention queue's tasks row by row when a long-retention queue widens the buckets: about
   96% of a 1-day queue's tasks beside a 90-day one at the default cap, at L1's per-task cost. A
   queue option (`put_queue`, say `retention_exact = false`) would let such a queue's tasks go
   with their bucket instead, up to the global width late, at no row-delete cost. *Recommended:
   not for the beta; exact by default, revisit with the beta's first operator reports, and
   document a larger `max_locks_per_transaction` as the first remedy.*
9. **E17's epic text** says finished tasks are "retained by dropping partitions, not deleting
   rows" (`epics/E17-schema-upgrades-and-retention.md:33`); B3 adds bounded row deletes for
   short-retention tasks inside a wider bucket. *Recommended: the coordinator amends the line to
   "by dropping partitions, and row by row only for tasks a wider bucket would keep past their
   queue's own width".*
10. **The cap is the same on every version** (S1): round 2's larger cap on 18 assumed one
    fast-path array; with 18's hashed groups no count guarantees residency, so 18 keeps 6 at the
    default like 15 to 17 until the benchmark says more partitions cost nothing there.
    *Recommended: adopt, and let the 18 benchmark propose a larger cap if its lock-manager waits
    stay far under 10% at 28 partitions.*
11. **Budget-owning tasks leave by the row-delete cursor** (round 4, E22's tables). `ripresa.budgets`
    stays unpartitioned (a tree budget is reserved against by other tasks), so a task owning a
    `task` or `tree` budget is `row_delete` and pays L1's per-task delete instead of leaving with
    its bucket. The alternative, a `task` budget as a `head` member (moved with the task, dropped
    with its bucket) and only roots with tree budgets row-deleted, saves that delete for most
    budgeted tasks at the cost of a sixth E22 member and a budget row in two places for
    `budget_reserve` to find. *Recommended: row-delete for the beta (simple, correct, and the cost
    is measured by E22's agent benchmark); revisit if budgeted tasks dominate an install's
    finished tasks.* Round 5 (B2-R4) adds the owner's pin (B, "The owner's pin"): a bucket
    holding owners retires only after the cursor has deleted them, so its drop trails the
    cursor's backlog; the `head` alternative would also lift that wait for task budgets.
