# ADR 0009 · Migrations: the engine decides, a thin client executes

**Status:** accepted (the coordinator, after the E17 design review), built in `sql/durabo/970`–`974` · **Date:** 2026-10-29, revised 2026-10-30 · **Epic:** E17 · **Contract:** "Upgrades and history (E17)" · **Model:** `specs/MigrationLoop.tla`

## Context

From 0.1 on, every release must upgrade the previous one while workers run (E17, Done-when 1), from
the Python SDK, the TypeScript SDK and the CLI alike. Design rule 1 keeps logic in SQL, but the
statements that make an upgrade online can't run in SQL: `CREATE INDEX CONCURRENTLY`, `DROP INDEX
CONCURRENTLY` and `DETACH PARTITION ... CONCURRENTLY` are refused inside a transaction block, a
function or a procedure. An ordinary index build blocks writes while it runs. For example,
`earendil-works/absurd` at `3cfc64f10b0bef7ff159ec4e01a4ae76424c8d05` builds indexes on
existing queues this way (`sql/migrations/0.5.0-0.5.1.sql:200–217`). Durabo's original installer
ran every file in one transaction, which ruled out online index builds during upgrades.

## Decision

- A migration is a list of steps in a bundle, JSON shipped byte for byte by every SDK and the CLI
  (the engine's is `sql/migrations/bundle.json`). A step is a statement with its kind (`tx`;
  `batch`, repeated until a run changes nothing; `check`, a query that must return a row; `nontx`,
  outside any transaction), the lock it takes and its lock budget, its timeout, and for `nontx` a
  postcondition, a cleanup, whether the cleanup undoes or completes the step, and optionally when
  the cleanup is needed (`cleanup_if`), from a fixed vocabulary the engine checks from the catalogs
  with every name schema-qualified in Durabo's two schemas.
- The engine keeps the migrations and their progress in `durabo.migrations` and
  `durabo.migration_steps`, checks every bundle strictly (format 1, no member it doesn't know), and
  requires every migration's checksum: the SHA-256 of the migration without its checksum, as
  `jsonb` text, which covers every member. It hands out one statement at a time with
  `migrate_next()` and never executes SQL text it is given.
- The client loop is the same everywhere and decides nothing: as the owner, holding the advisory
  keys `(lock_space, 70)` and `(lock_space, 71)` for its session, it runs each statement under the
  `lock_timeout` and `statement_timeout` it is handed and reports with `migrate_done` (in the step's
  own transaction when it has one, which `migrate_begin` marks as the step's, so a report anywhere
  else is refused, and which can't commit before the report: format 1 refuses a statement that
  ends its transaction, and `migrate_begin` arms a deferred constraint trigger that fails an early
  `COMMIT`), `migrate_started` before a `nontx` statement and
  `migrate_cleaned` after a cleanup. On `55P03`, `40001` and `40P01` it backs off and asks
  `migrate_next` again; it never reruns a statement on its own.
- A `nontx` step stays started until it is done or a cleanup that undoes it is reported. For a
  started step, `migrate_next` reads the postcondition (done if it holds), and otherwise hands out
  the cleanup, unless `cleanup_if` says the interruption left nothing to clean; a cleanup that
  completes the step must leave its postcondition true, and after one that undoes it the
  postcondition is read again before the statement goes out (the design review's F3: the
  prototype cleared `started` when it handed out the cleanup, and handed out the statement next
  without reading the postcondition, so a `DETACH` finished by `FINALIZE` was run again for ever,
  and a client killed during `DROP INDEX CONCURRENTLY` left a step that rebuilt over the invalid
  index).
- Only the owner migrates: every `migrate_*` function checks `current_user` against the owner of
  `durabo`, and every one that changes something checks that its session holds the lock. Every
  migration ends with `migration_finish()`, the install's lock-down, as its last step, which the
  engine requires: PUBLIC revoked, the stored role mapping converged onto the role map, the result
  asserted. Only the owner creates objects in the schemas while a migration runs: `migrate_lock`,
  every report and `migration_finish` refuse while another role, PUBLIC included, holds `CREATE` on
  either, and conditions count only the owner's objects.
- No committed step leaves a function callable beyond its roles (Astra's E17 B2): every report
  (`migrate_done`, a batch's `again` included, and `migrate_cleaned`) converges the privileges on
  Durabo's objects to the role map and asserts them in the step's own transaction, after taking
  `configure_grants`' lock within the step's `lock_timeout`. PostgreSQL gives PUBLIC `EXECUTE` on a
  new function and the database-wide default stays the operator's choice (a schema's default
  privileges can't take it away), so without this a function would be callable by every mapped
  role from its step's commit to the finish, and for good after a crash between them. A nontx
  statement or cleanup commits before its report, so format 1 allows there only one statement of
  `CREATE [UNIQUE] INDEX CONCURRENTLY`, `DROP INDEX CONCURRENTLY`, `REINDEX ... CONCURRENTLY` (in a
  cleanup only: as a statement its postcondition would hold before it ran, so it would never run) or
  `ALTER TABLE ... DETACH PARTITION ... CONCURRENTLY` or `FINALIZE`, read with the lexer that finds
  transaction control, and `migrate_next` hands one out only where `standard_conforming_strings` is
  on. Converging cost a report about a thousand buffers, half again a 500-row batch run, so a
  batch's `again` report converges only when its transaction's own row counts show a write to the
  catalogs or the role map, subtransactions included; where the owner could turn `track_counts`
  off, every report converges. A converging report also refuses (`42501`) a step that left an
  object in the schemas owned by another role, or whose transaction wrote a cluster-wide catalog
  after `migrate_begin` (roles, memberships, role and database settings, tablespaces, parameter
  privileges, databases, and comments and labels on them; round 6 had memberships alone): they are
  the operator's, and a release never changes them. So the database after every committed step
  matches the role map exactly (round 6). `migrate_begin`
  refuses (`55000`) where `track_counts` is off, since nothing would count the step's writes.
- A step whose lock conflicts with writes runs with `lock_timeout` = its budget, at least 1 ms; a
  `CONCURRENTLY` step has none.
- The install records itself as the bundle's base migration. Clients install no machinery: a later
  machinery ships as a migration's steps, under their checksum and lock budgets, and keeps every
  call. An install from before E17 is adopted by running `970`–`974` on it once, as the owner;
  `migrate_adopt` then records it as the base only if it is the install the base describes (its
  protocol, and the base's `adopt.requires`).
- `protocol_range().max` rises with the migration that adds a protocol version; `min` stays 1 for
  all of 1.x. An SDK picks the highest version both sides support and stops at once, naming both
  ranges, when there is none.
- 1.x adds functions, options and internals; it never removes or changes what a `durabo_v1`
  signature means or returns. Every 1.x migration is a compatible one (contract, "What 1.x may
  change"): new functions and optional option keys; no changed signatures, result columns or
  result types; no new value in a set an SDK decodes strictly; `protocol_range()`'s minimum fixed;
  storage changes that are new tables, nullable or defaulted columns, concurrent indexes, batched
  backfills and declared contractions only; run online under the lock budgets.
- Expand, then contract a release later (round 9, the coordinator's decision): a 1.x migration may
  drop a table, column, index or function in `durabo`, never `durabo_v1`, when no function of
  the release before it reads or writes it, as a catalog-only step within its lock budget. The
  release declares each drop in `sql/migrations/contractions.json` (the object, and the release
  that stopped using it), outside the bundle, whose format 1 members are exact; the release build's
  `compat` check verifies it against the previous release's functions.

### Who may hold the lock

A role that isn't the owner can take the migration lock's advisory key and hold it: the client
names the session that holds it and says what to do, rather than the engine preventing it. Taken
by `migrate_lock()`, which never waits, the answer names the holder's pid, role, application and
statement as far as `pg_stat_activity` shows them; for a session of the owner (a lingering client,
another migration, a maintenance pass) it advises waiting, ending it, or taking over (the owner may
end its own sessions, and `migrate_lock(true)` does, waiting at most about 1 s for the session to
go and answering `held` if it hasn't, so the client's deadline decides); for any other role's
session, that it isn't a migrator and that its own role, a superuser or a member of
`pg_signal_backend` can end it.

`pg_stat_activity` names a session by its login role, never the role it set, and
`pg_terminate_backend` checks the caller's current role against that login role. So a client that
logs in as a member of the owner and sets its role to the owner (where the owner can't log in) is
named by its login role, and after `SET ROLE` it can't end its own stuck predecessor (the design
review of the machinery, R1). `migrate_lock` calls such a holder, whose login role is a member of
the owner, likely a migration client, and says that its login role itself (connected without `SET
ROLE`), a superuser or a member of `pg_signal_backend` can end it. Takeover of it runs on the
client: when the holder logged in as the same role as the caller, `migrate_lock(true)` answers
`held by your login role`, and the client goes back to its login role (`SET ROLE NONE`), ends that
session, waits until it is gone, sets its role to the owner again and asks again. The engine never
changes role and stays free of `SECURITY DEFINER`, and takeover never ends another login role's
session: a deployment whose migrators log in as different roles ends a stuck one by hand.

Why not prevent it: PostgreSQL has no session-level lock a privilege guards. Advisory locks need
none, and revoking `pg_advisory_lock` and its kin from PUBLIC takes a superuser and breaks every
other user of advisory locks in the database. Locks that a privilege does guard (a row or a table
in `durabo`) last only as long as a transaction, which a `nontx` step can't run inside, and holding
one on a second connection would hold a transaction open across every `CREATE INDEX
CONCURRENTLY`. A key known only to the owner shows in `pg_locks`, which every role reads, while the
owner holds it. And any role that can connect can stop a migration anyway by holding an old
snapshot, which `CREATE INDEX CONCURRENTLY` and `DETACH ... CONCURRENTLY` wait for: the remedy is
the same, to find the session and end it, so the client's job is to make that quick.

## Consequences

- A crash anywhere, a cleanup's included, leaves a state the next run resumes from; an interrupted
  `nontx` step is verified, or cleaned up and run again, and never run over what an earlier run
  left. TLC checks it (`MigrationLoop`), and catches the prototype's two F3 defects.
- No SDK can diverge from another on what a migration does; conformance runs one scenario on each.
- A dry run is the plan the engine would hand out, with locks, budgets and estimates.
- Fresh installs and migrated installs must stay identical: CI compares their schemas.
- Migrations need owner credentials, as installs do. Workers never get them.
- A migration a newer bundle registered and didn't finish can only be finished by that release's
  client; an older client stops rather than run steps it doesn't ship.
- A migration's checksum changes on a database that records it only through a release that vouches
  for the change: its corrected migration lists the recorded checksum in `replaces`, which its own
  checksum covers, and `migrate_load` accepts it only while the recorded migration isn't applied
  and every step done or started there is the same in the replacement; each replacement leaves a
  row in `durabo.migration_replacements`. This ships in format 1 and the 1.0 machinery because a
  repair path added later couldn't reach a database stuck behind a broken migration (the machinery
  is upgraded only by migrations, which run in order). An applied migration is never replaced: a
  release fixes it forward with a new migration. No operator edits the records by hand.
