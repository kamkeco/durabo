# ADR 0009 · Migrations: the engine decides, a thin client executes

**Status:** proposed (E17 design round) · **Date:** 2026-10-29 · **Epic:** E17

## Context

From 0.1 on, every release must upgrade the previous one while workers run (E17, Done-when 1), from
the Python SDK, the TypeScript SDK and the CLI alike. Design rule 1 keeps logic in SQL, but the
statements that make an upgrade online can't run in SQL: `CREATE INDEX CONCURRENTLY`, `DROP INDEX
CONCURRENTLY` and `DETACH PARTITION ... CONCURRENTLY` are refused inside a transaction block, a
function or a procedure. Absurd's migrations build indexes in one transaction and block enqueues
(research/opus-report.md, #115). Today's install runs every file in one transaction and has no
upgrade path at all.

## Decision

- A migration is a list of steps in a bundle, JSON shipped byte for byte by every SDK and the CLI.
  A step is a statement with its kind (`tx`, `nontx` outside any transaction, `batch` repeated until
  it changes nothing, `check`), the lock it takes and its lock budget, its timeout, and for `nontx`
  a postcondition and a cleanup from a fixed vocabulary the engine checks from the catalogs.
- The engine keeps the migrations and their progress in `ripresa.migrations` and
  `ripresa.migration_steps`, checksums each migration (SHA-256 of its `jsonb` text), and hands out
  the next step with `migrate_next()`; it never executes SQL text it is given.
- The client loop is the same everywhere and decides nothing: as the owner, holding the advisory
  lock `(lock_space, 70)` for its session, it runs each statement under the `lock_timeout` and
  `statement_timeout` it is handed, reports with `migrate_done` (in the step's own transaction when
  it has one), backs off and retries on `55P03`, `40001` and `40P01`.
- Only the owner migrates. Every migration ends with `migration_finish()`, the install's lock-down:
  PUBLIC revoked, the stored role mapping converged onto the role map, the result asserted.
- A step whose lock conflicts with writes runs with `lock_timeout` = its budget; a `CONCURRENTLY`
  step has none.
- `protocol_range().max` rises with the migration that adds a protocol version; `min` stays 1 for
  all of 1.x. An SDK picks the highest version both sides support and stops at once, naming both
  ranges, when there is none.
- 1.x adds functions, options and internals; it never removes or changes what a `ripresa_v1`
  signature means or returns. Internal changes go through expand and contract.

## Consequences

- A crash anywhere leaves a state the next run resumes from; an interrupted `nontx` step is
  verified, or cleaned up and run again.
- No SDK can diverge from another on what a migration does; conformance runs one scenario on each.
- A dry run is the plan the engine would hand out, with locks, budgets and estimates.
- Fresh installs and migrated installs must stay identical: CI compares their schemas.
- Migrations need owner credentials, as installs do. Workers never get them.
