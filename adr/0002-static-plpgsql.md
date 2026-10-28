# ADR 0002 · PL/pgSQL and SQL functions with static SQL

**Status:** proposed, for acceptance at the E02 review · **Date:** 2026-10-28 · **Epic:** E02

## Context

Design rule 1 puts the state machine in the database, so that a worker in any language is complete (ADR 0008). The functions that implement it run on every claim, renewal and transition. SQL built at run time with `EXECUTE` is planned on every call, can't be checked when it is installed, and is one mistake away from injection; Absurd needs it because its tables are per queue.

## Decision

Every public function in `ripresa_v1`, and every internal function on a hot path, is written in PL/pgSQL or SQL with static statements only. No dynamic SQL is ever built from parameters. Functions are `SECURITY DEFINER` with `SET search_path = pg_catalog, ripresa, pg_temp`. Validation of the value profile happens inside these functions, before anything is locked or written.

## Consequences

- Plans are prepared once per session and cached; after a few executions PostgreSQL may switch to a generic plan, so hot queries must be written to plan well generically (no `LIMIT` expressions whose value matters to the plan, no JIT on claims), and E16 must watch for generic-plan regressions.
- The whole engine installs in one transaction and every statement is checked at install time.
- The logic can't be reused outside PostgreSQL, and heavy loops in PL/pgSQL are slow, so batch sizes are bounded (1,000 items) and maintenance runs in batches of 100 rows.
- Engine upgrades replace functions (`CREATE OR REPLACE`) inside a versioned schema; E17 owns migrations.
