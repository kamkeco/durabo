# ADR 0002 · PL/pgSQL and SQL functions with static SQL

**Status:** accepted at the E02 review (2026-10-28), with its corrections · **Date:** 2026-10-28 · **Epic:** E02

## Context

Design rule 1 puts the state machine in the database so that a worker in any language is complete (ADR 0008). Every claim, renewal and transition calls these functions. SQL built at run time with `EXECUTE` is planned on every call, is harder to check at installation and risks injection if a parameter is interpolated incorrectly. Shared tables (ADR 0001) let every queue use the same static statements.

## Decision

Every public function in `durabo_v1`, and every internal function on a hot path, is written in PL/pgSQL or SQL with static statements only. No dynamic SQL is ever built from parameters. One narrow exception, administrative and off every data path: the grant and revoke helper of the role map (`durabo.set_privilege` on `ws/notify-security`, E20), because `GRANT` and `REVOKE` take no parameters. It builds its statement only from text PostgreSQL produces from catalog OIDs (quoted object names), a privilege keyword checked against a fixed list for the object's kind, and an existing role's name quoted with `%I`; no word of it is text a client supplied, and the static SQL check allow-lists it by name. Nothing else may build SQL dynamically. Functions are `SECURITY DEFINER` with `SET search_path = pg_catalog, durabo, pg_temp`. Validation of the value profile happens inside these functions, before anything is locked or written.

## Consequences

- Plans are prepared once per session and cached; after a few executions PostgreSQL may switch to a generic plan, so hot queries must be written to plan well generically (no `LIMIT` expressions whose value matters to the plan, no JIT on claims), and E16 must watch for generic-plan regressions.
- The whole engine installs in one transaction. Installing checks less than it seems: PL/pgSQL parses a function's body at `CREATE FUNCTION`, but plans and checks its statements only when they first run, so a statement naming a missing table or column installs cleanly and fails at its first execution (the E02 review created such a function). Static SQL makes the statements checkable, not checked: E03's tests must execute every function and every branch that matters, and CI runs a static check of the SQL sources (no dynamic SQL, definer settings, `PUBLIC` grants: `scripts/check-sql.sh` on `ws/notify-security`).
- The logic can't be reused outside PostgreSQL, and heavy loops in PL/pgSQL are slow, so batch sizes are bounded (1,000 items) and maintenance runs in batches of 100 rows.
- Engine upgrades replace functions (`CREATE OR REPLACE`) inside a versioned schema; E17 owns migrations.
