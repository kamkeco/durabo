# ADR 0007 · No extensions

**Status:** accepted at the E02 review (2026-10-28), with its corrections · **Date:** 2026-10-28 · **Epic:** E02

## Context

Managed PostgreSQL services each allow a different list of extensions, and some allow none beyond a few. Extensions also need superuser or provider support to install, and their versions drift between environments. Useful candidates (`pg_cron` for maintenance, `pgmq`, `uuid-ossp`, `pg_partman`) would each make Ripresa unusable somewhere.

## Decision

Ripresa's engine requires no extension: plain SQL and PL/pgSQL, installed by running its files in one transaction. An optional integration may use an extension when it is present, but nothing correctness depends on may require one.

**Supported PostgreSQL versions** (a separate decision, by the coordinator, recorded here because it bounds the same portability promise): Ripresa supports each PostgreSQL major version until its upstream end of life, and drops it in the next Ripresa minor release after that date. **Ripresa 1.0 supports PostgreSQL 15 to 18.** PostgreSQL 14 reaches its upstream end of life on 12 November 2026, before 1.0 ships, so 1.0 never supports it and CI no longer tests it. The engine may use only features every supported major has. CI runs the whole e2e suite on each supported major (the matrix `['15', '16', '17', '18']` in `.github/workflows/ci.yml`, the one place the list changes), and every branch passes on all four before it merges; a test that needs a newer server feature, such as `pg_stat_get_backend_subxact` (16+), skips only that assertion on older servers. The installer refuses anything older than 15 (`sql/ripresa/000_schemas.sql`, lowered from 16 on `ws/engine-core` at 1e39f19).

## Consequences

- Ripresa installs on any supported PostgreSQL major, with the privileges of an ordinary database owner. Features of a newer major (PostgreSQL 18's built-in `uuidv7()`, say) wait until the oldest supported major has them, or are used only when present.
- Ripresa implements what an extension would have given it: `ripresa.uuidv7()` (ADR 0005), and maintenance through `tick` called by workers instead of a scheduler inside the database. Maintenance therefore runs only while some worker calls `tick` (contract §6 step 3); a deployment with no workers has no maintenance, and nothing is due to anyone either.
- No background worker inside PostgreSQL: anything periodic is driven from outside.
