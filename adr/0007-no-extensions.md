# ADR 0007 · No extensions

**Status:** accepted at the E02 review (2026-10-28), with its corrections · **Date:** 2026-10-28 · **Epic:** E02

## Context

Managed PostgreSQL services each allow a different list of extensions, and some allow none beyond a few. Extensions also need superuser or provider support to install, and their versions drift between environments. Useful candidates (`pg_cron` for maintenance, `pgmq`, `uuid-ossp`, `pg_partman`) would each make Ripresa unusable somewhere.

## Decision

Ripresa's engine requires no extension: plain SQL and PL/pgSQL, installed by running its files in one transaction. An optional integration may use an extension when it is present, but nothing correctness depends on may require one.

**Supported PostgreSQL versions** (a separate decision, by the lead, recorded here because it bounds the same portability promise): Ripresa supports each PostgreSQL major version until its upstream end of life, and drops it in the first Ripresa minor release after that date. Today that is PostgreSQL 14 to 18; 14 reaches its end of life in November 2026 and is dropped after that. The engine may use only features every supported major has, and CI tests every one of them.

## Consequences

- Ripresa installs on any supported PostgreSQL major, with the privileges of an ordinary database owner. Features of a newer major (PostgreSQL 18's built-in `uuidv7()`, say) wait until the oldest supported major has them, or are used only when present.
- Ripresa implements what an extension would have given it: `ripresa.uuidv7()` (ADR 0005), and maintenance through `tick` called by workers instead of a scheduler inside the database. Maintenance therefore runs only while some worker calls `tick` (contract §6 step 3); a deployment with no workers has no maintenance, and nothing is due to anyone either.
- No background worker inside PostgreSQL: anything periodic is driven from outside.
