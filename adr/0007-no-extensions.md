# ADR 0007 · No extensions

**Status:** proposed, for acceptance at the E02 review · **Date:** 2026-10-28 · **Epic:** E02

## Context

Managed PostgreSQL services each allow a different list of extensions, and some allow none beyond a few. Extensions also need superuser or provider support to install, and their versions drift between environments. Useful candidates (`pg_cron` for maintenance, `pgmq`, `uuid-ossp`, `pg_partman`) would each make Ripresa unusable somewhere.

## Decision

Ripresa's engine requires no extension: plain SQL and PL/pgSQL on PostgreSQL 16 and later, installed by running its files in one transaction. An optional integration may use an extension when it is present, but nothing correctness depends on may require one.

## Consequences

- Ripresa installs anywhere PostgreSQL 16+ runs, with the privileges of an ordinary database owner.
- Ripresa implements what an extension would have given it: `ripresa.uuidv7()` (ADR 0005), and maintenance through `tick` called by workers instead of a scheduler inside the database. Maintenance therefore runs only while some worker calls `tick` (contract §6 step 3); a deployment with no workers has no maintenance, and nothing is due to anyone either.
- No background worker inside PostgreSQL: anything periodic is driven from outside.
