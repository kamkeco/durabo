# ADR 0003 · The database clock is the only clock

**Status:** proposed, for acceptance at the E02 review · **Date:** 2026-10-28 · **Epic:** E02

## Context

Leases, retries, sleeps, deadlines and wait timeouts all compare times. If those times come from different hosts, clock skew becomes behaviour: with a worker clock 4 s fast, an Absurd sleep woke 3.9 s early. Workers also run on machines nobody controls (laptops, serverless functions, containers with no time sync).

## Decision

The engine takes every time from `ripresa.now()`: `statement_timestamp()`, unless the session sets `ripresa.fake_now`, which test databases use for virtual time. Engine logic never calls `now()` or `clock_timestamp()` (the exceptions are `uuidv7()` and `tick`'s own work budget). Workers never send their clock, except an absolute time the user asked for (`run_at`, a sleep's `wake_at`). An SDK's local deadline uses a monotonic clock, measured from when it sent its last successful renewal.

## Consequences

- One clock: timing guarantees are stated in it, and a test can drive it (E15).
- A jump of the database server's clock shifts timing: a forward jump expires leases and fires timers early, a backward one late ([failure model](../docs/spec/failure-model.md#clock-jumps)). Database hosts should slew, not step, their clocks.
- `statement_timestamp()` is fixed when the client's statement starts, so a call that waits for a lock checks expiry against the time it started waiting. Fencing doesn't depend on it: [`specs/LeaseFencing.tla`](../specs/LeaseFencing.tla) lets the clock test go either way once a lease has expired, and no stale write gets through.
- `ripresa.fake_now` is a session setting any caller can set; until it is restricted to test installations ([OI-8](../docs/spec/open-issues.md#oi-8--ripresafake_now-is-a-session-setting)), the API must stay restricted to trusted roles.
