# ADR 0003 · The database clock is the only clock

**Status:** accepted at the E02 review (2026-10-28), with its corrections · **Date:** 2026-10-28 · **Epic:** E02

## Context

Leases, retries, sleeps, deadlines and wait timeouts all compare times. If those times come from different hosts, clock skew becomes behaviour: with a worker clock 4 s fast, an Absurd sleep woke 3.9 s early. Workers also run on machines nobody controls (laptops, serverless functions, containers with no time sync).

## Decision

The engine takes every time from the database server's clock, through two functions:

- `ripresa.fence_now()`: the current database time, sampled after the function has locked the row of the task it acts on. Every expiry check, every eligibility check, every newly computed lease expiry or due time, and every timestamp the engine records for a transition (an attempt's `started_at` and `ended_at`, a checkpoint's `created_at`, `finished_at`) comes from it. That is the rule; the engine core (`main`) builds it for every lease-owned call. Not yet for its claim, which stamps the attempt, lease and `started_at` with the statement's start (`ws/hot-path`'s claim samples after each row lock and returns the sample as `now`), nor for `enqueue`'s `run_at` (no task row to lock) or audit rows, which record the statement's start.
- `ripresa.now()`: `statement_timestamp()`, when the client's statement began. It is used only to select work (which rows a claim or a `tick` job looks at) and to report (`next_due_at`, the tick report).

On a test installation, created with the installer's test flag, both return `ripresa.fake_now` when a session sets it, for virtual time; on any other installation the setting is ignored (OI-8). Engine logic calls neither `now()` nor `clock_timestamp()` directly (the exceptions are `uuidv7()` and `tick`'s own work budget). Workers never send their clock, except an absolute time the user asked for (`run_at`, a sleep's `wake_at`). An SDK's local deadline uses a monotonic clock, measured from when it sent its last successful renewal.

## Consequences

- One clock: timing guarantees are stated in it, and a test can drive it (E15).
- A jump of the database server's clock shifts timing: a forward jump expires leases and fires timers early, a backward one late ([failure model](../docs/spec/failure-model.md#clock-jumps)). Database hosts should slew, not step, their clocks.
- Because `fence_now()` is sampled under the task's row lock, a call that waited for the lock checks expiry when it got it: a renewal or any other lease-owned call that waited past its lease's expiry fails rather than reviving it or writing under it, and a claim that samples after its lock (`ws/hot-path`) never hands out a lease that ran down while it waited. Transactions on one task take that lock one at a time, so on a monotonic clock their timestamps are in commit order, and the timestamp checks of invariants I2 and I4 are sound. A backward jump breaks that order and can make an expired, unreaped lease live again by the clock; fencing doesn't depend on the clock at all ([`specs/LeaseFencing.tla`](../specs/LeaseFencing.tla) checks it with backward jumps allowed).
- `ripresa.fake_now` moves the clock only on a test installation ([OI-8](../docs/spec/open-issues.md#oi-8--ripresafake_now-is-a-session-setting)); a production installation ignores it, so no caller can choose the engine's time.
