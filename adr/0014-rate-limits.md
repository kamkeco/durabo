# ADR 0014 · Rate limits: a GCRA bucket per queue and key, spent by every start, held tasks admitted on the bucket's due time

**Status:** proposed (E09): the design passed GPT-6 Astra's focused review of round 3 on 2026-11-07, and is accepted once its build rounds merge · **Date:** 2026-11-07 · **Epic:** E09

## Context

E09 promises rate limits per key, "token buckets on the database clock, refilled lazily", with a task that has no token waiting for the refill rather than being retried, and a Done-when of N a second holding within 1% over 10 minutes across 8 workers. Flow control's concurrency limits are built (slots as token rows, held tasks out of the ready structure, admission by frees and `tick`'s `flow` job, `specs/FlowSlots.tla`); rates must fit beside them without costing claims or queues that don't use them. The design is [docs/design/rate-limits.md](../docs/design/rate-limits.md).

## Decision

- **A bucket is one timestamp** (GCRA's theoretical arrival time, `numeric` microseconds) per shard, in `ripresa.flow_rates`, for the queue's own limit and each concurrency key's. Settings in `put_queue`: `rate_limit`, `rate_interval_ms` (default 1 s), `rate_burst` (default the limit), and the same `_per_key`; read from the queue's row when a claim starts, never copied into buckets, so `put_queue` never touches a bucket and changes them at every isolation level.
- **The claim spends the token**, in its transaction, after the slots, under the bucket row's lock (`FOR NO KEY UPDATE SKIP LOCKED`), at its fence time (`fence_now()` after the task's lock, ADR 0003: the time the attempt records as its start, not the statement's `ripresa.now()`). Every claim that makes an attempt spends one: retries, releases, lost leases, resumptions and continued runs included; a rolled-back claim spends none; nothing refunds.
- **A task without a token is held** (T20) and **admitted** (T21) by room (available tokens, clamped to `0..burst`, minus the rate-admitted tasks under the bucket not yet claimed), by the `flow` job at the bucket's due time (`held_due`, indexed, folded into `tick`'s `next_due_at`), by the claim that spends a token, and by the job's visit of limits holding tasks as the backstop. Enqueue holds a new task when one of its buckets shows `held_due`, without a lock.
- **Under two rate limits admission is joint** (design, section 3a): a held task is admitted only when the queue's bucket and its key's both have room, by an admitter holding both (shard 0 of each, queue's first, `SKIP LOCKED`), which sets `rate_admitted` and so charges both rooms at once. A held task waits on the first bucket that lacked room for it; the job moves a task whose holding bucket has room to the bucket that hasn't. No-overtaking parks only a task its rate buckets didn't admit; an admitted task is parked again only by a bucket without a token. A rate-admitted task waiting for a slot keeps its rate admission. Round 1's admission by one bucket let held tasks circulate between the two with no start (Astra's B1); `specs/FlowRatesJoint.tla` catches that rule and checks the joint one live.
- **The bucket row is the witness** at every level: READ COMMITTED decides from the version the lock returns; REPEATABLE READ and SERIALIZABLE get `40001` at the lock when it changed since the snapshot (slow on a busy bucket, never wrong; SDKs claim at READ COMMITTED). No share locks, so no MultiXacts.
- **A fast bucket is sharded:** `S = clamp(ceil(rate per second / 100), 1, min(8, burst))` GCRA rows, each `T·S` and a share of the burst, tried from a per-backend offset; `held_due` on shard 0.

## Consequences

- Debt (`tat − t`) and every comparison stay `numeric`, `T` rounded up at 12 decimals (so the bound holds for the exact rate); available tokens are clamped to `0..burst` before any integer conversion, so a raised rate or a backward clock step shows 0 tokens, never an overflow or a negative count.
- The guarantee: in any window `[a, b]` with unchanged settings, starts ≤ `(b − a)/T + burst`, for takes in lock order with any timestamps; a window spanning changes gets the sum of each regime's bound (a change may start a new burst) (proof in the design, section 7; `specs/FlowRates.tla` checks it, and catches an unlocked refill, an unspent retry and a stale snapshot). At N a second with burst N, 10 minutes allow at most 0.17% over.
- A queue without a rate pays nothing; a claim under one about 11 buffers; held tasks cost claims nothing; a rate hold, unlike a slot hold, has a due time, so an idle SDK ticks when the bucket refills.
- One row serialises a bucket's takes (about 1,000 a second under 8 claimers, 400 under 32, measured); shards remove that, at up to 8 probes for a take and a burst split eight ways.
- Retries and resumptions consume the rate. A workflow that sleeps often and calls a rate-limited API once puts the call in a child task on the rate-limited queue.
- A task held by enqueue while the job clears the due time waits for one round of the job's visit (the slots' `NeverStranded` bound), not for its due time.

## Alternatives rejected

A counter and refill time (two values, a fractional count); token rows (a row per token of the burst, non-HOT updates, rate lost to late claims); a sliding-window log (a slot limit with timed frees); reservations as `scheduled` tasks (spent at park, a burst of every overdue reservation after a `tick` outage); spending at admission (tokens without starts); copying settings into each key's bucket (a READ COMMITTED restriction for nothing); an `UPDATE` that waits for the bucket; refusing REPEATABLE READ.
