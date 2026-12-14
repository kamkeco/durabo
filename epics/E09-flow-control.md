# E09 · Flow control

**Size:** L · **Wave:** 2 · **Depends on:** [E04](E04-constant-cost-claims.md), [E05](E05-maintenance-off-the-hot-path.md)

## Goal

Limit how much runs at once, and how fast, per queue and per key. The limits are enforced atomically in SQL, so they hold across every worker, and they never slow claims down.

## Why

- Absurd has no flow control (#89). pgtask has priority and admission limits, but no concurrency or rate limits.
- DBOS computes its limits in `REPEATABLE READ` or `SERIALIZABLE` transactions with `NOWAIT`, and backs off for up to 120 s under contention ([Opus report](../research/opus-report.md), §b).
- Model API quotas, GPU slots, and keeping one customer's work from crowding out another's are what teams now buy durable execution for ([Opus report](../research/opus-report.md), P1-1 and P1-7).

## Scope

- **Concurrency limits** per queue and per key, for example one workflow per customer or ten calls at a time per model.
  - They're counted in slots, taken in the claim transaction.
  - Slots are freed on completion, failure, suspension or a lost lease; the reaper frees the last.
  - A setting per limit decides whether a sleeping or waiting task keeps its slot. By default it gives it up.
- **Rate limits** per key: token buckets on the database clock, refilled lazily. A task without a token waits for the refill time, rather than being retried.
- **Admission limits:** a queue can cap its outstanding tasks and reject further enqueues with a specific SQLSTATE, as backpressure.
- **No cost to claims:** tasks held back by a limit leave the ready structure ([E04](E04-constant-cost-claims.md)) and return when capacity frees. A full key with a million tasks behind it costs claims nothing.
- **Hot keys:** slot accounting that doesn't make every claim queue up on one row.
- **Visibility:** for each key, slots in use, its limit, and how many tasks are held back. `explain()` reports "held by key K, 10 of 10 in use" ([E18](E18-observability.md)).

## Not in this epic

- Weighted fair scheduling across keys, and debouncing or throttling enqueues. Both are 1.x candidates.

## Done when

- [x] Under randomised load with worker crashes ([E15](E15-fault-injection-workbench.md)), slots are never over-allocated and never stay leaked past one reaper pass, checked against the [E02](E02-specification.md) model.
- [ ] Claim p50 stays under 2 ms with a million tasks held behind one full key.
- [x] A limit of N per second holds within 1% over 10 minutes across 8 workers.
- [ ] Contention on a single hot key is measured and published in the performance envelope ([E16](E16-performance-envelope.md)).
