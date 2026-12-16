# ADR 0001 · Shared tables, not tables per queue

**Status:** accepted at the E02 review (2026-10-28), with its corrections · **Date:** 2026-10-28 · **Epic:** E02

## Context

Giving each queue its own tables makes queue creation a DDL operation, with the associated privileges and locks. In [fault A12](../docs/spec/research-faults.md), 500 empty queues added about 14,000 catalogue rows. Choosing the table at run time also requires dynamic SQL, preventing the use of static statements on hot paths (ADR 0002).

## Decision

All queues share one set of tables: `durabo.tasks`, `durabo.leases`, `durabo.attempts`, `durabo.checkpoints`, `durabo.idempotency_keys`. The queue is a column. Queue settings are rows in `durabo.queues`, and creating a queue is an `INSERT` (it happens on first use). Hot paths are served by partial indexes that lead with the queue, such as the ready index (E04) `tasks_ready (queue, task, handler_version, claim_rank, run_at, id) WHERE state = 'ready'`, routing key first so a claim's cost follows the capabilities it serves, then the claim order (`claim_rank = greatest(run_at, enqueued_at) − priority × 1 s`, then `run_at`, then `id`).

## Consequences

- The catalogue stays the same size whatever the number of queues, no API call runs DDL, and every function can be static SQL.
- Cross-queue views, metrics and administration are plain queries.
- Queues share indexes, so one queue's backlog lives in the same B-trees as another's. Keeping claims constant-cost per queue is therefore an index-design problem (E04), and work no current worker can run must not slow claims for work it can.
- Per-queue physical separation (its own vacuum settings, tablespace or partition) is not available; partitioning, if E17 needs it, will be by time, not by queue.
- Per-queue access control has to be done in the API functions (E20), not with table grants.
