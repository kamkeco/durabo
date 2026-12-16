# E03 · Task lifecycle and fenced leases

**Size:** L · **Wave:** 1 · **Depends on:** [E02](E02-specification.md)

## Goal

The core of the engine, in SQL: tasks, attempts, leases with an epoch, and fenced transitions. A worker that has lost its lease can never change anything, and any worker can recover a dead worker's tasks without a coordinator.

## Why

- A five-second step can outlive a two-second lease. An old worker may still be running, or even blocked halfway through writing a checkpoint, when a new worker claims the task.
- A single value that a worker cannot decode can cost every task in its claim batch an attempt. Bound JSON nesting, retry counts and timestamps at enqueue, and check queue settings before using them in deadline arithmetic.

## Scope

- **Schema:** queues, tasks, attempts, leases, checkpoints and workers, in shared tables (the history layout is in [E17](E17-schema-upgrades-and-retention.md)). Every public function is `SECURITY DEFINER` with a fixed `search_path` from the start ([E20](E20-security.md)).
- **Queues:** create, configure, pause and resume.
- **Enqueue:** `enqueue` and `enqueue_many`, callable inside the application's own transaction, with:
  - typed options, `run_at`, priority, and headers for trace context;
  - idempotency keys scoped to a queue, whose reservation outlives the task's history by a set window.
- **The claim transition:** creates an attempt, mints a new lease epoch and returns everything the worker needs. The query that picks tasks is [E04](E04-constant-cost-claims.md).
- **Fenced transitions:** batch lease renewal, complete, fail, suspend, checkpoint and release at shutdown. Each checks task, attempt and epoch under the task's row lock, and returns a typed "lease lost" result.
- **Cheap lease renewals:** storage designed so renewals are HOT updates, for example by keeping the expiry out of every index. The running set is bounded by total worker concurrency, so the reaper can afford to scan it.
- **Retry policies** as typed, bounded columns: none, fixed, or exponential with jitter and a cap. Errors can be marked non-retryable. Only failures and lost leases use up attempts.
- **Deadlines** on the database clock:
  - time to start, run time and total time;
  - an optional progress deadline that fails an attempt making no durable progress for N seconds.
- **Cancellation:** pending, sleeping and waiting tasks cancel at once. A running task's lease holder sees the request at its next renewal.
- **A `quarantined` state** for tasks that can't be processed safely: detected nondeterminism, a payload the handler's codec rejects, or a row that makes maintenance fail. Quarantined tasks stay visible and an administrator can resume them, instead of burning attempts or blocking other work.
- **The value profile** from [E02](E02-specification.md), enforced in SQL whenever a value is written: JSON depth and size, numbers every SDK can represent, finite timestamps in range, and bounded strings. Every queue setting has bounds that keep the engine's arithmetic from overflowing.
- **Worker registry:** heartbeats, capabilities (task names and handler versions) and a draining flag.
- **Administrative transitions**, all audited ([E20](E20-security.md)): cancel, retry from the existing checkpoints, and rerun as a new task.
- **Results:** stored once, readable by producers, with their own retention.

## Not in this epic

- Choosing which task to claim ([E04](E04-constant-cost-claims.md)).
- Reaping, timers and cascades ([E05](E05-maintenance-off-the-hot-path.md)).
- Waits ([E06](E06-durable-waits-and-child-workflows.md)).

## Done when

- [x] Every transition in the E02 state machine is a `durabo_v1` function with the specified errors.
- [x] Every lease-owned function does nothing for a stale epoch, including when it races a takeover. The [fencing tests](../e2e/tests/engine/fencing.e2e.ts) force these races, including a checkpoint stalled on another session's uncommitted insert.
- [x] Property-based fuzzing of every public function's inputs finds no accepted value or setting that a claim, a transition or `tick` then fails to process.
- [x] At least 95% of lease renewals are HOT updates in the throughput benchmark.
- [x] A cancel request reaches the lease holder at its next renewal.
