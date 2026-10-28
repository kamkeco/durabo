# E05 · Maintenance off the hot path

**Size:** M · **Wave:** 1 · **Depends on:** [E03](E03-task-lifecycle-and-fenced-leases.md)

## Goal

Everything driven by time runs in a bounded `tick` that any worker can run: lease reaping, timers, wait timeouts, deadlines, cancellation cascades, schedules and retention. It never runs inside a claim, and one bad row never stops the rest.

## Why

- Absurd runs its sweeps inside every claim, with no isolation between rows. One bad cancellation value broke every claim on its queue, and the sweep's cost grows with history ([Opus report](../research/opus-report.md), §b).
- pgtask moved lease recovery out of claims, but one row could still fail a whole pass ([pgtask report §4](../research/pgtask-report.md#4-one-bad-value)):
  - A task tree deeper than about 570 levels overflowed the stack in a recursive cancellation trigger. Lease recovery then failed on every pass for the whole queue.
  - One schedule that couldn't be decoded stopped every schedule in the database.

## Scope

- **`ripresa_v1.tick()`:** runs each maintenance job in bounded batches.
  - Each job runs under its own advisory lock, taken with `pg_try_advisory_xact_lock`, so concurrent workers share the work without waiting on each other.
  - It returns when the next item falls due, so workers sleep until then instead of polling on a fixed interval.
- **Jobs:**
  - reap expired leases, retrying or failing each task by its policy;
  - promote due timers: sleeps, delayed tasks and retries;
  - resolve wait timeouts ([E06](E06-durable-waits-and-child-workflows.md)) and enforce deadlines ([E03](E03-task-lifecycle-and-fenced-leases.md));
  - cascade cancellations through task trees;
  - free the flow-control slots of lost leases ([E09](E09-flow-control.md));
  - fire schedules ([E10](E10-schedules.md)) and run retention ([E17](E17-schema-upgrades-and-retention.md)).
- **Isolation per row:** an error on one row quarantines that row with the error recorded, and the batch carries on.
- **No recursion:** cascades walk task trees iteratively in bounded batches, so trees can be any depth or width.
- **Bounded cost:** finding due work is an index probe, and each pass touches at most its batch size.
- **Visibility:** for each job, its duration, rows processed, rows quarantined, and lag behind the oldest due item.

## Done when

- [ ] A row that makes its job fail (injected) is quarantined, and every other due row is processed in the same pass.
- [ ] Cancelling or completing the root of a 100,000-level task chain finishes, and so does reaping its expired lease.
- [ ] An idle `tick` costs under 1 ms with 1M pending and 1M finished tasks.
- [ ] Expired leases are recovered within the lease plus 1 s.
- [ ] Concurrent `tick` callers never process a row twice ([E15](E15-fault-injection-workbench.md)).
