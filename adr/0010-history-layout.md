# ADR 0010 · Finished tasks partitioned by expiry, dropped by the owner's maintenance loop

**Status:** proposed (E17 design round), changes required by its review: being revised on `ws/e17-design` (epics/STATUS.md, "E17's design, decided after its review") · **Date:** 2026-10-29 · **Epic:** E17 · **Supersedes:** the
retention part of [ADR 0006](0006-history-layout.md) (its last decision bullet); the rest of 0006
stands

## Context

ADR 0006 keeps every task in `ripresa.tasks` and deletes a finished task and its history row by
row once its queue's retention has passed. Measured on a model of that layout at 2M finished tasks
(docs/design/upgrades-and-history.md, B), removing one expired day of 250,000 tasks took 376 s and
1.8 GiB of WAL, its vacuum 42 s and 1.6 GiB more, and the next pass with nothing to delete read
3,114 buffers (12 ms at the median) until that vacuum ran; the real retention job reads 187 buffers
with nothing due on 10 queues, more with each queue. E17 asks for the active set kept apart,
finished tasks partitioned by completion time and retained by dropping partitions, and history
that goes with its task.

## Decision

- `ripresa.tasks` holds only tasks that aren't final, unpartitioned, with the partial indexes
  claims and `tick` use; attempts, checkpoints, waits, wait results and messages of those tasks stay
  in unpartitioned tables beside it.
- A task's final transition fixes `expire_at` = `finished_at` + its queue's retention and moves the
  task, with its history, into tables partitioned by range of `expire_at`, in the same transaction
  under the task's row lock. Histories longer than one batch's bound move after the transition, in
  bounded batches.
- Readers look a task up in one statement over both places, so a task that moves is found exactly
  once.
- An expired partition is removed by `DETACH PARTITION ... CONCURRENTLY` and `DROP TABLE`, run by the
  owner's maintenance loop (the migration client's twin: the engine composes each statement from
  its own bookkeeping, the client executes it), never by `tick`, which runs inside its caller's
  transaction and holds no owner privilege. Partitions are created ahead the same way.
- Before a partition goes, every task in it that E06's keep rule may still need is moved to a
  later partition. When no maintenance loop runs, `tick` falls back to deleting expired rows in
  bounded batches.

## Consequences

- Claims, renewals and transitions of live tasks touch a table the size of the live set.
- Removing a day of history costs milliseconds and kilobytes of WAL, and a retention pass with
  nothing to do is one probe of a small table, whatever the history's size.
- A final transition costs in proportion to the task's history (a task with 50 checkpoints moves 50
  rows), and a finished task read by id probes every live partition.
- Retention policies are fixed when a task finishes: a change applies to tasks finishing afterwards.
- Partition maintenance needs owner credentials in a process of the deployment's (the CLI, or a
  worker given them); without it retention still works, row by row.
