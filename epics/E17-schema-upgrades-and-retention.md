# E17 · Schema upgrades and retention

**Size:** L · **Wave:** 2 · **Depends on:** [E03](E03-task-lifecycle-and-fenced-leases.md), [E05](E05-maintenance-off-the-hot-path.md)

## Goal

Upgrading Ripresa, and keeping its history under control, never takes the system down, never blocks writes for long, and never needs a paid tool.

## Why

- Absurd's migrations ([Opus report](../research/opus-report.md), §b):
  - they build indexes without `CONCURRENTLY`, for every queue in one transaction, blocking spawns (#115, unanswered);
  - its partitioned retention still deletes row by row;
  - cleanup costs 40–54 ms with nothing to delete (#145).
- DBOS keeps retention in its commercial Conductor, and one policy applies to every application sharing a system database ([Astra report](../research/astra-report.md), §4).
- Astra recommends treating retention and upgrades as safety features ([Astra report](../research/astra-report.md), §5 item 6).

## Scope

- **One migration behaviour for every SDK and the CLI:**
  - checksummed, run under an advisory lock, and resumable;
  - each migration declares how long it may hold locks;
  - indexes are built `CONCURRENTLY` outside transactions;
  - incompatible changes go through expand and contract.
- **A versioned SQL API:**
  - public functions live in `ripresa_v1`;
  - SDKs negotiate a supported protocol range, and refuse an incompatible schema with a clear message;
  - old function signatures stay for all of 1.x.
- **Mixed versions:** workers on any 1.x SDK work against any newer 1.x schema.
- **Dry runs** that show what a migration will do, which locks it takes, and roughly how long it lasts.
- **History layout:**
  - active and finished tasks are kept apart, so the active set stays small;
  - finished tasks are partitioned by when they expire and retained by dropping whole partitions; a task whose queue keeps it for less than a partition's width is deleted on time by a bounded cursor instead, so a short-retention queue beside a long one is never kept late ([design](../docs/design/upgrades-and-history.md), C);
  - checkpoints, messages and attempts go with their task.
- **Retention policies per queue** for finished tasks, idempotency keys, messages and schedule occurrences. They respect active waits and the links between parents and children.
- **Vacuum:** autovacuum settings for the busiest tables, and guidance on long-running snapshots, which Opus measured raising idle claim cost from 2.4 to 12.5 ms.

## Done when

- [ ] CI upgrades from every earlier release to the current code while a mixed-version fleet runs a workload. That's every 1.x from 1.0 on, and before 1.0, the previous minor. No task fails or runs twice, and no enqueue queues behind a step's lock request longer than the step's declared lock budget; a step that blocks writes is a catalog-only change, so it holds its lock for milliseconds.
- [ ] Removing a day of history is a partition drop, and a retention pass with nothing to delete costs under 1 ms with 10M finished tasks.
- [ ] An SDK connecting to an incompatible schema stops immediately, naming the versions it supports.
- [ ] The upgrade guide lists each migration's locks and duration from its dry run.
