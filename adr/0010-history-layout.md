# ADR 0010 · Finished tasks partitioned by expiry, created and dropped by `tick`, detached by the owner's maintenance loop

**Status:** proposed (E17): L2 decided after the first design round's review (epics/STATUS.md, "E17's design, decided after its review", decisions 2 and 3 as revised); the design passed GPT-6 Astra's focused review of round 6 on 2026-11-07, and is accepted once its build rounds merge; the layout is the beta's · **Date:** 2026-10-29 · **Epic:** E17 · **Supersedes:** the
retention part of [ADR 0006](0006-history-layout.md) (its last decision bullet); the rest of 0006
stands

## Context

ADR 0006 keeps every task in `ripresa.tasks` and deletes a finished task and its history row by
row once its queue's retention has passed. Measured on a model of that layout at 2M finished tasks
(see [history placement](../.ael/history.k)), removing one expired day of 250,000 tasks took 376 s and
1.8 GiB of WAL, its vacuum 42 s and 1.6 GiB more, and the next pass with nothing to delete read
3,114 buffers (12 ms at the median) until that vacuum ran; the real retention job reads 187 buffers
with nothing due on 10 queues, more with each queue. E17 asks for the active set kept apart,
finished tasks partitioned by completion time and retained by dropping partitions, and history
that goes with its task.

## Decision

- `ripresa.tasks` holds only tasks that aren't final, unpartitioned, with the partial indexes
  claims and `tick` use; attempts, checkpoints, waits, wait results and messages of those tasks stay
  in unpartitioned tables beside it.
- A task's final transition fixes `expire_at` = `finished_at` + its queue's retention (0.1 already
  stores it, in today's layout) and moves the task into tables partitioned by range of
  `expire_at`, in the same transaction under the task's row lock, with as much of its history as
  fits 1 MiB and 500 rows; `tick`'s job 72 moves the rest in batches of at most 8 MiB, each under
  the finished task's row lock. The move passes the retention guard by a transaction-local marker,
  and the foreign keys from the history tables to `ripresa.tasks` go.
- Readers look a finished task up in one statement over both places, so a task that moves is found
  exactly once. Reads under a lease read only the live tables.
- `tick` creates partitions a horizon ahead (`CREATE TABLE (LIKE ...)` and `ATTACH PARTITION`, SHARE
  UPDATE EXCLUSIVE on the parent) and drops partitions already detached, with statements the engine
  composes from a bucket's id and bounds only: `tick`'s entry points run as the owner. The owner's
  maintenance loop (the migration client's twin, outside any transaction) only detaches an expired
  partition, `DETACH PARTITION ... CONCURRENTLY` or `... FINALIZE`, once `ripresa.xact_barrier`
  shows no transaction can still route a task into it and no snapshot older than its last move out
  survives (see [bucket retirement](../.ael/history.k)).
- A bucket is sealed, then every task in it that E06's keep rule may still need is moved once to the
  newest partition, its idempotency reservation with it, before the partition goes. When no
  maintenance loop runs, `tick` empties expired partitions row by row in bounded batches, marking
  each emptied, and `history_status()` reports the missing maintainer.
- At most as many partitions a table as keep the widest hot read path's full lock footprint
  (every relation and every index a custom plan locks, every history read included: 29 + 3 a
  partition for `wait_results`, round 4) within `max_locks_per_transaction` less 16: 6 at the
  default, on every version. So the partitions carry only their id and `parent_id` indexes (the
  due list and the moves under way are side tables no read names), an overflow task's history
  stays in the live tables, and history reads name the partitions they read (round 4). No fast-path
  residency is promised on any version (18's slots are grouped by a hash of the relation); the
  16- and 32-reader benchmark on 17 and 18 is the acceptance, lock-manager waits under about 10%
  of active time. Buckets widen until the longest retention plus two buckets fits (round 3).
- 0.1 ships today's layout; this layout lands in the beta as an online migration from 0.1.

## Consequences

- Claims, renewals and transitions of live tasks touch a table the size of the live set.
- Removing a day of history costs milliseconds and kilobytes of WAL, and a retention pass with
  nothing to do is one probe of a small table, whatever the history's size.
- A final transition costs in proportion to the task's history up to its bound (1 MiB and 500
  rows), and moving a history doubles its WAL; a finished task read by id probes every live
  partition, so reads of finished tasks cost about twice L1's CPU, and most of their locks go to
  the shared lock table on a cold, custom-planned read (24 to 31 of 40 to 47 on 17 at six
  partitions; a long-lived session's generic plan of the lookup takes 17), which the benchmark
  measures.
- The move runs as triggers on the final `UPDATE` of `ripresa.tasks` (as built: the deferral of
  `tasks_final_moved` before it, the move as the last `AFTER ROW UPDATE` trigger by name), not as a
  call in each writer: every final transition, set-based or added later, moves its task after the
  other triggers on the update have seen it; the move's statements are generated static functions
  rebuilt at each install and upgrade, so it plans once a session and reads no catalog. Measured at
  the bench gate: a completion reads 81 buffers against 44 on 0.1's layout (a final `fail` 82
  against 46). Like any trigger it doesn't run for a superuser session with
  `session_replication_role = replica`, which leaves the final row in `ripresa.tasks` for E18's
  invariant M1 to report.
- Retention policies are fixed when a task finishes: a change applies to tasks finishing afterwards.
  The bucket width is global, set by the longest retention and the cap, so a task goes with its
  bucket only when that is within its own queue's width of its expiry; a task whose bucket ends
  later (a 1-day queue beside a 90-day one) is deleted row by row by a bounded cursor over a
  due list once its expiry passes (round 3), never past a row a transaction can still commit
  behind it: a fence settled by `xact_barrier`, which reads only what an ordinary owner sees,
  and a deferral each late final transition registers (round 4). Each queue's retention holds
  to its own width, and those deletes cost WAL, index deletes and vacuum in proportion to such
  tasks; a pass with nothing due reads at most 23 buffers at 10M finished tasks and no dead row.
- A task whose deletion spans batches is marked in the first (`deleting`) and is gone from then
  for Resume, `rerun`, keeps and moves (round 4), as `main`'s engine does since ws/tick-jobs
  round 4; never for its bucket's retirement, which waits while the task has history outside
  its bucket, until the cursor's batches have deleted it (round 5).
- A task owning a task or tree budget leaves by the cursor, and its bucket stays pinned (a
  `budget_owners` row, moved with a keep-move) until the cursor has deleted it with its budgets
  (round 5), so a bucket holding such tasks retires behind the cursor's backlog. Task and tree
  budgets exist only from their task's enqueue or spawn, never added to a final task, so the pin
  is written by the owner's own final transition (round 6).
- Retiring locks the bucket's row in one statement and checks every pin in a later statement of
  the same transaction, so a writer that commits before the lock is seen and one after it waits
  and is refused (round 6).
- Detaching needs owner credentials in a process of the deployment's (the CLI, or a worker given
  them); without it partitions are still created and retention still works, row by row, and the
  status function says so.
- A long transaction anywhere in the cluster delays a partition's seal and detach, as it delays
  E11's drains.
