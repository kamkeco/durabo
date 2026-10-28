# E04 · Constant-cost claims

**Size:** L · **Wave:** 1 · **Depends on:** [E03](E03-task-lifecycle-and-fenced-leases.md). Design it together with [E09](E09-flow-control.md).

## Goal

A claim costs the same whether 10 or 10 million tasks are waiting, whatever their priorities, start times and handler versions.

## Why

- Absurd's claim took 0.8 ms on an empty queue and 54–82 ms at 100k pending. One partial index made its candidate query 2,500× faster ([Opus report](../research/opus-report.md), §b; re-run in the [pgtask report](../research/pgtask-report.md#1-claims-and-backlog)).
- pgtask's claim took 1.3 ms on an empty queue, 128 ms at 100k pending and 755 ms at 1M (2.4 s for a batch of 10). Three things caused it: a cutoff applied as a join filter, a `LIMIT` the planner couldn't see, and JIT compilation ([pgtask report §1](../research/pgtask-report.md#1-claims-and-backlog)).
- Three query changes and a planner setting brought pgtask to 1.9 ms at 1M. Tasks of versions no running worker serves still cost 50–190 ms per claim, because the claim index doesn't lead with task name and version.
- The idle path scaled the same way: pgtask's next-due query took 138 ms and its demand sampling 199 ms at 100k pending.

## Scope

- **A ready structure** whose head is always the next task a worker can run. It's keyed by queue, routing key (task name and handler version), priority and due time, so a claim never steps over work it can't take.
- **Priority with aging:** a waiting task's effective priority rises over time, so low-priority work can't starve. This uses the index, not a scan of the backlog.
- **Workers with many capabilities:** a worker can serve several queues and many (task, version) pairs. The cost grows with the number of capabilities, never with the backlog.
- **Batch claims** of up to N tasks, at the same cost per task.
- **Stable plans:** PL/pgSQL with static SQL, no `LIMIT` expressions and no JIT on the hot path. Plan tests fail CI when a hot-path plan changes shape.
- **A bounded idle path:** "when is the next task due" and "is anything claimable" are answered from index heads.
- **Room for flow control** ([E09](E09-flow-control.md)): tasks held back by a full concurrency key or an empty rate bucket leave the ready structure and return when capacity frees, so limits never make claims scan.

## Done when

- [ ] Claim p50 is under 2 ms and p99 under 10 ms at 0, 10k and 1M pending, on the reference environment ([E16](E16-performance-envelope.md)).
- [ ] The same holds for the backlog shapes in [`p1_claims.py`](../research/pgtask/p1_claims.py):
  - 1M pending tasks of a version no running worker serves;
  - 1M tasks due tomorrow;
  - 1M low-priority tasks behind high-priority ones.
- [ ] No hot-path plan contains a sequential scan, a sort or JIT at any backlog size in the test matrix, and a plan test guards it.
- [ ] A priority-0 task behind a continuous stream of priority-10 tasks is claimed within its configured aging bound.
