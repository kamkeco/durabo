# E07 · Push wake-ups

**Size:** M · **Wave:** 1 · **Depends on:** [E03](E03-task-lifecycle-and-fenced-leases.md)

## Goal

Ready work reaches a worker within milliseconds. LISTEN/NOTIFY is only a hint and polling is the safety net, and a poll-only mode works where no session connection is available.

## Why

- Absurd only polls: 141 ms mean and 265 ms p95 from enqueue to start at its default 0.25 s poll ([pgtask report §5](../research/pgtask-report.md#5-wakeups)). DBOS queues poll every second and back off to 120 s under contention ([Opus report](../research/opus-report.md), §b).
- pgtask's notifications got 7.6 ms mean. When its listener's socket went quiet, though, nothing noticed, and every task waited for the 30 s reconciliation poll: 25.7 s on average ([pgtask report §5](../research/pgtask-report.md#5-wakeups)).
- NOTIFY takes a cluster-wide lock at commit. That cost 8–40% of enqueue throughput in Opus's prototype and about 14% in pgtask. LISTEN also doesn't work through transaction pooling.

## Scope

- **Notifications without payloads,** coalesced to at most one per transaction per queue shard. They're sent on the transitions that make work claimable: an enqueue, a timer falling due, a wait resolving, and a slot freeing.
- **Sharded channels,** so a worker wakes only for its own queues, plus result channels for clients waiting on a result.
- **Listener health:** a regular round trip through NOTIFY detects a silent listener and reconnects it, and readiness checks report its state.
- **A safety poll** timed by the next due item from `tick` ([E05](E05-maintenance-off-the-hot-path.md)), never a blind fixed interval as the only path.
- **A poll-only mode** for deployments where every connection goes through transaction pooling (PgBouncer in transaction mode, RDS Proxy, Supavisor), with its latency documented.
- **A switch to turn notifications off** where their commit lock costs more than the latency is worth.

## Done when

- [ ] Enqueue-to-start and send-to-resume p99 are both under 20 ms on the reference environment ([E16](E16-performance-envelope.md)). pgtask measured 21 ms and 40 ms.
- [x] With the listener blackholed (the `silent` mode of [`p6_latency.py`](../research/pgtask/p6_latency.py)), latency recovers within two health-check intervals.
- [x] No work is missed when notifications are dropped, duplicated or reordered ([E15](E15-fault-injection-workbench.md)).
- [ ] Notifications cost under 10% of enqueue throughput with 8 producers.
- [x] Poll-only mode passes the full conformance suite behind PgBouncer in transaction mode.
