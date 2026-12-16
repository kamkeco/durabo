# E07 · Push wake-ups

**Size:** M · **Wave:** 1 · **Depends on:** [E03](E03-task-lifecycle-and-fenced-leases.md)

## Goal

Ready work reaches a worker within milliseconds. LISTEN/NOTIFY is only a hint and polling is the safety net, and a poll-only mode works where no session connection is available.

## Why

- Polling trades latency against idle load. A quiet listener can fail without a socket error, leaving every task to wait for the next safety poll.
- Notifications can add contention at commit, and LISTEN requires a persistent session. Measure the cost under load and support deployments that use transaction pooling.

## Scope

- **Notifications without payloads,** coalesced to at most one per transaction per queue shard. They're sent on the transitions that make work claimable: an enqueue, a timer falling due, a wait resolving, and a slot freeing.
- **Sharded channels,** so a worker wakes only for its own queues, plus result channels for clients waiting on a result.
- **Listener health:** a regular round trip through NOTIFY detects a silent listener and reconnects it, and readiness checks report its state.
- **A safety poll** timed by the next due item from `tick` ([E05](E05-maintenance-off-the-hot-path.md)), never a blind fixed interval as the only path.
- **A poll-only mode** for deployments where every connection goes through transaction pooling (PgBouncer in transaction mode, RDS Proxy, Supavisor), with its latency documented.
- **A switch to turn notifications off** where their commit lock costs more than the latency is worth.

## Done when

- [ ] Enqueue-to-start and send-to-resume p99 are both under 20 ms on the reference environment ([E16](E16-performance-envelope.md)).
- [x] When the [listener connection silently drops traffic in one direction](../e2e/tests/sdk-python/wake-silent.e2e.ts), wake-ups recover within two health-check intervals.
- [x] No work is missed when notifications are dropped, duplicated or reordered ([E15](E15-fault-injection-workbench.md)).
- [ ] Notifications cost under 10% of enqueue throughput with 8 producers.
- [x] Poll-only mode passes the full conformance suite behind PgBouncer in transaction mode.
