# E16 · Performance envelope and benchmarks

**Size:** M · **Wave:** 1–3 · **Depends on:** [E04](E04-constant-cost-claims.md), [E07](E07-push-wake-ups.md)

## Goal

Know what Ripresa can do, keep it there with gates in CI, publish it, and compare it fairly with Absurd, DBOS and pgtask on the same hardware.

## Why

- The research numbers come from one-off scripts on a shared laptop VM ([`research/opus/bench`](../research/opus/bench), [`research/pgtask`](../research/pgtask)). Turning them into CI benchmarks is on HANDOFF's list for the first two weeks.
- PostgreSQL's limits as a queue (bloat, the notification lock, connection counts) are a named risk, and publishing them honestly is part of the pitch ([Opus report](../research/opus-report.md), §d).

## Scope

- **A benchmark suite built from the research scripts,** measuring:
  - claim cost by backlog shape;
  - drain throughput, with and without checkpoints, by batch size and worker count;
  - enqueue rate, wake-up latency, recovery time and idle cost;
  - retention cost, payload sizes, many queues and hot keys;
  - bloat under long-running snapshots.
- **Two environments:** a reference environment with fixed instance types for published numbers, and a smaller CI environment for regression gates.
- **A published envelope:** what to expect at each size, what runs out first (connections, WAL, CPU or vacuum), and how to tune for it.
- **A public benchmark** against Absurd, DBOS and pgtask, with scripts anyone can re-run.

## Done when

- [ ] HANDOFF's exit criteria hold in CI:
  - claim p50 under 2 ms at 1M pending;
  - no stale checkpoint commits under fault injection;
  - recovery within the lease plus 1 s;
  - wake-up p99 under 20 ms.
- [ ] A regression of more than 10% in any gated number fails CI.
- [ ] Every drain shape in [`p2_throughput.py`](../research/pgtask/p2_throughput.py) is at least as fast as the faster of Absurd and pgtask on the same hardware, or the envelope explains the gap.
- [ ] The envelope is published with the 1.0 documentation, including claim cost at 10M pending and hot-key contention.
