# E16 · Performance envelope and benchmarks

**Size:** M · **Wave:** 1–3 · **Depends on:** [E04](E04-constant-cost-claims.md), [E07](E07-push-wake-ups.md)

## Goal

Measure and publish the performance envelope. Guard against regressions in CI and compare Durabo with pinned versions of other engines on the same hardware.

## Why

- A benchmark result depends on the hardware, durability settings and workload. Record all three so readers can repeat the measurement and compare engines on equal terms.
- Show where queue performance changes as dead tuples accumulate, producers contend at commit or the database runs out of connections.

## Scope

- The [benchmark suite](../bench/README.md) covers five areas.
  - claim cost by backlog shape;
  - drain throughput, with and without checkpoints, by batch size and worker count;
  - enqueue rate, wake-up latency, recovery time and idle cost;
  - retention cost, payload sizes, many queues and hot keys;
  - bloat under long-running snapshots.
- **Two environments.** CI runs the smaller regression suite. For published measurements run `sdk/python/.venv/bin/python bench/reference.py --run` on quiet, documented local or freely available hardware with durable PostgreSQL 17 and 18. Record the machine and database settings and keep them fixed between releases. The [reference workflow](../.github/workflows/reference.yml) can use the same host. No cloud VM is required.
- **A published envelope:** what to expect at each size, what runs out first (connections, WAL, CPU or vacuum), and how to tune for it.
- **Public, reproducible benchmarks** against Absurd, DBOS and pgtask. The [six SQL drain shapes](../bench/compare/README.md) compare Durabo, Absurd and pgtask on the same server. Report SDK comparisons such as DBOS separately from raw SQL timings.

## Done when

- [ ] The reference run meets the timing targets and CI verifies the fencing guarantee.
  - claim p50 under 2 ms at 1M pending;
  - no stale checkpoint commits under fault injection;
  - recovery within the lease plus 1 s;
  - wake-up p99 under 20 ms.
- [x] A regression of more than 10% in any gated number fails CI.
- [ ] On each of the [six drain shapes](../bench/compare/drain.py), Durabo matches or beats the faster of Absurd and pgtask, or the envelope explains the gap. Compare 5,000 tasks per engine with zero checkpoints at 1, 8 and 32 workers, and three checkpoints at 8 and 32 workers, all with single-task claims. Also run zero checkpoints with 8 workers claiming 10 tasks at a time.
- [ ] The envelope is published with the 1.0 documentation, including claim cost at 10M pending and hot-key contention. Before signing, `python3 bench/reference.py --check` passes on the committed results for the release SQL hash.
