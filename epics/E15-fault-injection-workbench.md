# E15 · Fault-injection workbench and testing kit

**Size:** L · **Wave:** 1 · **Depends on:** [E03](E03-task-lifecycle-and-fenced-leases.md), [E12](E12-python-sdk.md)

## Goal

Prove the failure model before every release by crashing, pausing, partitioning and racing the system at every boundary, and give users the same tools to test their own workflows.

## Why

- The research found every serious fault by injecting failures, not by reading code:
  - Absurd's five concurrent executions and its double email ([Opus report](../research/opus-report.md), §b);
  - pgtask's zombie worker, lost claim batches and stale checkpoint ([pgtask report](../research/pgtask-report.md)).
- "What if the worker dies here?" is the question buyers ask ([Opus report](../research/opus-report.md), P1-5). Astra proposed a failure-and-replay workbench as the release gate ([Astra report](../research/astra-report.md), §5 item 5).

## Scope

- **Kill points:** hooks in each SDK that crash the worker before and after every commit and every external effect, rather than relying on the timing of a `SIGKILL`.
- **Process faults:** `SIGKILL`, `SIGSTOP` and `SIGCONT`, a blocked event loop, and CPU starvation.
- **Network faults** between workers and the database:
  - silence (blackhole) and resets, generalising [`tcpproxy.py`](../research/pgtask/tcpproxy.py);
  - dropped and duplicated notifications;
  - connections lost mid-transaction, and pooler restarts.
- **Database faults:** serialisation failures, lock and statement timeouts, failover where it can be tested, and clock jumps.
- **A deterministic interleaving runner** that forces sessions through given orders using advisory-lock barriers, generalising [`p8_interleavings.py`](../research/pgtask/p8_interleavings.py).
- **A model-based test:** random operation sequences run against the SQL and against a reference model of the [E02](E02-specification.md) state machine, comparing states after every step.
- **A randomised soak:** mixed workflows under random faults for hours, checking the invariants continuously against the database and an external log of side effects.
- **Virtual time** shared by SQL and the SDKs: `ripresa_v1.now()` can be overridden in test databases.
- **A testing kit for users:** a pytest plugin and a Vitest helper that run workflows in-process against a test database with virtual time. They step through suspensions, inject crashes at named points, and check that a workflow replays deterministically.

## Done when

- [ ] Every guarantee in the [E02](E02-specification.md) traceability table has a workbench test, run before every release.
- [ ] A 24-hour randomised soak finds no invariant violations. This is a 1.0 release gate.
- [ ] Every fault the research reproduced in Absurd and pgtask is a regression test that Ripresa passes.
- [ ] With the testing kit, a workflow that sleeps for a week completes in under a second of real time, and a crash-injection test fails when a user's handler isn't safe to replay.
