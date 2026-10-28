# E18 · Observability

**Size:** M · **Wave:** 2 · **Depends on:** [E03](E03-task-lifecycle-and-fenced-leases.md), [E12](E12-python-sdk.md)

## Goal

Operators can see what every workflow is doing, and why it isn't moving, through OpenTelemetry, metrics and an explain function. All of it is free, and none of it scans the backlog.

## Why

- Absurd has no OpenTelemetry (#22), and its UI's metrics endpoint aggregates every queue in full on each scrape. DBOS's detailed views live in its commercial Conductor ([Opus report](../research/opus-report.md), §b and P1-4).
- pgtask's demand sampling counted the whole backlog on every heartbeat (199 ms at 100k pending), and its Python worker logged nothing while tasks failed ([pgtask report §1](../research/pgtask-report.md#1-claims-and-backlog), [§4](../research/pgtask-report.md#4-one-bad-value)).

## Scope

- **OpenTelemetry tracing,** following the semantic conventions where they exist:
  - spans for enqueue, attempts, steps, waits and transactional steps;
  - trace context carried in task headers, so worker spans join the producer's trace;
  - links between a task's attempts, and from parent to child;
  - replays marked where a step's answer came from a checkpoint.
- **Metrics maintained incrementally,** so a scrape costs time in proportion to the number of queues:
  - tasks by state, the ready backlog and the age of the oldest ready task;
  - claim and schedule-to-start latency, and run time;
  - retries, failures, lost leases, recoveries and quarantined rows;
  - `tick` lag, flow-control saturation and listener health.
- **`ripresa_v1.explain(task)`:** why a task is where it is. For example:
  - waiting for a message on topic X since T;
  - held by key K, 10 of 10 in use;
  - no live worker registered for version 2, or the queue is paused;
  - retrying at T after error E, or quarantined because of D.
- **Structured logs** carrying task, attempt and trace IDs, with payloads redacted by default.
- **A demand metric** that autoscalers such as KEDA can query.

## Done when

- [ ] A workflow with retries, a sleep and a child produces one connected trace across processes and attempts.
- [ ] A metrics scrape costs under 5 ms with 1M pending and 10M finished tasks.
- [ ] `explain()` gives a correct, specific reason for every state in the [E02](E02-specification.md) state machine, with a test per state.
- [ ] Metric and span names are documented and covered by the versioning policy ([E01](E01-project-foundation.md)).
