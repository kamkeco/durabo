# E12 · Python SDK

**Size:** L · **Wave:** 1 · **Depends on:** [E03](E03-task-lifecycle-and-fenced-leases.md)

## Goal

The first complete SDK: producers, workers and the testing kit, in plain Python on psycopg 3. It's typed end to end and async first, with support for synchronous code.

## Why

- Python comes first ([HANDOFF](../HANDOFF.md#decisions)). Plain Python keeps installation simple and leaves SQL as the one implementation of the rules. pgtask's Rust core is the reason its other SDKs can't run workers.
- Absurd's Python SDK ([Opus report](../research/opus-report.md), §b; [Astra report](../research/astra-report.md), §3):
  - its sync worker shared one connection across threads;
  - its async worker left free slots idle behind a blocked batch (#137) and never reconnected (#141);
  - user code could catch its control-flow exceptions.
- pgtask's Python SDK ([pgtask report §2](../research/pgtask-report.md#2-leases-and-fencing), [§4](../research/pgtask-report.md#4-one-bad-value)):
  - its worker logged nothing while healthy tasks failed;
  - its `TaskSuspended` is an ordinary `Exception` (#74);
  - a silently partitioned worker kept running its step for 6.8 s after another had taken over.

## Scope

- **Typed task definitions:** `@app.task` returns a handle, and `handle.enqueue(payload)` is type-checked against the handler. Payloads and results go through a codec: JSON by default, with Pydantic models and dataclasses supported.
- **Producer API:** enqueue (including inside the caller's transaction, [E08](E08-transactional-steps.md)), enqueue many, send, cancel, wait for a result with a timeout, and inspect.
- **Worker:**
  - async-native, with synchronous handlers run in a thread pool through a synchronous API;
  - a freed slot is refilled at once, and several free slots are filled with one batch claim;
  - one worker can serve several queues;
  - its connection use is bounded and documented: one listener plus a small pool.
- **Leases:**
  - renewal runs in the background on its own connection;
  - a local deadline cancels the handler before the lease can expire, even if renewal hangs;
  - every connection has socket, statement and keepalive timeouts, so a partitioned worker stops before another can start.
- **Control flow** (suspension, cancellation, a lost lease, nondeterminism) as `BaseException` subclasses that `except Exception` can't swallow. After a suspension, every further durable call raises without running anything.
- **The durable API:** step (with its own retry policy and timeout), transaction, sleep, sleep until, send, receive, spawn, wait for one, all or the first child, patched, continue as new, and idempotency keys.
- Nondeterminism detection ([E11](E11-changing-workflow-code.md)), and checkpoints prefetched in pages.
- **Running in production:**
  - reconnection with backoff;
  - graceful shutdown on SIGTERM: stop claiming, give running handlers a grace period, then release their leases without using up attempts;
  - liveness and readiness endpoints.
- **Logging** through the standard `logging` module with useful defaults, and OpenTelemetry ([E18](E18-observability.md)).
- **Embedded migrations,** `ripresa.migrate()` and `python -m ripresa migrate`, until the CLI arrives ([E19](E19-cli-and-ui.md)).
- **Hooks for the testing kit** ([E15](E15-fault-injection-workbench.md)): virtual time, an in-process worker, and named fault points.

## Done when

- [ ] It passes the full conformance suite ([E14](E14-conformance-suite.md)) and the workbench release gate ([E15](E15-fault-injection-workbench.md)).
- [ ] A slow step under a short lease runs once, including when it blocks the event loop or spins the CPU (the `long`, `self`, `blocking` and `busy` cases in [`p3_fencing.py`](../research/pgtask/p3_fencing.py)).
- [ ] In the `blackhole` case of the same script, the partitioned worker's handler is cancelled before its lease expires.
- [ ] `except Exception` around any durable call can't turn a suspension into a failure, swallow a cancellation, or run a later step early.
- [ ] `mypy --strict` and pyright pass on code that uses the API, and they catch a payload of the wrong type before it runs.
- [ ] No failure is silent: every lost lease, retry, quarantine and reconnection is logged at a suitable level by default.
- [ ] It supports every CPython version still supported upstream at release.
