# E13 · TypeScript SDK

**Size:** L · **Wave:** 2 · **Depends on:** [E12](E12-python-sdk.md), [E14](E14-conformance-suite.md)

**Moved to 1.1** (Duy, 2026-10-31): 1.0.0 ships with the Python SDK only. Rounds 1 to 7 are in `main`, and their tests run with every suite. Rounds 8 to 10 wait on `ws/ts-r6`. The open items are listed in [STATUS](STATUS.md).

## Goal

The second complete SDK, workers included, on the same SQL and passing the same conformance suite. It's the proof that Ripresa's workers aren't tied to one language.

## Why

- pgtask's TypeScript and Go SDKs can only enqueue: its workers run only in Rust or Python ([pgtask report](../research/pgtask-report.md#the-project)). A second complete SDK is what shows a SQL-first design delivers.
- Absurd's TypeScript SDK doesn't connect the types a producer enqueues to the handler that runs them, and its watchdog ends the whole process when a lease isn't renewed ([Astra report](../research/astra-report.md), §2).

## Scope

- **The same features and semantics as [E12](E12-python-sdk.md),** written the way TypeScript developers expect: typed definitions (`defineTask<Payload, Result>`), async handlers, and cancellation through `AbortSignal`.
- **Control flow:** JavaScript can't make an error uncatchable. Instead, after a suspension every further durable call throws without running anything, so a swallowed control-flow error can't run a step early or turn a suspension into a failure. A lint rule flags `catch` blocks that would swallow one.
- **No process exits:** a lost lease aborts the handler and nothing else.
- **Runtimes and drivers:** Node.js LTS releases, plus Bun and Deno where the driver supports them; node-postgres and postgres.js.
- **Producer adapters** for enqueueing inside the application's transaction ([E08](E08-transactional-steps.md)).

## Done when

- [ ] It passes the full conformance suite and the workbench release gate, with the same golden traces as Python.
- [ ] A TypeScript workflow spawns and waits for a Python child, and the reverse, with messages and results round-tripping unchanged.
- [ ] `tsc` catches a payload of the wrong type at the enqueue call.
- [ ] Swallowing a control-flow error in a `catch` block can't run a later step or turn a suspension into a failure.
