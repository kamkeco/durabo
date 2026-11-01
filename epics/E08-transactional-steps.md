# E08 · Transactional steps and the outbox

**Size:** M · **Wave:** 1 · **Depends on:** [E03](E03-task-lifecycle-and-fenced-leases.md), [E06](E06-durable-waits-and-child-workflows.md)

## Goal

Database work inside a workflow happens exactly once. A step's own SQL, its checkpoint, the lease check, and any tasks or messages it creates commit together or not at all.

## Why

- Neither Absurd nor pgtask can do this. Their steps run on a connection separate from the checkpoint, so a crash between the two repeats the work. Astra measured the duplicate ([Astra report](../research/astra-report.md), §3; [Opus report](../research/opus-report.md), P0-5).
- Enqueueing in the application's own transaction is the main reason to keep a queue in PostgreSQL. Ripresa extends that guarantee into the workflow itself.
- Side effects outside the database stay at least once. The honest answer is stable idempotency keys and reconciliation, not a promise ([Astra report](../research/astra-report.md), §5 item 4).

## Scope

- **`ctx.transaction(name)`:** hands the handler a connection inside a transaction that also checks the lease epoch under lock and writes the checkpoint. A replay returns the stored result without running the code again.
- **The outbox:** `spawn` and `send` inside a transactional step commit with it.
- **Enqueue and send from application code,** inside the application's own transaction, with adapters for:
  - psycopg, SQLAlchemy and Django in Python;
  - node-postgres, postgres.js and at least one ORM (Drizzle or Prisma) in TypeScript, in 1.1 with E13.
- **Side effects outside the database:**
  - `ctx.idempotency_key(step)` is stable across attempts, and documented as the key to pass to payment and email APIs.
  - Optional "started" markers let a step that began but never recorded a result run a reconcile function, instead of starting over.
- **A clear error** when a transactional step targets a different database from the engine's.

## Done when

- [ ] Killing the worker before, during and after commit ([E15](E15-fault-injection-workbench.md) kill points) leaves exactly one copy of each step's rows and spawned tasks, across 10,000 randomised runs.
- [ ] A transactional step whose lease has been lost commits nothing.
- [ ] Each adapter has an example and a test proving that rolling back the application's transaction leaves no task behind.
- [ ] When a started marker exists without a result, the reconcile function runs instead of the step.
