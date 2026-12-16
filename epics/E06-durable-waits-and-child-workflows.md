# E06 · Durable waits and child workflows

**Size:** L · **Wave:** 1 · **Depends on:** [E03](E03-task-lifecycle-and-fenced-leases.md), [E05](E05-maintenance-off-the-hot-path.md)

## Goal

Workflows wait for time, for messages and for other workflows without holding a worker. Every wait's outcome is recorded once and replayed exactly.

## Why

- If a timeout is missing from history, a late approval can change the replay branch and send both a rejection and an approval email. A message containing JSON `null` must also remain distinct from a timeout.
- The sender and the waiter need an explicit lock order so a message arriving during registration cannot be missed.
- A parent that occupies the only worker slot while waiting for its child can deadlock a queue. Suspending the parent frees the slot.

## Scope

- **Durable sleep:** `sleep(duration)` measured by the database, and `sleep_until(time)` for an absolute time. Both release the lease.
- **Mailboxes:**
  - `send(task, topic, payload)` addresses a task by ID, or by queue and idempotency key, so a webhook can reach the workflow it belongs to.
  - Messages queue in order per topic, and are kept if they arrive before anyone waits.
  - `receive(topic, timeout)` takes exactly one message and records it as a checkpoint, so a replay gets the same message.
- **One wait primitive** under all of them. It resolves with a discriminated outcome (`value`, `timeout` or `cancelled`), written as the checkpoint in the same transaction that wakes the task. Deadlines use the database clock.
- **A specified lock protocol** between waiting and sending ([E02](E02-specification.md)), tested under forced interleavings in both orders.
- **Child workflows:**
  - `spawn` creates the child and checkpoints its ID in one transaction, so a replay finds the same child.
  - A parent can wait for one child, for all of a set (results in spawn order), or for the first to finish (winner recorded).
  - Every child wait suspends the parent, and children may run on the parent's own queue.
- **Ownership:** when a parent finishes or is cancelled, its unfinished descendants are cancelled by the iterative cascade in [E05](E05-maintenance-off-the-hot-path.md). A child-wait timeout cancels the abandoned child, unless told not to.
- **Results outside workflows:** `result(task, timeout)` subscribes before it reads, so it can't miss a completion ([E07](E07-push-wake-ups.md)).
- **Long-running workflows:** `continue_as_new` starts a fresh history, and replays fetch checkpoints in pages rather than all at once.

## Done when

- [x] The [wait tests](../e2e/tests/waits/) cover timeouts, replay and races between registering a wait and sending a message.
  - the timeout ladder climbs every rung;
  - the late-approval task sends one email, both after a replay and after a failure and retry;
  - the 1,000-waiter and emit-while-registering races lose nothing.
- [x] A `null` message and a timeout are distinguishable in every SDK ([E14](E14-conformance-suite.md); `mailbox.e2e.ts`, `sdk-python/waits.e2e.ts`; TypeScript joins in 1.1).
- [x] A parent waiting for a child on the same queue completes with one worker slot.
- [x] Waiting for the first of several children replays the same winner after the others finish.
- [x] Forced interleavings of every pair of wait, send, timeout and cancel never lose a wake-up or resolve a wait twice ([E15](E15-fault-injection-workbench.md); `interleavings.e2e.ts`).
- [x] A million sleeping or waiting tasks hold no worker slots, connections or worker memory: they cost their rows and nothing else (`waits/scale.e2e.ts`, recorded post-layout at 1,000,000 waiting tasks in `docs/performance/envelope-draft.md`).
- [x] A 10,000-level tree is cancelled through the iterative cascade, whether its root completes, is cancelled, or loses its lease (`cascade.e2e.ts`).

Done for 1.0 (Python SDK and SQL engine); TypeScript SDK support joins in 1.1. The design and lock protocol are in the [contract](../docs/design/core-contract.md) and [`.ael/coordination.k`](../.ael/coordination.k).
