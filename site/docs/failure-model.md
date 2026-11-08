# The failure model

What Ripresa guarantees when things break, what it doesn't, and the test that proves each
guarantee. This page is for users; the [specification's failure model](reference/spec/failure-model.md)
is the precise statement, and its [traceability table](reference/spec/traceability.md) maps each
guarantee to its models and tests. Every test named here runs in CI.

## In one paragraph

**Delivery is at least once, with retries; effects outside the database are at least once.** Ripresa
records each step's result exactly once, and only the worker that currently holds a task can record
anything for it. It can't make the code inside a step run once: an email, an HTTP call or a payment
made in a step happens again if the worker dies after making it and before the step's result is
recorded, if its lease runs out, during a network partition, or when a commit's acknowledgement is
lost. Give such effects an idempotency key (`ctx.idempotency_key(step)`, built from the task and
the step's place in it), or, for writes to the same PostgreSQL database, use a transactional step
(`ctx.transaction`), whose writes commit together with its result.

## What Ripresa assumes

The guarantees hold while these do; the sections below say what breaks when one doesn't.

- **PostgreSQL is durable:** `fsync = on` and `synchronous_commit = on`, with synchronous standbys
  if you fail over. An acknowledged commit survives a crash.
- **PostgreSQL behaves as documented:** transactions are atomic and row locks exclusive, at READ
  COMMITTED.
- **The database server's clock moves forward at roughly real rate.** Every time Ripresa uses is the
  database's: run times, sleeps, leases. Workers' clocks don't matter.
- **Workers follow the SDK's rules:** they renew leases every third of the lease, abort a handler
  whose lease hasn't been renewed for two thirds of it, and keep their database timeouts below a
  third of it. The SDKs do this for you.
- **Some worker keeps running** (it claims work and runs the engine's maintenance, `tick`).
- **Things that hold a task end:** a transaction that holds a task's row lock ends eventually (a
  dead session's is rolled back), so maintenance, which skips a locked row rather than wait for it,
  eventually finds the row free; a handler given a live lease long enough returns, after finitely
  many sleeps, waits, releases and renewals, unless it's cancelled; and failures are bounded by the
  task's budget. A handler that sleeps or renews for ever keeps its task alive for ever, and only
  cancelling the task ends it.

## The guarantees

### G1 · Fencing: only the current lease holder changes a task

A worker that claims a task gets a lease, numbered by the task's *epoch*. Every write it makes for
the task (a checkpoint, a renewal, the outcome) is checked against that lease in the same
transaction. A worker whose lease ran out, or was taken over, writes nothing: not after a pause,
not after a partition, not when its call was stuck behind a lock while the takeover happened.

- [an expired lease that tick has not reaped can neither renew nor complete](../../e2e/tests/engine/fencing.e2e.ts)
- [a stale checkpoint stalled behind the new owner's uncommitted write of the same seq changes nothing](../../e2e/tests/engine/fencing.e2e.ts)
- [a call that waited for the row computes and records its times from when it got the lock](../../e2e/tests/engine/fence-clock.e2e.ts)
- [SIGSTOP past the lease, then SIGCONT: the paused worker writes nothing after the takeover](../../e2e/tests/sdk-python/fencing.e2e.ts)

### G2 · Durability: nothing committed is lost, nothing rolled back appears

A committed enqueue, checkpoint or outcome is never lost. An enqueue inside your own transaction
that rolls back never becomes a task, and leaves its idempotency key free.

- [enqueue inside the caller's transaction: a rollback leaves no task](../../e2e/tests/sdk-python/producer.e2e.ts)
- [a repeated key returns the original task, scoped to its queue](../../e2e/tests/engine/admin.e2e.ts)
- [SIGKILL mid-step: another worker resumes from the checkpoint within the lease plus 1.5 s](../../e2e/tests/sdk-python/fencing.e2e.ts)

### G3 · Progress: every task finishes, or parks where you can see it

A task a dead worker held is reaped by the first maintenance pass after its lease expires that can
lock the task, and retried. A pass that finds the task's row locked skips it and comes back later,
so a transaction that holds the row (a call stuck behind a lock, a long transaction of your own)
delays the recovery for as long as it holds it. While the assumptions above hold, a task finishes,
or ends up where an operator sees it: quarantined with its reason, or in a wait with no deadline
that nothing resolves. One bad row never blocks another: maintenance quarantines it and carries on.

- [with a ticker calling tick every second, each expired lease is reaped by the first tick after it expires](../../e2e/tests/maintenance/recovery.e2e.ts)
- [an expired lease on a locked task is skipped by every pass while the lock is held, and reaped by the first pass that can lock it](../../e2e/tests/docs/failure-model.e2e.ts)
- [a row that makes promotion fail is quarantined while every other due row is promoted](../../e2e/tests/engine/tick.e2e.ts)
- [a lease holder that renews but never acknowledges a cancellation is cancelled one lease after the request](../../e2e/tests/maintenance/recovery.e2e.ts)
- [followed literally, a SIGKILLed worker's workflow finishes on another worker with each effect once](../../e2e/tests/docs/quickstart.e2e.ts)

Measured, with nothing else holding the task's row: a worker killed with `SIGKILL` in the middle of
a step has its task resumed by another worker from the last checkpoint within the lease plus 1.5
seconds.

### G4 · Timing: nothing runs before its time, by the database's clock

No task runs before its `run_at`, and no code after a durable sleep runs before the sleep's wake
time, even when the task is resumed early. Leases expire on the same clock.

- [a delayed task becomes claimable only after tick promotes it](../../e2e/tests/engine/lifecycle.e2e.ts)
- [a sleeping task resumed early sleeps again until its original wake time](../../e2e/tests/sdk-python/sleep.e2e.ts)
- [a late claim mints a lease that runs from when it took the task](../../e2e/tests/claims/late.e2e.ts)

### G5 · Waits: resolved at most once, and every replay sees the same outcome

A wait (for a message, for children, with a timeout) is resolved at most once, and its outcome
(`value`, `timeout` or `cancelled`) is recorded in the transaction that resolves it. A message is
received by one wait only. A wait is resolved only once something resolves it: its deadline passes
and a maintenance pass that can lock the task runs, a matching message is sent, its children
finish, or its task is cancelled. A wait with no deadline that nothing satisfies stays open.

- [1,000 waiters, sends from 8 sessions, many before the wait registers: each gets its own message](../../e2e/tests/waits/races.e2e.ts)
- [messages queue in send order per task and topic, and each receive takes the oldest](../../e2e/tests/waits/mailbox.e2e.ts)
- [a timeout ladder on a message that never arrives climbs every rung](../../e2e/tests/waits/timeouts.e2e.ts)
- [a parent waiting for all of its children suspends, and gets their results in spawn order](../../e2e/tests/waits/children.e2e.ts)
- [cancelling the root of a 10,000-level chain cancels every level, iteratively](../../e2e/tests/waits/cascade.e2e.ts)

### G6 · Budget: only failures use up attempts

A task's `max_attempts` counts failed attempts only. A lost lease (a dead worker, a database
restart or failover) is charged to a separate recovery budget, `max_losses` (10 by default), and
retried after its own short backoff whatever the retry policy, so `max_attempts=1` with no retries
still survives one; a task that loses its lease `max_losses` times is quarantined. Sleeping, waiting
and being released (a graceful shutdown) cost nothing.

- [a lost lease charges losses, never failures: max_attempts 1 with retry none runs again](../../e2e/tests/engine/recovery.e2e.ts)
- [the recovery backoff is its own fixed schedule (at once, 1 s, 10 s, then 60 s), and its exhaustion quarantines](../../e2e/tests/engine/recovery.e2e.ts)
- [release and sleep use up no attempts](../../e2e/tests/engine/retries.e2e.ts)

### G7 · Limits: concurrency slots are never over-allocated or leaked

A flow-control limit never has more tasks running than it allows, and a slot comes back however
its attempt ends: at once when the attempt ends by a call, and for a crash, when maintenance reaps
the lost lease (G3).

- [a key runs at most its limit of tasks at once; the rest are held, and each freed slot admits one](../../e2e/tests/flow/limits.e2e.ts)
- [a slot is freed however the attempt ends: complete, fail, release, cancellation, sleep, a lost lease](../../e2e/tests/flow/limits.e2e.ts)
- [random claims, exits, sleeps and kills never over-allocate a slot or leak one past an eligible reaper pass](../../e2e/tests/flow/crashes.e2e.ts)

### G8 · Delivery: at least once, not once per attempt

A committed task is handed to handlers, and retried, until it finishes or its budget runs out.
Recorded results are written once; side effects are at least once. That isn't a promise that each
attempt runs your handler: a claim whose reply is lost uses one loss of the recovery budget (never
an attempt) without running anything, so that budget can run out before any handler ran.

- [seeded: whatever the engine accepts, claims, transitions and tick process](../../e2e/tests/engine/generative.e2e.ts)
- [each call that ends an attempt answers a repeat with its original response, and changes nothing](../../e2e/tests/engine/replies.e2e.ts)

## What isn't guaranteed

- **Effects outside the database can happen twice.** After a crash inside a step, before its
  checkpoint commits, the step runs again on the next attempt. Use idempotency keys or a
  transactional step (above).
- **Effects can overlap when a lease is lost.** A worker that stops renewing (a long GC pause, an
  overloaded host) loses its lease, and another worker may run the task while the first one still
  does. Its database writes are fenced (G1), but what it does outside the database happens twice,
  possibly at the same time. The SDK aborts the handler at its local deadline, before the database
  can consider the lease expired, so a process that is merely slow stops first; one that is frozen
  (`SIGSTOP`, a paused VM) runs on when it resumes, until its next database call.
- **A silent partition** (packets dropped, no reset) makes a renewal hang instead of fail. The SDK
  aborts the handler on its local deadline whether or not the renewal returned. Measured: behind a
  silent partition pgtask's worker ran its handler for 6.8 s after another worker had taken over;
  Ripresa's overlap is zero, provided the handler can be interrupted
  ([a hanging renew: the local deadline aborts the handler before the lease expires](../../e2e/tests/sdk-python/fencing.e2e.ts)).
  Code that blocks where the SDK can't interrupt it runs on, and the SDK then ends the process.
- **A lost reply still costs a loss.** A worker that dies after its claim commits and before it
  reads the rows leaves tasks running under leases nobody holds: they're reaped when the leases
  expire, and each loss is charged to the task's recovery budget. A long database outage does the
  same to every running task: no attempt is used, and each task runs again at once
  ([a database restart: every lease expires while every worker is gone, and no task uses an attempt](../../e2e/tests/engine/recovery.e2e.ts)),
  but a task whose lease is lost `max_losses` times is quarantined.
- **Failover to an asynchronous standby loses what wasn't replicated.** An acknowledged enqueue can
  vanish and never run, a completed task can run again, a checkpoint can be lost and its step run
  again. None of the guarantees holds for that window. Use synchronous replication wherever an
  acknowledged commit must survive a failover.
- **Clock jumps on the database host shift timing.** A forward jump expires leases early, so a live
  worker can lose its task to another; a backward jump delays everything due, and can make an
  expired lease live again for its holder (no other worker can have taken over in between). Fencing
  and exactly-once records hold through any jump. Run NTP in slew mode.
- **Notifications are hints.** A lost wake-up costs latency up to the worker's poll interval, never
  a task; a duplicate costs a wasted claim. Measured: pgtask's 30 s reconciliation poll made a dead
  listener cost 26 s on average. A full PostgreSQL notification queue makes the transaction that
  notifies fail visibly (it is rolled back, and you retry it), rather than drop a wake-up.
- **Bad values are refused, not retried for ever.** A value outside the engine's value profile is
  rejected when written; anything that still breaks maintenance is quarantined row by row, with its
  reason, never retried in a loop
  ([every public function rejects invalid input with 22023 and writes nothing](../../e2e/tests/engine/value-profile.e2e.ts)).

## Crashes, boundary by boundary

Every engine call is one transaction: a crash before its commit did nothing, a crash after it did
all of it. What matters is whether the caller learnt the outcome.

| Where the crash lands | What happened | What recovers it |
|---|---|---|
| A producer, before its enqueue commits | no task; its idempotency key stays free | enqueue again |
| A producer, after the commit, before the reply | the task exists; the producer doesn't know | enqueue again with the same `idempotency_key`: you get the same task back. Without a key you get a duplicate, so producers that retry use keys |
| A worker, inside a step, before its checkpoint commits | the step's effects may have happened | the lease expires, the task is retried, and the replay **runs that step again** |
| A worker, after a checkpoint commits | the result is stored | the replay returns it; the step doesn't run again |
| A worker, while the workflow sleeps or waits | nothing: no worker holds it | any worker picks it up when it's due |
| A worker, after the outcome commits | done | nothing to redo |
