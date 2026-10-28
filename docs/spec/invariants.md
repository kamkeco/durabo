# Invariants

Status: draft, epic E02. These are the properties Ripresa guarantees, stated precisely enough to check. Each one has:

- a **statement**, in terms of the [state machine](state-machine.md);
- its **kind**: a *state* invariant holds in every committed snapshot; a *step* invariant constrains every transition; a *history* invariant needs a record of past events;
- where possible, a **SQL check**: a query over the engine's tables that returns the violating rows, so it passes when it returns nothing. The E15 workbench runs every state check after each scenario and at random points during fault injection; history checks need the workbench's own records;
- the **TLA+ property** that model-checks it (see [`specs/`](../../specs/)).

All table and column names are **provisional** until the engine is merged: `ripresa.tasks`, `ripresa.attempts (task_id, epoch, worker_id, started_at, ended_at, outcome)`, `ripresa.checkpoints (task_id, seq, kind, name, value, created_at, epoch)`, `ripresa.audit (task_id, action, actor, at)`; E06 and E09 tables are placeholders. The `epoch` column on checkpoints is a recommendation of this spec ([OI-13](open-issues.md#oi-13--checkpoints-dont-record-the-writing-epoch)); without it, I2 can only be checked through the workbench's records. Every SQL check assumes no retention (E17) has deleted rows since the scenario started.

## Summary

| # | Invariant | Kind | SQL check | TLA+ property |
|---|---|---|---|---|
| I1 | at most one live lease per task; only the current epoch changes a running task | state + step | yes | `LeaseFencing!AtMostOneLiveLease`, `LeaseFencing!OnlyCurrentEpochWrites` |
| I2 | no checkpoint commits without the current epoch, checked under the row lock | step | partly (OI-13) | `LeaseFencing!CheckpointsFenced` |
| I3 | every wait resolves exactly once with a recorded outcome, and every replay sees it | state + history | yes (E06 tables) | `WaitMailbox!WaitResolvedOnce`, `WaitMailbox!NoLostWakeup`, `WaitMailbox!ReplaySeesOutcome`, `ChildCancel!ParentWokenOnce` |
| I4 | no task runs before its `run_at` by the database clock | state + history | yes | `LeaseFencing!NoRunBeforeDue` |
| I5 | epochs only increase; suspending or releasing never uses up a retry | state + step | yes | `LeaseFencing!EpochMonotonic`, `LeaseFencing!FailuresCountOnlyFailures` |
| I6 | a committed task is never lost; a rolled-back enqueue never becomes visible | history + liveness | with workbench records | `LeaseFencing!EventuallyTerminal`, `ChildCancel!CascadeTerminates` |
| I7 | flow-control slots are never over-allocated and never leaked past one reaper pass | state + history | yes (E09 tables) | `FlowSlots!SlotsNeverOverAllocated`, `FlowSlots!LeakReclaimedInOnePass` |
| I8 | every accepted value can be processed by every conforming SDK | state | yes | none: tested by E14 |
| S1–S6 | state predicates of [state-machine §3](state-machine.md#3-states) | state | yes | `LeaseFencing!StatePredicates` |

## I1 · One live lease, and only the current epoch writes

**Statement.** For every task, at every commit:

1. at most one attempt has outcome `running`, and one does exactly when the task is `running`; its epoch is the task's `epoch`;
2. every transition that requires the lease (state-machine §5) commits only if, under the task row lock, `state = 'running'`, the caller's epoch and token equal the row's, and `lease_expires_at > ripresa.now()`;
3. a takeover (a claim at epoch `e + 1`) is only possible after a transition out of `running` for epoch `e` has committed.

Several workers may *run* the same task at once: a worker cut off by a partition keeps executing after its lease has gone (see [failure-model](failure-model.md)). I1 says only one of them can *change* the task; the others' calls return `lease_lost` and write nothing.

**Kind.** (1) state; (2) and (3) step.

**SQL check** (1):

```sql
-- More than one running attempt for a task.
SELECT task_id FROM ripresa.attempts
WHERE outcome = 'running' GROUP BY task_id HAVING count(*) > 1;

-- A running task without its running attempt, a running attempt without a
-- running task, or a running attempt from another epoch.
SELECT t.task_id, t.state, t.epoch, a.epoch AS attempt_epoch
FROM ripresa.tasks t
FULL JOIN (SELECT * FROM ripresa.attempts WHERE outcome = 'running') a
  ON a.task_id = t.task_id
WHERE (t.state = 'running') IS DISTINCT FROM (a.task_id IS NOT NULL)
   OR a.epoch IS DISTINCT FROM CASE WHEN t.state = 'running' THEN t.epoch END;
```

For (2) the workbench logs every lease-owned call with its `(task_id, epoch, lease_token)` and result. After a run, every call that returned something other than `lease_lost` must have used the epoch current when it committed, and every call made with an older epoch must have returned `lease_lost` with the task row and checkpoints unchanged (compare `xmin` and the checkpoint set before and after).

## I2 · Checkpoints are fenced

**Statement.** A checkpoint row `(task_id, seq)` commits only in a transaction that holds the task's row lock and, under it, passed the fence of I1(2), so its writer's epoch is the epoch of a `running` attempt at that moment. Once committed, the row's `kind`, `name` and `value` never change (first write wins); a later write with the same kind and name returns `exists` with the stored value, and with a different kind or name returns `conflict`.

**Kind.** Step (fence); history (immutability).

**SQL check**, assuming `checkpoints.epoch` (OI-13) and a server clock that does not run backwards:

```sql
-- A checkpoint whose epoch has no attempt, or that was written outside its
-- attempt's lifetime.
SELECT c.task_id, c.seq, c.epoch
FROM ripresa.checkpoints c
LEFT JOIN ripresa.attempts a ON a.task_id = c.task_id AND a.epoch = c.epoch
WHERE a.task_id IS NULL
   OR c.created_at < a.started_at
   OR c.created_at > coalesce(a.ended_at, 'infinity');
```

Immutability: snapshot `ripresa.checkpoints` into `saved` before a fault-injection run and check afterwards that no saved row changed:

```sql
SELECT s.task_id, s.seq FROM saved s
JOIN ripresa.checkpoints c USING (task_id, seq)
WHERE (c.kind, c.name, c.value) IS DISTINCT FROM (s.kind, s.name, s.value);
```

Absurd writes checkpoints without checking the lease; pgtask checks its fence without locking the task row, so a takeover can commit between the check and the write. The broken variant `LeaseFencingNoLock` reproduces the second fault.

## I3 · Waits resolve exactly once (E06, provisional)

**Statement.** Every wait a task registers (on a message, on child results, with or without a deadline):

1. is resolved exactly once, with outcome `value`, `timeout` or `cancelled`, by exactly one transaction;
2. is resolved in the same transaction that writes the outcome as the wait's checkpoint, so every replay of that `seq` sees the recorded outcome and nothing else;
3. is never left open while its wake source is present: if a matching message or the awaited child results exist when the waiter commits, the wait is resolved or the waiter didn't suspend (no lost wake-up);
4. consumes at most one message, and a message is consumed by at most one wait.

A task leaving `waiting` other than through its wait (cancellation, a deadline, quarantine: OI-3) resolves the open wait with `cancelled` or leaves it to the resumed task, never both.

**Kind.** State (3, and the consistency below); history (1, 4).

**SQL check**, with placeholder tables `ripresa.waits (task_id, seq, outcome, resolved_at)` and `ripresa.messages (message_id, consumed_by_task, consumed_seq)`:

```sql
-- A waiting task without exactly one open wait, or an open wait on a task
-- that is neither waiting nor quarantined.
SELECT t.task_id FROM ripresa.tasks t
LEFT JOIN ripresa.waits w ON w.task_id = t.task_id AND w.resolved_at IS NULL
GROUP BY t.task_id, t.state
HAVING (t.state = 'waiting' AND count(w.task_id) <> 1)
    OR (t.state NOT IN ('waiting', 'quarantined') AND count(w.task_id) > 0);

-- A resolved wait without a matching checkpoint.
SELECT w.task_id, w.seq FROM ripresa.waits w
LEFT JOIN ripresa.checkpoints c ON c.task_id = w.task_id AND c.seq = w.seq
WHERE w.resolved_at IS NOT NULL
  AND (w.outcome NOT IN ('value', 'timeout', 'cancelled')
       OR c.value->>'outcome' IS DISTINCT FROM w.outcome);

-- A message consumed twice.
SELECT consumed_by_task, consumed_seq FROM ripresa.messages
WHERE consumed_by_task IS NOT NULL
GROUP BY consumed_by_task, consumed_seq HAVING count(*) > 1;
```

pgtask's protection against lost wake-ups is an undocumented foreign-key lock, and its result waits had none ([pgtask report §3](../../research/pgtask-report.md#3-waits-and-timeouts)). Ripresa's rule: the waiter and every waker serialise on the waiting task's row lock (state-machine T11). The broken variant `WaitMailboxNoLock` drops it, and TLC finds the lost wake-up.

## I4 · Nothing runs before its time

**Statement.** A task is claimed only from `ready`, and it becomes `ready` only when `run_at <= ripresa.now()` (T01, T02), so no attempt starts before the `run_at` in force by the database clock. After a durable sleep, no durable operation after the sleep's `seq`, and no completion, commits before the stored `wake_at`. Worker clocks play no part (design rule 5).

**Kind.** State; history for sleeps.

**SQL check:**

```sql
-- A ready task that isn't due, or a current attempt that started early.
SELECT task_id FROM ripresa.tasks WHERE state = 'ready' AND run_at > ripresa.now();

SELECT t.task_id FROM ripresa.tasks t
JOIN ripresa.attempts a ON a.task_id = t.task_id AND a.epoch = t.epoch
WHERE t.state = 'running' AND a.started_at < t.run_at;

-- Work after a sleep that committed before the wake time.
SELECT s.task_id, s.seq FROM ripresa.checkpoints s
JOIN ripresa.checkpoints c ON c.task_id = s.task_id AND c.seq > s.seq
WHERE s.kind = 'sleep' AND c.created_at < (s.value->>'wake_at')::timestamptz;
```

The last check assumes sequential code: an SDK that runs durable operations concurrently can start a later `seq` beside a sleep. It also assumes the server clock doesn't jump backwards; a backward jump of *d* lets work run up to *d* early (see failure-model).

## I5 · Epochs only increase; suspensions are free

**Statement.** `epoch` increases by exactly one per claim and never decreases, not even on resume; a task's attempts have epochs `1..epoch` without gaps. `failures` equals the number of attempts that ended `failed` or `lost` since the last resume; release, sleep, wait, cancellation and quarantine never change it. A task in a non-terminal state has `failures < max_attempts`.

**Kind.** State; step for monotonicity.

**SQL check:**

```sql
-- Attempt epochs are not exactly 1..epoch.
SELECT t.task_id FROM ripresa.tasks t
LEFT JOIN (SELECT task_id, count(*) AS n, min(epoch) AS lo, max(epoch) AS hi
           FROM ripresa.attempts GROUP BY task_id) a USING (task_id)
WHERE coalesce(a.n, 0) <> t.epoch OR coalesce(a.hi, 0) <> t.epoch
   OR (a.n > 0 AND a.lo <> 1);

-- failures doesn't match the failed and lost attempts (tasks never resumed).
SELECT t.task_id FROM ripresa.tasks t
WHERE t.failures <> (SELECT count(*) FROM ripresa.attempts a
                     WHERE a.task_id = t.task_id AND a.outcome IN ('failed', 'lost'))
  AND NOT EXISTS (SELECT 1 FROM ripresa.audit r
                  WHERE r.task_id = t.task_id AND r.action = 'resume');

-- A live task past its budget.
SELECT task_id FROM ripresa.tasks
WHERE state IN ('scheduled', 'ready', 'held', 'running', 'waiting')
  AND failures >= max_attempts;
```

Monotonicity: the workbench samples `(task_id, epoch)` repeatedly and checks no sample is lower than an earlier one.

## I6 · Tasks are never lost, and rolled-back enqueues never appear

**Statement.**

1. Every task whose enqueue committed stays in `ripresa.tasks` until it is terminal and its retention has passed.
2. Every task not in `waiting` without a deadline, nor `quarantined`, eventually reaches a terminal state, provided some worker that can run it keeps calling `claim` and `tick`, and a handler returns within its lease. A `running` task whose worker died is reaped within one lease plus one tick interval.
3. A task inserted by a transaction that rolls back is never visible to any other session, claims nothing, and leaves its idempotency key free.

**Kind.** History (1, 3); liveness (2).

**SQL check**, with the workbench's record `wb.enqueues (task_id, idempotency_key, queue, committed boolean)`:

```sql
SELECT e.task_id, e.committed FROM wb.enqueues e
LEFT JOIN ripresa.tasks t USING (task_id)
WHERE (e.committed AND t.task_id IS NULL)
   OR (NOT e.committed AND t.task_id IS NOT NULL);
```

Liveness is model-checked (`EventuallyTerminal`, under weak fairness for `tick` and claims) and tested by E15's crash scenarios.

## I7 · Flow-control slots (E09, provisional)

**Statement.** For each flow-control key with limit *n*:

1. at most *n* tasks hold a slot at any commit;
2. a slot is held by `(task_id, epoch)`, and is released in the same transaction as every transition that ends that attempt, so a slot outlives its attempt only when the lease is lost;
3. a slot whose holder's lease expired is released by the first reaper pass (`tick`) that starts after the expiry.

**Kind.** State (1, 2); history (3).

**SQL check**, with placeholder tables `ripresa.flow_keys (key, max_running)` and `ripresa.flow_slots (key, task_id, epoch)`:

```sql
-- Over-allocation.
SELECT s.key FROM ripresa.flow_slots s JOIN ripresa.flow_keys k USING (key)
GROUP BY s.key, k.max_running HAVING count(*) > k.max_running;

-- A slot held by something other than a live running attempt.
SELECT s.key, s.task_id, s.epoch FROM ripresa.flow_slots s
LEFT JOIN ripresa.tasks t ON t.task_id = s.task_id AND t.epoch = s.epoch
WHERE t.task_id IS NULL OR t.state <> 'running';
```

The second query must return nothing at any commit; a running row whose lease expired is a leak only until the next reaper pass, which the workbench checks by snapshotting expired holders before a `tick` and finding none of them afterwards.

## I8 · Whatever the engine accepts, every SDK can process

**Statement.** Every value stored in a task, checkpoint, message or queue setting satisfies the value profile (contract §4), checked on write; and every conforming SDK decodes and round-trips every value inside the profile (E14). So no stored row can make `claim`, a transition or `tick` fail, or make a conforming worker fail to decode a claimed task (design rule 2).

**Kind.** State.

**SQL check** for the stored side (the SDK side is E14's conformance corpus):

```sql
SELECT task_id FROM ripresa.tasks
WHERE octet_length(payload::text) > 1048576
   OR jsonb_path_exists(payload, 'strict $.**{64 to last} ? (@.type() == "object" || @.type() == "array")')
   OR jsonb_path_exists(payload, 'strict $.** ? (@.type() == "number" && @ == @.floor() && (@ > 9007199254740991 || @ < -9007199254740991))')
   OR NOT max_attempts BETWEEN 1 AND 1000
   OR NOT priority BETWEEN -32768 AND 32767
   OR NOT handler_version BETWEEN 1 AND 2147483647
   OR NOT isfinite(run_at) OR run_at < '1970-01-01' OR run_at >= '10000-01-01';
```

The same JSON conditions apply to `result`, `headers`, checkpoint values and messages, and the error rule (an object with string `type` and `message`, at most 64 KiB) to `error`. Depth counts containers: `{"a": [1]}` has depth 2, so a container at `.**` level 64 is the 65th and is rejected.

## S1–S6 · State predicates

From [state-machine §3](state-machine.md#3-states). One query, empty when all hold:

```sql
SELECT task_id, state FROM ripresa.tasks
WHERE (state IN ('succeeded', 'failed', 'cancelled')) <> (finished_at IS NOT NULL)  -- S1
   OR (cancel_requested AND state <> 'running')                                       -- S2 (OI-1)
   OR (state = 'running' AND (lease_token IS NULL OR lease_expires_at IS NULL))       -- S3
   OR (state <> 'running' AND (lease_token IS NOT NULL OR lease_expires_at IS NOT NULL)) -- S4 (should)
   OR (state = 'failed' AND error IS NULL)                                            -- S5
   OR (state = 'quarantined' AND error IS NULL);                                      -- S6
```
