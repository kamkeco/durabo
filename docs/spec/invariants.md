# Invariants

Status: reviewed core specification, epic E02; the E06 parts (I2's resolver rows, I3, I8w) are core since E06 merged and was checked against them, and the E09 part (I7) since flow control merged and its checks joined the catalog (E14 round 6). These are the properties Durabo guarantees, stated precisely enough to check. Each one has:

- a **statement**, in terms of the [state machine](state-machine.md);
- its **kind**: a *state* invariant holds in every committed snapshot; a *step* invariant constrains every transition; a *history* invariant needs a record of past events;
- where possible, a **SQL check**: a query over the engine's tables that returns the violating rows, so it passes when it returns nothing. The E15 workbench runs every state check after each scenario and at random points during fault injection; history checks need the workbench's own records;
- the **TLA+ property** that model-checks it (see [`specs/`](../../specs/)).

**Executable form.** Every check that needs nothing but the engine's tables and one snapshot is also in [`invariant-catalog.ts`](invariant-catalog.ts), with ids `I1`, `I2`, `I4`, `I5`, `I8`, `I9` and `S`, E06's `I2r`, `I3` and `I8w`, E09's `I7`, and E11's `I10`. The workbench runs it with every test: `e2e/support/invariant-catalog.ts` re-exports it, and the `invariants` fixture checks each test's database against it at teardown, so a violation fails the test (a test that leaves such data on purpose opts out of named invariants, saying why). [`catalog-evidence.sh`](catalog-evidence.sh) runs them against real installs of `main` on PostgreSQL 15, 16, 17 and 18 (the engine core with the hot path, E06 since 7e510b7 and flow control since E14 round 6, each workload on an install of its own), with the core before the hot path merged (a870110) as the claim race's negative control: legal workloads (claim, checkpoints, sleep, reclaim, complete, fail, resume, an open and a resolved receive, a step committed before an earlier receive registers, a drop and a resume at one fixed clock reading, a child wait opened and resolved, a queued message, a retry followed by `continue_as_new`; flow-control holders under a queue's limit and two keys' with a task held, slots kept through a sleep and a wait, a limit lowered below its holders, and a woken task taking its kept slot over and paying the debt) leave every query empty (20 legal snapshots), and each of 33 kinds of injected corruption (42 injections in all) makes its query return rows, with no query raising. E17's `I9` was run the same way on PostgreSQL 15, 16, 17 and 18 against the branch that adds `expire_at` (ws/e17-machinery, 8293d9f), whose three corruptions (a final task without `expire_at`, one before `finished_at`, and one kept by a task that isn't final) each return a row; on an engine without the column the script skips them, and `I9` finds nothing. The claim race that made `I4` check 1 report a legal claim on the core before the hot path merged leaves it empty on `main` (I4). Run with `CATALOG` set to f691437's catalog, the same script fails 24 of its expectations: every reproduction of the re-review's F3, F6 and F11. Left out of the catalog: checks that need the workbench's records (I1's call log, I2 immutability, I3's message cardinality, I6), checks that compare with the checking session's clock (the first I4 query), and I7's conditional checks (the flow tests' `I7_QUERIES`, I7).

Table and column names follow the engine core's schema on `main` (`sql/durabo/050_tables.sql`, `055_attempt_responses.sql`): `durabo.tasks (id, state, epoch, failures, max_attempts, run_at, lease_token, worker_id, cancel_requested, result, error, finished_at, …)`, `durabo.leases (task_id, expires_at)`, `durabo.attempts (task_id, epoch, worker_id, started_at, ended_at, outcome, error, and the response record: lease_token, operation, request_hash, response_status, response_at)`, `durabo.checkpoints (task_id, seq, kind, name, value, epoch, created_at)`, with E06's `written_by` (I2), and `durabo.audit (id, seq, at, actor, on_behalf_of, action, task_id, details)`. E06's are `main`'s (`sql/durabo/500_waits.sql`); E09's are placeholders. Every SQL check assumes retention (T22) hasn't deleted rows since the scenario started.

**Over both places (E17).** A final transition moves its task out of `durabo.tasks` into `durabo.finished` (or its overflow table, `durabo.finished_overflow`), and its history out of each history table (`durabo.checkpoints`, `durabo.attempts`, `durabo.messages`, `durabo.wait_results`) into that table's finished twin, partly at once and the rest through `tick`'s history job ([history placement and moves](../../.ael/history.k)). Several invariants bite exactly on finished tasks, so every check on this page reads those five through views over both places in the session's temporary schema, `pg_temp.tasks` and one for each history table (`pg_temp.checkpoints`, ...), which the block below creates from the engine's own list of history tables (`durabo.history_tables`), with the live tables' columns in order. Run it once in the session that runs the checks, as a role that may read the `durabo` schema's tables and create temporary objects (the engine's owner, say: the checks read engine tables directly, which no `durabo_v1` role may); a check run without it fails on the missing view instead of silently reading the live tables alone. The tables a check reads by their own names (`durabo.waits`, `durabo.leases`, the flow tables, `durabo.audit`, `durabo.queues`) hold no finished task's rows. The e2e harness reads the catalog's queries over both places the same way, through views of its own (`durabo_test`, `e2e/fixtures/db.ts`).

```sql {data-test="both-places"}
-- Every task, live or finished, and every row of each history table, live or moved.
DO $views$
DECLARE
  v_cols text;
  v_m record;
BEGIN
  SELECT string_agg(format('%I', a.attname), ', ' ORDER BY a.attnum) INTO v_cols
    FROM pg_attribute a WHERE a.attrelid = 'durabo.tasks'::regclass AND a.attnum > 0 AND NOT a.attisdropped;
  EXECUTE format('CREATE OR REPLACE TEMP VIEW tasks AS SELECT %s, ''active''::text AS place FROM durabo.tasks'
    || ' UNION ALL SELECT %s, ''bucket'' FROM durabo.finished UNION ALL SELECT %s, ''overflow'' FROM durabo.finished_overflow',
    v_cols, v_cols, v_cols);
  FOR v_m IN SELECT h.live, l.relname AS live_name, t.relname AS twin_name FROM durabo.history_tables h
             JOIN pg_class l ON l.oid = h.live JOIN pg_class t ON t.oid = h.twin LOOP
    SELECT string_agg(format('%I', a.attname), ', ' ORDER BY a.attnum) INTO v_cols
      FROM pg_attribute a WHERE a.attrelid = v_m.live AND a.attnum > 0 AND NOT a.attisdropped;
    EXECUTE format('CREATE OR REPLACE TEMP VIEW %I AS SELECT %s FROM durabo.%I UNION ALL SELECT %s FROM durabo.%I',
      v_m.live_name, v_cols, v_m.live_name, v_cols, v_m.twin_name);
  END LOOP;
END $views$;
```

**A task whose deletion has begun.** Retention and `purge` mark a task `deleting` (B4-R3) once they have deleted part of its history and left its row for a later batch, and they mark only a final task's finished row, in `durabo.finished` or its overflow table (`430_tick_retention.sql`, `435_purge.sql`): through the views, a task whose `place` is `bucket` or `overflow`. Such a task is gone for every action, and any part of its history may be left (contract section 8, "Retention"): a batch deletes what fits, checkpoints first, and a purge passes over rows other sessions hold. So the checks of how its rows relate to each other (an attempt for every epoch and every checkpoint, a wait's outcome for its child rows, the patches' numbering: I2, I3, I5, I10) leave such a task out, read as `coalesce((to_jsonb(t) ->> 'deleting')::boolean AND t.state IN ('succeeded', 'failed', 'cancelled') AND to_jsonb(t) ->> 'place' IN ('bucket', 'overflow'), false)` (`deleting` is E17's column, read through `to_jsonb` as `place` is), and every surviving row's own checks still apply. No other task is left out: S fails a mark on any other, so a mark set by mistake can't hide a live task's lost history.

## Summary

| # | Invariant | Kind | SQL check | TLA+ property |
|---|---|---|---|---|
| I1 | at most one live lease per task; only the current epoch changes a running task; expired authority never revives | state + step | yes | `LeaseFencing!AtMostOneLiveLease`, `LeaseFencing!OnlyCurrentEpochWrites`, `LeaseFencing!ExpiredCallsFail`, `LeaseFencing!NoRevival` |
| I2 | a checkpoint is written either by the lease holder through the fence, or by a wait's resolver for exactly one open registration of that wait | step + history | yes (resolver rows: E06 tables) | `LeaseFencing!CheckpointsFenced`, `WaitMailbox!CheckpointProvenance` |
| I3 | every wait resolves at most once, with its outcome recorded as its checkpoint; no lost wake-up; resolution is eventual only given a deadline, a message, children finishing or a cancellation (E06) | state + history + liveness | yes (E06 tables) | `WaitMailbox!WaitResolvedOnce`, `WaitMailbox!NoLostWakeup`, `WaitMailbox!ReplaySeesOutcome`, `WaitMailbox!DeadlineWaitResolves`, `WaitMailbox!SentMessageWakes`, `ChildCancel!ParentWokenOnce` |
| I4 | no task runs before its `run_at` by the database clock | state + history | yes | `LeaseFencing!NoRunBeforeDue` |
| I5 | epochs only increase; suspending or releasing never uses up a retry | state + step | yes | `LeaseFencing!EpochMonotonic`, `LeaseFencing!FailuresCountOnlyFailures` |
| I6 | a committed task is never lost; a rolled-back enqueue never becomes visible | history + liveness | with workbench records | `LeaseFencing!EventuallyTerminal`, `ChildCancel!CascadeTerminates` |
| I7 | flow-control slots are never over-allocated, never granted at the limit in force, belong to an attempt, and are freed by the first reaper pass that can lock a dead holder's row, with nothing waiting for `put_queue` (E09) | state + history + liveness | yes (checks 1 to 3) | `FlowSlots!SlotsNeverOverAllocated`, `FlowSlots!NoGrantAtLimit`, `FlowSlots!SlotsOwnedByAttempts`, `FlowSlots!EligibleSlotFreedInPass`, `FlowSlots!ExpiredSlotEventuallyFreed`, `FlowSlots!NoWorkerWaitsOnPutQueue`, `FlowSlots!RemovedLimitCleared` |
| I8 | every accepted value can be processed by every conforming SDK | state | yes (E06's messages and child records: `I8w`) | none: tested by E14 |
| I9 | a final task has `expire_at` = `finished_at` + some retention ≥ 0, fixed at its final transition; a task that isn't final has none (E17) | state | yes | none: tested by E17's e2e tests |
| M1 | every live gauge summed from the metric deltas equals the count of its tasks, per queue, routing key and state (E18) | state | yes (E18 tables) | none: tested by E18's e2e tests and `MetricRounds` (round 1b) |
| I10 | a run's patches are its only checkpoints at negative seqs, −1 to −n in the order taken, at most 1,000, each change id once (E11) | state | yes | `PatchGuard!GuardHolds` (the guard; these rows are its storage) |
| S1–S6 | state predicates of [state-machine §3](state-machine.md#3-states) | state | yes | `LeaseFencing!StatePredicates` |

## I1 · One live lease, and only the current epoch writes

**Statement.** For every task, at every commit:

1. at most one attempt has outcome `running`, and one does exactly when the task is `running`; its epoch is the task's `epoch`;
2. every write that requires the lease (state-machine §5: a transition, a checkpoint, a renewal) commits only if the whole fence holds at one sample: under the task row lock, `state = 'running'`, the caller's epoch and token equal the row's, and the lease expiry (`durabo.leases.expires_at`) is later than `durabo.fence_now()`, the database time sampled after that lock was taken. A call whose statement began while the lease was live, but which got the lock after the expiry, fails like one that began after it. Time that passes after a sample that passed doesn't revoke the transaction: it holds the row lock that any takeover needs;
3. a takeover (a claim at epoch `e + 1`) is only possible after a transition out of `running` for epoch `e` has committed;
4. on a database clock that doesn't run backwards, expired authority never revives: once `fence_now()` has passed a lease's expiry, no renewal extends it and no call writes under it again. Every lease-owned call whose fence fails returns `lease_lost` (`lost` in `renew`) and writes nothing, with one exception (OI-15): an exact repeat of a call that ended the attempt before the expiry (the same task, epoch, token and operation, with arguments equal as `jsonb`) gets that call's recorded answer, a read-only acknowledgement that writes nothing and grants no authority. Any other call, a repeat with other arguments included, gets `lease_lost`.

Several workers may *run* the same task at once: a worker cut off by a partition keeps executing after its lease has gone (see [failure-model](failure-model.md)). I1 says only one of them can *change* the task; the others' calls return `lease_lost` and write nothing.

**Kind.** (1) state; (2), (3) and (4) step.

**SQL check** (1):

```sql {data-test="i1"}
-- More than one running attempt for a task.
SELECT task_id FROM pg_temp.attempts
WHERE outcome = 'running' GROUP BY task_id HAVING count(*) > 1;

-- A running task without its running attempt, a running attempt without a
-- running task, or a running attempt from another epoch.
SELECT t.id, t.state, t.epoch, a.epoch AS attempt_epoch
FROM pg_temp.tasks t
FULL JOIN (SELECT * FROM pg_temp.attempts WHERE outcome = 'running') a
  ON a.task_id = t.id
WHERE (t.state = 'running') IS DISTINCT FROM (a.task_id IS NOT NULL)
   OR a.epoch IS DISTINCT FROM CASE WHEN t.state = 'running' THEN t.epoch END;
```

For (2) the workbench logs every lease-owned call with its `(task_id, epoch, lease_token)`, arguments and result. After a run, every call that returned something other than `lease_lost` must have used the epoch current when it committed, or (OI-15, built in the engine core) be a replayed acknowledgement: a repeat with the same token and operation as a call that ended the attempt, with arguments equal as `jsonb`, whose reply repeats that call's response exactly and which wrote nothing. Every other call made with an older epoch must have returned `lease_lost`. Neither may change the task row or the checkpoints (compare `xmin` and the checkpoint set before and after). For (4) the workbench also records each call's start time on the database clock and the lease expiry in force then (the last one a committed claim or renewal set): a call that started at or after that expiry must have returned `lease_lost` or such an acknowledgement; and every timestamp a committed call wrote (a checkpoint's `created_at`, an attempt's `ended_at`, a renewal's new expiry less its `lease_ms`) must fall before the expiry in force when it committed, which catches a call that began while the lease was live and committed after waiting past the expiry. `LeaseFencing` checks both halves (`ExpiredCallsFail`), with the broken variants `LeaseFencingStaleCall` (the fence tested on the statement's start), `LeaseFencingReplayLoose` (a repeat matched on its operation alone) and `LeaseFencingReplayWrites` (a matched repeat runs its transition again).

## I2 · Checkpoints are fenced, or resolve one registered wait

**Statement.** Every checkpoint row `(task_id, seq)` records who wrote it, in `written_by`, and with which `epoch`. There are exactly two writers:

1. **Holder rows** (`written_by = 'holder'`): `put_checkpoint`, `sleep`, and every durable operation the lease holder records itself (a `spawn`, a `send`, a wait that resolves at once). Such a row commits only in a transaction that holds the task's row lock and, under it, passed the fence of I1(2). Its `epoch` is the epoch of the attempt that was `running` at that moment, and its `created_at` is `durabo.fence_now()` sampled under that lock, so it falls within that attempt's lifetime.
2. **Resolver rows** (`written_by = 'resolver'`, E06): the outcome of a wait that an attempt registered when it ended `waiting` (T10). The wait's resolver (a `send`, a child's final transition, `tick`'s wait-deadline job, or `cancel`: T11a, T11b, T11c) writes it in a transaction that holds the *waiting* task's row lock and finds that registration still open, and closes the registration in the same transaction. The row carries the registering attempt's epoch, not the resolver's, and is written after that attempt ended. Each registration `(task_id, seq, epoch)` is resolved by at most one row, and each resolver row resolves exactly one registration. A registration dropped without an outcome (quarantine, a start or total deadline: T13, T18) gets no row; the resumed task registers the wait again at the same `seq` under a new epoch.

Once committed, a row never changes (first write wins): a later holder write to the same `seq` with the same kind and name returns `exists` with the stored value, and with a different kind or name returns `conflict`. Rows are deleted only with their task (retention, T22, or `purge`, over one or more batches, the task marked `deleting` from the first until its row goes too) or by `continue_as_new` (E06), never one by one.

**Kind.** Step (the fence; the resolution); history (immutability).

**SQL check.** Every timestamp involved is a `durabo.fence_now()` sample taken under the task's row lock (state-machine §5), and transactions on one task take that lock one at a time, so on a database clock that doesn't run backwards their samples are in commit order. A backward clock jump breaks that order, and these queries can then report rows that were written correctly (failure-model, clock jumps).

```sql {data-test="i2"}
-- A holder row whose epoch has no attempt (unless its task's deletion has begun), or written
-- outside that attempt's lifetime.
SELECT c.task_id, c.seq, c.epoch
FROM pg_temp.checkpoints c
LEFT JOIN pg_temp.attempts a ON a.task_id = c.task_id AND a.epoch = c.epoch
WHERE c.written_by = 'holder'
  AND CASE WHEN a.task_id IS NULL
           THEN NOT EXISTS (SELECT 1 FROM pg_temp.tasks t WHERE t.id = c.task_id
                              AND coalesce((to_jsonb(t) ->> 'deleting')::boolean
                                           AND t.state IN ('succeeded', 'failed', 'cancelled')
                                           AND to_jsonb(t) ->> 'place' IN ('bucket', 'overflow'), false))
           ELSE c.created_at < a.started_at OR c.created_at > coalesce(a.ended_at, 'infinity') END;

-- A resolver row that isn't the outcome of the wait the attempt of its epoch registered
-- (catalog I2r): not a wait kind; that attempt didn't end `waiting`, or ended it on an
-- operation that registers another kind (`receive` for receive, `wait_tasks` for wait), or
-- on a registration at another seq or under another name (the attempt's `wait_seq` and
-- `wait_name`, which outlive the wait row), or ended after the row was written; another
-- resolver row has the same epoch; or a wait at that epoch or seq is still open.
SELECT c.task_id, c.seq, c.kind, c.epoch
FROM pg_temp.checkpoints c
LEFT JOIN pg_temp.attempts a ON a.task_id = c.task_id AND a.epoch = c.epoch
WHERE c.written_by = 'resolver'
  AND (c.kind NOT IN ('receive', 'wait')
       OR CASE WHEN a.task_id IS NULL
               THEN NOT EXISTS (SELECT 1 FROM pg_temp.tasks t WHERE t.id = c.task_id
                                  AND coalesce((to_jsonb(t) ->> 'deleting')::boolean
                                               AND t.state IN ('succeeded', 'failed', 'cancelled')
                                               AND to_jsonb(t) ->> 'place' IN ('bucket', 'overflow'), false))
               ELSE a.outcome IS DISTINCT FROM 'waiting'
                 OR a.operation IS DISTINCT FROM CASE c.kind WHEN 'receive' THEN 'receive' ELSE 'wait_tasks' END
                 OR c.seq IS DISTINCT FROM a.wait_seq
                 OR c.name IS DISTINCT FROM a.wait_name
                 OR c.created_at < a.ended_at END
       OR EXISTS (SELECT 1 FROM pg_temp.checkpoints r
                  WHERE r.task_id = c.task_id AND r.epoch = c.epoch
                    AND r.written_by = 'resolver' AND r.seq <> c.seq)
       OR EXISTS (SELECT 1 FROM durabo.waits w
                  WHERE w.task_id = c.task_id AND (w.epoch = c.epoch OR w.seq = c.seq)));

-- Any other provenance.
SELECT task_id, seq, written_by FROM pg_temp.checkpoints
WHERE written_by IS NULL OR written_by NOT IN ('holder', 'resolver');
```

The resolver query reads E06's `durabo.waits (task_id, seq, epoch, …)`, which holds a wait exactly while it is open, and the response record E06 leaves on the registering attempt (`operation`, OI-15, and the registration's `wait_seq` and `wait_name`, written by the update that ends the attempt `waiting`). It checks "exactly one registration" whole: the kind against the operation that registered it, the `seq` and name against the registration's, which the attempt keeps after the wait row is deleted (until S2 they were kept nowhere, and a resolver row moved to another `seq` of the same kind passed), the epoch, that the row was written at or after that attempt ended, and at most one resolver row per registering epoch. It makes no assumption about the holder rows of that epoch: concurrent durable calls get their `seq` in program order but commit in any order (coordinator, concurrent durable calls), so a step at `seq` 1 can commit before the receive at `seq` 0 registers. On an engine without the `written_by` column (the core, before E06), every row is a holder row; the catalog reads the column as `coalesce(to_jsonb(c)->>'written_by', 'holder')` so that the same query runs on both. A row of a task whose deletion has begun may outlive its attempt (a purge passes over the row another session holds and deletes the attempt), so for such a task the attempt's absence alone isn't a violation; a surviving attempt is still compared.

Immutability: snapshot `pg_temp.checkpoints` into `saved` before a fault-injection run and check afterwards that no saved row changed or disappeared while its task still exists:

```sql {data-test="i2-immutable"}
SELECT s.task_id, s.seq FROM saved s
LEFT JOIN pg_temp.checkpoints c USING (task_id, seq)
WHERE (c.task_id IS NULL
       AND EXISTS (SELECT 1 FROM pg_temp.tasks t WHERE t.id = s.task_id
                     AND NOT coalesce((to_jsonb(t) ->> 'deleting')::boolean
                                      AND t.state IN ('succeeded', 'failed', 'cancelled')
                                      AND to_jsonb(t) ->> 'place' IN ('bucket', 'overflow'), false)))
   OR (c.task_id IS NOT NULL
       AND (c.kind, c.name, c.value, c.epoch, c.written_by)
           IS DISTINCT FROM (s.kind, s.name, s.value, s.epoch, s.written_by));
```

A scenario that uses `continue_as_new` must take a new snapshot after it, since that deletes the task's rows on purpose.

A writer can bypass the lease check altogether or check without locking the task row, letting a takeover commit between the check and the write (see [A19 and P6](research-faults.md) for the two cases). The broken variants `LeaseFencingNoFence` and `LeaseFencingNoLock` reproduce both faults. The resolver half has no lease to check: what makes it safe is the waiting task's row lock and the open registration, the protocol `WaitMailbox` models (`CheckpointProvenance`, and `NoLostWakeup` with its two broken variants).

## I3 · Waits resolve at most once (E06)

**Statement.** Every wait a task registers (T10: on a message or on children, with or without a deadline) is identified by its registration `(task_id, seq, epoch)`, and:

1. **at most once** (safety): it is resolved by at most one transaction, with outcome `value` (T11a), `timeout` (T11b) or `cancelled` (T11c), or dropped without an outcome (T11d, by a maintenance quarantine or a total deadline); never two of these, never twice;
2. **recorded**: a resolution writes the outcome as the resolver checkpoint of `seq` in the transaction that closes the registration (I2), so every replay of that `seq` sees the outcome and nothing else. A dropped registration leaves `seq` empty: the resumed task's replay registers the wait again at the same `seq`, under a new epoch, and the messages it could take are still in the mailbox;
3. **no lost wake-up** (state): once no transaction is in flight, no wait is open while its wake source is present: no queued message on the topic an open receive waits for, no open wait on children that have all finished;
4. **messages**: each message is received by at most one wait, and each received value came from exactly one message;
5. **eventually** (liveness, conditional): a wait with a deadline is resolved, since `tick` keeps running (A5, A6); a wait a message or a child's completion satisfies is resolved by that transaction; cancelling a waiting task resolves its wait `cancelled` and ends the task `cancelled` (T11c). A wait without a deadline that nothing satisfies and nobody cancels stays open for ever, and its task stays `waiting`: parked, visibly (G3). That is allowed, not a violation.

Only a `waiting` task has an open wait, and it has exactly one: the one its latest attempt registered.

**Kind.** History (1, 4); state (2's consistency, 3); liveness (5).

**SQL check**, against E06's tables on `main`: `durabo.waits (task_id, seq, kind, name, epoch, topic, children, mode, deadline_at, …)`, one row per task, which exists exactly while the wait is open; `durabo.messages (task_id, topic, position, payload, …)`, the messages not yet received; and `durabo.wait_results (task_id, seq, idx, child_id, state, result, error, finished_at, recorded)`, what a child wait recorded when it resolved, one row per child in the caller's order (mode `all`) or the winner (mode `first`), immutable. A resolved wait leaves no `waits` row behind; its outcome is the checkpoint at its `seq`, a resolver row (I2) unless it resolved at once, and a child wait's outcome `{"outcome": "value", "value": {"mode": "all", "count"}}` or `{"mode": "first", "count": 1, "index"}` points at its rows.

```sql {data-test="i3"}
-- A waiting task without its wait, a wait on a task that isn't waiting, or a wait
-- not registered by the task's latest attempt, which must have ended `waiting`.
SELECT coalesce(t.id, w.task_id) AS task_id, t.state, w.seq
FROM pg_temp.tasks t
FULL JOIN durabo.waits w ON w.task_id = t.id
LEFT JOIN pg_temp.attempts a ON a.task_id = w.task_id AND a.epoch = w.epoch
WHERE (t.state = 'waiting') IS DISTINCT FROM (w.task_id IS NOT NULL)
   OR (w.task_id IS NOT NULL
       AND (w.epoch IS DISTINCT FROM t.epoch OR a.outcome IS DISTINCT FROM 'waiting'));

-- An open wait whose seq already has a checkpoint (resolved but not closed), or a lost
-- wake-up: a queued message on the very topic an open receive waits for, or an open child
-- wait whose condition holds (all: every child is a final task; first: one is). A child
-- retention deleted counts as unfinished, so it never makes a false alarm.
SELECT w.task_id, w.seq FROM durabo.waits w
WHERE EXISTS (SELECT 1 FROM pg_temp.checkpoints c
              WHERE c.task_id = w.task_id AND c.seq = w.seq)
   OR (w.kind = 'receive'
       AND EXISTS (SELECT 1 FROM pg_temp.messages m
                   WHERE m.task_id = w.task_id AND m.topic = w.topic))
   OR (w.kind = 'wait' AND w.mode = 'all'
       AND NOT EXISTS (SELECT 1 FROM unnest(w.children) AS ch(id)
                       LEFT JOIN pg_temp.tasks c ON c.id = ch.id
                       WHERE c.state IS NULL OR c.state NOT IN ('succeeded', 'failed', 'cancelled')))
   OR (w.kind = 'wait' AND w.mode = 'first'
       AND EXISTS (SELECT 1 FROM unnest(w.children) AS ch(id)
                   JOIN pg_temp.tasks c ON c.id = ch.id
                   WHERE c.state IN ('succeeded', 'failed', 'cancelled')));

-- A wait outcome that is null, not one of the three, or doesn't match its value.
SELECT task_id, seq, value FROM pg_temp.checkpoints
WHERE kind IN ('receive', 'wait')
  AND (jsonb_typeof(value) IS DISTINCT FROM 'object'
       OR value->>'outcome' IS NULL
       OR value->>'outcome' NOT IN ('value', 'timeout', 'cancelled')
       OR (value->>'outcome' = 'value') <> (value ? 'value'));

-- Registrations that ended with no outcome other than by a drop (T11d). Unresolved: the
-- attempt ended `waiting`, no wait is open at its epoch, no resolver row carries it, and no
-- later continue_as_new deleted its checkpoints. Each must be a drop the task still shows
-- (quarantined, failed or cancelled at that epoch) or one a resume followed. Every resume
-- audit row records the task's epoch, which pairs it with its drop exactly. Not for a task whose
-- deletion has begun: retention deletes its checkpoints before its attempts.
SELECT u.task_id, u.state, u.unresolved, u.unpaired
FROM (SELECT a.task_id, t.state, count(*) AS unresolved,
             count(*) FILTER (WHERE NOT (
               (t.state IN ('quarantined', 'failed', 'cancelled') AND t.epoch = a.epoch)
               OR EXISTS (SELECT 1 FROM durabo.audit x
                          WHERE x.task_id = a.task_id AND x.action = 'resume'
                            AND x.details -> 'epoch' = to_jsonb(a.epoch)))) AS unpaired
      FROM pg_temp.attempts a
      JOIN pg_temp.tasks t ON t.id = a.task_id
      WHERE a.outcome = 'waiting'
        AND NOT coalesce((to_jsonb(t) ->> 'deleting')::boolean
                         AND t.state IN ('succeeded', 'failed', 'cancelled')
                         AND to_jsonb(t) ->> 'place' IN ('bucket', 'overflow'), false)
        AND NOT EXISTS (SELECT 1 FROM durabo.waits w
                        WHERE w.task_id = a.task_id AND w.epoch = a.epoch)
        AND NOT EXISTS (SELECT 1 FROM pg_temp.checkpoints c
                        WHERE c.task_id = a.task_id AND c.epoch = a.epoch
                          AND c.written_by = 'resolver')
        AND NOT EXISTS (SELECT 1 FROM pg_temp.attempts s
                        WHERE s.task_id = a.task_id AND s.epoch > a.epoch
                          AND s.outcome = 'succeeded' AND s.operation = 'continue_as_new')
      GROUP BY a.task_id, t.state) u
WHERE u.unpaired > 0;

-- A child wait's records that don't match its outcome: a value outcome whose rows aren't
-- exactly idx 0..count-1 (mode all) or the one winner at its index (mode first); rows of no
-- such outcome; a recorded child that is still a task but not the waiter's child; a
-- recorded failure without its error, or a result on a child that didn't succeed. Every
-- outcome is first checked alone, in the shape the engine validates (mode all with a whole
-- count of 1 to 1,000; mode first with count 1 and a whole index of 0 to 999; no other key).
-- For a task whose deletion has begun, the outcome and its rows may each be partial: only
-- rows outside a surviving outcome, or an outcome out of shape.
WITH cw AS (SELECT task_id, seq, value -> 'value' AS v,
                   coalesce(CASE
                     WHEN jsonb_typeof(value -> 'value') IS DISTINCT FROM 'object' THEN false
                     WHEN (value -> 'value') - 'count' = '{"mode": "all"}'::jsonb THEN CASE
                       WHEN jsonb_typeof(value -> 'value' -> 'count') IS DISTINCT FROM 'number' THEN false
                       ELSE (value -> 'value' ->> 'count')::numeric BETWEEN 1 AND 1000
                            AND (value -> 'value' ->> 'count')::numeric = trunc((value -> 'value' ->> 'count')::numeric) END
                     WHEN (value -> 'value') - 'index' = '{"mode": "first", "count": 1}'::jsonb THEN CASE
                       WHEN jsonb_typeof(value -> 'value' -> 'index') IS DISTINCT FROM 'number' THEN false
                       ELSE (value -> 'value' ->> 'index')::numeric BETWEEN 0 AND 999
                            AND (value -> 'value' ->> 'index')::numeric = trunc((value -> 'value' ->> 'index')::numeric) END
                     ELSE false END, false) AS shaped
            FROM pg_temp.checkpoints
            WHERE kind = 'wait' AND value ->> 'outcome' = 'value'),
     rs AS (SELECT task_id, seq, count(*) AS n, min(idx) AS lo, max(idx) AS hi
            FROM pg_temp.wait_results GROUP BY task_id, seq)
SELECT coalesce(cw.task_id, rs.task_id) AS task_id, coalesce(cw.seq, rs.seq) AS seq
FROM cw FULL JOIN rs ON rs.task_id = cw.task_id AND rs.seq = cw.seq
LEFT JOIN pg_temp.tasks t ON t.id = coalesce(cw.task_id, rs.task_id)
WHERE CASE WHEN coalesce((to_jsonb(t) ->> 'deleting')::boolean
                         AND t.state IN ('succeeded', 'failed', 'cancelled')
                         AND to_jsonb(t) ->> 'place' IN ('bucket', 'overflow'), false) THEN
        rs.lo < 0
        OR (cw.task_id IS NOT NULL AND CASE
              WHEN NOT cw.shaped THEN false
              WHEN cw.v ->> 'mode' = 'all' THEN
                rs.n IS NULL OR (rs.n <= (cw.v ->> 'count')::numeric AND rs.hi < (cw.v ->> 'count')::numeric)
              ELSE rs.n IS NULL OR (rs.n = 1 AND rs.lo = (cw.v ->> 'index')::numeric) END IS NOT TRUE)
      ELSE cw.task_id IS NULL
        OR CASE
             WHEN NOT cw.shaped THEN false
             WHEN cw.v ->> 'mode' = 'all' THEN
               coalesce(rs.n, 0) = (cw.v ->> 'count')::numeric
               AND (rs.n IS NULL OR (rs.lo = 0 AND rs.hi = rs.n - 1))
             ELSE rs.n = 1 AND rs.lo = (cw.v ->> 'index')::numeric END IS NOT TRUE END
UNION ALL
SELECT r.task_id, r.seq FROM pg_temp.wait_results r
LEFT JOIN pg_temp.tasks ch ON ch.id = r.child_id
WHERE (ch.id IS NOT NULL AND ch.parent_id IS DISTINCT FROM r.task_id)
   OR (r.state = 'failed' AND r.error IS NULL)
   OR (r.result IS NOT NULL AND r.state <> 'succeeded');
```

The fourth query places resets and drops by epochs and counts, never by time. Equal clock samples are legal (a fixed `durabo.fake_now`, or a microsecond clock that doesn't advance), and audit rows carry `durabo.now()`, the statement's start, so a resume issued in a statement that began before the drop it follows would carry an earlier time than the drop. The engine's resume audit row records the state it left, the counts it cleared and the task's epoch (revised OI-14's round), so each drop pairs with its resume exactly; the count form that served before, which a corruption could hide behind an unrelated resume of the same task, is gone.

Message cardinality, I3(4), is a history check: `receive` deletes the message it takes and keeps its payload only as its checkpoint, so no snapshot shows a message twice. The workbench records each send (target, topic, `position`) and each receive's checkpoint, and checks both directions: each sent message is received by at most one wait, and each received value came from exactly one sent message (the inverse provenance). Making that a plain query needs the receive's checkpoint to record the message's `position`, which E06 should consider when its tables settle.

A sender can miss an uncommitted wait while the waiter misses the concurrent message. In `Kludex/pgtask` at `4de9289baf620b995650d2713374edc6c7265079`, `wait_for_signal` takes `FOR UPDATE` on the task row. A signal insert's foreign key takes a conflicting `FOR KEY SHARE` lock (`0001_initial.sql:251,1659,1747`). Weakening the first lock to `FOR NO KEY UPDATE` would reopen the race.

Durabo requires the waiter and every waker to serialise on the waiting task's row lock (state-machine T10, T11a–T11d). The broken variants `WaitMailboxWaiterNoLock` and `WaitMailboxSenderNoLock` drop it on either side, and `ChildCancelChildNoLock` drops it at child completion. TLC finds a lost wake-up in each.

**Isolation.** The lock alone is enough only under READ COMMITTED, where the statement that reads the mailbox or the children starts after the lock was granted. Under REPEATABLE READ or SERIALIZABLE a transaction reads through a snapshot taken at its first statement, possibly before it got the lock, and a lock without a write lets that stale snapshot act: the E06 review reproduced a permanent lost wake-up this way. The engine's rule, for every isolation level: **every operation that can affect a wait writes the waiting task's row before it reads what the wait depends on** (the mailbox, the children, the wait itself). Then, under REPEATABLE READ or SERIALIZABLE, a transaction whose snapshot predates another's write to that row fails with `40001` instead of acting on it, and the caller retries. `WaitMailbox` and `ChildCancel` model row locks and READ COMMITTED statement snapshots only; they say nothing about the other levels (traceability).

E06's decisions refine this (coordinator, `epics/STATUS.md`): a wait on all children records each child's final state, result and error as of the resolution, one row per child in the caller's order and immutable afterwards, and a wait on the first child records its winner the same way. Those records are snapshots, so they are what lets retention delete the child afterwards: retention keeps a finished task while its parent isn't final and no resolved wait of the parent has recorded it, and while it has any descendant (`retention_keeps` on `main` keeps a task while any child row of it exists, and while its cascade is pending); a recorded child result may outlive its child, and a later wait over a deleted child reads the parent's most recent record of it (by `recorded`). A child that is gone without a record is an error, never a null success. The checks above follow E06's tables on `main`.

## I4 · Nothing runs before its time

**Statement.** A task is claimed only from `ready`; it becomes `ready` only when `run_at <= durabo.fence_now()`, sampled under its row lock (T01, T02, T06, T08, T09, T11a, T11b, T21); and a claim samples its attempt's `started_at` the same way, after locking the row. So, on a database clock that doesn't run backwards, no attempt starts before the `run_at` in force. After a durable sleep, no later attempt writes a checkpoint, and the task doesn't complete, before the stored `wake_at`, unless an administrator's resume made it ready earlier (a replayed sleep then suspends again until the same time, T8). Worker clocks play no part (design rule 5).

**Built.** The lease-owned calls sample after their lock, and so does the claim since the hot path merged into `main` (2694f19): it samples `fence_now()` after each row lock (contract §7, the claimed row's `now` column). Before that, the engine core's claim computed `started_at`, the lease and the attempt deadline from `durabo.now()`, the statement's start, so a claim whose statement began before a promotion and took the task after it recorded `started_at` before `run_at`, and check 1 reported a legal claim. `catalog-evidence.sh` runs that race on both: one row on a870110, the core before the merge, and none on `main`. `enqueue` has no task row to lock: it judges an idempotency reservation's liveness with `fence_now()` after the reservation's lock and computes `run_at` from the statement's time, which only makes a task due earlier than a post-lock time would, never runnable before its `run_at`.

A backward jump of the database clock breaks this as the clock reads, though not in elapsed time: a task that became `ready` before a jump of *d* can be claimed at a reading up to *d* before its `run_at`, because a claim doesn't test `run_at` again, and the checks below then report it (failure-model, clock jumps).

**Kind.** State; history for sleeps.

**SQL check:**

```sql {data-test="i4"}
-- A ready task that isn't due. Uses the checking session's clock, so it is
-- only meaningful when that session runs on the scenario's clock (not in the catalog).
SELECT id FROM pg_temp.tasks WHERE state = 'ready' AND run_at > durabo.now();

-- A current attempt that started early (catalog I4, check 1).
SELECT t.id AS task_id, t.run_at, a.started_at FROM pg_temp.tasks t
JOIN pg_temp.attempts a ON a.task_id = t.id AND a.epoch = t.epoch
WHERE t.state = 'running' AND a.started_at < t.run_at;

-- A sleep's stored wake time, or NULL when the value is malformed. It accepts the engine's
-- reader's form (ISO 8601 with a T or a space, Z or an offset) and checks each field's range
-- before the cast, so the cast can't raise; PostgreSQL's 24:00 and leap-second extensions, which
-- the engine never writes, count as malformed. Not jsonpath's datetime(): before PostgreSQL 17 it
-- doesn't read the engine's form, so on 15 and 16 every sleep would read as malformed.
CREATE TEMP VIEW sleeps AS
SELECT task_id, seq, epoch, value,
       (SELECT CASE
            WHEN r.m IS NULL THEN NULL
            WHEN r.m[1]::int < 1 OR r.m[2]::int NOT BETWEEN 1 AND 12 THEN NULL
            WHEN r.m[3]::int NOT BETWEEN 1
                 AND extract(day FROM make_date(r.m[1]::int, r.m[2]::int, 1) + interval '1 month' - interval '1 day') THEN NULL
            WHEN r.m[4]::int > 23 OR r.m[5]::int > 59 OR coalesce(r.m[6]::int, 0) > 59
                 OR coalesce(r.m[7]::int, 0) > 15 OR coalesce(r.m[8]::int, 0) > 59 THEN NULL
            ELSE (value ->> 'wake_at')::timestamptz END
       FROM regexp_match(CASE WHEN jsonb_typeof(value -> 'wake_at') = 'string' THEN value ->> 'wake_at' END,
              '^([0-9]{4})-([0-9]{2})-([0-9]{2})[Tt ]([0-9]{2}):([0-9]{2})(?::([0-9]{2})(?:[.][0-9]{1,9})?)?(?:[Zz]|[+-]([0-9]{2})(?::?([0-9]{2}))?)$') AS r(m)) AS wake_at
FROM pg_temp.checkpoints WHERE kind = 'sleep';

-- A checkpoint of a later attempt written before the wake time (check 2), for a task no
-- resume has let run before it.
SELECT s.task_id, s.seq AS sleep_seq, c.seq FROM sleeps s
JOIN pg_temp.checkpoints c ON c.task_id = s.task_id AND c.seq > s.seq AND c.epoch > s.epoch
WHERE c.created_at < s.wake_at
  AND NOT EXISTS (SELECT 1 FROM durabo.audit r WHERE r.task_id = s.task_id AND r.action = 'resume');

-- Success before the wake time (check 3).
SELECT s.task_id, s.seq AS sleep_seq FROM sleeps s
JOIN pg_temp.tasks t ON t.id = s.task_id
WHERE t.state = 'succeeded' AND t.finished_at < s.wake_at
  -- A resumed task's next attempt may finish without replaying the sleep (T8), as in check 2.
  AND NOT EXISTS (SELECT 1 FROM durabo.audit r WHERE r.task_id = s.task_id AND r.action = 'resume');

-- A sleep value that isn't exactly {"wake_at": <time with a zone>} within the profile (check 4).
SELECT task_id, seq, value FROM sleeps
WHERE wake_at IS NULL
   OR CASE WHEN jsonb_typeof(value) = 'object' THEN value - 'wake_at' <> '{}'::jsonb ELSE true END
   OR wake_at < '1970-01-01T00:00:00Z' OR wake_at > '9999-12-31T00:00:00Z';
```

The catalog inlines `sleeps` into each query. A malformed stored sleep is a violation row of check 4, never an error that stops the other checks (the engine itself quarantines such a task with `corrupt_checkpoint` when `sleep` replays it). All three timestamp checks compare `fence_now()` samples taken under the task's row lock (with the claim caveat above for check 1), so they hold on a monotonic database clock and can report false violations after a backward jump. Check 2 compares only checkpoints of later attempts: durable calls made beside a sleep get later `seq`s but may commit before it in its own attempt (concurrent durable calls), and after a resume that let the task run before the wake time, beside the replayed sleep that suspends again; a task ever resumed is left out of check 2 for that reason.

## I5 · Epochs only increase; suspensions are free

**Statement.** `epoch` increases by exactly one per claim and never decreases, not even on resume; a task's attempts have epochs `1..epoch` without gaps. Release, sleep, wait, cancellation and quarantine never change the budget counters, and a task that can still run is inside its budget:

- The recovery budget (revised OI-14): `failures` counts the attempts that ended `failed`, and `losses` those that ended `lost`, both since the last reset: with an epoch above `reset_epoch`, the epoch at the last reset (a resume, T19, or E06's `continue_as_new`; 0 before any). The one lost attempt not charged is the one the reaper found with a cancellation requested and ended `cancelled` (T17): the task's last attempt while the task is still `cancelled` with the reaper's provenance (`entered_by = 'l'`). A task in `scheduled`, `ready`, `held`, `running` or `waiting` has `failures < max_attempts` and `losses < max_losses`, and `failures + losses <= epoch - reset_epoch`.
- A task whose deletion has begun (`deleting`, B4-R3, on a final task's finished row: above) is gone for every action, and retention deletes its history over several batches (contract section 8, "Retention"), so its attempts may be any part of `1..epoch` and its counters aren't compared with them; no attempt of it lies outside `1..epoch`.

**Kind.** State; step for monotonicity.

**SQL check** (it reads no audit row: every reset is on the task, `reset_epoch`):

```sql {data-test="i5"}
-- Attempt epochs are not exactly 1..epoch (for a task whose deletion has begun, not within it).
SELECT t.id FROM pg_temp.tasks t
LEFT JOIN (SELECT task_id, count(*) AS n, min(epoch) AS lo, max(epoch) AS hi
           FROM pg_temp.attempts GROUP BY task_id) a ON a.task_id = t.id
WHERE CASE WHEN coalesce((to_jsonb(t) ->> 'deleting')::boolean
                         AND t.state IN ('succeeded', 'failed', 'cancelled')
                         AND to_jsonb(t) ->> 'place' IN ('bucket', 'overflow'), false)
           THEN a.lo < 1 OR a.hi > t.epoch OR a.n > t.epoch
           ELSE coalesce(a.n, 0) <> t.epoch OR coalesce(a.hi, 0) <> t.epoch
                OR (a.n > 0 AND a.lo <> 1) END;

-- Each counter isn't its own outcome since reset_epoch: the reaper's uncharged loss, the last
-- attempt of a task it cancelled, left out. Each attempt counts once, whatever resumes and
-- cancellations followed it (not cancel_requested, which a later cancel sets as a record too).
-- Not for a task whose deletion has begun: its attempts may be partial.
SELECT t.id FROM pg_temp.tasks t
CROSS JOIN LATERAL (
  SELECT count(*) FILTER (WHERE a.outcome = 'failed') AS failed,
         count(*) FILTER (WHERE a.outcome = 'lost'
                            AND NOT (a.epoch = t.epoch AND t.state = 'cancelled' AND t.entered_by = 'l')) AS lost
  FROM pg_temp.attempts a WHERE a.task_id = t.id AND a.epoch > t.reset_epoch) c
WHERE (NOT coalesce((to_jsonb(t) ->> 'deleting')::boolean
                    AND t.state IN ('succeeded', 'failed', 'cancelled')
                    AND to_jsonb(t) ->> 'place' IN ('bucket', 'overflow'), false)
       AND (t.failures <> c.failed OR t.losses <> c.lost))
   OR t.reset_epoch > t.epoch;

-- A task that can still run, past either budget.
SELECT id FROM pg_temp.tasks
WHERE state IN ('scheduled', 'ready', 'held', 'running', 'waiting')
  AND (failures >= max_attempts OR losses >= max_losses);
```

Every reset is recorded on the task, never derived from time: resume and `continue_as_new` both set `reset_epoch` to the epoch they reset at, in the update that resets the counters, so check 2 is exact with any mix of resumes and continuations, and resume's audit row also records the counts it cleared and the epoch. Before the recovery budget, the check derived each reset from audit rows and `continue_as_new` response records, a range when a task had both, and counted a lost attempt again after a cancel request and a resume (it keyed the uncharged loss on `cancel_requested`, which resume clears and a later cancel sets again); keying it on the reaper's provenance and the current state fixes both.

Monotonicity: the workbench samples `(task_id, epoch)` repeatedly and checks no sample is lower than an earlier one.

## I6 · Tasks are never lost, and rolled-back enqueues never appear

**Statement.**

1. Every task whose enqueue committed stays in `durabo.tasks` until it is terminal, and then in the finished tables (E17), until its retention has passed.
2. Under the progress conditions of the failure model (A5, A6: workers that can run it keep calling `claim` and `tick`; a transaction that holds its row ends; its handler returns after finitely many suspensions and renewals unless cancelled; its budget bounds retries), every task eventually reaches a terminal state, unless it parks where an operator can see it: `quarantined`, or `waiting` on a wait that no deadline, message, child or cancellation resolves. A `running` task whose worker died is reaped by the first `tick` pass after its lease expired that can lock its row: about one lease plus one tick interval when no transaction holds the row and the pass's time budget reaches it, and later otherwise. Neither finiteness nor a bounded model proves more: a handler that suspends or renews for ever keeps its task alive for ever.
3. A task inserted by a transaction that rolls back is never visible to any other session, claims nothing, and leaves its idempotency key free.

**Kind.** History (1, 3); liveness (2).

**SQL check**, with the workbench's record `wb.enqueues (task_id, idempotency_key, queue, committed boolean)`:

```sql {data-test="i6"}
SELECT e.task_id, e.committed FROM wb.enqueues e
LEFT JOIN pg_temp.tasks t ON t.id = e.task_id
WHERE (e.committed AND t.id IS NULL)
   OR (NOT e.committed AND t.id IS NOT NULL);
```

Liveness is model-checked under exactly these conditions, written as fairness and bounds (`LeaseFencing!EventuallyTerminal`, `LeaseFencing!CancelEnforced`; see [traceability](traceability.md) for each model's assumptions), and tested by E15's crash scenarios.

## I7 · Flow-control slots

**Statement.** For each flow-control limit (a queue's own or a key's, a row of `durabo.flow_keys`) with `max_running` *n*, whose slots are rows, each either a free token (`durabo.flow_free`) or a holder (`durabo.flow_slots`):

1. at every commit, tokens + holders − owed = *n*, and no slot is both a token and a holder (`durabo.flow_owed`: the slots a lowered limit still owes, which freed slots pay instead of becoming tokens). So at most *n* slots are held, plus what a lowered limit owes, and at most that many tasks run under it; a claim takes a slot only by locking a token (`SKIP LOCKED`) and deleting it. And no slot is granted while the slots in use reach the limit in force, the committed one: a claim that locks a token beside an owed row it can lock pays that debt with both, and `put_queue` never takes an owed row, so a free always sees the debts committed before it (under REPEATABLE READ and SERIALIZABLE because a free and a take first lock the limit's row `FOR SHARE`, without waiting, so a change committed since the transaction's snapshot raises `40001`: contract "Flow control (E09)", Snapshots, and `FlowSlots!NoGrantAtLimit` with snapshot reads; a lowering's own owed rows are invisible until it commits, so a free that overlaps it returns a token beside them, which the next claim pays with; a raise's new tokens pay what the limit still owes the same way);
2. a slot is owned by an attempt, `(task_id, epoch)`: the claim that starts the attempt takes it, and every transition that ends the attempt releases it in the same transaction, with two exceptions. A sleep or wait under a limit configured to keep slots (a per-limit setting, E09; by default the slot is released) keeps it, still owned by the suspended attempt, until the task's next claim takes it over for the new epoch without a token, or the task ends; a slot kept stays kept when the setting is turned off afterwards. And a lost lease leaves it held until the attempt is reaped. A running task holds a slot of every limit it is under (limits set after its claim excepted);
3. a slot whose holder's lease expired is released by the first reaper pass after the expiry that can lock the holder's row: an *eligible* pass. A pass that finds the row held by another transaction skips it (`SKIP LOCKED`) and leaves it to a later pass, so the promise is not "the first pass" but the first eligible one; and since a transaction that holds the row eventually ends and `tick` keeps running (A5, A6), every such slot is eventually released. Holder rows are locked only by their own task's transactions, which hold its row first, and by the flow job's sweep of a removed limit, which takes the task's row first (`SKIP LOCKED`). `put_queue` never locks a holder row, an owed row or a task (a removed limit's holders are left to their tasks and the sweep), so no worker's transaction waits for it and nothing else delays the release.
4. a rate limit's starts are bounded (contract "Flow control (E09)", "Rate limits"; `specs/FlowRates.tla`, `specs/FlowRatesJoint.tla`): for each bucket (a queue's own or a key's, rows of `durabo.flow_rates`) with `rate_limit` *L* per `rate_interval_ms` *I* and burst *B*, in any window `[a, b]` of the database clock with the settings unchanged, the attempts under it whose `started_at` falls in the window number at most `(b − a)·L/I + B`, compared multiplied out, `starts · I ≤ L·(b − a) + B·I`, whatever order the takes' fence times come in (a backward clock step delays starts and never mints more). A start takes a token only by locking a shard (`FOR NO KEY UPDATE SKIP LOCKED`) and writing its `tat` in the transaction that makes the attempt; every attempt spends one; nothing refunds. A window that spans changes of settings is bounded by the sum of each regime's bound over its part. And `rate_admitted` is true only in `ready` and `held` (`tasks_rate_admitted_live`), so only a live task holds a bucket's room.

**Kind.** State (1, 2, and 4's marker); history (3, per pass; 4, per window); liveness (3, eventually). Item 4 is checked by `e2e/tests/flow/rates-bucket.e2e.ts` and `rates.e2e.ts` (each window of starts, multiplied out), not yet by the catalog.

**SQL check** (`invariant-catalog.ts`, `I7`, checks 1 to 3, which the workbench runs on every test's database at teardown):

```sql {data-test="i7"}
-- 1. Conservation: tokens + holders - owed = max_running, and no slot is both a token and a holder.
SELECT k.id AS key_id, k.queue, k.key, k.max_running, f.n AS tokens, s.n AS holders, o.n AS owed
  FROM durabo.flow_keys k
 CROSS JOIN LATERAL (SELECT count(*) AS n FROM durabo.flow_free x WHERE x.key_id = k.id) f
 CROSS JOIN LATERAL (SELECT count(*) AS n FROM durabo.flow_slots x WHERE x.key_id = k.id) s
 CROSS JOIN LATERAL (SELECT count(*) AS n FROM durabo.flow_owed x WHERE x.key_id = k.id) o
 WHERE f.n + s.n - o.n <> k.max_running
    OR EXISTS (SELECT 1 FROM durabo.flow_free x JOIN durabo.flow_slots y USING (key_id, slot)
                WHERE x.key_id = k.id);

-- 2. Ownership: a holder whose task is gone, at another epoch, or whose attempt at that epoch is
-- neither running nor waiting, nor ended suspended or waiting with the task scheduled, woken or
-- held (a slot kept through a sleep or wait, whatever keep_slots says now).
SELECT s.key_id, s.slot, s.task_id, s.epoch, t.state, t.epoch AS task_epoch
  FROM durabo.flow_slots s
  JOIN durabo.flow_keys k ON k.id = s.key_id
  LEFT JOIN pg_temp.tasks t ON t.id = s.task_id
 WHERE t.id IS NULL
    OR t.epoch <> s.epoch
    OR NOT (t.state IN ('running', 'waiting')
            OR (t.state IN ('scheduled', 'ready', 'held')
                AND EXISTS (SELECT 1 FROM pg_temp.attempts a
                             WHERE a.task_id = t.id AND a.epoch = t.epoch
                               AND a.outcome IN ('suspended', 'waiting'))));

-- 3. No limit over-allocated: more holders than max_running plus what the limit owes.
SELECT k.id AS key_id, k.queue, k.key, k.max_running, s.n AS holders, o.n AS owed
  FROM durabo.flow_keys k
 CROSS JOIN LATERAL (SELECT count(*) AS n FROM durabo.flow_slots x WHERE x.key_id = k.id) s
 CROSS JOIN LATERAL (SELECT count(*) AS n FROM durabo.flow_owed x WHERE x.key_id = k.id) o
 WHERE s.n > k.max_running + o.n;
```

These three return nothing at every commit, a dead holder's slot included: until it is reaped, its attempt is still `running`. Check 1 implies check 3: tokens are never negative, so where conservation holds, holders = `max_running` + owed − tokens ≤ `max_running` + owed, and check 3 can't return a limit that check 1 doesn't return too (review 5 N2; `catalog-evidence.sh` checks it on each corruption that makes check 3 return rows). Check 3 stays, stated apart, because it is the guarantee (T17), reads as one, and names the limit by its holders. A test that writes flow-control rows itself opts out of `I7` at teardown, saying why; one that drives the engine never does, so a violation there is a flow-control bug.

**Workbench checks** (`e2e/tests/flow/helpers.ts`, `I7_QUERIES`, besides the three above), which the flow tests run where their condition holds, and the catalog leaves out because it doesn't hold on every database:

```sql {data-test="i7-holders"}
-- A running task without a slot of a limit it is under (valid while no limit was set after
-- the claims of the tasks running).
SELECT t.id, k.id FROM pg_temp.tasks t
JOIN durabo.flow_keys k ON k.queue = t.queue AND (k.key IS NULL OR k.key = t.flow_key)
WHERE t.state = 'running'
  AND NOT EXISTS (SELECT 1 FROM durabo.flow_slots s
                  WHERE s.key_id = k.id AND s.task_id = t.id AND s.epoch = t.epoch);

-- A token beside an owed row: a debt a free couldn't see (it overlapped the lowering), or a
-- raise's new tokens beside what the limit still owes, which the limit's next claims pay with the
-- tokens. Empty except between such a free or raise and those claims.
SELECT k.id FROM durabo.flow_keys k
WHERE EXISTS (SELECT 1 FROM durabo.flow_free f WHERE f.key_id = k.id)
  AND EXISTS (SELECT 1 FROM durabo.flow_owed o WHERE o.key_id = k.id);

-- More tasks running under a limit than its max_running plus what it owes (valid while no limit
-- was set after the claims of the tasks running).
SELECT k.id FROM durabo.flow_keys k
CROSS JOIN LATERAL (SELECT count(*) AS n FROM pg_temp.tasks t WHERE t.queue = k.queue
                    AND t.state = 'running' AND (k.key IS NULL OR t.flow_key = k.key)) r
CROSS JOIN LATERAL (SELECT count(*) AS n FROM durabo.flow_owed x WHERE x.key_id = k.id) o
WHERE r.n > k.max_running + o.n;

-- Orphans: a token or an owed row of a limit that no longer exists. A free that overlapped the
-- limit's removal returns its slot as a token after the removal deleted the tokens, and a removal
-- leaves the owed rows to frees; the flow job's sweep deletes what remains. Empty after a sweep
-- that nothing held those rows during.
SELECT f.key_id, f.slot FROM durabo.flow_free f
WHERE NOT EXISTS (SELECT 1 FROM durabo.flow_keys k WHERE k.id = f.key_id)
UNION ALL
SELECT o.key_id, o.slot FROM durabo.flow_owed o
WHERE NOT EXISTS (SELECT 1 FROM durabo.flow_keys k WHERE k.id = o.key_id);
```

The promise of (3) is checked per pass: `e2e/tests/flow/crashes.e2e.ts` snapshots the expired holders before a `tick`, when no other transaction holds their rows, and finds none of their slots afterwards, after every step of a random run with workers killed mid-claim.

## I8 · Whatever the engine accepts, every SDK can process

**Statement.** Every value stored in a task, attempt, checkpoint, message or queue setting satisfies the value profile (contract §4, [sql-protocol §3](sql-protocol.md#3-value-profile)), checked on write; and every conforming SDK decodes and round-trips every value inside the profile (E14). The JSON rules are common to every JSON value, errors and headers included: at most 64 nested containers; every number finite with |*n*| ≤ 2⁵³ − 1, integers and fractions alike; the size limit of its field measured on jsonb's rendering (`octet_length(value::text)`). A double decodes every such number to a double of no greater magnitude, which encodes back inside the profile, so the profile is closed under an SDK's decode and encode. No stored row can therefore make `claim`, a transition or `tick` fail, or make a conforming worker fail to decode a claimed task, or make a result it echoes back fail `complete` (design rule 2).

**Kind.** State.

**SQL check** for the stored side (the SDK side is E14's conformance corpus):

```sql {data-test="i8"}
-- The JSON rules, for every JSON value with its field's size limit.
WITH vals (field, row_id, val, max_bytes) AS (
  SELECT 'tasks.payload', id::text, payload, 1048576 FROM pg_temp.tasks
  UNION ALL SELECT 'tasks.result', id::text, result, 1048576 FROM pg_temp.tasks WHERE result IS NOT NULL
  UNION ALL SELECT 'tasks.headers', id::text, headers, 16384 FROM pg_temp.tasks
  UNION ALL SELECT 'tasks.error', id::text, error, 65536 FROM pg_temp.tasks WHERE error IS NOT NULL
  UNION ALL SELECT 'attempts.error', task_id::text || '/' || epoch, error, 65536
    FROM pg_temp.attempts WHERE error IS NOT NULL
  UNION ALL SELECT 'checkpoints.value', task_id::text || '/' || seq, value, 1048576 FROM pg_temp.checkpoints
)
SELECT field, row_id FROM vals
WHERE octet_length(val::text) > max_bytes
   OR jsonb_path_exists(val, 'strict $.**{64 to last} ? (@.type() == "object" || @.type() == "array")')
   OR jsonb_path_exists(val, 'strict $.** ? (@.type() == "number" && (@ > 9007199254740991 || @ < -9007199254740991))');

-- Headers: an object whose every value is a string. Strict mode, so an array value
-- such as {"x": ["y"]} is seen as an array instead of being unwrapped.
SELECT id AS task_id FROM pg_temp.tasks
WHERE jsonb_typeof(headers) IS DISTINCT FROM 'object'
   OR jsonb_path_exists(headers, 'strict $.* ? (@.type() != "string")', '{}', true);

-- Errors: an object with string type and message.
SELECT 'tasks.error' AS field, id::text AS row_id FROM pg_temp.tasks
WHERE error IS NOT NULL AND (jsonb_typeof(error->'type') IS DISTINCT FROM 'string'
                             OR jsonb_typeof(error->'message') IS DISTINCT FROM 'string')
UNION ALL
SELECT 'attempts.error', task_id::text || '/' || epoch FROM pg_temp.attempts
WHERE error IS NOT NULL AND (jsonb_typeof(error->'type') IS DISTINCT FROM 'string'
                             OR jsonb_typeof(error->'message') IS DISTINCT FROM 'string');

-- Retry policies, stored normalized: exactly the keys of their kind, each number in range.
WITH pol (field, row_id, p) AS (
  SELECT 'tasks.retry', id::text, retry FROM pg_temp.tasks
  UNION ALL SELECT 'queues.default_retry', name, default_retry FROM durabo.queues
)
SELECT field, row_id FROM pol
WHERE CASE
  WHEN jsonb_typeof(p) IS DISTINCT FROM 'object' THEN false
  WHEN p = '{"kind": "none"}' THEN true
  WHEN p->>'kind' = 'fixed' THEN
    p ?& array['kind', 'delay_ms'] AND (SELECT count(*) FROM jsonb_object_keys(p)) = 2
    AND jsonb_path_exists(p, 'strict $ ? (@.delay_ms == @.delay_ms.floor()
          && @.delay_ms >= 0 && @.delay_ms <= 604800000)', '{}', true)
  WHEN p->>'kind' = 'exponential' THEN
    p ?& array['kind', 'base_ms', 'factor', 'max_ms', 'jitter']
    AND (SELECT count(*) FROM jsonb_object_keys(p)) = 5
    AND jsonb_path_exists(p, 'strict $ ? (@.base_ms == @.base_ms.floor()
          && @.base_ms >= 0 && @.base_ms <= 604800000 && @.factor >= 1 && @.factor <= 10
          && @.max_ms == @.max_ms.floor() && @.max_ms >= 0 && @.max_ms <= 604800000
          && @.jitter >= 0 && @.jitter <= 1)', '{}', true)
  ELSE false END IS NOT TRUE;

-- Queue settings.
SELECT name FROM durabo.queues
WHERE name !~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$'
   OR NOT retention_ms BETWEEN 0 AND 3153600000000
   OR NOT default_max_attempts BETWEEN 1 AND 1000
   OR NOT default_max_losses BETWEEN 1 AND 1000
   OR NOT default_lease_ms BETWEEN 1000 AND 3600000;

-- Names, numbers and timestamps of tasks.
SELECT id AS task_id FROM pg_temp.tasks
WHERE queue !~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$'
   OR task !~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$'
   OR NOT max_attempts BETWEEN 1 AND 1000
   OR NOT max_losses BETWEEN 1 AND 1000
   OR NOT handler_version BETWEEN 1 AND 2147483647
   OR NOT isfinite(run_at) OR run_at < '1970-01-01T00:00:00Z' OR run_at > '9999-12-31T00:00:00Z'
   OR (idempotency_key IS NOT NULL AND octet_length(idempotency_key) NOT BETWEEN 1 AND 512)
   OR NOT coalesce(run_ms, 0) BETWEEN 0 AND 3153600000000
   OR NOT coalesce(progress_ms, 0) BETWEEN 0 AND 3153600000000;
```

The catalog adds checkpoint names (1–255 bytes). `priority` needs no check: its `smallint` column holds exactly the profile's range. Depth counts containers: `{"a": [1]}` has depth 2, so a container at `.**` level 64 is the 65th and is rejected.

E06's stored values outside checkpoints (catalog `I8w`, needs `durabo.messages` and `durabo.wait_results`): a queued message must fit the profile in the form a `receive` stores it, `{"outcome": "value", "value": <payload>}`, 31 bytes and one level more (`send` checks exactly that), and a recorded child's result and error follow the task's rules:

```sql {data-test="i8w"}
WITH vals (field, row_id, val, max_bytes, max_depth) AS (
  SELECT 'messages.payload', task_id::text || '/' || topic || '/' || position, payload, 1048545, 63
  FROM pg_temp.messages
  UNION ALL SELECT 'wait_results.result', task_id::text || '/' || seq || '/' || idx, result, 1048576, 64
  FROM pg_temp.wait_results WHERE result IS NOT NULL
  UNION ALL SELECT 'wait_results.error', task_id::text || '/' || seq || '/' || idx, error, 65536, 64
  FROM pg_temp.wait_results WHERE error IS NOT NULL
)
SELECT field, row_id FROM vals
WHERE octet_length(val::text) > max_bytes
   OR CASE WHEN max_depth = 63
        THEN jsonb_path_exists(val, 'strict $.**{63 to last} ? (@.type() == "object" || @.type() == "array")')
        ELSE jsonb_path_exists(val, 'strict $.**{64 to last} ? (@.type() == "object" || @.type() == "array")') END
   OR jsonb_path_exists(val, 'strict $.** ? (@.type() == "number" && (@ > 9007199254740991 || @ < -9007199254740991))');

SELECT task_id, seq, idx FROM pg_temp.wait_results
WHERE error IS NOT NULL AND (jsonb_typeof(error->'type') IS DISTINCT FROM 'string'
                             OR jsonb_typeof(error->'message') IS DISTINCT FROM 'string');
```

Not covered yet: wait names and topics (E06 validates them on write), and E09's limits.

The engine at 93add9e accepted fractional numbers beyond 2⁵³ − 1 up to the double range (it tested a number's scale, not its magnitude, so `9007199254740992.0` passed), and an SDK's decode and encode turned such a value into one that `complete` rejects. The profile above is the coordinator's decision; `ws/engine-core` enforces it from d2ddee5 (larger exact numbers go as strings), and the SDKs' conformance corpus (E14) must follow. On data written before that, this check reports those values.

## I9 · Retention is fixed when a task finishes (E17)

**Statement.** A task in a final state (`succeeded`, `failed`, `cancelled`) has `expire_at` = `finished_at` + r, for some retention r ≥ 0: its queue's `retention_ms` at its final transition, which sets both in one statement (the sum saturates at the value profile's last instant, 9999-12-31, so r can be less there). "At its final transition" means as the engine call that makes it sees the queue: under READ COMMITTED the call reads the queue without a lock, so a `put_queue` that commits while that call runs applies from the next call (the tick audit's B1: no lock on the busiest row of every queue at READ COMMITTED); under REPEATABLE READ and SERIALIZABLE the transition share-locks the queue's row, so a `put_queue` committed after the snapshot raises `40001` and the retention is the one in force (the coordinator's decision of 2026-11-23, FD-A). A task in any other state has no `expire_at`: whatever takes a task out of its final state (`resume`) clears it, and a transition to `waiting`, `quarantined`, `ready` or `scheduled` sets none. So a change of a queue's retention applies to the tasks that finish afterwards, and retention (T22) deletes a final task once its `expire_at` has passed, keep rules allowing, and never one whose `expire_at` is the profile's last instant (contract section 8, Retention).

**Kind.** State.

**SQL check** (catalog id `I9`; `expire_at` is read through `to_jsonb`, once a row, and checked only where the row has it, so the query finds nothing on an engine from before E17):

```sql {data-test="i9"}
SELECT t.id AS task_id, t.state, t.finished_at, x.expire_at
  FROM pg_temp.tasks t
  CROSS JOIN LATERAL (SELECT to_jsonb(t) -> 'expire_at' AS expire_at OFFSET 0) x
 WHERE x.expire_at IS NOT NULL
   AND ((t.state IN ('succeeded', 'failed', 'cancelled')) <> (jsonb_typeof(x.expire_at) = 'string')
        OR (x.expire_at #>> '{}')::timestamptz < t.finished_at);
```

The retention r itself isn't stored: the check can't tell a wrong one from a queue's earlier setting, only that it isn't negative. E17's e2e tests (`e2e/tests/maintenance/expiry.e2e.ts`) check that every final transition stores its queue's retention at that moment.

## M1 · The live gauges equal the table (E18)

**Statement.** For every queue, routing key (task name and handler version) and live state (`scheduled`, `ready`, `held`, `running`, `waiting`, `quarantined`), the gauge summed from `durabo.metric_deltas` (what entered the state less what left it, over kinds `move`, `out`, `in` and `repair`) equals the number of tasks of that key in that state, in every snapshot. It holds because every transition writes its delta from a row trigger on `durabo.tasks`, in the transition's own transaction and subtransaction, from `OLD` and `NEW` alone (contract, "Observability (E18)"); only a write that bypasses the trigger (`session_replication_role = replica`, a disabled trigger, writes by hand to the metric tables) breaks it, which `recount_metrics` repairs (round 1b). Round 1b changes the check to read the published cut plus the unfolded deltas.

**Kind.** State.

**SQL check** (catalog id `M1`; skipped on an engine without the E18 tables): the gauges grouped per key and state, full-joined with the tasks' counts, the rows where they differ. A test that fabricates rows bypassing the trigger opts out of `M1`, saying why.

## I10 · A run's patches (E11)

**Statement.** A patch (contract section "Changing workflow code (E11)", "Patches"; [patch guard](../../.ael/versioning.k)) is a row of `durabo.checkpoints` with kind `patch`, the change id as `name` and the value `{"seq": k}`, and the run's only rows at negative seqs: its first patch at −1, the next at −2, and so on, so a run's n patches are at −1 to −n in the order taken, with no gap, and n is at most 1,000 (`patched` raises `RP003` for the 1,001st). Each change id is recorded once per run: `patched` answers `exists` for an id the run recorded. A run's history only grows, and only `continue_as_new` (a new run) and retention or `purge` (a finished task) delete it, whole, so nothing makes a gap in a run that can still run; a finished task whose deletion has begun may keep any of its patches, and the second query leaves it out. The checkpoints CHECK holds the first part (`(kind = 'patch') = (seq < 0) and seq >= -1000`, 850_patches.sql); the check reads it anyway, so a dropped constraint shows.

**Kind.** State.

**SQL check** (catalog id `I10`; on an engine before E11 every checkpoint is at a seq of 0 or more and none is a patch, so it finds nothing):

```sql {data-test="i10"}
SELECT task_id, seq, kind FROM pg_temp.checkpoints
 WHERE (kind = 'patch') <> (seq < 0) OR seq < -1000;

-- Not for a task whose deletion has begun: a batch or a purge may leave any of its patches.
SELECT c.task_id, count(*) AS patches, min(c.seq) AS lowest FROM pg_temp.checkpoints c
  LEFT JOIN pg_temp.tasks t ON t.id = c.task_id
 WHERE c.seq < 0
   AND NOT coalesce((to_jsonb(t) ->> 'deleting')::boolean
                    AND t.state IN ('succeeded', 'failed', 'cancelled')
                    AND to_jsonb(t) ->> 'place' IN ('bucket', 'overflow'), false)
 GROUP BY c.task_id HAVING min(c.seq) <> -count(*);

SELECT task_id, name, count(*) AS times FROM pg_temp.checkpoints
 WHERE kind = 'patch' GROUP BY task_id, name HAVING count(*) > 1;
```

The second query relies on `(task_id, seq)` being the key: distinct negative seqs whose lowest is −n are exactly −1 to −n. A patch's value isn't checked here: `check_checkpoint_value` holds it to `{"seq": <int>}` at write, and one found corrupt quarantines its task (`patched`, `corrupt_checkpoint`), which E11's e2e tests check (`e2e/tests/versioning/patches.e2e.ts`).

## S1–S6 · State predicates

From [state-machine §3](state-machine.md#3-states). One query (catalog id `S`), empty when all hold:

```sql {data-test="s"}
SELECT t.id AS task_id, t.state FROM pg_temp.tasks t
LEFT JOIN durabo.leases l ON l.task_id = t.id
WHERE (t.state IN ('succeeded', 'failed', 'cancelled')) <> (t.finished_at IS NOT NULL) -- S1
   OR (t.cancel_requested AND t.state IN ('scheduled', 'ready', 'held', 'waiting'))     -- S2
   OR (t.state = 'running') <> (t.lease_token IS NOT NULL)                              -- S3
   OR (t.state = 'running') <> (t.worker_id IS NOT NULL)                                -- S3
   OR (t.state = 'running') <> (l.task_id IS NOT NULL)                                  -- S4
   OR (t.state IN ('failed', 'quarantined') AND t.error IS NULL)                        -- S5, S6
   OR (coalesce((to_jsonb(t) ->> 'deleting')::boolean, false)                           -- the mark
       AND NOT coalesce((to_jsonb(t) ->> 'deleting')::boolean
                        AND t.state IN ('succeeded', 'failed', 'cancelled')
                        AND to_jsonb(t) ->> 'place' IN ('bucket', 'overflow'), false));
```

The last line holds the deletion mark (B4-R3) to the rows retention and `purge` write it on, a final task's finished row (above): every check that leaves a marked task out trusts it, so a mark on a live task, which would hide its lost attempts from I5, is a violation here.

S2 allows the flag on terminal and quarantined tasks: the engine keeps `cancel_requested` as a record after the task leaves `running` (and sets it on an immediate cancel), and only `resume` clears it. What must never happen is the flag on a task that can still be promoted, claimed or woken, where nobody would act on it.
