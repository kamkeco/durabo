# Task and attempt state machine (protocol 1)

Status: reviewed core specification, epic E02. This document expands the core contract §2 and §3 (cited as *contract §n*) as it stands on `main`, where the engine core is merged, including the hot path's claim and `tick` (contract §7, §8), and E06 (contract section "Waits, mailboxes and child workflows (E06)"), on `main` since 7e510b7. It adds the actors, preconditions and effects of every transition; it never overrides the contract. Where the contract is silent, the rule given here is marked **Proposed (OI-n)** and tracked in [`open-issues.md`](open-issues.md) until the contract adopts or rejects it. States and transitions owned by later epics (E06 waits, E09 flow control) are marked **provisional**.

Table and column names follow `main`'s schema (`sql/ripresa/050_tables.sql`); E06's are `main`'s (`sql/ripresa/500_waits.sql`).

## 1. Actors

| Actor | Who | Authority |
|---|---|---|
| producer | any client calling `enqueue`, `enqueue_many`, `cancel` | creates tasks; requests cancellation |
| lease holder | the worker holding the task's current `(epoch, lease_token)` whose lease has not expired by `ripresa.fence_now()` | the only actor that may move a `running` task, other than `tick` and cancellation |
| `tick` | `ripresa_v1.tick`, called by any worker; one transaction, in which each job runs under its own `pg_try_advisory_xact_lock(ripresa.lock_space(), job)` and reports `{"skipped": true}` when that lock is taken | promotes due tasks, reaps expired leases, enforces deadlines and cancellations, applies retention, quarantines rows it cannot process. The job rules (a)–(f) of contract §8: a job never waits on a lock (`NOWAIT` or `SKIP LOCKED` for every row it touches, ancestors included) and reschedules what it skipped; it never catches `40001` or `40P01`, which abort the tick for the caller to rerun; one subtransaction budget below 64 covers the whole tick |
| administrator | until E20, the installing role, calling `resume` or `cancel` | resumes `quarantined`, `failed` and `cancelled` tasks; every action is audited in `ripresa.audit` |
| waker (E06, provisional) | the transaction that writes a wake source: `send`, a child's terminal transition, or `tick` for a wait deadline | resolves a wait and moves the waiting task on |
| flow control (E09, provisional) | admission inside `enqueue`, `tick`, or the transaction that frees a slot | moves tasks between `ready` and `held` |

A worker that is not the lease holder has no authority over the task, whatever it believes. Fencing (§5) is how the engine enforces that.

## 2. The task record

The transitions read and write these columns of `ripresa.tasks`:

| Column | Meaning |
|---|---|
| `id uuid` | UUIDv7, primary key; `task_id` in the API |
| `queue text`, `task text`, `handler_version int`, `priority smallint` | routing, capability and order |
| `state text` | one of the nine states of §3 |
| `epoch bigint` | number of claims so far; the fencing token. Starts at 0 |
| `failures int`, `max_attempts int`, `retry jsonb` | failed attempts and lost leases so far; the budget; the policy, snapshotted at enqueue |
| `run_at timestamptz` | when a `scheduled` task falls due; for other states, when the task last became due |
| `lease_token uuid`, `worker_id uuid` | the current lease's token and holder, set only while `running`; its expiry is `ripresa.leases.expires_at`, one row per running task, kept out of every index so renewals are HOT |
| `cancel_requested boolean` | a cancellation is pending on a `running` task |
| `result jsonb`, `error jsonb` | outcome of the task, or of its last failed attempt |
| `enqueued_at`, `started_at`, `finished_at timestamptz` | creation; first claim; entry into a terminal state |
| `start_deadline_at`, `total_deadline_at`, `attempt_deadline_at`, `progress_at`, `run_ms`, `progress_ms` | the deadlines (contract §2, **Deadlines**) |
| `parent_id`, `root_id uuid` | the task tree (E06); a top-level task is its own root |

Attempts live in `ripresa.attempts`, keyed by `(task_id, epoch)` (§7). Checkpoints live in `ripresa.checkpoints`, keyed by `(task_id, seq)`, each with its provenance: `written_by = 'holder'` and the writing attempt's `epoch` for a row the lease holder wrote through the fence, or `written_by = 'resolver'` and the *registering* attempt's `epoch` for a wait's outcome written by its resolver (E06; invariant I2). The core engine writes only holder rows; E06 adds the column.

## 3. States

`running` is the only state with a lease. `succeeded`, `failed` and `cancelled` are terminal: no transition leaves them except an administrator's resume (T19) and retention (T22).

| State | Meaning (contract §2) | State predicate the engine maintains |
|---|---|---|
| `scheduled` | not due yet | no lease; `cancel_requested = false`; `finished_at` null |
| `ready` | due, waiting for a worker | `run_at` was `<= ripresa.fence_now()` when it became ready (so, on a monotonic clock, it still is); no lease; `cancel_requested = false`; `failures < max_attempts` |
| `held` (E09) | due, blocked by flow control | no lease; `cancel_requested = false` |
| `running` | an attempt holds the lease | `lease_token` and `worker_id` set; one `ripresa.leases` row; exactly one attempt row with `epoch = tasks.epoch` and outcome `running` |
| `waiting` (E06) | suspended on a wait | no lease; exactly one open wait |
| `quarantined` | needs an operator | no lease; `error` records why |
| `succeeded` | terminal | no lease; `finished_at` set |
| `failed` | terminal | no lease; `error` set; `finished_at` set |
| `cancelled` | terminal | no lease; `finished_at` set |

"No lease" means `lease_token` and `worker_id` are null and there is no `ripresa.leases` row: the engine clears all three on every exit from `running`. Every fenced function also checks `state = 'running'` first, so a stale token could never pass anyway.

## 4. Transitions

Each transition is one transaction. The "Pre" column lists what must hold under the task row lock, beyond the from-state; if it fails, nothing is written and the function returns the status in the last column. "Clear lease" means: null `lease_token` and `worker_id`, delete the `ripresa.leases` row. In this table `now` is `ripresa.fence_now()`, sampled after the row lock is taken (§5); every timestamp a transition records, and every time it computes, is that sample.

| # | Transition | From → to | Actor | Pre (under the row lock) | Effects | Attempt row | Returns |
|---|---|---|---|---|---|---|---|
| T01 | enqueue | ∅ → `scheduled` if `run_at > now`, else `ready` (or `held`, E09) | producer | inputs pass the value profile; no live idempotency reservation for `(queue, key)` | insert task, `epoch = 0`, `failures = losses = reset_epoch = 0`, snapshot retry, deadlines and `max_losses` (the queue's `default_max_losses`); reserve the key | none | `(task_id, true)`; with a live reservation, the original `(task_id, false)` and no write |
| T02 | promote | `scheduled` → `ready` (or `held`, E09) | `tick` | `run_at <= now` | `state = 'ready'` | none | counted in the tick report |
| T03 | claim | `ready` → `running` | worker | queue not paused; `(task, handler_version)` among the worker's capabilities; not past its start or total deadline; row not locked by another transaction (`FOR NO KEY UPDATE SKIP LOCKED`) | `epoch += 1`; new random `lease_token`; lease expiry `now + lease_ms` (`p_lease_ms`, or the queue's `default_lease_ms`); `worker_id`; `started_at` if this is the first claim; clear `start_deadline_at`; attempt deadline `now + run_ms` if a run deadline is set; `progress_at = now` | insert `(task_id, epoch)`, outcome `running` | a `claimed_task` row |
| T04 | renew | `running` → `running` | lease holder | fence (§5), with `now` read again after each row's lock in the batch | lease expiry `now + p_lease_ms`, at the latest the profile's upper bound (`9999-12-31T00:00:00Z`) (a HOT update of `ripresa.leases`) | unchanged | `ok`, or `cancel_requested` if the flag is set; `lost` if the fence fails |
| T05 | complete | `running` → `succeeded` | lease holder | fence (even with `cancel_requested`) | `result`; `finished_at = now`; clear lease | `succeeded` | `ok` |
| T06 | fail, retry | `running` → `scheduled` (`ready` when the delay is 0) | lease holder | fence; `p_retryable`; policy not `none`; `failures + 1 < max_attempts`; retry due before the total deadline; `cancel_requested = false` | `failures += 1`; `error`; `run_at = now + delay`; clear lease | `failed` | `(retry_scheduled, retry_at)` |
| T07 | fail, final | `running` → `failed` (`cancelled` if `cancel_requested`) | lease holder | fence; T06's other conditions don't all hold | `failures += 1`; `error`; `finished_at`; clear lease | `failed` | `(failed, null)` or `(cancelled, null)` |
| T08 | release | `running` → `ready` (`cancelled` if `cancel_requested`) | lease holder | fence | clear lease; `run_at` and `failures` unchanged, so the task keeps its place | `released` | `ok` or `cancelled` |
| T09 | sleep | `running` → `scheduled` (`ready` if `wake_at` has passed; `cancelled` if `cancel_requested`) | lease holder | fence; exactly one of `p_wake_at`, `p_delay_ms`; `seq` empty or holding this sleep | checkpoint `seq` (kind `sleep`, `{"wake_at"}`), unless it already holds this sleep, whose `wake_at` then wins; `run_at = wake_at`; clear lease. A repeat whose stored `wake_at` is at or before `now` changes nothing and keeps the lease | `suspended` | `(suspended, wake_at)`, `(elapsed, wake_at)` for that repeat (cancellation and the stored value checked first), `(cancelled, …)`; `conflict` (nothing changes, lease kept) if `seq` holds another kind or name; `quarantined` if `seq` holds this sleep but its stored value is corrupt (error `{"type": "corrupt_checkpoint", "message", "seq", "kind", "name"}`, attempt `quarantined`, as T12) |
| T10 | wait (E06) | `running` → `waiting` | lease holder | fence; wake source not already present; `cancel_requested = false` (with it set, the wait function writes the `cancelled` outcome as a holder row and cancels the task, as `sleep` does) | register the wait: `(task_id, seq, epoch)` of this attempt, what it waits for, its deadline if any; clear lease | `waiting` | E06 |
| T11a | wake with a value (E06) | `waiting` → `ready` | resolver: `send` of a matching message, or the final transition of the child that satisfies the wait | the registration is open (read under the waiting task's row lock) | resolver row `{"outcome": "value", "value"}` at the registration's `seq` and `epoch`; delete the registration; `run_at = now` | none | E06 |
| T11b | time out (E06) | `waiting` → `ready` | resolver: `tick`'s wait-deadline job (`SKIP LOCKED`) | the registration is open; its deadline `<= now` | resolver row `{"outcome": "timeout"}`; delete the registration; `run_at = now` | none | counted in the tick report |
| T11c | cancel a waiting task (E06) | `waiting` → `cancelled` | resolver: `cancel` (producer, administrator, or the cascade job) | the registration is open | resolver row `{"outcome": "cancelled"}`; delete the registration; `finished_at`; `cancel_requested = true` as a record; audit row. From the cascade job instead: no request flag and no audit row, and `error = {"type": "cancelled", "reason": "parent_finished" | "abandoned", "message"}` (the trigger in `500_waits.sql` writes the resolver row on any transition from `waiting` to `cancelled`) | none | `cancelled` |
| T11d | drop a wait (E06) | `waiting` → `quarantined` (T13) or `failed` (T18, total deadline) | `tick` | the registration is open | delete the registration and write **no** checkpoint; then as T13 or T18. Messages stay in the mailbox; a resumed task's replay registers the wait again at the same `seq` | none | counted in the tick report |
| T12 | quarantine | `running` → `quarantined` | lease holder | fence | `error = p_reason`; clear lease | `quarantined` | `quarantined` |
| T13 | quarantine (maintenance) | the state the job was processing → `quarantined` | `tick` | processing the row raised an error inside its own subtransaction | `error = {"type": "maintenance_error", "job", "sqlstate", "message"}`; a warning; clear lease. Only if the quarantine itself fails is a `ripresa.maintenance_errors` row written instead, and the task is left as it was | `quarantined` if one was `running` | counted in the tick report |
| T14 | cancel, immediate | `scheduled`, `ready`, `held`, `quarantined` → `cancelled` (`waiting`: T11c) | producer, administrator, E06's cascade | none | `finished_at`; `cancel_requested = true` as a record; audit row. From the cascade: no request flag and no audit row, and `error = {"type": "cancelled", "reason": "parent_finished" | "abandoned", "message"}` | none | `cancelled` |
| T15 | cancel, request | `running` → `running` | producer, administrator, E06's cascade | none | through `ripresa.request_cancel`, the only writer of the flag: `cancel_requested = true` and, the first time only, `cancel_requested_at = now` and `cancel_lease_ms` = the lease in force (a CHECK refuses the flag without both); audit row | unchanged | `cancel_requested` |
| T16 | acknowledge cancel | `running` → `cancelled` | lease holder | fence (with or without a pending request) | `finished_at`; clear lease | `cancelled` | `cancelled` |
| T17 | expire | `running` → `scheduled`/`ready` (recovery retry), `quarantined` (recovery budget exhausted), `failed` (total deadline), or `cancelled` | `tick` (`SKIP LOCKED`) | lease expiry `<= now` | the recovery budget (revised OI-14), below: `losses += 1` unless cancellation was requested, `failures` never; clear lease | `lost` | counted in the tick report |
| T18 | deadline | see below | `tick` | a deadline has passed by `now` | `error = {"type": "deadline_exceeded", "deadline", …}` | `failed` if one was `running` | counted in the tick report |
| T19 | resume | `quarantined`, `failed`, `cancelled` → `ready` | administrator | none | `run_at = now`; `failures = losses = 0`; `reset_epoch = epoch`; clear `result`, `finished_at`, `cancel_requested`, the start and total deadlines; reserve the idempotency key again; `error` (the record of why the task stopped), checkpoints, attempts and `epoch` kept; audit row with the state it left, the cleared `failures` and `losses`, the `epoch` it reset at and the prior `error` | none | `resumed`, `not_resumable` or `not_found` |
| T20 | hold (E09) | `ready` → `held` | flow control | admission refused: reason `slot` (a concurrency limit without a free slot, `held_by` = the limit) or `rate` (a rate bucket without a token at the claim's fence time, or, for a task its buckets didn't admit, one whose `held_due` is set: no overtaking; `held_by` = the first such bucket in lock order, the queue's then the key's); by `enqueue` (T01) too, a new task under a limit holding tasks or a bucket whose `held_due` is set | a `rate` hold clears `rate_admitted` and sets the bucket's `held_due` if NULL (the next admission time), a `slot` hold keeps it | none | E09 |
| T21 | admit (E09) | `held` → `ready` | flow control | admission granted: by a slot limit (a free, the `flow` job), or by a bucket, jointly: every rate bucket the task is under has room (tokens less its rate-admitted tasks), granted by the `flow` job at the bucket's `held_due` and in its visit of limits holding tasks, or by a claim that spent a token of the bucket; or released: the `flow` job retiring a bucket of a removed rate, or visiting an id that names neither a limit nor a bucket, makes a task ready that no bucket still set holds (else moves it to that bucket, staying `held`) | `run_at = now`; by a bucket, `rate_admitted = true` and `held_by` NULL; released, `held_by` NULL, `rate_admitted` unchanged | none | E09 |
| T22 | retention | terminal → deleted | `tick` | `expire_at <= now`, `expire_at` being `finished_at` plus the queue's `retention_ms` when the task became terminal, which that transition stores and T19 clears (E17; one at the value profile's upper bound never passes); and (E06) `ripresa.retention_keeps` is false: a task is kept while its parent isn't final and no resolved wait of the parent has recorded it, and while it has any descendant (or a pending cascade); a child's recorded result is a snapshot, so the child may go once its parent recorded it | delete the task, its attempts and checkpoints; the idempotency reservation stays for that same retention (`expire_at` − `finished_at`) after the deletion | deleted | counted in the tick report |
| T23 | enforce cancellation (OI-7) | `running` → `cancelled` | `tick` (`SKIP LOCKED`) | `cancel_requested`; `cancel_requested_at + cancel_lease_ms <= now`, both recorded by T15's first request (the lease in force then); renewals since don't postpone it | end the attempt (once); `finished_at`; clear lease; release flow-control slots (E09); no failure counted | `cancelled` | counted in the tick report |

T15 records `cancel_requested_at` the first time only; a repeated `cancel` changes nothing. T23 bounds a cancelled task that keeps renewing to about one lease plus the time until a `tick` pass can lock its row; it can't stop side effects of a handler that ignores the abort (A4).

**The recovery budget** (revised OI-14, built in `ripresa.running_rows`): an expired lease is never extended or revived. T17 charges a lost lease to `losses`, against `max_losses` (snapshotted at enqueue from a queue default, proposed 10, bounds 1–1,000), never to `failures`. When it reaps, the order is: a requested cancellation ends the task `cancelled`; then a passed total deadline fails it; otherwise the loss is charged, and the task is retried after the recovery backoff, which is independent of the handler's retry policy (so `retry: none` doesn't disable crash recovery): at once after the first loss since the last reset, then 1 s, 10 s and 60 s for every later one (contract §2, Retries), and a recovery retry due at or after the total deadline fails the task instead (`lease_expired`); or, once `losses` reaches `max_losses`, quarantined with error `{"type": "recovery_budget_exhausted", "losses", "message"}`. A passed total deadline found with the lease gone fails the task with `deadline_exceeded` and charges the loss too; a requested cancellation charges nothing. The attempt's outcome is `lost` in every case, as is `entered_by`, and its slots are released. Run and progress deadlines (T18) then count as handler failures (`deadline_exceeded`), while start and total deadlines fail the task terminally. T19 resets both counters and records `reset_epoch = epoch`, and E06's `continue_as_new` does the same with the epoch of the attempt it ends; the epoch itself never goes back.

T18 by deadline (contract §2): **start** (from the first `run_at` until the first claim) fails a task that is not running, with no attempt involved; **run** (from each claim) and **progress** (from the claim, then each newly stored checkpoint) end a running attempt as a failure, `failures += 1`, retried per the policy, like T06/T07; **total** (from enqueue) fails the task without retry, or cancels it if cancellation was requested, ending a running attempt with `failures += 1` while its lease is live (with the lease gone, T17's precedence applies: `losses += 1`).

`cancel` on a terminal task returns `already_finished` and writes nothing; on an unknown id, `not_found`.

### Notes on individual transitions

- **T01 enqueue.** The task becomes visible when the producer's transaction commits and never if it rolls back: enqueue is an ordinary insert, so it inherits PostgreSQL's atomicity. `enqueue_many` is all or nothing. The idempotency reservation is written in the same transaction as the task and lives while the task exists and for `retention_ms` after T22 deletes it.
- **T03 claim.** Candidates are `ready` rows of one queue, locked `FOR NO KEY UPDATE SKIP LOCKED`, up to `p_limit`. A claim never reads a `scheduled` row (contract §2, design rule 4), and doesn't test `run_at` again: a `ready` row is due (I4). Order `claim_rank, run_at, id` (contract §7), with `claim_rank = greatest(run_at, enqueued_at) − priority × 1 s` (priority is a head start in time; aging bounds overtaking arrivals, not waiting time); `now` sampled after each row's lock, stamped on the lease, `started_at` and the attempt, and returned with the row (before the hot path merged, the claim used the statement's start, and a claim whose statement began before a promotion recorded `started_at` before `run_at`, I4); at most 100 heads it couldn't take before it gives up, flagging its rows `more`; heads past their start or total deadline failed (T18) instead of claimed; and at the clock's upper bound no lease minted, the task left ready.
- **T04 renew.** Batch: rows are locked in descending `task_id` order, with `now` read again after each lock. That doesn't make renew deadlock-free: a child's final transition (E06) locks the child, then its parent, and UUIDv7 ids made in one millisecond sort at random, so the two can deadlock, and PostgreSQL aborts one with `40P01`, which the caller retries. Decided for the engine's next round: renew never waits, skipping rows another transaction holds and answering `busy` for them (the SDK keeps those leases and retries within its cadence). A lease that has expired is `lost` even if `tick` has not reaped it; renew never revives it (contract §3). Renewing does not clear `cancel_requested`.
- **T06/T07 fail.** `failures` counts the failure being reported, so the retry test uses the incremented value: `max_attempts = 1` never retries. The delay comes from the snapshotted policy, on the database clock; jitter is drawn by the engine, never by the worker.
- **T09 sleep.** When `seq` already holds this sleep (kind `sleep`, same name), the stored `wake_at` wins, so a replayed sleep never moves the original wake time.
- **T10, T11a–T11d waits.** Every resolver locks the waiting task's row before it reads the wait, and the waiter holds the same lock from its check of the wake source to its commit, so a wake-up can't fall between them under READ COMMITTED ([`specs/WaitMailbox.tla`](../../specs/WaitMailbox.tla)). Under REPEATABLE READ or SERIALIZABLE the lock isn't enough, because a transaction reads through a snapshot that can predate it: every operation that can affect a wait also **writes** the waiting task's row before it reads what the wait depends on, so a stale snapshot fails with `40001` instead of acting (invariant I3; `ChildCancelRR`).
- **T13 quarantine (maintenance).** The contract names `running → quarantined` by `tick`; the engine's jobs also process `scheduled` rows (promote) and rows that are not running (start and total deadlines), and a row that breaks any of them must be quarantined rather than retried for ever (design rule 3). So a maintenance quarantine may leave any non-terminal state (OI-3, decided): it clears the lease if there was one, ends a running attempt `quarantined`, and drops an open wait without an outcome (T11d); the messages stay in the mailbox, and the resumed task's replay registers the wait again.
- **T17 expire.** The precondition reads the lease expiry under the row lock, after any concurrent lease-holder call has committed or rolled back. A database outage longer than a lease reaps every running task at the first `tick` after it, each charged one loss and retried at once: none uses an attempt.
- **T19 resume.** `epoch` is never reset: a worker from before the quarantine still holds a stale `(epoch, token)` and must keep getting `lease_lost` (OI-5). The prior `error` stays on the task until a later attempt replaces it, and the audit row keeps it, the cleared counts and the epoch. Resume sets `losses = 0` too and records `reset_epoch = epoch`, so the budget counters can be checked against the attempts since the reset (I5).

## 5. Fencing

The fence is contract §3. Every lease-owned function (T04–T10, T12, T16, `put_checkpoint`) does, in one transaction:

1. `SELECT … FROM ripresa.tasks WHERE id = p_task_id FOR NO KEY UPDATE`;
2. sample `ripresa.fence_now()` and evaluate `Fence ≡ state = 'running' ∧ epoch = p_epoch ∧ lease_token = p_lease_token ∧ leases.expires_at > fence_now` on the row it locked, reading `expires_at` with `SELECT … FROM ripresa.leases … FOR SHARE`: a renewal writes only the lease row, so under REPEATABLE READ or SERIALIZABLE a renewal committed after the caller's snapshot (one that shortened the lease, say) raises `40001` here instead of leaving the expiry it replaced to pass (contract §3, "Snapshots"; `LeaseFencing!ExpiredCallsFail` with snapshot reads). Every lease writer holds the task row first, so this lock never waits;
3. if `Fence` is false, write nothing and return `lease_lost` (`lost` in `renew`), or, for an exact repeat of the call that ended this attempt (same token and operation, arguments equal as `jsonb`), that call's recorded answer, a read-only acknowledgement (OI-15);
4. otherwise make every write (checkpoint, task, lease, attempt) and commit.

**Two clocks.** `ripresa.now()` is `statement_timestamp()`, fixed when the client's statement began, before any lock wait; the engine uses it only to *select* work (which rows a claim or a `tick` job looks at) and to *report* (`next_due_at`, the tick report). `ripresa.fence_now()` is the current database time, sampled after the function has locked the task's row. Every expiry check, every eligibility check, every newly computed lease expiry or due time, and every timestamp recorded for a transition (an attempt's `started_at` and `ended_at`, a checkpoint's `created_at`, `finished_at`, a `run_at` set to now) comes from `fence_now()`. So a call that waited for the lock checks expiry when it got the lock, not when it began waiting: a renewal that waited past its lease's expiry fails instead of reviving the lease, and a claim never hands out a lease that expired while it waited. Transactions on one task take its row lock one at a time, so on a clock that doesn't run backwards their samples increase in commit order, which is what I2's and I4's timestamp checks rely on. The whole fence is evaluated on that one sample, for every writer: a checkpoint or a transition whose statement began while the lease was live, but which got the lock after the expiry, fails exactly as a renewal does (`LeaseFencing!ExpiredCallsFail`; the broken variant `LeaseFencingStaleCall` tests the expiry on the statement's start instead and is caught). Time that passes after a sample that passed doesn't revoke the transaction: it holds the lock any takeover needs. Built in the engine core (`main`): `ripresa.fence_now()` takes no argument and is `VOLATILE`; each lease-owned function reads it once, right after the row lock it decides under (`lock_lease` returns the locked row with that sample), and `renew` reads it again after each row's lock in its batch. The claim samples after each row lock too (T03). Not yet built everywhere this section asks: `enqueue` computes `run_at` from the statement's start (it has no task row to lock), and audit rows (`cancel`, `resume`) record the statement's start, so no invariant compares an audit time with a fence sample (I3, I5).

**The lock fences, the clock arbitrates.** A lease can only be taken over through T17, T18 or T23, which need the same row lock and commit the change out of `running` before a waiting call reads the row; the waiting call then sees `state ≠ 'running'` or a new epoch and fails the fence. The clock only decides who wins between the holder and `tick` near the end of the lease; it never lets two epochs write, whatever it does. [`specs/LeaseFencing.tla`](../../specs/LeaseFencing.tla) checks fencing with backward clock jumps allowed, and expiry and timing on a monotonic clock.

An expired lease is lost even before T17 runs: a fenced call at `fence_now() >= expires_at` returns `lease_lost`, and no renewal extends the lease again. The task stays `running` with a dead lease until a `tick` pass reaps it, and nobody can write to it meanwhile. That is the first pass after the expiry that can lock the row: one that finds it held by another transaction skips it (`SKIP LOCKED`) and leaves it to a later pass, so the window is about one tick interval only while nothing holds the row, and a pass's time budget can leave rows to the next pass (contract §6 step 3; invariant I6).

## 6. Pending cancellation

`cancel_requested` is set by T15 on a running task, and by T14 as a record; only resume (T19) clears it, so a terminal or quarantined task may carry it as a note that cancellation was asked for. It is never set on a `scheduled`, `ready`, `held` or `waiting` task (invariant S2), because every exit from `running` with the flag set ends terminal or quarantined. The contract now settles every lease-holder exit: `complete` → `succeeded` (the work is done and its result kept; the cancellation lost the race); `fail`, `release`, `sleep` → `cancelled` with status `cancelled`; `acknowledge_cancel` and expiry → `cancelled`; a total deadline → `cancelled`; the E06 **wait** functions → `cancelled` with the `cancelled` outcome written as a holder checkpoint, as `sleep` (contract §9). One exit remains open (OI-1): **quarantine** (proposed: `quarantined`, flag cleared, request kept in the audit trail).

Cancellation no longer depends on the worker cooperating (OI-7, decided): T15 records `cancel_requested_at` once, and one lease after it (the `lease_ms` in force at the request, read under a share lock of the lease row, as the fence reads the expiry, so a stale snapshot raises `40001`; `tick`'s cascade takes it `NOWAIT`) T23 cancels the task under its row lock, whether or not the holder keeps renewing. Renewals keep reporting `cancel_requested` meanwhile, so a cooperating worker acknowledges first (T16).

## 7. Attempts

One row per claim, created by T03 with outcome `running`. The outcome changes exactly once, in the same transaction as the task transition that ends the attempt, and never again:

| Ending transition | Attempt outcome |
|---|---|
| T05 complete | `succeeded` |
| T06, T07 fail; T18 run, progress or total deadline on a running task | `failed` |
| T08 release | `released` |
| T09 sleep | `suspended` |
| T10 wait | `waiting` |
| T12, T13 quarantine | `quarantined` |
| T16 acknowledge cancel; T23 enforce cancellation | `cancelled` |
| T17 expire | `lost` |

An attempt with outcome `running` exists exactly when the task is `running`, and it is the one with `epoch = tasks.epoch`. A task's attempts have epochs `1..epoch` without gaps, until T22 deletes them all.

## 8. Counters

- `epoch` increases by exactly 1 in T03 and changes nowhere else. It is the fencing token, so it never decreases, not even on resume.
- `failures` increases by exactly 1 whenever an attempt ends `failed` (T06, T07, T18 on a running task with a live lease), and `losses` by exactly 1 whenever one ends `lost` (T17), unless the reaper found a cancellation requested (the task ends `cancelled`, charged nothing). Neither changes anywhere else except T19 and `continue_as_new`, which set both to 0 and `reset_epoch` to the epoch. Release, sleep, wait, cancellation and quarantine never touch them: suspending or releasing a task never uses up a retry.
- So `failures + losses <= epoch - reset_epoch` always (I5); a failure schedules a retry while `failures < max_attempts` and the task is retryable, and a loss a recovery retry while `losses < max_losses`.

## 9. Diagram

```mermaid {data-illustrative="diagram: the transitions of section 4 as a picture"}
stateDiagram-v2
    [*] --> scheduled: T01 enqueue (future run_at)
    [*] --> ready: T01 enqueue (due)
    scheduled --> ready: T02 promote (tick)
    ready --> held: T20 hold (E09)
    held --> ready: T21 admit (E09)
    ready --> running: T03 claim
    running --> running: T04 renew, T15 cancel request
    running --> succeeded: T05 complete
    running --> scheduled: T06 retry, T09 sleep, T17 expire
    running --> ready: T06 retry (no delay), T08 release, T09 sleep (past), T17 expire
    running --> failed: T07 fail, T17 expire, T18 deadline
    running --> waiting: T10 wait (E06)
    waiting --> ready: T11a value, T11b timeout (E06)
    waiting --> cancelled: T11c cancel (E06)
    waiting --> quarantined: T11d drop, then T13 (E06)
    running --> quarantined: T12, T13
    running --> cancelled: T16 ack, T23 enforced, cancellation pending on any exit but complete
    scheduled --> cancelled: T14
    ready --> cancelled: T14
    held --> cancelled: T14
    quarantined --> cancelled: T14
    quarantined --> ready: T19 resume
    failed --> ready: T19 resume
    cancelled --> ready: T19 resume
```

T13 (maintenance quarantine), T18 (deadlines) and T22 (retention) are left out of the diagram.
