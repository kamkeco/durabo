# Task and attempt state machine (protocol 1)

Status: draft, epic E02. This document expands [`docs/design/core-contract.md`](../design/core-contract.md) §2 and §3 (cited as *contract §n*). It adds the actors, preconditions and effects of every transition; it never overrides the contract. Where the contract is silent, the rule given here is marked **Proposed (OI-n)** and tracked in [`open-issues.md`](open-issues.md) until the contract adopts or rejects it. States and transitions owned by later epics (E06 waits, E09 flow control) are marked **provisional**.

Table and column names are **provisional** until the engine (branch `ws/engine-core`) is merged; they follow the contract's result columns.

## 1. Actors

| Actor | Who | Authority |
|---|---|---|
| producer | any client calling `enqueue`, `enqueue_many`, `cancel` | creates tasks; requests cancellation |
| lease holder | the worker holding the task's current `(epoch, lease_token)` whose lease has not expired by `ripresa.now()` | the only actor that may move a `running` task, other than `tick` and cancellation |
| `tick` | `ripresa_v1.tick`, called by any worker; each job runs under its own `pg_try_advisory_xact_lock` | promotes due tasks, reaps expired leases, enforces deadlines, quarantines rows it cannot process |
| administrator | an operator role (E20) calling resume or cancel | resumes `quarantined`, `failed` and `cancelled` tasks; every action is audited |
| waker (E06, provisional) | the transaction that writes a wake source: `send`, a child's terminal transition, or `tick` for a wait deadline | resolves a wait and moves the waiting task on |
| flow control (E09, provisional) | admission inside `enqueue`, `tick`, or the transaction that frees a slot | moves tasks between `ready` and `held` |

A worker that is not the lease holder has no authority over the task, whatever it believes. Fencing (§5) is how the engine enforces that.

## 2. The task record

The transitions read and write these columns of `ripresa.tasks` (provisional names):

| Column | Meaning |
|---|---|
| `task_id uuid` | UUIDv7, primary key |
| `queue text`, `task text`, `handler_version int` | routing and capability |
| `state text` | one of the nine states of §3 |
| `epoch bigint` | number of claims so far; the fencing token. Starts at 0 |
| `failures int`, `max_attempts int` | failed attempts and lost leases so far; the budget |
| `retry jsonb` | the retry policy, snapshotted at enqueue |
| `run_at timestamptz` | when a `scheduled` task falls due; for other states, the time the task last became due |
| `lease_token uuid`, `lease_expires_at timestamptz`, `worker_id uuid` | the current lease, meaningful only while `running` |
| `cancel_requested boolean` | a cancellation is pending on a `running` task |
| `result jsonb`, `error jsonb` | outcome of the last attempt or the task |
| `enqueued_at`, `finished_at timestamptz` | creation; entry into a terminal state |
| `deadlines jsonb`, `deadline_at timestamptz` | the snapshotted deadlines and the earliest one that applies now |
| `parent_id`, `root_id uuid` | the task tree (E06) |

Attempts live in `ripresa.attempts`, keyed by `(task_id, epoch)` (§7). Checkpoints live in `ripresa.checkpoints`, keyed by `(task_id, seq)`.

## 3. States

`running` is the only state with a lease. `succeeded`, `failed` and `cancelled` are terminal: no transition leaves them except an administrator's resume (T19).

| State | Meaning (contract §2) | State predicate the engine maintains |
|---|---|---|
| `scheduled` | not due yet | `run_at` set; no lease; `cancel_requested = false`; `finished_at` null |
| `ready` | due, waiting for a worker | `run_at <= ripresa.now()`; no lease; `cancel_requested = false`; `failures < max_attempts` |
| `held` (E09) | due, blocked by flow control | no lease; `cancel_requested = false` |
| `running` | an attempt holds the lease | `lease_token`, `lease_expires_at`, `worker_id` set; exactly one attempt row with `epoch = tasks.epoch` and outcome `running` |
| `waiting` (E06) | suspended on a wait | no lease; exactly one open wait |
| `quarantined` | needs an operator | no lease; `error` records why |
| `succeeded` | terminal | no lease; `result` set; `finished_at` set |
| `failed` | terminal | no lease; `error` set; `finished_at` set |
| `cancelled` | terminal | no lease; `finished_at` set |

"No lease" means the lease columns carry no authority: every fenced function checks `state = 'running'` first. The engine **should** also null `lease_token` and `lease_expires_at` on every exit from `running`, so the invariant can be checked without the state (see [invariants.md](invariants.md) I1).

## 4. Transitions

Each transition is one transaction. The "Pre" column lists what must hold under the task row lock, beyond the from-state; if it fails, nothing is written and the function returns the status in the last column.

| # | Transition | From → to | Actor | Pre (under the row lock) | Effects | Attempt row | Returns |
|---|---|---|---|---|---|---|---|
| T01 | enqueue | ∅ → `scheduled` if `run_at > now`, else `ready` (or `held`, E09) | producer | inputs pass the value profile; no live idempotency reservation for `(queue, key)` | insert task, `epoch = 0`, `failures = 0`, snapshot retry, lease default, deadlines | none | `(task_id, true)`; with a live reservation, the original `(task_id, false)` and no write |
| T02 | promote | `scheduled` → `ready` (or `held`, E09) | `tick` | `run_at <= now` | `state = 'ready'` | none | counted in the tick report |
| T03 | claim | `ready` → `running` | worker | queue not paused; `(task, handler_version)` among the worker's capabilities; row not locked by anyone (`SKIP LOCKED`) | `epoch += 1`; new random `lease_token`; `lease_expires_at = now + p_lease_ms`; `worker_id`; `deadline_at` | insert `(task_id, epoch)`, outcome `running` | a `claimed_task` row |
| T04 | renew | `running` → `running` | lease holder | fence (§5) | `lease_expires_at = now + p_lease_ms` (a HOT update) | unchanged | `ok`, or `cancel_requested` if the flag is set; `lost` if the fence fails |
| T05 | complete | `running` → `succeeded` | lease holder | fence | `result`; `finished_at = now`; clear lease | `succeeded` | `ok` |
| T06 | fail, retry | `running` → `scheduled` (or `ready` when the delay is 0) | lease holder | fence; `p_retryable`; policy not `none`; `failures + 1 < max_attempts`; `cancel_requested = false` | `failures += 1`; `error`; `run_at = now + delay(policy, failures)`; clear lease | `failed` | `(retry_scheduled, run_at)` |
| T07 | fail, final | `running` → `failed` | lease holder | fence; not T06's other conditions | `failures += 1`; `error`; `finished_at`; clear lease | `failed` | `(failed, null)` |
| T08 | release | `running` → `ready` | lease holder | fence; `cancel_requested = false` | `run_at = now`; clear lease; `failures` unchanged | `released` | `ok` |
| T09 | sleep | `running` → `scheduled` | lease holder | fence; exactly one of `p_wake_at`, `p_delay_ms`; `cancel_requested = false` | checkpoint `seq` (kind `sleep`, value `{"wake_at"}`); `run_at = wake_at`; clear lease | `suspended` | `(suspended, wake_at)` |
| T10 | wait (E06) | `running` → `waiting` | lease holder | fence; wake source not already present; `cancel_requested = false` | insert the wait (and its deadline); clear lease | `waiting` | E06 |
| T11 | wake (E06) | `waiting` → `ready` | waker | the wait is open | record the outcome (`value`, `timeout` or `cancelled`) as the wait's checkpoint; close the wait; `run_at = now` | none | E06 |
| T12 | quarantine | `running` → `quarantined` | lease holder | fence | `error = p_reason`; clear lease | `quarantined` | `quarantined` |
| T13 | quarantine (maintenance) | any non-terminal → `quarantined` | `tick` | processing the row raised an error inside its own subtransaction | `error` records the SQLSTATE and message; clear lease **Proposed (OI-3)** | `quarantined` if one was `running` | counted in the tick report |
| T14 | cancel, immediate | `scheduled`, `ready`, `held`, `waiting` → `cancelled` | producer, administrator | none | `finished_at`; close any open wait with outcome `cancelled` | none | `cancelled` |
| T15 | cancel, request | `running` → `running` | producer, administrator | none | `cancel_requested = true` | unchanged | `cancel_requested` |
| T16 | acknowledge cancel | `running` → `cancelled` | lease holder | fence | `finished_at`; clear lease | `cancelled` | `cancelled` |
| T17 | expire | `running` → `scheduled`/`ready` (retry), `failed`, or `cancelled` | `tick` | `state = 'running'` and `lease_expires_at <= now` | `failures += 1`; then exactly as T06/T07, except that `cancel_requested` gives `cancelled` | `lost` | counted in the tick report |
| T18 | deadline | non-terminal → `failed` (start, total); `running` → as T17 (run, progress) | `tick` | a snapshotted deadline has passed by `now` **Proposed (OI-6)** | `error = {"type": "deadline_exceeded", …}`; `failures += 1` if it was `running`; clear lease; `finished_at` if terminal | `lost` if one was `running` | counted in the tick report |
| T19 | resume | `quarantined`, `failed`, `cancelled` → `ready` | administrator | none | `run_at = now`; clear `finished_at`, `cancel_requested`; checkpoints kept; `epoch` kept; `failures` reset to 0 **Proposed (OI-5)**; audit row with the actor | none | — |
| T20 | hold (E09) | `ready` → `held` | flow control | admission refused | — | none | E09 |
| T21 | admit (E09) | `held` → `ready` | flow control | admission granted | `run_at = now` | none | E09 |

`cancel` on a terminal task returns `already_finished` and writes nothing; on an unknown id, `not_found`. `cancel` on a `quarantined` task is not covered by the contract: **Proposed (OI-2)**, it cancels at once like T14.

### Notes on individual transitions

- **T01 enqueue.** The task becomes visible when the producer's transaction commits and never if it rolls back: enqueue is an ordinary insert, so it inherits PostgreSQL's atomicity. `enqueue_many` is all or nothing. The idempotency reservation is written in the same transaction as the task and outlives the task by the queue's `retention_ms`.
- **T03 claim.** Candidates are `ready` rows of one queue, ordered `priority DESC, run_at, task_id`, locked `FOR UPDATE SKIP LOCKED`, up to `p_limit`. A claim never reads a `scheduled` row (contract §2, design rule 4). The `failures < max_attempts` check is redundant with the `ready` state predicate; an implementation may assert it.
- **T04 renew.** Batch: rows are locked in `task_id` order. A lease that has expired is `lost` even if `tick` has not reaped it; renew never revives it (contract §3). Renewing does not clear `cancel_requested`.
- **T06/T07 fail.** `failures` counts the failure being reported, so the retry test uses the incremented value: `max_attempts = 1` never retries. The delay is computed from the snapshotted policy on the database clock; jitter is drawn by the engine, never by the worker.
- **T09 sleep.** If a checkpoint already exists at `seq` with kind `sleep` and the same name, the stored `wake_at` wins (first write wins), so a replayed sleep never extends or shortens the original. With a different kind or name, the call must not suspend. The contract gives `sleep` no `exists` or `conflict` status: **Proposed (OI-4)**. If `wake_at <= now` the task may go straight to `ready`; otherwise `tick` promotes it (T02).
- **T11 wake.** The waker locks the waiting task's row before it reads the wait, and the waiter holds the same lock from its check of the wake source to its commit, so a wake-up can't fall between them (model [`specs/WaitMailbox.tla`](../../specs/WaitMailbox.tla)).
- **T13 quarantine (maintenance).** The contract lists only `running → quarantined`, but a `tick` job can fail on a row in any state it processes (a `scheduled` row it promotes, a `waiting` row whose deadline passes). Quarantine is the only way to keep one bad row from blocking the others (design rule 3).
- **T17 expire.** The precondition reads `lease_expires_at` under the row lock, after any concurrent lease-holder call has committed or rolled back. A `failed` result records `error = {"type": "lease_expired", "message": …}`.
- **T19 resume.** `epoch` is never reset: a worker from before the quarantine still holds a stale `(epoch, token)` and must keep getting `lease_lost`.

## 5. Fencing

The fence is contract §3. Every lease-owned function (T04–T10, T12, T16, `put_checkpoint`) does, in one transaction:

1. `SELECT … FROM ripresa.tasks WHERE task_id = p_task_id FOR NO KEY UPDATE`;
2. evaluate `Fence ≡ state = 'running' ∧ epoch = p_epoch ∧ lease_token = p_lease_token ∧ lease_expires_at > ripresa.now()` on the row it locked;
3. if `Fence` is false, write nothing and return `lease_lost` (`lost` in `renew`);
4. otherwise make every write (checkpoint, task, attempt) and commit.

**The lock fences, the clock arbitrates.** `ripresa.now()` is `statement_timestamp()`, fixed when the client's statement began, so a call that waited for the row lock checks expiry against the time it started waiting. That is safe: a lease can only be taken over through T17, which needs the same row lock, and T17 commits the `running → …` change before the waiting call reads the row. The waiting call then sees `state ≠ 'running'` or a different epoch and fails the fence. The clock only decides who wins between the holder and `tick` when both arrive while the lease is near its end; it never lets two epochs write.

An expired lease is lost even before T17 runs: a fenced call at `now >= lease_expires_at` returns `lease_lost`. The task then stays `running` with a dead lease until `tick` reaps it, and nobody can write to it in the meantime; this window is bounded by the tick interval (contract §6 step 3).

## 6. Pending cancellation

`cancel_requested` can only be true while the task is `running` (T15). The contract defines two exits for it: T16 and T17. For the other exits it is silent, and every choice but one breaks the state predicates of §3 (a `ready` or `scheduled` task with `cancel_requested = true` would be claimed or promoted with a cancellation nobody acts on). **Proposed (OI-1):**

| Exit from `running` while `cancel_requested` | Result |
|---|---|
| complete (T05) | `succeeded`: the work is done and its result is kept; the cancellation lost the race |
| fail (T06/T07), release (T08), sleep (T09), wait (T10), expire (T17) | `cancelled`, with the error (if any) recorded; attempt outcome as the call implies |
| quarantine (T12, T13) | `quarantined`; the flag is cleared and the request recorded in the audit trail |
| acknowledge cancel (T16) | `cancelled` |

The contract has no status for "your fail/release/sleep cancelled the task"; OI-1 proposes `cancelled`. Cancellation also relies on the worker cooperating: a worker that keeps renewing and never acknowledges keeps the task `running` for ever. OI-7 proposes that `renew` stop extending a lease once the cancellation is one lease period old.

## 7. Attempts

One row per claim, created by T03 with outcome `running`. The outcome changes exactly once, in the same transaction as the task transition that ends the attempt, and never again:

| Ending transition | Attempt outcome |
|---|---|
| T05 complete | `succeeded` |
| T06, T07 fail | `failed` |
| T08 release | `released` |
| T09 sleep | `suspended` |
| T10 wait | `waiting` |
| T12, T13 quarantine | `quarantined` |
| T16 acknowledge cancel | `cancelled` |
| T17 expire, T18 deadline on a running task | `lost` |

An attempt row with outcome `running` exists exactly when the task is `running`, and it is the row with `epoch = tasks.epoch`. Epochs of one task's attempts are `1..epoch` without gaps.

## 8. Counters

- `epoch` increases by exactly 1 in T03 and changes nowhere else. It is the fencing token, so it never decreases, not even on resume.
- `failures` increases by exactly 1 in T06, T07, T17 and T18 on a `running` task (every attempt that ends `failed` or `lost`), and changes nowhere else except T19's proposed reset. Release, sleep, wait, cancellation and quarantine never touch it: suspending or releasing a task never uses up a retry.
- So `failures <= epoch` always (the reset only lowers `failures`), and while `failures < max_attempts` and the task is retryable, a failure schedules a retry.

## 9. Diagram

```mermaid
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
    running --> ready: T06 retry (no delay), T08 release, T17 expire
    running --> failed: T07 fail, T17 expire, T18 deadline
    running --> waiting: T10 wait (E06)
    waiting --> ready: T11 wake (E06)
    running --> quarantined: T12, T13
    running --> cancelled: T16 ack, T17 expire, OI-1
    scheduled --> cancelled: T14
    ready --> cancelled: T14
    held --> cancelled: T14
    waiting --> cancelled: T14
    quarantined --> ready: T19 resume
    failed --> ready: T19 resume
    cancelled --> ready: T19 resume
```

T13 (maintenance quarantine) and T18 (deadlines) can leave every non-terminal state and are left out of the diagram.
