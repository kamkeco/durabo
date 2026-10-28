# Open issues with the core contract

Status: open, epic E02. Each item is a gap or flaw in [`docs/design/core-contract.md`](../design/core-contract.md) found while writing the specification against the first draft (commit 9ef2d6c). The engine stream owns the contract, so the spec states a proposal and the coordinator decides. The engine's revision of the contract on `ws/engine-core` (commit 93add9e) has since settled several items; the Status column says which. Until an item is resolved, the spec documents marked **Proposed (OI-n)** describe the proposal, not settled behaviour.

| # | Area | Severity | Status at 93add9e |
|---|---|---|---|
| OI-1 | exits from `running` while `cancel_requested` | correctness: undefined state | resolved as proposed for `complete`, `fail`, `release`, `sleep`; open for `quarantine` and E06 waits |
| OI-2 | `cancel` on a `quarantined` task | gap | resolved as proposed |
| OI-3 | maintenance quarantine from states other than `running` | gap | open |
| OI-4 | `sleep` on a `seq` that already has a checkpoint | correctness: replay | resolved: stored `wake_at` wins; `conflict` status |
| OI-5 | what `resume` does to `failures`, `result`, `error` | gap | resolved: `failures`, `result`, `finished_at`, `cancel_requested` and the start and total deadlines are cleared; `error` is **kept** (the proposal to clear it was not adopted), and the audit row records it with the cleared count; `epoch` is kept, which the contract should say outright |
| OI-6 | deadline semantics | gap | resolved (run and progress deadlines end the attempt as `failed`, not `lost`) |
| OI-7 | a worker that renews but never acknowledges cancellation | liveness | open |
| OI-8 | `ripresa.fake_now` is honoured in every session | correctness and security | open; only the owner can call the API until E20 |
| OI-9 | advisory-lock key space of `tick` | never-silent rule | implemented: keys are `(ripresa.lock_space(), job)`, and a job whose lock is taken reports `{"skipped": true}` |
| OI-10 | bounds of `p_limit`, `p_max_ms` and batch sizes | value profile | resolved (1,000 items; `p_max_ms` 1–60,000) |
| OI-11 | an idempotent enqueue can return a `task_id` that `task()` no longer knows | API surprise | resolved: the contract says so |
| OI-12 | results and errors that exceed the value profile | at-least-once side effects | open |
| OI-13 | checkpoints don't record the writing epoch | testability | resolved: `checkpoints.epoch` |
| OI-14 | a database outage or failover burns an attempt of every running task | availability | open |
| OI-15 | a retried lease-owned call after an ambiguous reply returns `lease_lost` | API correctness | open |
| OI-16 | `acknowledge_cancel` without a pending cancellation | gap | resolved as proposed |
| OI-17 | nothing can raise `RP002` | gap | open |

## OI-1 · Exits from `running` while `cancel_requested`

The contract defines what happens to a `running` task with `cancel_requested = true` on acknowledge cancel (→ `cancelled`) and on expiry (→ `cancelled`). It doesn't say what `complete`, `fail`, `release`, `sleep`, `wait` and `quarantine` do. If they behave as they do without the flag, `release`, `sleep` and a retrying `fail` leave a `ready` or `scheduled` task carrying a cancellation that nobody will ever act on, because `cancel` treats those states as immediately cancellable and only `running` tasks look at the flag. The next claim would run the task again.

**Proposal.** `complete` → `succeeded` (status `ok`). `fail`, `release`, `sleep`, `wait` → `cancelled`, with any error recorded, and a new status `cancelled` for each. `quarantine` → `quarantined` with the flag cleared. See [state-machine §6](state-machine.md#6-pending-cancellation). Contract change: add `cancelled` to the statuses of `fail`, `release`, `sleep` and the E06 wait functions.

## OI-2 · `cancel` on a `quarantined` task

`cancel` lists `scheduled`, `ready`, `held`, `waiting` (cancelled at once) and `running` (flag), and terminal tasks return `already_finished`. A `quarantined` task is none of these. **Proposal:** cancel it at once, status `cancelled`.

## OI-3 · Maintenance quarantine from any state

The contract's quarantine transition is `running → quarantined`, by the lease holder or `tick`. But `tick` processes `scheduled` rows (promote), `waiting` rows (wait deadlines, E06) and `held` rows (E09), and design rule 3 requires that a row it can't process is quarantined rather than retried for ever. **Proposal:** `tick` may quarantine a task in any non-terminal state, clearing the lease if it had one; the attempt (if any) ends `quarantined`; an open wait stays open so that a resumed task can still receive it.

## OI-4 · `sleep` on an existing checkpoint

`sleep` "writes the checkpoint `{"wake_at"}`". On replay after a resume, or after a crash between the checkpoint and the SDK seeing the result, the SDK may call `sleep` again with the same `seq`. The contract doesn't say whether the stored `wake_at` or the new one wins, and `sleep` has no `exists` or `conflict` status. If the new one won, every replay would push the wake time out again.

**Proposal.** Same rule as `put_checkpoint`: with the same kind (`sleep`) and name, the stored `wake_at` wins and the task suspends until then (or stays running and returns a new status `elapsed` if it has passed); with a different kind or name, return `conflict` and don't suspend, so the SDK quarantines the task.

## OI-5 · What `resume` resets

"`quarantined`, `failed`, `cancelled` → `ready`, keeping checkpoints." A `failed` task has `failures = max_attempts`, so a resumed task would fail for good on its next failure, or, if the engine checked the budget at claim time, never run. **Proposal:** resume sets `failures = 0`, clears `result`, `error`, `finished_at` and `cancel_requested`, keeps `epoch` (it is the fence and must never go back) and every checkpoint and attempt row, and audits the actor. An optional `max_attempts` override belongs in the administration API (E19, E20).

## OI-6 · Deadlines

Enqueue accepts `deadlines` (`start_ms`, `run_ms`, `total_ms`, `progress_ms`), `claimed_task` returns `deadline_at`, and E03 has `tick` enforce them, but the contract defines neither the clock each one starts from nor what happens when one passes. **Proposal**, all on the database clock:

| Deadline | Starts at | Applies in | When it passes |
|---|---|---|---|
| `start_ms` | `enqueued_at` | `scheduled`, `ready`, `held` before the first claim | `failed`, error type `deadline_exceeded`, field `start` |
| `run_ms` | each claim | `running` | the attempt ends `lost` and counts as a failure (retry if the budget allows) |
| `progress_ms` | each claim, then each checkpoint | `running` | as `run_ms` |
| `total_ms` | `enqueued_at` | every non-terminal state | `failed`, no retry |

`deadline_at` in `claimed_task` is the earliest of the run, progress and total deadlines for that attempt, so the SDK can abort the handler locally.

## OI-7 · Cancellation needs the worker's cooperation

A `running` task with `cancel_requested` becomes `cancelled` only if its worker acknowledges or its lease expires. `renew` keeps extending the lease (status `cancel_requested`), so a handler that ignores cancellation, or an SDK with a bug, keeps the task `running` indefinitely. **Proposal:** record `cancel_requested_at`; `renew` returns `lost` and doesn't extend once `now >= cancel_requested_at + lease_ms`, so the lease runs out and `tick` cancels the task (T17).

## OI-8 · `ripresa.fake_now` is a session setting

`ripresa.now()` honours `ripresa.fake_now` whenever the session sets it, and the API functions are `SECURITY DEFINER`, so any client can choose the engine's clock. A worker with the setting in the past can renew a lease that has expired, which the contract forbids; a `tick` with it in the future reaps live leases early and fails deadlines early; an `enqueue` computes `run_at` from it. Fencing still holds (two epochs can't both write, because takeover needs the row lock), but "the database clock is the only clock" (design rule 5) doesn't.

**Proposal.** Honour `fake_now` only on an installation created in test mode (a flag in `ripresa.installation`, set by the test harness at install), and raise `22023` if a session sets it on any other installation.

## OI-9 · Advisory-lock keys of `tick`

`tick` jobs use `pg_try_advisory_xact_lock`. Advisory locks are database-wide, so an application using the same key would make the job skip silently for as long as it holds the lock, against design rule 6. **Implemented** at 93add9e as proposed: every job takes the two-argument lock `(ripresa.lock_space(), job)`, and a job that doesn't get it returns `{"skipped": true}` in `tick`'s report, so a skip is never silent; the contract reserves that key space. This is a skip of a whole job because another caller holds its advisory lock, unlike the row-level `SKIP LOCKED` inside a job, which passes over one task row that a transaction holds and leaves it to a later pass (state-machine §5). No further implementation is needed.

## OI-10 · Unbounded batch arguments

The value profile bounds payloads and settings, but not `claim.p_limit`, `tick.p_max_ms`, `checkpoints.p_limit`, the length of `renew.p_leases` or of `enqueue_many.p_items`, or duplicate `task_id`s in one `renew`. **Proposal:** `p_limit` 1–1,000; `p_max_ms` 1–60,000; `checkpoints.p_limit` 1–10,000; at most 10,000 items in `renew` and `enqueue_many`; a duplicate `task_id` in `renew` raises `22023`.

## OI-11 · Idempotency reservations outlive tasks

A key's reservation "outlasts the task's history by the queue's retention", so once retention (E17) deletes the task, a repeated enqueue returns `created = false` and a `task_id` for which `task()` returns no row. That is the intended behaviour, but the contract should say so, so SDKs don't treat a missing row as an error.

## OI-12 · Outcomes that don't fit the value profile

A handler whose result exceeds 1 MiB, or whose error exceeds 64 KiB or isn't an object with `type` and `message`, can't be recorded: `complete` and `fail` raise `22023`. If the SDK only retries, the lease runs out and the side effects run again. **Proposal:** the contract tells SDKs to truncate errors to the profile, and to turn an oversized result into a non-retryable failure with error type `result_too_large`.

## OI-13 · Checkpoints don't record the writing epoch

`checkpoints()` returns `(seq, kind, name, value, created_at)`. Without the epoch of the attempt that wrote each row, invariant I2 (no checkpoint without the current epoch) can only be checked by a workbench that logged every call. **Proposal:** store `epoch` on each checkpoint row (internal; `checkpoints()` may return it too), so [invariants.md I2](invariants.md#i2--checkpoints-are-fenced-or-resolve-one-registered-wait) is a plain query.

## OI-14 · Outages burn attempts

Leases keep expiring on the database clock while the database is down or failing over, so after an outage longer than `lease_ms` the first `tick` reaps every running task as a lost lease, and tasks on their last attempt fail although nothing went wrong with them ([failure-model](failure-model.md#database-crash-and-failover)). **Proposal:** when reaping, `tick` doesn't count a failure (attempt outcome still `lost`) if the lease's last renewal precedes `pg_postmaster_start_time()`, or if the installation recorded a gap in `tick` activity longer than the lease. The same idea covers a claim whose reply was lost, which also costs an attempt although no handler ran; that one the engine can't detect, so the contract should say it.

## OI-15 · Ambiguous replies

If a connection drops after `COMMIT` reached the server, the SDK doesn't know whether `complete` (or `fail`, `release`, `sleep`, `acknowledge_cancel`) committed. Retrying it returns `lease_lost`, the same answer as a genuine takeover, so the SDK can't tell a finished handler from a fenced one. **Proposal:** when the fence fails and the attempt `(p_task_id, p_epoch)` with the same token already ended with the transition being requested, return that transition's original status (`ok`, `retry_scheduled` with its time, `suspended` with its wake time, and so on). This needs the token on the attempt row.

## OI-16 · `acknowledge_cancel` without a request

The contract doesn't say what `acknowledge_cancel` does when `cancel_requested` is false. **Proposal:** it cancels the task anyway (the lease holder may give up its own task, as it may fail it non-retryably), and the attempt outcome is `cancelled`. The alternative, raising `22023`, turns a benign race into an error.

## OI-17 · Nothing raises `RP002`

The contract defines SQLSTATE `RP002`, "the caller speaks a protocol this schema doesn't", but no protocol-1 function receives the caller's protocol version, so the engine can never raise it; an SDK that skips the `protocol_range()` check gets no error at all. **Proposal:** either add `p_protocol int` to `register_worker` (raising `RP002` outside `protocol_range()`), or drop `RP002` from protocol 1 and say that checking `protocol_range()` is the SDK's job (contract §6 step 1).
