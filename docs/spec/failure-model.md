# Failure model

Status: draft, epic E02. What each kind of failure does to each of Ripresa's guarantees. The guarantees are the invariants of [invariants.md](invariants.md); the transitions are those of [state-machine.md](state-machine.md).

## The one-line version

**External side effects are at least once.** Ripresa records each durable operation's result exactly once and lets only the current lease holder record it, but it cannot make the code inside a step run once. An email, an HTTP call or a payment made inside a step can happen twice: after a crash before the step's checkpoint commits, after a lost lease, during a silent partition, or after a commit whose acknowledgement was lost. Make such effects idempotent (the SDK provides a key derived from `task_id` and `seq`), or, for writes to the same PostgreSQL database, use a transactional step (E08), whose effect and checkpoint commit together.

## Assumptions

Ripresa's guarantees hold under these assumptions; the sections below say what happens when one breaks.

- **A1.** PostgreSQL is durable: `fsync = on`, `synchronous_commit = on` (or `remote_apply`/`on` with synchronous standbys for failover). A committed transaction survives a crash.
- **A2.** Transactions are atomic and row locks are exclusive as documented, under READ COMMITTED.
- **A3.** The database server's clock is monotonic and moves at roughly real rate. Timing guarantees (I4, lease expiry, expired authority never reviving) and the timestamp checks of I2 and I4 are stated in that clock and need it to be monotonic; fencing and exactly-once records don't depend on it at all ([`specs/LeaseFencing.tla`](../../specs/LeaseFencing.tla) checks fencing with backward jumps allowed). See [clock jumps](#clock-jumps) for what a jump breaks.
- **A4.** Workers follow the SDK rules of contract §6: renew every `lease_ms / 3`, abort a handler whose lease hasn't been renewed for `2 × lease_ms / 3` by a monotonic clock measured from when the last successful renewal was *sent*, and keep socket, keepalive and statement timeouts below `lease_ms / 3`.
- **A5.** Some worker keeps calling `claim` and `tick`.

## Guarantees

| # | Guarantee | Invariants |
|---|---|---|
| G1 | **Fencing.** Only the current lease holder changes a running task or writes its checkpoints | I1, I2 |
| G2 | **Durability.** A committed enqueue, checkpoint, transition or outcome is never lost; a rolled-back one never appears | I6 |
| G3 | **Progress.** Every task finishes, or parks where an operator can see it (`quarantined`, or a wait with no deadline) | I6 |
| G4 | **Timing.** Nothing runs before its `run_at` or wake time by the database clock; leases expire on that clock | I4 |
| G5 | **Waits.** Every wait resolves exactly once and every replay sees the outcome | I3 |
| G6 | **Budget.** Only failures and lost leases use up attempts | I5 |
| G7 | **Limits.** Flow-control slots are never over-allocated and never leaked | I7 |
| G8 | **Execution.** Every handler runs at least once per attempt it is given; recorded results are written once; side effects are at least once | — |

## Summary matrix

✓ unaffected · ◐ weakened as described · ✗ lost for the affected work.

| Failure | G1 | G2 | G3 | G4 | G5 | G6 | G7 | Side effects |
|---|---|---|---|---|---|---|---|---|
| Crash of a producer, worker or `tick` at any boundary | ✓ | ✓ | ✓ after one lease | ✓ | ✓ | ◐ a lost lease costs an attempt | ✓ | may repeat |
| Lost lease (pause, overload) | ✓ | ✓ | ✓ | ✓ | ✓ | ◐ costs an attempt | ✓ | may run concurrently |
| Noisy partition | ✓ | ✓ | ✓ | ✓ | ✓ | ◐ | ✓ | may repeat, not overlap |
| Silent partition | ✓ | ✓ | ✓ | ✓ | ✓ | ◐ | ✓ | may repeat; overlap only if the handler ignores abort |
| Lost or duplicated notification | ✓ | ✓ | ✓ latency up to the poll interval | ✓ | ✓ | ✓ | ✓ | ✓ |
| Database clock jump | ✓ | ✓ | ✓ | ◐ shifted by the jump | ✓ | ◐ forward jumps reap live leases | ✓ | may repeat |
| Database crash and restart | ✓ | ✓ (A1) | ✓ | ◐ | ✓ | ◐ outage burns attempts (OI-14) | ✓ | may repeat |
| Failover, synchronous standby | ✓ | ✓ | ✓ | ◐ new host's clock | ✓ | ◐ (OI-14) | ✓ | may repeat |
| Failover, asynchronous standby | ✓ | ✗ last commits lost | ✓ | ◐ | ◐ a lost resolution resolves again | ◐ | ✓ | may repeat |
| Pooler restart | ✓ | ✓ | ✓ | ✓ | ✓ | ◐ | ✓ | may repeat; ambiguous replies (OI-15) |

## Crashes at each boundary

Every API call is one transaction, so a crash either happens before its commit (nothing happened) or after (all of it happened). What matters is whether the caller learnt the outcome.

| Boundary | Effect | Recovery |
|---|---|---|
| Producer, before `enqueue` commits | no task; the idempotency key stays free | retry the enqueue |
| Producer, after commit, before the reply | the task exists; the producer doesn't know | retry with the same `idempotency_key`: `created = false` and the same `task_id`. Without a key the retry creates a duplicate, so producers that retry must use keys |
| Worker, during `claim` | rolled back; tasks stay `ready`; no epoch is used | none needed |
| Worker, after `claim` commits, before it gets the rows | the tasks are `running` under leases nobody holds | they expire after `lease_ms`; `tick` reaps them as lost (T17), **which costs an attempt although no handler ran** |
| Worker, inside a step, before its checkpoint commits | the step's side effects may have happened | the lease expires, `tick` reaps, a retry replays to that step and **runs it again** |
| Worker, after `put_checkpoint` commits, before the reply | stored | the replay returns the stored value; the step doesn't run again |
| Worker, during `complete`, `fail`, `sleep`, `release` | rolled back; still `running` | as for a crash inside a step: reaped, retried, replayed |
| Worker, after a transition commits | done | nothing; a restarted worker has nothing to redo |
| `tick`, mid-job | the job's current batch rolls back; earlier batches stay; advisory locks are released | the next `tick` redoes it; per-row errors quarantine just that row (T13) |

## Lost leases

A lease is lost when its holder stops renewing for longer than `lease_ms` (a GC pause, an overloaded host, a stuck event loop) without crashing. `tick` reaps it (T17), counting a failure, and another worker may claim the task. The old handler may still be running: its next lease-owned call returns `lease_lost` and writes nothing (G1, model-checked), but whatever it does outside the database in the meantime happens twice, possibly at the same time as the new attempt. The SDK's local deadline (A4) bounds that overlap for a process that is merely slow; nothing bounds it for a process that is frozen (SIGSTOP, a paused VM), which resumes, runs until its next database call or local timer check, and then stops.

## Network partitions

- **Noisy** (connection reset, refused, DNS failure). Renewals fail at once. The SDK aborts the handler at `2 × lease_ms / 3` after the last renewal it sent successfully, which is before the database can consider the lease expired (`lease_ms` after that renewal's statement time). So the old handler stops before any new attempt can start: effects may repeat, but not overlap. On the database side the lease expires and is reaped as usual.
- **Silent** (packets dropped, no reset). A renewal hangs instead of failing. pgtask's worker cancelled its handler only when renewal *failed*, so behind a silent partition it ran for 6.8 s after another worker had taken over. Ripresa's SDK rule (A4) aborts on the local deadline whether or not `renew` has returned, and its socket and statement timeouts end the hung call. The overlap is then zero, as for a noisy partition, provided the handler honours the abort; code that blocks in a way the SDK can't interrupt keeps running, and its effects overlap the new attempt. Its database writes are still fenced.
- **Producer partitions** matter only for idempotency: see the boundary table.

## Notifications

Push wake-ups (E07) are hints. A notification carries no state, and every worker that waits for one also wakes at `next_due_at` from `tick` or after a poll interval, whichever is sooner (contract §6 step 2).

- **Lost** (listener connection silently dead, a failover, a full notification queue): only latency suffers, up to the poll interval. pgtask's 30 s reconciliation poll made a dead listener cost 26 s on average; Ripresa's default poll interval is an E07 decision, bounded by its performance targets.
- **Duplicated or spurious**: a worker wakes, claims nothing and sleeps again. No guarantee depends on how many notifications arrive.

## Clock jumps

Only the database server's clock matters (design rule 5); a worker's clock never reaches the engine except as a `sleep_until` the user asked for, and the SDK's local deadline uses a monotonic clock.

- **Forward jump by *d*.** Leases expire up to *d* early, so `tick` may reap live leases: the attempt is lost (today that counts as a failure) and a second worker may run the task while the first still does (effects overlap, writes stay fenced). Scheduled tasks, sleeps, deadlines, wait timeouts and forced cancellations fire up to *d* early in elapsed time, though on time by the clock.
- **Backward jump by *d*.** Everything due fires up to *d* late, and dead workers' leases are reaped up to *d* late. Three guarantees that are stated on a monotonic clock break:
  - *Expired authority can revive.* A lease that expired less than *d* before the jump and hasn't been reaped is live again by the clock, so its holder's calls succeed again. Fencing still holds: no other epoch can have claimed the task, because a takeover needs a reap, which ends the attempt.
  - *I4 by the clock's reading.* A task that became `ready` before the jump can be claimed at a reading up to *d* before its `run_at` (a claim doesn't test `run_at` again), though not early in elapsed time; operations after a sleep can likewise be stamped before its `wake_at`.
  - *Timestamp order.* Timestamps taken after the jump can sort before earlier ones on the same task, so the I2 and I4 SQL checks can report rows that were written correctly.
- **Mitigation.** Run the database host's NTP in slew mode, not step mode. Fencing (G1) and exactly-once records hold through any jump.

## Database crash and failover

- **Crash and restart.** Committed work survives (A1); uncommitted work rolls back; every session is dropped, so every in-flight call fails and every advisory lock and `LISTEN` is released. Leases keep counting on the database clock during the outage, so after an outage longer than `lease_ms` every running task's lease has expired and the first `tick` reaps them all as failures. A long outage can therefore fail tasks on their last attempt that did nothing wrong: **OI-14** proposes not counting a lease as a failure when it expired while the database was down.
- **Failover to a synchronous standby.** As a crash, plus the new primary's clock, which may differ from the old one's (a clock jump of the skew between the hosts).
- **Failover to an asynchronous standby.** Commits not yet replicated are lost, so G2 holds only up to the replication lag: an acknowledged enqueue can vanish, a completed task can be `running` again and re-run, a checkpoint can be lost and its step re-run, an idempotency reservation can disappear and let a duplicate in, and a wait resolution can be lost and the wait resolved again, possibly with another outcome. The at-least-once execution guarantee still holds; nothing else in this table does for the lost window. Ripresa's documentation must say that a deployment needing G2 across failover needs synchronous replication.
- UUIDv7 ids generated after a failover may sort before earlier ones if the new primary's clock is behind. No guarantee depends on id order.

## Connection poolers

Ripresa uses only transaction-scoped state on the API path (`pg_try_advisory_xact_lock`, no session variables, no session advisory locks), so it works behind a transaction-mode pooler. `LISTEN` needs a session connection, and `ripresa.fake_now` is a session setting that only test databases use (OI-8).

A pooler restart drops every connection, which looks like a noisy partition to every worker at once. It also creates **ambiguous replies**: a call whose `COMMIT` reached the database but whose reply didn't. Retrying a read or `put_checkpoint` is safe (`exists` reports the stored value). Retrying `complete`, `fail`, `release`, `sleep` or `acknowledge_cancel` after it committed returns `lease_lost`, because the task is no longer `running` under that epoch; the SDK can't tell that from a real loss, and may log a false lease loss or, worse, consider a completed handler failed. **OI-15** proposes that a lease-owned call whose fence fails because the same epoch already made the same transition return that transition's original status.

## Bad input and bad rows

Not a failure of the infrastructure, but the one that wedged Absurd and pgtask: a value that one component accepts and another can't process. The value profile (contract §4, I8) rejects it at write time with `22023`; anything that still breaks a `tick` job is quarantined row by row (T13, design rule 3) and reported, never retried in a loop and never silent.
