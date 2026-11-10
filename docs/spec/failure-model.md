# Failure model

Status: reviewed core specification, epic E02; what it says about notifications (E07), waits (E06) and flow control (E09) is provisional. What each kind of failure does to each of Ripresa's guarantees. The guarantees are the invariants of [invariants.md](invariants.md); the transitions are those of [state-machine.md](state-machine.md).

## The one-line version

**Delivery is at least once, with retries; external side effects are at least once.** A committed task is handed to handlers, and retried after failures and lost leases, until it finishes or its budget runs out; that is not a promise that every attempt runs its handler. Ripresa records each durable operation's result exactly once and lets only the current lease holder record it, but it cannot make the code inside a step run once. An email, an HTTP call or a payment made inside a step can happen twice: after a crash before the step's checkpoint commits, after a lost lease, during a silent partition, or after a commit whose acknowledgement was lost. Make such effects idempotent (the SDK provides a key derived from `task_id` and `seq`), or, for writes to the same PostgreSQL database, use a transactional step (E08), whose effect and checkpoint commit together.

## Assumptions

Ripresa's guarantees hold under these assumptions; the sections below say what happens when one breaks.

- **A1.** PostgreSQL is durable: `fsync = on`, `synchronous_commit = on` (or `remote_apply`/`on` with synchronous standbys for failover). A committed transaction survives a crash. A transaction acknowledged by a primary whose asynchronous standby is then promoted can be lost; deployments for which that matters need synchronous replication (see [failover](#database-crash-and-failover)).
- **A2.** Transactions are atomic and row locks are exclusive as documented, under READ COMMITTED.
- **A3.** The database server's clock is monotonic and moves at roughly real rate. Timing guarantees (I4, lease expiry, expired authority never reviving) and the timestamp checks of I2 and I4 are stated in that clock and need it to be monotonic; fencing and exactly-once records don't depend on it at all ([`specs/LeaseFencing.tla`](../../specs/LeaseFencing.tla) checks fencing with backward jumps allowed). See [clock jumps](#clock-jumps) for what a jump breaks.
- **A4.** Workers follow the SDK rules of contract §6: renew every `lease_ms / 3`, abort a handler whose lease hasn't been renewed for `2 × lease_ms / 3` by a monotonic clock measured from when the last successful renewal was *sent*, and keep socket, keepalive and statement timeouts below `lease_ms / 3`.
- **A5.** Some worker keeps calling `claim` and `tick`.
- **A6.** Progress conditions, for G3 and I6: a transaction that holds a task's row lock eventually ends (PostgreSQL rolls back a dead session's), so passes that skip a locked row eventually find it unlocked; a handler, given a live lease long enough, returns, after finitely many suspensions (releases, sleeps, waits) and renewals, unless it is cancelled; and failures and losses are bounded by the task's budget. Finiteness alone isn't progress: a handler that suspends or renews for ever keeps its task alive for ever, and only cancellation ends it (T23 bounds a cancelled task that keeps renewing).

## Guarantees

| # | Guarantee | Invariants |
|---|---|---|
| G1 | **Fencing.** Only the current lease holder changes a running task or writes its checkpoints | I1, I2 |
| G2 | **Durability.** A committed enqueue, checkpoint, transition or outcome is never lost; a rolled-back one never appears | I6 |
| G3 | **Progress.** Under A5 and A6, every task finishes, or parks where an operator can see it (`quarantined`, or a wait with no deadline that nothing resolves) | I6 |
| G4 | **Timing.** Nothing runs before its `run_at` or wake time by the database clock; leases expire on that clock | I4 |
| G5 | **Waits** (E06, provisional). A wait is resolved **at most once**, and a resolution writes its outcome (`value`, `timeout` or `cancelled`) as the wait's checkpoint in the transaction that closes it, so every replay of that `seq` sees that outcome. Resolution is **conditional**: a wait is resolved only once something qualifies (its deadline passes, a matching message is sent, the children it waits for finish, or the task is cancelled) and that resolver runs, which for a deadline needs `tick` to keep running and eventually lock the row (A5, A6). A wait with no deadline that nothing satisfies stays open, and its task parks (G3). A wait **dropped** by a maintenance quarantine or a total deadline (T11d) gets no outcome at all: no replay sees one, and a resumed task registers the wait again at the same `seq` | I3 |
| G6 | **Budget.** Only failures and lost leases use up attempts | I5 |
| G7 | **Limits.** Flow-control slots are never over-allocated and never leaked | I7 |
| G8 | **Delivery.** A committed task is delivered at least once, with retries, until it finishes or exhausts its budget, not once per attempt: a claim whose reply is lost uses a loss of the recovery budget without running a handler (never an attempt, OI-14), and that budget can run out before any handler ran. Recorded results are written once; side effects are at least once. A task lost with an asynchronous failover is never delivered | — |

## Summary matrix

✓ unaffected · ◐ weakened as described · ✗ lost for the affected work.

| Failure | G1 | G2 | G3 | G4 | G5 | G6 | G7 | Side effects |
|---|---|---|---|---|---|---|---|---|
| Crash of a producer, worker or `tick` at any boundary | ✓ | ✓ | ✓ after one lease, and the first pass that can lock the row | ✓ | ✓ | ◐ a lost lease costs a loss of the recovery budget, never an attempt (OI-14) | ✓ | may repeat |
| Lost lease (pause, overload) | ✓ | ✓ | ✓ | ✓ | ✓ | ◐ costs a loss of the recovery budget, never an attempt (OI-14) | ✓ | may run concurrently |
| Noisy partition | ✓ | ✓ | ✓ | ✓ | ✓ | ◐ | ✓ | may repeat, not overlap |
| Silent partition | ✓ | ✓ | ✓ | ✓ | ✓ | ◐ | ✓ | may repeat; overlap only if the handler ignores abort |
| Lost or duplicated notification | ✓ | ✓ | ✓ latency up to the poll interval | ✓ | ✓ | ✓ | ✓ | ✓ |
| Full notification queue | ✓ | ✓ the notifying transaction aborts and is retried | ◐ | ✓ | ✓ | ✓ | ✓ | may repeat |
| Database clock jump | ✓ | ✓ | ✓ | ◐ shifted by the jump | ✓ | ◐ forward jumps reap live leases | ✓ | may repeat |
| Database crash and restart | ✓ | ✓ (A1) | ✓ | ◐ | ✓ | ◐ an outage costs each running task one loss of its recovery budget and no attempt; it runs again at once (OI-14) | ✓ | may repeat |
| Failover, synchronous standby | ✓ | ✓ | ✓ | ◐ new host's clock | ✓ | ◐ one loss each, no attempt (OI-14) | ✓ | may repeat |
| Failover, asynchronous standby | ✓ | ✗ last commits lost | ✗ a lost enqueue never runs | ◐ | ◐ a lost resolution resolves again | ◐ | ✓ | may repeat, or never happen |
| Pooler restart | ✓ | ✓ | ✓ | ✓ | ✓ | ◐ | ✓ | may repeat; ambiguous replies (OI-15) |

## Crashes at each boundary

Every API call is one transaction, so a crash either happens before its commit (nothing happened) or after (all of it happened). What matters is whether the caller learnt the outcome.

| Boundary | Effect | Recovery |
|---|---|---|
| Producer, before `enqueue` commits | no task; the idempotency key stays free | retry the enqueue |
| Producer, after commit, before the reply | the task exists; the producer doesn't know | retry with the same `idempotency_key`: `created = false` and the same `task_id`. Without a key the retry creates a duplicate, so producers that retry must use keys |
| Worker, during `claim` | rolled back; tasks stay `ready`; no epoch is used | none needed |
| Worker, after `claim` commits, before it gets the rows | the tasks are `running` under leases nobody holds | they expire after `lease_ms`; `tick` reaps them as lost (T17), charged as a loss against the recovery budget (`max_losses`, OI-14), never an attempt, and retried at once |
| Worker, inside a step, before its checkpoint commits | the step's side effects may have happened | the lease expires, `tick` reaps, a retry replays to that step and **runs it again** |
| Worker, after `put_checkpoint` commits, before the reply | stored | the replay returns the stored value; the step doesn't run again |
| Worker, during `complete`, `fail`, `sleep`, `release` | rolled back; still `running` | as for a crash inside a step: reaped, retried, replayed |
| Worker, after a transition commits | done | nothing; a restarted worker has nothing to redo |
| `tick`, at any point before it commits | `tick` is one transaction: a crash or a rollback (including the caller's own transaction rolling back around it) undoes every batch of every job it ran, finished ones included, and releases its advisory locks. Its subtransactions only isolate errors; none is durable on its own. A `40001` or `40P01` inside it aborts the whole tick, by rule (no job catches them) | the next `tick` redoes all of it; a row that makes a job raise is quarantined on its own (T13), in the same transaction; a row a job can't lock is skipped and rescheduled, never waited for |

## Lost leases

A lease is lost when its holder stops renewing for longer than `lease_ms` (a GC pause, an overloaded host, a stuck event loop) without crashing. The first `tick` pass after the expiry that can lock the task's row reaps it (T17), counting a failure today (a loss, with the planned OI-14 follow-up), and another worker may claim the task. A pass that finds the row locked skips it, so a transaction that holds the row (a stuck call, a long caller transaction) delays the reap for as long as it holds it. The old handler may still be running: its next lease-owned call returns `lease_lost` and writes nothing (G1, model-checked), but whatever it does outside the database in the meantime happens twice, possibly at the same time as the new attempt. The SDK's local deadline (A4) bounds that overlap for a process that is merely slow; nothing bounds it for a process that is frozen (SIGSTOP, a paused VM), which resumes, runs until its next database call or local timer check, and then stops.

## Network partitions

- **Noisy** (connection reset, refused, DNS failure). Renewals fail at once. The SDK aborts the handler at `2 × lease_ms / 3` after the last renewal it sent successfully, which is before the database can consider the lease expired (`lease_ms` after that renewal's statement time). So the old handler stops before any new attempt can start: effects may repeat, but not overlap. On the database side the lease expires and is reaped as usual.
- **Silent** (packets dropped, no reset). A renewal hangs instead of failing. pgtask's worker cancelled its handler only when renewal *failed*, so behind a silent partition it ran for 6.8 s after another worker had taken over. Ripresa's SDK rule (A4) aborts on the local deadline whether or not `renew` has returned, and its socket and statement timeouts end the hung call. The overlap is then zero, as for a noisy partition, provided the handler honours the abort; code that blocks in a way the SDK can't interrupt keeps running, and its effects overlap the new attempt. Its database writes are still fenced.
- **Producer partitions** matter only for idempotency: see the boundary table.

## Notifications

Push wake-ups (E07) are hints. A notification carries no state, and every worker that waits for one also wakes at `next_due_at` from `tick` or after a poll interval, whichever is sooner (contract §6 step 2).

- **Lost** (listener connection silently dead, a failover): only latency suffers, up to the poll interval. pgtask's 30 s reconciliation poll made a dead listener cost 26 s on average; Ripresa's default poll interval is an E07 decision, bounded by its performance targets.
- **Full queue.** A full PostgreSQL notification queue is not a dropped hint: `NOTIFY` fails at commit and **aborts the transaction that sent it**, an `enqueue` or a transition included. E07 stops notifying while the queue is more than half full, which makes this unlikely but can't rule it out: the queue can fill between that check and the commit, all the more behind a long caller transaction. The caller sees an error, nothing was committed, and it retries as after any failed transaction (ADR 0004). A listener that stops consuming is what fills the queue, so E07 must also make listeners drain it.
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

- **Crash and restart.** Committed work survives (A1); uncommitted work rolls back; every session is dropped, so every in-flight call fails and every advisory lock and `LISTEN` is released. Leases keep counting on the database clock during the outage, so after an outage longer than `lease_ms` every running task's lease has expired and the first `tick` reaps them all as lost. **OI-14** charges each such loss to a separate recovery budget (`losses` against `max_losses`, 10 by default) instead of `max_attempts`, and the first loss retries at once, so an outage uses no attempt and fails no task, `max_attempts = 1` and `retry: none` included; it never extends an expired lease. Only a task that loses its lease `max_losses` times since its last reset is quarantined (`recovery_budget_exhausted`).
- **Failover to a synchronous standby.** As a crash, plus the new primary's clock, which may differ from the old one's (a clock jump of the skew between the hosts).
- **Failover to an asynchronous standby.** Commits not yet replicated are lost although they were acknowledged, so G2 holds only up to the replication lag: an acknowledged enqueue can vanish and then never runs at all, a completed task can be `running` again and re-run, a checkpoint can be lost and its step re-run, an idempotency reservation can disappear and let a duplicate in, and a wait resolution can be lost and the wait resolved again, possibly with another outcome. None of the guarantees holds for the lost window, at-least-once delivery included: what was lost is simply gone. Ripresa's documentation must recommend synchronous replication (A1) wherever an acknowledged commit must survive failover.
- UUIDv7 ids generated after a failover may sort before earlier ones if the new primary's clock is behind. No guarantee depends on id order.

## Connection poolers

Ripresa uses only transaction-scoped state on the API path (`pg_try_advisory_xact_lock`, no session variables, no session advisory locks), so it works behind a transaction-mode pooler; `hello()` is stateless for the same reason (OI-17). `LISTEN` needs a session connection, and `ripresa.fake_now` is a session setting honoured only on test installations (OI-8).

A pooler restart drops every connection, which looks like a noisy partition to every worker at once. It also creates **ambiguous replies**: a call whose `COMMIT` reached the database but whose reply didn't. Retrying a read or `put_checkpoint` is safe (`exists` reports the stored value). Without more, retrying `complete`, `fail`, `release`, `sleep` or `acknowledge_cancel` after it committed would return `lease_lost`, because the task is no longer `running` under that epoch, and the SDK couldn't tell that from a real loss. **OI-15** (built in the engine core) records, for each call that ends an attempt, the attempt's token, the operation, what identifies its arguments and the exact original response (`retry_at` and `wake_at` included). A retry with the same token and operation, and arguments equal as `jsonb` (numbers by value, keys in any order), gets that original response as a read-only acknowledgement, which writes nothing and carries no authority over the task, even after the lease has expired; a retry with other arguments still gets `lease_lost`.

## Bad input and bad rows

Not a failure of the infrastructure, but the one that wedged Absurd and pgtask: a value that one component accepts and another can't process. The value profile (contract §4, I8) rejects it at write time with `22023`; anything that still breaks a `tick` job is quarantined row by row (T13, design rule 3) and reported, never retried in a loop and never silent.
