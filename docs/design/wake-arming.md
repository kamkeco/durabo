# Wake-ups by idle arming

Design for E07 (the coordinator's decision "Wake-ups by idle arming"), model-checked by
`specs/WakeArming.tla`. It replaces the unconditional wake NOTIFY of `600_notify.sql`.

A *producer* is any transaction that makes work claimable on a queue of shard `s` (an enqueue due
now, `tick`'s promotions and reaping, `release`, retries, `resume`, E06 and E09 wake-ups, an
unpause). It sends `NOTIFY ripresa_wake_<s>` only while a worker of `s` is *armed*: idle, listening,
and asleep or about to sleep. A busy shard's producers send nothing and never take the
cluster-wide NOTIFY lock; an idle shard is woken at its producer's commit.

## 1. The arm state: an advisory lock per shard

- Key: `(ripresa.lock_space(), 1000 + s)`, the two-int form; objids 1000–1063 (`tick`'s jobs use 1–4).
- **Armed** means a session holds the key in exclusive mode at session level. Workers take it with
  `pg_try_advisory_lock(ripresa.lock_space(), 1000 + s)` on their listener session, so at most one
  worker per shard is armed: the shard's *sentinel*.
- **The producer's decision** is `pg_try_advisory_xact_lock_shared(ripresa.lock_space(), 1000 + s)`.
  False: an exclusive holder exists, a worker is armed, so `pg_notify`. True: no worker is armed,
  and the producer now holds the key shared until its transaction ends, so no worker can arm before
  the producer has committed or rolled back.
- **The cover key** `(ripresa.lock_space(), 1100 + s)`: idle workers that find another worker armed
  hold it shared while they sleep, so the sentinel knows, when it gives up the arm, that someone
  relies on it (2, the handover). Producers never touch it.

Why a lock, rather than a row or a sequence:

- **Outside MVCC.** The lock table is current state whatever the producer's snapshot, so the
  decision is the same under every isolation level, including a producer whose snapshot predates
  the arm. A row read through a REPEATABLE READ or SERIALIZABLE snapshot is stale (the model's
  `SnapshotRead` variant loses a wake-up), and SQL has no fresh-snapshot read inside such a
  transaction.
- **An interlock.** The shared hold from decision to commit closes the race the contract's "idle
  flag" option names: a producer that decided "not armed" commits before any worker can arm, so the
  arming worker's recheck sees its work. A sequence reads fresh but interlocks nothing.
- **Release after visibility.** `CommitTransaction` removes the transaction from the proc array
  before it releases its locks, so a worker whose try succeeds after a producer's release takes its
  next snapshot with the producer's rows in it.
- **Crash cleanup.** A session-level lock dies with its session: a crashed listener disarms.
- **Producers share.** Shared holds never conflict, so a busy shard's producers all succeed and none
  notifies. Exclusive producer tries would collide with each other and notify for nothing
  (variant `ProducerExclusive`).
- **Nobody waits.** Both sides only ever *try*. A try also fails while a waiter for a conflicting
  mode is queued, so no code may ever block on this key.

## 2. The worker

Per shard it serves, on the worker process's listener session (one connection, autocommit, never
behind a transaction pooler); the claims may run on other connections.

1. **Listen.** `LISTEN ripresa_wake_<s>`, committed, before anything below. A NOTIFY reaches only
   sessions whose LISTEN committed before the notifier's commit: an arm taken earlier can be seen
   and answered by a notification this session never gets (variant `EarlyArm`).
2. **Claim** until a claim returns nothing.
3. **Arm.** `pg_try_advisory_lock(ripresa.lock_space(), 1000 + s)`.
   - True: armed, go to 4.
   - False: take the cover key, `pg_try_advisory_lock_shared(ripresa.lock_space(), 1100 + s)`
     (if even that fails, a sentinel is checking it: back off), *then* probe the arm with
     `pg_try_advisory_lock_shared(ripresa.lock_space(), 1000 + s)`, unlocking at once if it
     succeeds. Probe true: only producers hold the arm key, deciding or committing: unlock the
     cover, back off a few milliseconds (wake early on a notification), go to 2. Probe false:
     another worker is the sentinel: sleep as a *covered sleeper* (5), holding the cover key.
4. **Recheck.** Claim again, in a statement that starts after the arm returned, so its snapshot
   contains every producer that held the key shared (variant `NoRecheck` sleeps without it).
   Work found: unlock the arm (`pg_advisory_unlock`), hand over (below), process, go to 2.
   Nothing: go to 5.
5. **Sleep** until a notification arrives (one received before the sleep began counts) or the
   safety poll fires.
6. **Wake.** By a notification: a sentinel unlocks the arm first, before any claim, and hands
   over; a covered sleeper unlocks the cover. Then go to 2. By the safety poll while armed: go to
   4, still armed. By the safety poll, covered: unlock the cover, go to 2.

**The handover.** Whenever a sentinel gives up its arm (woken, its recheck found work, or it
stops), it unlocks the arm *first*, then tries the cover key exclusively,
`pg_try_advisory_lock(ripresa.lock_space(), 1100 + s)`, unlocking it at once if it succeeds. It
fails while covered sleepers hold the key: then the sentinel sends one `NOTIFY ripresa_wake_<s>`,
so they wake and one of them arms. Both sides take their own key before reading the other's, so
a covered sleeper either sees the sentinel gone or is seen by it. Handing over only after a
wake-up without a notification is not enough: TLC found a covered sleeper whose sentinel had
already been notified (before the sleeper's LISTEN, or before it last went to sleep), which then
slept beside waiting work. A crashed sentinel can't hand over; its covered sleepers fall back to
their safety poll.

## 3. The producer

1. **Write.** The wake triggers fire on the rows that become ready, as today. The first such row
   of shard `s` in the transaction queues the decision; later rows of `s` skip it (the
   transaction-local `ripresa.wake_marks`, as on `ws/notify-security`, rolled back with a
   subtransaction).
2. **Decide, as late as possible:** in a deferred constraint trigger, which runs just before
   commit, `pg_try_advisory_xact_lock_shared(ripresa.lock_space(), 1000 + s)`; false: `pg_notify`.
   The switches and the queue-usage limit still apply, as today. Deciding in the immediate trigger
   is equally safe (the model lets the decision fall anywhere between the first write and the
   commit) but holds the key from the first ready row, and while a producer holds it no worker of
   `s` can arm: they back off and poll. The deferred decision keeps the hold to the commit itself,
   so an enqueue inside a long application transaction holds nothing back.
3. **Commit.** The rows become visible, the notification is queued for every session whose LISTEN
   committed earlier, then the key is released. A rollback drops the rows and the notification
   together: there is nothing to wake for.

The decision must hold the key from the decision to the commit. A producer that only looks (a
momentary probe, or a read of any arm flag) and keeps nothing can decide "not armed", then a worker
arms, rechecks before the commit and sleeps through it (variant `NoLock`).

## 4. Isolation levels

| Who | Isolation | What it changes |
|---|---|---|
| producer | READ COMMITTED | nothing: the lock table is read, not a snapshot |
| producer | REPEATABLE READ | nothing, even with a snapshot older than the arm; an arm kept in a row would be read stale (`SnapshotRead`) |
| producer | SERIALIZABLE | as REPEATABLE READ; advisory locks are outside SSI, and a serialization failure rolls back the work and its notification together |
| producer | long transaction | nothing before the deferred decision; with an immediate decision the key is held until commit and workers poll meanwhile |
| worker | recheck | must be READ COMMITTED in a statement that starts after the arm returned; a snapshot taken before the lock (the same statement as the arm, or a REPEATABLE READ transaction begun earlier) is `NoRecheck` in disguise |

The worker's claims stay READ COMMITTED as today. Delivery needs nothing from isolation: PostgreSQL
delivers a notification to every session whose LISTEN committed before the notifier's commit
(sometimes to a few more, which costs only a claim).

## 5. Requirements and the hints

- **R1, no lost wake-up**: the interlock (1) and the worker's order: LISTEN committed, arm, recheck,
  sleep, unlock first on waking, hand over to covered sleepers (2).
- **R2, busy means silent**: producers notify only on a failed shared try, which needs an armed
  worker. A worker unlocks before it claims, so a busy shard has no armed worker.
- **R3, nobody waits on the other side**: tries only; the producer's sole wait is the existing NOTIFY
  commit lock, and only while a worker is armed.
- **R4, bounded notifications**: in one armed period, each producer transaction notifies at most once
  per shard (PostgreSQL coalesces), only transactions that decide before the sentinel's unlock do,
  and the sentinel unlocks first thing on waking; plus at most one handover.

Hints: advisory locks are outside MVCC (confirmed, used); sequences too, but they interlock nothing
and outlive a crash (not used); a deferred constraint trigger runs just before commit (confirmed,
the preferred decision point); `pg_try_advisory_xact_lock_shared` never waits (confirmed, but it
fails while a conflicting waiter is queued); a producer that can't decide may notify (confirmed as
the fallback when the lock call itself errors). Refuted: the contract's "a producer that sees the
flag notifies and clears it". A producer can't release a worker's lock, and a non-transactional
clear survives a rollback that drops the notification: a lost wake-up.

## 6. SQL surface (for `sql/ripresa/6xx`)

- **The wake trigger.** `notify_ready`'s body becomes: for an undecided shard, queue the decision
  (3). The decision is `if not pg_try_advisory_xact_lock_shared(ripresa.lock_space(), 1000 + s)
  then pg_notify(...)`, inside today's switch and queue-usage checks, then mark the shard decided
  either way. `notify_unpaused` and every other wake path take the same decision. A lock call
  that raises (out of shared lock memory) is caught, and the producer notifies.
- **`ripresa_v1.wake_arm(p_channels text[])`** returns `setof (channel text, state text)`, in
  request order, for the worker role, on the listener session, outside a transaction block. Per
  channel (`^ripresa_wake_([0-9]|[1-5][0-9]|6[0-3])$`, else `22023`): `armed` (the arm key taken,
  session level), `covered` (the cover key kept, another worker armed) or `retry` (producers hold
  the arm key, or a sentinel is checking the cover key: nothing kept). Steps 3 of (2), in that
  order.
- **`ripresa_v1.wake_release(p_armed text[], p_covered text[])`** returns `setof text`, the
  channels it handed over. For each armed channel: unlock the arm, then try the cover key
  exclusively; if that fails, `pg_notify` the channel (the handover, subject to the installation
  switch and the queue-usage limit), else unlock it. For each covered channel: unlock the cover.
  The SDK passes what `wake_arm` gave it, since `pg_advisory_unlock` warns about a lock it
  doesn't hold and reading `pg_locks` would touch every lock partition. In autocommit the
  handover is delivered when the call returns, after the unlock.
- **check-sql.** `scripts/check-sql.allow` (on `ws/notify-security`) needs
  `pg_try_advisory_xact_lock_shared`, `pg_try_advisory_lock`, `pg_try_advisory_lock_shared`,
  `pg_advisory_unlock` and `pg_advisory_unlock_shared`, each with its reason.
- **The contract** reserves objids 1000–1063 (arm) and 1100–1163 (cover) of `lock_space()`.

## 7. The SDK listener

One listener session per worker process (a direct or session-pooled connection, autocommit),
serving every shard of the worker's queues (`queue_channels`). It keeps a per-shard state
(`idle`, `armed`, `covered`, `retry`) and one *pending* flag, set by any notification on its
channels, whenever it arrives. Claims run on the worker's pool.

1. Connect, `LISTEN` every channel (autocommit), clear *pending*, then claim.
2. While a claim returns work and a slot is free, keep claiming. Before running a task, if any
   shard is armed or covered: `wake_release` them all (the handover happens inside).
3. When a claim returns nothing and a slot is free: `wake_arm` on the shards that are `idle` or
   `retry`. Then claim once more (the recheck), sent only after `wake_arm` has returned; if it
   returns work, go to 2 (which releases).
4. Wait until *pending*, the safety poll, or, if a shard is `retry`, a back-off of 5–20 ms with
   jitter, doubling to the poll interval while it keeps failing.
5. On *pending*: clear it, `wake_release` every armed and covered shard (unlock first, before
   any claim), go to 2. On the back-off: go to 2 (the claim doubles as the recheck of the shards
   already armed). On the safety poll: claim while still armed or covered; work: go to 2;
   nothing: go to 4.
6. On a lost listener connection: the server dropped its LISTENs and locks. Reconnect and start
   at 1; claims go on meanwhile on the poll.

A notification that arrives while the SDK is claiming or running a task just sets *pending*:
the next wait returns at once. Both SDKs' listeners (E12, E13) implement the same steps, and
their conformance tests drive a sentinel, a covered sleeper and a handover.

## 8. The model

`specs/WakeArming.tla`, one shard, checked by `scripts/check-tla.sh` (22 checks, about 2½ minutes
with 2 workers). Every correct config checks `TypeOK`, `NoLostWakeup` (R1: while work is ready, a
worker asleep with nothing to read is allowed only while another is about to claim; a busy one
doesn't count), `BusyMeansSilent` (R2), `NoCrossWait` (R3), `ArmedMeansIdle` (R4) and
`SleeperHoldsKey`, with deadlock detection on.

| Config | Producers' isolation | Workers | Producers × transactions | Distinct states | Also |
|---|---|---|---|---|---|
| `WakeArming` | READ COMMITTED | 1 | 1 × 3 | 921 | `ReadyIsClaimed` (R1 as liveness); witnesses: an armed sleep, a wake-up, a silent busy period, an arm refused |
| `WakeArmingRR` | REPEATABLE READ, long transactions | 2 | 1 × 3 | 27,602 | `ReadyIsClaimed`; witnesses: a notification past a snapshot older than the arm, a covered sleeper, a handover |
| `WakeArmingSER` | SERIALIZABLE (commit may fail) | 1 | 2 × 2 | 29,193 | `ReadyIsClaimed`; witness: a notification past an older snapshot |
| `WakeArmingPair` | REPEATABLE READ | 2 | 2 × 2 | 527,844 | invariants only (liveness here takes minutes) |

Broken variants, each caught: `SnapshotRead` (the arm in a row read through a REPEATABLE READ
snapshot), `NoRecheck`, `EarlyArm` (LISTEN committing after the arm), `NoLock` (a look at the arm,
nothing kept to the commit), `RecheckHandover` (no handover after a notification), `CoverLate`
(probing the arm before taking the cover key): `NoLostWakeup`. `ProducerExclusive`:
`BusyMeansSilent`. `ProducerWaits`, `WorkerWaits` (blocking lock calls): `NoCrossWait`.
`KeepArmed` (a woken sentinel keeps the arm through its task): `ArmedMeansIdle`.

What it abstracts: a claim is one step (its READ COMMITTED snapshot is taken at its start, and it
touches no arm state); COMMIT makes rows visible, delivers and releases in one step (PostgreSQL
does them in that order); notifications to a session coalesce into one *pending* flag; the
momentary holds (a worker's shared probe, a sentinel's exclusive cover check) are folded into one
step each, since they can only make another try fail, and every failed try backs off; one item
per producer transaction; no safety poll, crash or reconnect.

## 9. Measurement plan (E16)

On the durable server (127.0.0.1:55442), under the bench lock, with the harness behind the
contract's "Cost" figures: single-task enqueue transactions, 8 producers, at least 5 paired runs
per point, medians and p99.

1. **Busy system.** Workers saturated (no claim returns nothing), wake-ups (a) switched off,
   (b) as today, (c) idle arming. Target: (c) within noise of (a), and far under E07's 10%.
   Also sample `pg_stat_activity` wait events (`LWLock:LockManager`, `Lock:advisory`), since all
   producers of a shard take one advisory lock, which has no fast path.
2. **Idle system.** Armed workers, enqueues at 1, 10 and 100 per second: wake-up latency from the
   enqueue's commit to the claim, p50 and p99, against E07's 20 ms p99, today vs idle arming.
3. **Bursts.** Idle workers (1, 4, 16), bursts of 1, 10 and 100 enqueues: notifications per burst
   (counted by a separate listener), latency of the first and the last task claimed. Checks R4's
   bound and the cost of the covered sleepers' handover.
4. **Mixed load.** Worker utilisation 50%, 80% and 95%: throughput, notifications per second,
   back-off claims per second.
5. **Long transactions.** A producer holding a transaction open 1 s after its enqueue, deferred
   and immediate decision: back-off claims per second and wake latency on that shard.

## 10. Open questions

1. **Lock-manager traffic.** Advisory locks never take the fast path, so every producer
   transaction takes its key's lock partition twice (acquire, release), and all producers of a
   shard share one key. Far cheaper than NOTIFY's cluster-wide lock and queue write, but item 1
   of (9) must show it.
2. **Deferred or immediate decision.** Constraint triggers are FOR EACH ROW, so the deferred
   decision queues one after-trigger event per ready row of an undecided shard (1,000 for an
   `enqueue_many` of 1,000, all but one returning at once). The immediate decision is equally
   safe but holds the key from the first ready row. The SQL builder picks with (9) item 5.
3. **Two-phase commit.** PREPARE refuses a transaction that NOTIFYed (already so today), and a
   prepared transaction keeps its shared key until COMMIT PREPARED, so that shard's workers back
   off meanwhile. Should a producer that will PREPARE skip the decision and rely on the poll?
4. **A crashed sentinel** can't hand over: its covered sleepers wait for their safety poll. They
   could re-probe the arm at a moderate interval instead.
5. **Anyone can take the keys.** Advisory locks have no privileges: a session holding the arm key
   makes producers notify (cost), one holding a key shared makes workers back off (latency).
   Never a lost wake-up. Accept and document, or not.
6. **README.** `specs/README.md`'s table needs a WakeArming row; the brief limits this branch to
   new files and `check-tla.sh`, and the spec fixer edits README on `ws/spec`.
