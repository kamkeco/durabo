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
  hold it shared while they recheck, check, back off and sleep, so the sentinel knows, when it
  gives up the arm, that someone relies on it (2, the handover). Producers never touch it.

Why a lock, rather than a row or a sequence:

- **Outside MVCC.** The lock table is current state whatever the producer's snapshot, so the
  decision is the same under every isolation level, including a producer whose snapshot predates
  the arm. A row read through a REPEATABLE READ or SERIALIZABLE snapshot is stale (the model's
  `SnapshotRead` variant loses a wake-up), and SQL has no fresh-snapshot read inside such a
  transaction.
- **An interlock.** The shared hold from decision to commit closes the race the contract's "idle
  flag" option names: a producer that decided "not armed" commits before any worker can arm, so
  every recheck that starts after the arm (the sentinel's, and a covered worker's after its
  probe) sees its work. A sequence reads fresh but interlocks nothing.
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
behind a transaction pooler); the claims may run on other connections. The worker's *claimable
set* in shard `s` is what its claims can take there: the ready tasks of its unpaused queues hashed
to `s` whose (task, handler version) it serves. The workers of a shard needn't serve the same set:
two queues can hash to one shard, and a deploy runs old and new handler versions side by side.

1. **Listen.** `LISTEN ripresa_wake_<s>`, committed, before anything below. A NOTIFY reaches only
   sessions whose LISTEN committed before the notifier's commit: an arm taken earlier can be seen
   and answered by a notification this session never gets (variant `EarlyArm`).
2. **Claim** until a claim returns nothing.
3. **Take a key.** `pg_try_advisory_lock(ripresa.lock_space(), 1000 + s)`.
   - True: armed, the shard's *sentinel*. Go to 4.
   - False: take the cover key, `pg_try_advisory_lock_shared(ripresa.lock_space(), 1100 + s)`
     (if even that fails, a sentinel is checking it: back off), *then* probe the arm with
     `pg_try_advisory_lock_shared(ripresa.lock_space(), 1000 + s)`, unlocking at once if it
     succeeds. Probe true: only producers hold the arm key, deciding or committing: unlock the
     cover, back off a few milliseconds (wake early on a notification), go to 2. Probe false:
     another worker is the sentinel: this one is *covered*. Go to 4.
4. **Recheck.** Claim again, in a statement that starts after the key was taken (covered: after
   the probe failed), so its snapshot contains every producer that held the arm key shared
   (variant `NoRecheck` sleeps on the arm without it). A covered worker rechecks too, because
   the sentinel's recheck covers only the sentinel's claimable set (variant `NoCoverRecheck`: two
   workers serving two kinds of work). Work found: release the key (a sentinel unlocks the arm,
   then hands over; a covered worker unlocks the cover), process, go to 2. Nothing: go to 5.
5. **Check.** Read the claimable set without a locking clause: a plain read of committed state,
   in a statement of its own. Nothing: go to 6. Ready rows that the recheck's SKIP LOCKED skipped,
   because open transactions lock them (a cancellation, an admin change, another worker's claim):
   don't sleep. Keep the key, back off 10 ms, doubling up to 1 s while rows stay locked, and go to
   4 when the back-off ends; a notification ends it early, as it ends a sleep (7). Each such
   transaction commits, and a later check finds nothing, or rolls back, and a later recheck takes
   the row. A rollback notifies nobody, so a worker that slept after the empty recheck would sleep
   beside the row (variant `SkipLocked`, the review's schedule).
6. **Sleep** until a notification arrives (one received before the sleep began counts) or the
   safety poll fires.
7. **Wake.** On a producer's notification (empty payload): a sentinel unlocks the arm first,
   before any claim, and hands over; a covered worker unlocks the cover. On a handover (payload
   `handover`): a covered worker unlocks the cover; a sentinel ignores it. Then go to 2. On the
   safety poll: go to 4, still holding the key.

**The handover.** Whenever a sentinel gives up its arm (woken, its recheck found work, or it
stops), it unlocks the arm *first*, then tries the cover key exclusively,
`pg_try_advisory_lock(ripresa.lock_space(), 1100 + s)`, unlocking it at once if it succeeds. It
fails while covered workers hold the key: then the sentinel sends one
`NOTIFY ripresa_wake_<s>, 'handover'`, so they wake and one of them arms. Both sides take their
own key before reading the other's, so a covered worker either sees the sentinel gone or is seen
by it. Handing over only after a wake-up without a notification is not enough: TLC found a
covered sleeper whose sentinel had already been notified (before the sleeper's LISTEN, or before
it last went to sleep), which then slept beside waiting work (variant `RecheckHandover`). A
crashed sentinel can't hand over; its covered workers fall back to their safety poll.

**Who acts on a handover.** PostgreSQL delivers a NOTIFY to every listening session, the
sender's own included. The SDK drops a notification whose sender is its own listener backend
(the sender's PID: libpq `be_pid`, node-postgres `processId`, psycopg `Notify.pid`), and a
handover that reaches it while it holds the shard's arm, since the arm is taken again, which is
all a handover asks for. Without the PID filter, a sentinel answers its own handover and
re-arms, and with one covered worker the two hand over forever with nothing to do (variant
`OwnHandover`, the review's loop). The PID filter alone is not enough. With three workers, a
covered worker can arm while the sentinel hands over. If that handover woke it, its own handover
would wake the next sentinel, and so on forever (variant `PidOnly`). So handovers wake covered
workers only. A sentinel wakes only for producers, whose notifications are finite, so
notifications stop once nothing is left to do (the model's `Quiescence`).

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
| worker | recheck | must be READ COMMITTED in a statement that starts after the key was taken; a snapshot taken before the lock (the same statement as the arm, or a REPEATABLE READ transaction begun earlier) is `NoRecheck` in disguise |
| worker | check | READ COMMITTED, a statement after the recheck, no locking clause: it reads the committed version of a row that an open transaction locks or changes, so it sees what a rollback would make claimable again |

The worker's claims stay READ COMMITTED as today. Delivery needs nothing from isolation: PostgreSQL
delivers a notification to every session whose LISTEN committed before the notifier's commit
(sometimes to a few more, which costs only a claim).

## 5. Requirements and the hints

- **R1, no lost wake-up**: the interlock (1) and the worker's order: LISTEN committed, take a key,
  recheck, check, sleep, unlock first on waking, hand over to covered workers (2). This covers
  work that a rollback makes claimable again by an ordinary live transaction (a cancellation, an
  admin change, a claim): the check sees the locked row, and the worker backs off, holding its
  key, until that transaction ends. Only a crashed sentinel's covered workers wait for the poll.
- **R2, busy means silent**: producers notify only on a failed shared try, which needs an armed
  worker. A worker unlocks before it processes a task, so a busy shard has no armed worker.
- **R3, nobody waits on the other side**: tries only; the producer's sole wait is the existing NOTIFY
  commit lock, and only while a worker is armed. A worker backing off on locked rows waits on its
  own timer, never on a lock.
- **R4, bounded notifications**: in one armed period, each producer transaction notifies at most once
  per shard (PostgreSQL coalesces), only transactions that decide before the sentinel's unlock do,
  and the sentinel unlocks first thing on waking, from a sleep or a back-off; plus at most one
  handover.
- **Quiescence** (the review's second finding): once no producer is active and nothing is
  claimable, notifications stop. Producers' notifications are finite; a sentinel gives up its arm,
  and so hands over, only on a producer's notification or on work found; and no handover wakes a
  sentinel (2, "Who acts on a handover").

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
- **`ripresa_v1.wake_arm(p_channels text[], p_work jsonb)`** returns
  `setof (channel text, key text, state text)`, in request order, for the worker role, on the
  listener session, outside a transaction block. `p_channels` are shards the session holds no key
  on (`^ripresa_wake_([0-9]|[1-5][0-9]|6[0-3])$`, else `22023`); `p_work` is the worker's
  claimable set, `[{"queue": ..., "capabilities": [...]}, ...]`, exactly what its claims pass.
  Per channel, steps 3 and 5 of (2), and the start of 4:
  1. The arm key, else the cover key and the probe. No key kept: `key` null, `state` `retry`
     (producers hold the arm key, or a sentinel is checking the cover key).
  2. With a key (`key` `arm` or `cover`), in later statements, whose snapshots follow the key, over
     the ready tasks of `p_work`'s unpaused queues in this shard and their capabilities, the
     claim's own predicate: first `select ... for no key update skip locked limit 1`; a row:
     `state` `work`, claim now (that claim is the recheck). Else the same select without a
     locking clause; a row: `state` `locked`, back off and recheck. Else `state` `armed` or
     `covered`: nothing claimable, sleep.

  The test locks the row it finds until the call returns, like a claim that rolls back: claims
  that skip it meanwhile back off as for any lock. The check must use exactly the claim's
  predicate, or a worker backs off forever on rows it can't claim. A claim that gives up after
  100 locked heads returns nothing either (200_claim.sql); the check then reports `work` or
  `locked`, and the worker backs off instead of sleeping.
- **`ripresa_v1.wake_check(p_channels text[], p_work jsonb)`** returns
  `setof (channel text, state text)`: step 2 alone, for shards on which the session holds a key
  (after a back-off, or after a claim that followed `work` and returned nothing): `work`,
  `locked`, or `empty`.
- **`ripresa_v1.wake_release(p_armed text[], p_covered text[])`** returns `setof text`, the
  channels it handed over. For each armed channel: unlock the arm, then try the cover key
  exclusively; if that fails, `pg_notify(channel, 'handover')` (subject to the installation
  switch and the queue-usage limit), else unlock it. For each covered channel: unlock the cover.
  Producers' notifications keep their empty payload.
  The SDK passes what `wake_arm` gave it, since `pg_advisory_unlock` warns about a lock it
  doesn't hold and reading `pg_locks` would touch every lock partition. In autocommit the
  handover is delivered when the call returns, after the unlock.
- **check-sql.** `scripts/check-sql.allow` (on `ws/notify-security`) needs
  `pg_try_advisory_xact_lock_shared`, `pg_try_advisory_lock`, `pg_try_advisory_lock_shared`,
  `pg_advisory_unlock` and `pg_advisory_unlock_shared`, each with its reason.
- **The contract** reserves objids 1000–1063 (arm) and 1100–1163 (cover) of `lock_space()`.

## 7. The SDK listener

One listener session per worker process (a direct or session-pooled connection, autocommit),
serving every shard of the worker's queues (`queue_channels`). Claims run on the worker's pool.
Per shard the SDK keeps the key it holds (none, `arm` or `cover`), its back-off (none, `retry`
or `locked`, with the current delay), and two pending flags: *work*, set by a notification with
an empty payload, and *handover*, set by one with payload `handover`. A notification sets a flag
only if:

- its sender's PID differs from the listener's own backend PID (libpq: `PGnotify.be_pid` against
  `PQbackendPID`; node-postgres: the notification's `processId` against the client's
  `processID`; psycopg: `Notify.pid` against `conn.info.backend_pid`), since a handover reaches
  its sender too;
- for *handover*, the shard's key is not the arm. Taking the arm clears the shard's *handover*.

1. Connect, `LISTEN` every channel (autocommit), note the backend PID, clear the flags, claim.
2. While a claim returns work and a slot is free, keep claiming. Before running a task,
   `wake_release` every shard holding a key (a sentinel's handover happens inside).
3. When a claim returns nothing and a slot is free: `wake_arm` the shards that hold no key. Per
   shard: `armed` or `covered`: sleep on it. `work`: claim now (the recheck); if that returns
   nothing too, treat the shard as `locked`. `locked`: back off 10 ms, doubling up to 1 s while it
   stays locked. `retry`: back off 5–20 ms with jitter, doubling to the poll interval.
4. Wait for a flag that counts (*work* on any shard, *handover* on a shard not armed), the
   earliest back-off, or the safety poll.
5. On the flags of shard `s`: clear them, `wake_release` shard `s` alone (a sentinel unlocks
   first and hands over), claim; work: go to 2; nothing: `wake_arm` shard `s` (3). The other
   shards keep their keys until the worker takes a task: releasing them would let a handover on
   one shard release this worker's arm on another, whose handover releases another worker's arm
   on the first, forever. On a `locked` back-off: claim; work: go to 2; nothing: `wake_check` the
   shard: `locked`: back off again, `work`: claim again, `empty`: sleep on it. On a `retry`
   back-off: claim, then `wake_arm` (3). On the safety poll: claim; work: go to 2; nothing:
   `wake_check` the shards holding a key, as after a back-off.
6. On a lost listener connection: the server dropped its LISTENs and locks. Reconnect and start
   at 1; claims go on meanwhile on the poll.

A notification that arrives while the SDK is claiming or running a task just sets its flag: the
next wait returns at once. Both SDKs' listeners (E12, E13) implement the same steps, and their
conformance tests drive a sentinel, a covered worker, a handover with its sender's copy dropped,
a sentinel dropping another's handover, and a back-off on a row locked by an open transaction
that rolls back.

## 8. The model

`specs/WakeArming.tla`, one shard, checked by `scripts/check-tla.sh`: 33 checks, 32 minutes in all
with 2 TLC workers, measured on a machine shared with other runs (load average about 30 on 8
cores). Besides workers and producers it has *lockers*, ordinary transactions that UPDATE a ready
row, keep its lock to their end, and commit (the row is no longer claimable) or roll back (it is
claimable again, and nobody is notified). A claim locks the row it takes until its transaction
commits or rolls back, and a claim or recheck skips rows other transactions lock.

Every correct config checks the invariants `TypeOK`, `NoLostWakeup` (R1: while an item is
claimable, a worker that could claim it, asleep with nothing to read, is allowed only while another
worker is about to claim it or to wake those who can; a busy one doesn't count), `BusyMeansSilent`
(R2), `NoCrossWait` (R3), `ArmedMeansIdle` (R4), `SleeperHoldsKey` and `HandoverSkipsSentinel`,
with deadlock detection on. The liveness properties are `ReadyIsClaimed` (every ready item is
claimed, or changed by a locker's commit) and `Quiescence` (once no producer is left and no row is
ready, locked or not, notifications stop). Fairness is weak, for each worker (so a back-off ends
in a retry), each producer, and the end of each locker's transaction; nothing makes a locker start
one.

| Config | Bounds | Distinct states | Time | Liveness | Witnesses |
|---|---|---|---|---|---|
| `WakeArming` | READ COMMITTED; 1 worker; 1 producer × 3 transactions; 1 locker; 1 claim rollback | 10,537 | 18 s | both | an armed sleep, a wake-up, a silent busy period, an arm refused, a sleep after a lock's commit, a claim after a lock's rollback |
| `WakeArmingRR` | REPEATABLE READ, long transactions; 2 workers; 1 × 2; 1 locker; 1 claim rollback | 258,477 | 7 min | both | a notification past a snapshot older than the arm, a covered sleeper, a handover |
| `WakeArmingSER` | SERIALIZABLE, commit may fail; 1 worker; 2 × 2; 1 locker; 1 claim rollback | 406,046 | 8½ min | `ReadyIsClaimed` (one worker: no handover) | a notification past an older snapshot |
| `WakeArmingPair` | REPEATABLE READ; 2 workers; 2 × 2; 1 claim rollback | 5,986,443 | 10½ min | none | none |
| `WakeArmingTrio` | READ COMMITTED; 3 workers; 1 × 1 | 90,208 | 76 s | both | a handover sent after another worker armed |
| `WakeArmingSplit` | READ COMMITTED; 2 workers serving two kinds of work; 1 × 2; 1 locker | 40,314 | 49 s | both | a covered worker's recheck takes an item the sentinel can't claim; a covered worker backs off |

Trio has one producer transaction because two took over half an hour on that machine. Broken
variants, each caught. Unless stated otherwise, a variant's config runs READ COMMITTED with one
producer, no locker and no claim rollback. The states are those TLC had found when it stopped.

| Variant | What it breaks | Caught by | Bounds | States |
|---|---|---|---|---|
| `SnapshotRead` | the arm kept in a row, read through a REPEATABLE READ snapshot | `NoLostWakeup` | REPEATABLE READ; 1 worker; 1 × 2 | 147 |
| `NoRecheck` | the sentinel sleeps without a recheck | `NoLostWakeup` | 1 worker; 1 × 2 | 75 |
| `EarlyArm` | LISTEN commits after the arm | `NoLostWakeup` | 1 worker; 1 × 2 | 239 |
| `NoLock` | the producer looks at the arm and keeps nothing to its commit | `NoLostWakeup` | 1 worker; 1 × 2 | 109 |
| `RecheckHandover` | no handover after a notification | `NoLostWakeup` | 2 workers; 1 × 3 | 59,973 |
| `CoverLate` | the arm probed before the cover key is taken | `NoLostWakeup` | 2 workers; 1 × 3 | 22,476 |
| `SkipLocked` | sleeping after an empty SKIP LOCKED recheck, as at a2e5654; the review's schedule (a CONSTRAINT keeps producers that notify) | `NoLostWakeup` | 1 worker; 1 × 1; 1 locker | 77 |
| `NoCoverRecheck` | a covered worker sleeps without a recheck, as at a2e5654 | `NoLostWakeup` | two kinds of work; 2 workers; 1 × 2 | 1,206 |
| `ProducerExclusive` | producers try the arm key exclusively | `BusyMeansSilent` | 1 worker; 2 × 1 | 112 |
| `ProducerWaits` | producers wait for the shared lock | `NoCrossWait` | 1 worker; 1 × 1 | 33 |
| `WorkerWaits` | workers wait for the arm | `NoCrossWait` | 1 worker; 1 × 1 | 54 |
| `KeepArmed` | a woken sentinel keeps the arm through its task | `ArmedMeansIdle` | 1 worker; 1 × 2 | 113 |
| `OwnHandover` | a session acts on its own handover, as at a2e5654; the review's loop | `Quiescence` | 2 workers; 1 × 1 | 1,294 |
| `PidOnly` | the PID filter alone: a handover still wakes a sentinel | `Quiescence` | 3 workers; 1 × 1 | 43,859 |

What it abstracts: a claim statement is one step and its transaction's end another (its READ
COMMITTED snapshot is taken at its start, and it touches no arm state); COMMIT makes rows visible,
delivers and releases in one step (PostgreSQL does them in that order); a session's notifications
coalesce into two flags, a producer's and a handover; the SDK's filters act at delivery, since
they depend only on the notification's sender and on whether the session holds the arm, and the
SDK forgets the shard's handovers when it arms; the momentary holds (a worker's shared probe, a
sentinel's exclusive cover check) are folded into one step each, since they can only make another
try fail, and every failed try backs off; the row lock of `wake_arm`'s test is a claim that rolls
back at once, as the configs' claim rollbacks do; a locker's UPDATE
waiting for a lock is not modelled (it locks only a free ready row); one item per producer
transaction; one shard; no safety poll, crash or reconnect.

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
   bound, the cost of the covered workers' handover, and that notifications stop once the burst
   is drained (quiescence).
4. **Mixed load.** Worker utilisation 50%, 80% and 95%: throughput, notifications per second,
   back-off claims per second.
5. **Long transactions.** A producer holding a transaction open 1 s after its enqueue, deferred
   and immediate decision: back-off claims per second and wake latency on that shard.
6. **Locked rows.** Idle workers, and a ready task held by an open transaction (a cancellation
   that rolls back) for 0.1 s, 1 s and 10 s: checks and back-off claims per second, and the
   latency from the rollback to the claim, bounded by the back-off's 1 s cap.
7. **Mixed shards.** Two queues hashed to one shard, one saturated, the other with idle workers:
   notifications per second on the busy queue, against the same two queues on separate shards
   (11, item 1).

## 10. Decisions

The coordinator's, in `epics/STATUS.md` ("Wake arming"):

1. **Lock-manager traffic.** Advisory locks never take the fast path, so every producer
   transaction takes its key's lock partition twice (acquire, release), and all producers of a
   shard share one key. E16 measures this contention on one shard ((9), item 1) before the SQL is
   accepted.
2. **Deferred decision.** Producers decide in a deferred constraint trigger, coalesced per shard
   per transaction (the first ready row of a shard queues the decision, later rows skip it), so
   the shared key is held only during commit. Constraint triggers are FOR EACH ROW, so this
   queues one after-trigger event per ready row of an undecided shard; E16 measures that cost on
   `enqueue_many(1000)` ((9), item 5), and the immediate trigger, equally safe but holding the key
   from the first ready row, is the fallback.
3. **Two-phase commit.** PREPARE refuses a transaction that NOTIFYed (already so today), and a
   prepared transaction keeps its shared key until COMMIT PREPARED: its shard's workers poll,
   backing off and retrying, until then.
4. **A crashed sentinel** can't hand over: its covered workers wake at their safety poll, which
   the SDK's default interval bounds.
5. **Anyone with SQL access can take the keys.** Advisory locks have no privileges: a session
   holding the arm key makes producers notify (cost), one holding a key shared makes workers back
   off (latency). Never a lost wake-up. This goes in the threat model.

## 11. Open questions

1. **Mixed shards cost notifications.** Arming is per shard, and a shard holds several queues (the
   channel is a hash of the queue name into 64 shards) and, during a deploy, several handler
   versions. A worker idle on one queue keeps the shard armed while another queue of the shard is
   busy, so that queue's producers notify, and each notification wakes the sentinel, which hands
   over or re-arms. R1 holds (covered workers recheck their own claimable set), but R2 holds per
   shard, not per queue. Options: per-queue arm keys (a key per queue and worker, against the
   lock table's size), more shards, or accepting it; (9) item 7 measures it.
2. **One shard in the model.** The listener's per-shard rule ((7), step 5) isn't model-checked.
   With it, a shard's keys change only on that shard's notifications and claims, or when the
   worker takes a task (which releases every shard, finitely often), so each shard runs the
   one-shard protocol and a handover can't cross shards. A two-shard model would check it.
3. **The test's row lock.** The SKIP LOCKED test of `wake_arm` and `wake_check` locks the row it
   finds until the call returns, and claims skip that row meanwhile. No lock-free read tells a
   locked row from an unlocked one; `FOR SHARE` would conflict with claims all the same. Fine
   unless (9) shows claims skipping rows because of it.
