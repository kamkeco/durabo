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
   transaction-local mark `ripresa.wake_<s>`, rolled back with a subtransaction).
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
