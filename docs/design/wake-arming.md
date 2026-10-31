# Wake-ups by idle arming

Design for E07 (the coordinator's decision "Wake-ups by idle arming"), model-checked by
`specs/WakeArming.tla` (one shard) and `specs/WakeArmingShards.tla` (a listener on two shards).
Implemented in `sql/ripresa/600_notify.sql` (the producer's decision) and `620_wake.sql` (the
worker's calls); the SDKs' listeners follow section 7.

A *producer* is any transaction that makes work claimable on a queue of shard `s` (an enqueue due
now, `tick`'s promotions and reaping, `release`, retries, `resume`, E06 and E09 wake-ups, an
unpause). It sends `NOTIFY ripresa_wake_<s>` only while a worker of `s` is *armed*: idle, listening,
and asleep or about to sleep. A busy shard's producers send nothing and never take the
cluster-wide NOTIFY lock; an idle shard is woken at its producer's commit.

## 1. The arm state: an advisory lock per shard

- Key: `(ripresa.lock_space(), 1000 + s)`, the two-int form; objids 1000–1063 (`tick`'s jobs use 1–4).
- **The shard** of a queue is assigned, not hashed (round 4; STATUS, "Wake-up shards are assigned,
  not hashed"). A queue name gets one of the 64 shards when its queue is first created, or when
  `queue_channels` is first asked for it, and keeps it for good, even through a deletion and a new
  creation (`ripresa.wake_queue_shards`, 6): the least used shard among the 63 latest
  assignments, and among those the next in turn, round-robin. So until more than 64 names have a
  shard no two share one, but for the cases the next bullets name, each a cost in latency only,
  and a busy queue's producers never hold back the arm of an idle queue on a shard of its own.
  Names, not queues: a name asked of `queue_channels` that never becomes a queue keeps its shard
  too, and counts, and the table only grows: nothing prunes it in 1.0, since a name's shard must
  not move while a worker arms it, and moving one after 0.1 needs a protocol bump (threat model,
  T30; the contract's "Notifications (E07)"). A turn an assignment rolled back took leaves its
  shard free, but the next name takes the shard at its own turn, past it; the hole is filled once
  the turns come round to it, or once it's the only least-used shard. Before round 4 the shard was a hash of the name modulo
  64, and an idle queue that shared its shard with a busy one backed off (`retry`) while the busy
  queue's producers held the key shared (9, item 7). Only the mapping changed: the protocol and
  the models stay per shard, and every place that maps a queue to a shard reads the stored one
  (`queue_channels`, the producer's decision through its marks (3), `wake_arm`'s and
  `wake_check`'s test). Beyond 64 queues, or with several handler versions on a queue, a shard
  still serves several claimable sets (11, item 1).
- **Assignments at once** (round 5, review 4's F1) read only committed assignments, so two could
  choose one shard: the second's turn is the next, and its shard is the first's choice whenever
  the first's own is taken, as after a rolled-back assignment. So the choice takes the shard's
  assignment key, `(ripresa.lock_space(), 1200 + s)`, for its transaction, with a try, and on
  failure tries the next candidate in the same order; with the key it reads again and passes the
  shard by if an assignment that held the key has committed it since (a commit is visible once
  its keys are free). Queue creation isn't serialized: nothing waits on these keys. A transaction
  holds one assignment key for each shard whose key it acquired, a candidate it then passed by
  included (review 5, N1), from PostgreSQL's shared lock table, until it ends: at most 64, since
  there are 64 keys, however many names it assigns. A REPEATABLE READ transaction chooses from
  its snapshot, so it can still share a shard with a name assigned after it, which costs latency
  only.
- **Every candidate's key held** (review 5, A2): an assignment whose tries all fail takes its
  first candidate without the key, so assignments at once may then share a shard while others are
  free, and they keep it. A transaction that assigns 64 names or more holds every key, so the
  names assigned beside it can share; and if it rolls back, its names go and theirs stay. A
  committed name on shard 0, a transaction holding all 64 keys, and two names assigned beside it
  whose first candidate is shard 1 leave three names on two shards, with 62 free, once it has
  rolled back (`shards.e2e.ts`). A shared shard costs latency, never a wake-up, so an assignment
  neither fails nor retries for it.
- **At SERIALIZABLE** (round 6; 11, item 4) a transaction assigns a new name by its turn alone:
  the turn's shard, and when another transaction holds that shard's assignment key, the next
  shard whose key is free, in shard order, or the turn's shard when none is (as above). It reads
  no other assignment, so two such transactions assigning at once both commit: reading the 63
  latest, each read the other's new row, and one of the two failed at commit with `40001` every
  time. (PostgreSQL's predicate locks on the name's own index are per page, so two whose
  statements run at the same moment can still fail one: 11, item 4.) Holes left by rolled-back
  turns stay unfilled there: a name whose turn has come round to a committed name's shard shares
  it while others are free, which costs latency only.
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
- **Transactions don't undo them.** A session-level lock taken by a call that then fails stays
  held, and an unlock holds even if its call fails afterwards. So the calls that take and give up
  keys handle their own errors (6, S2).
- **Producers share.** Shared holds never conflict, so a busy shard's producers all succeed and none
  notifies. Exclusive producer tries would collide with each other and notify for nothing
  (variant `ProducerExclusive`).
- **Nobody waits.** Both sides only ever *try*. A try also fails while a waiter for a conflicting
  mode is queued, so no code may ever block on this key.

## 2. The worker

Per shard it serves, on the worker process's listener session (one connection, autocommit, never
behind a transaction pooler); the claims may run on other connections. The worker's *claimable
set* in shard `s` is what its claims can take there: the ready tasks of its unpaused queues on `s`
whose (task, handler version) it serves. The workers of a shard needn't serve the same set: beyond
64 queues two share a shard, and a deploy runs old and new handler versions side by side.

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
   beside the row (variant `SkipLocked`, the review's schedule). The check reads exactly what the
   recheck's claim could take; a claim that still refuses a row it reports does so only while
   another transaction is open (6, N1), and the back-off waits that out.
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
handover that fails is owed until it's sent: taking the arm again doesn't settle it, since the
covered workers may serve work the sentinel can't claim (7, steps 6 and 8). A crashed sentinel
can't hand over; its covered workers fall back to their safety poll.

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

1. **Write.** The wake triggers fire on the rows that become ready. The first such row of shard `s`
   in the transaction, of a queue whose wake-ups are on (its switch and the installation's), queues
   the decision and marks its queue with `s` in the transaction-local `ripresa.wake_marks`, which a
   subtransaction rolls back together with the decision it queued; the queue's later rows skip it,
   and another queue of `s` joins the decision already queued. A row of a queue whose wake-ups are
   off queues and marks nothing, so its later rows ask again (a switch turned on mid-transaction,
   or another queue of the shard with its switch on, still gets the decision). The marks follow
   the transaction's id (`pg_current_xact_id()`, the top-level transaction's), and a value with any
   other prefix counts as none: any role may set the placeholder setting, at session level too,
   and a value it set itself would otherwise skip the decisions of every transaction it runs (N-1).
   A transaction can still skip its own decision by writing marks with its own id, deliberately
   (`pg_current_xact_id()` read inside it, or the next id predicted for an autocommit statement),
   and only the safety poll recovers that wake-up (review 4, F2). It affects only that transaction
   and takes a deliberate write: a value left from an earlier transaction, a pooled session's
   leftover or a mistyped session setting skips nothing.
2. **Decide, as late as possible:** in a deferred constraint trigger, which runs just before
   commit, `pg_try_advisory_xact_lock_shared(ripresa.lock_space(), 1000 + s)`; false:
   `pg_notify('ripresa_wake_<s>', '')`. Deciding in an immediate trigger is equally safe (the model
   lets the decision fall anywhere between the first write and the commit) but holds the key from
   the first ready row, and while a producer holds it no worker of `s` can arm: they back off and
   retry. The deferred decision keeps the hold to the commit itself, so an enqueue inside a long
   application transaction holds nothing back. An application's `SET CONSTRAINTS ALL IMMEDIATE`
   moves the decision earlier, which is the immediate case.
   - **The queue-usage limit** suppresses only the notify: the key is taken whatever the
     notification queue's usage, so a worker that arms after the decision still finds the work
     when it claims again, and only a sentinel already armed waits for its poll. The usage is
     judged as the rows are written (the first row of the shard, and its later rows while the
     notify is suppressed, which lift the suppression once the queue drains).
   - **A lock call that raises** (out of shared lock memory) is caught, and the producer
     notifies: it can't tell whether a worker is armed. That notification takes a lock of its own
     at commit from the same shared lock table (`PreCommit_Notify` locks the database object), so
     if the table is still full then, the commit fails with `53200` (out of shared memory) beside
     the `54000` of a full notification queue, and the transaction rolls back whole. Round 2's
     always-notify failed the same way; neither leaves anything half done (N-2).
   - **The session's role.** A deferred trigger runs at commit as the session's role, outside the
     `ripresa_v1` function that wrote the row, and no client role may use the `ripresa` schema.
     So the trigger functions call only `pg_catalog`, with the protocol's constants written out
     (`lock_space()`, `1000 + s`) and their `search_path` pinned, and read the shard from their
     queue's mark, which the `WHEN` clause, running inside the writer, wrote from the stored shard.
     `e2e/tests/notify/shards.e2e.ts` checks the constants and the shards against `lock_space()`
     and the stored ones.
3. **Commit.** The rows become visible, the notification is queued for every session whose LISTEN
   committed earlier, then the key is released. A rollback drops the rows and the notification
   together: there is nothing to wake for.

**A NOTIFY-only transaction doesn't wait for a flush, but for two exceptions** (round 5, review 4's
F4; review 5's N2). A transaction whose
only effect is to notify (`wake_release`, `wake_handover`, `ping_listener`) gets an XID at commit
(`PreCommit_Notify`), so it writes a commit record; but its commit writes no WAL before its commit
record, since neither the notification queue nor advisory locks are WAL-logged, so it isn't
flushed. `RecordTransactionCommit` flushes, and waits for synchronous replicas, only a commit that
wrote WAL before its commit record (or forces a sync commit, or drops relations), whatever
`synchronous_commit` says. The exceptions, which flush under `on`: a read that prunes a page, as
on a first call after the install, and, with data checksums (initdb's default from PostgreSQL 18)
or `wal_log_hints`, the full-page image of a hint bit's first change to a page after a checkpoint.
Round 4 set `synchronous_commit` off in `wake_release` and `wake_handover` for their own
transaction; review 4 found that it changed nothing but those exceptions, and round 5 took it out
(10, decision 6). A producer's commit writes its rows first, so it is flushed as any write is; its
notification adds no flush of its own.

The decision must hold the key from the decision to the commit. A producer that only looks (a
momentary probe, or a read of any arm flag) and keeps nothing can decide "not armed", then a worker
arms, rechecks before the commit and sleeps through it (variant `NoLock`).

**Only a transition into `ready` makes work claimable.** Every path that does sets `state =
'ready'` from another state, by an INSERT or an `UPDATE` of `state` (enqueue, retries, release,
resume, tick's promotion and reaping, E06's resolutions of waits, E09's slots), and so fires a
wake trigger; an unpause fires the queues' trigger. No update may move a row that is already ready
(committed) to another queue, task or handler version: it would put the row in some workers'
claimable sets with no trigger and no notification, outside their checks, and its work would wait
for the poll. A function that needs to do that takes the row out of `ready` and back in, in one
transaction, which fires the trigger. (Changes to a row inside the transaction that readies it are
fine: the decision runs at commit, per shard, and queues don't change.) Updates that leave a row
ready where it is (a priority change, flow control's `held_by` reset, a claim that locks a head and
leaves it) fire nothing, and need nothing: the row was claimable before, and the checks see it.

## 4. Isolation levels

| Who | Isolation | What it changes |
|---|---|---|
| producer | READ COMMITTED | nothing: the lock table is read, not a snapshot |
| producer | REPEATABLE READ | nothing, even with a snapshot older than the arm; an arm kept in a row would be read stale (`SnapshotRead`) |
| producer | SERIALIZABLE | as REPEATABLE READ; advisory locks are outside SSI, and a serialization failure rolls back the work and its notification together |
| producer | long transaction | nothing before the deferred decision; with an immediate decision the key is held until commit and workers poll meanwhile |
| worker | recheck | must be READ COMMITTED in a statement that starts after the key was taken; a snapshot taken before the lock (the same statement as the arm, or a REPEATABLE READ transaction begun earlier) is `NoRecheck` in disguise. Enforced: `wake_arm` and `wake_check` are VOLATILE and raise `25000` under any other level, and the SDK opens the listener with `default_transaction_isolation=read committed` (S1) |
| worker | check | READ COMMITTED, a statement after the recheck, no locking clause: it reads the committed version of a row that an open transaction locks or changes, so it sees what a rollback would make claimable again |

The worker's claims stay READ COMMITTED as today; they run on the pool, never on the listener. Delivery needs nothing from isolation: PostgreSQL
delivers a notification to every session whose LISTEN committed before the notifier's commit
(sometimes to a few more, which costs only a claim).

## 5. Requirements and the hints

- **R1, no lost wake-up**: the interlock (1) and the worker's order: LISTEN committed, take a key,
  recheck, check, sleep, unlock first on waking, hand over to covered workers (2). This covers
  work that a rollback makes claimable again by an ordinary live transaction (a cancellation, an
  admin change, a claim): the check sees the locked row, and the worker backs off, holding its
  key, until that transaction ends.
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

**What only the poll recovers.** Everything else wakes within a back-off, at most 1 s:

- a worker process that dies (a crash, a killed host or container, a partition the server
  outlives) while it is a sentinel: its session's end frees the arm, but nobody hands over, so its
  covered workers wait for their poll (decision 4). A listener the SDK closes, or loses, while the
  process lives is handed over by the process's next listener once the old backend has ended (7,
  step 8);
- a session that holds a shard's arm without being a worker, or waits for it, and then lets go:
  any session can take the keys (decision 5, T29), and such a session acts as a sentinel that
  never hands over, so the workers that covered behind it wait for their poll, as after a dead
  sentinel. A blocking `pg_advisory_lock` queued behind a producer's shared hold is one: workers
  cover while it waits (their probe fails on the queued waiter, 1), and it gets the arm at the
  producer's commit;
- a half-open listener connection, until the keepalives, the user timeout, a `wake_*` call's
  timeout or the safety poll's round trip finds it (7): about a minute with the recommended
  settings;
- notifications that a switch or the queue-usage limit suppresses: a producer's (the shard's
  sentinel sleeps on) and a handover (its covered workers sleep on);
- work made claimable without a transition into `ready`, which nothing may do (3).

Hints: advisory locks are outside MVCC (confirmed, used); sequences too, but they interlock nothing
and outlive a crash (not used); a deferred constraint trigger runs just before commit (confirmed,
the preferred decision point); `pg_try_advisory_xact_lock_shared` never waits (confirmed, but it
fails while a conflicting waiter is queued); a producer that can't decide may notify (confirmed as
the fallback when the lock call itself errors). Refuted: the contract's "a producer that sees the
flag notifies and clears it". A producer can't release a worker's lock, and a non-transactional
clear survives a rollback that drops the notification: a lost wake-up.

## 6. SQL surface

`sql/ripresa/600_notify.sql` (the producer) and `620_wake.sql` (the worker); contract, section
"Notifications (E07)".

- **The wake triggers** (3). `tasks_notify_ready_insert` (an insert with `state = 'ready'`),
  `tasks_notify_ready` (an update of `state` from another state to `ready`) and
  `queues_notify_unpaused` (an unpause) are constraint triggers, `DEFERRABLE INITIALLY DEFERRED`.
  Their WHEN clauses run as each row is written: `wake_undecided(queue)`, inlined, skips a decided
  queue's later rows, then `wake_queue(queue)` reads the queue's stored shard, checks the switches
  and the usage, marks the queue with it (`,<queue>=<s>,`, or `,<queue>!<s>,` with the notify
  suppressed; another queue of a shard already decided joins that decision) and queues the
  decision for this one row. Their functions, `notify_ready()` and `notify_unpaused()`, run at
  commit: they read the shard from the row's queue's mark, then the shared try, and `pg_notify`
  when it fails and the mark allows. So `enqueue_many(1000)` queues one deferred event per shard,
  not one per row, and looks the shard up once per queue.
- **The shards** (1). `ripresa.wake_queue_shards` keeps each queue name's shard; an insert into
  `ripresa.queues` assigns one (`wake_assign`, from an `AFTER INSERT` trigger, so an existing
  queue that `put_queue`'s `ON CONFLICT DO NOTHING` skips takes no turn), and so does
  `queue_channels` for a name that has none. How an assignment chooses, and what it promises, is
  section 1's: the least used shard among the 63 latest assignments (an index on the turn, an
  identity column, reads them), and among those the first from its turn on, through the
  assignment keys; by the turn alone at SERIALIZABLE; and the cases in which names share a shard
  before every shard has one (a rolled-back turn's hole, a REPEATABLE READ snapshot, every
  candidate's key held). Reading the 63 latest keeps the cost of creating a queue flat: counting
  every name made a bulk insert of 8,000 queues beside 2,000 take 12 s, and slowed
  `maintenance/retention.e2e.ts`'s 8,000-queue insert enough for autovacuum's statistics to
  change `tick`'s plans under it. A name's row is never deleted.
- **`ripresa_v1.wake_arm(p_channels text[], p_work jsonb)`** returns
  `setof (channel text, key text, state text)`, in request order. Worker role; the listener
  session only, in autocommit.
  - It raises `25000` unless `current_setting('transaction_isolation') = 'read committed'`, and is
    VOLATILE, so each statement takes a snapshot after the previous one (S1). Under REPEATABLE READ
    or SERIALIZABLE every statement of the call would read the snapshot taken when the call (or its
    transaction) began, before the key: `NoRecheck` in disguise.
  - `p_channels`: 1 to 64 distinct channels matching `^ripresa_wake_([0-9]|[1-5][0-9]|6[0-3])$`
    (`22023` otherwise), on which the session holds no key (the SDK's bookkeeping; a key it holds
    already would be taken twice, and released once).
  - `p_work`: the worker's claimable set, exactly what its claims pass: a JSON array of at most
    1,000 `{"queue": <name>, "capabilities": [{"task", "version"}, ...]}`. Each channel considers
    the entries whose queue's stored shard it is; a name with no shard is skipped, as a claim skips
    an unknown queue.
  - Per channel:
    1. **The key.** `pg_try_advisory_lock(lock_space(), 1000 + s)`: `key` `arm`. Else
       `pg_try_advisory_lock_shared(lock_space(), 1100 + s)`; false (a sentinel is checking the
       cover key): `key` null, `state` `retry`. Else the probe,
       `pg_try_advisory_lock_shared(lock_space(), 1000 + s)`, unlocked at once if it succeeds:
       true means only producers hold the arm key, so the cover is unlocked too, `key` null,
       `state` `retry`; false: `key` `cover`.
    2. **The test**, with a key, in statements after it, over the claim's own predicate: the
       ready tasks of `p_work`'s unpaused queues in this shard whose (task, handler version) the
       entry lists. It takes them in index order and tries each with
       `for no key update skip locked`. The first it locks: `state` `work`, and the SDK claims now
       (that claim is the recheck); the row stays locked until the call returns, like a claim
       that rolls back. After 100 rows it couldn't lock (other transactions hold them, or they're
       no longer ready): `state` `locked` at once, without the plain read, as the claim gives up
       after 100 heads (N3).
    3. **The check**, after a test that locked nothing: the same predicate read without a locking
       clause, a statement of its own. A ready row, locked or not: `state` `locked`. None:
       `armed` or `covered`.
  - **Errors (S2).** Session-level locks ignore the transaction: a key taken by a call that then
    fails stays held, and an unlock holds even if its call fails afterwards. So `wake_arm` catches
    every error (a cancel and `statement_timeout` included), unlocks every key it took in the
    call, and raises the error again: the session holds exactly what it held before the call.
  - **The claim's refusals (N1).** The test and the check use the claim's predicate, but a claim
    can still refuse a ready row they report: a head past a deadline whose parent another
    transaction holds is left for `tick` (`200_claim.sql`); at the value profile's upper bound the
    claim mints nothing; under flow control (`ws/flow-control`'s `200_claim.sql` and
    `755_flow_claim.sql`), a key whose limit another transaction is creating or changing leaves
    the task ready (`flow_new_key` returns NULL when either of its advisory tries fails, and
    `flow_claim` returns -1). Each ends when another transaction ends, or when `tick` fails the
    task, and the worker's back-off covers it. A limit with no free slot isn't a refusal: the
    claim moves the task to `held`, out of the predicate, and freeing a slot readies it through
    the trigger. Every claim-time refusal of a ready row must stay transient: one that left a row
    ready for good would keep its workers backing off for good.
- **`ripresa_v1.wake_check(p_channels text[], p_work jsonb)`** returns
  `setof (channel text, state text)`: the test and the check alone, for shards on which the session
  holds a key (after a back-off, after a claim that followed `work` and took nothing, at the safety
  poll): `work`, `locked` or `empty`. The same isolation check; it takes no key.
- **`ripresa_v1.wake_release(p_armed text[], p_covered text[])`** returns `setof text`, the
  channels it handed over. It unlocks the arm of each of `p_armed` and the cover of each of
  `p_covered`, then hands over each of `p_armed`: it tries the cover key exclusively and unlocks it
  at once if that succeeds; if it fails, covered workers hold it, and the call sends
  `NOTIFY ripresa_wake_<s>, 'handover'`, unless wake-ups are off for the installation or the
  notification queue is above its limit. In autocommit the handovers are delivered when the call
  returns, after the unlocks. The SDK passes what `wake_arm` gave it: `pg_advisory_unlock` warns
  about a lock it doesn't hold, and reading `pg_locks` would touch every lock partition. **On an
  error** once its arguments are valid, it finishes the unlocks before it raises, so every key
  passed is given up, and the handovers roll back with the error: none is sent (S2). An argument
  it refuses (`22023`, checked before any unlock) gives up nothing, nor does an error raised
  before its body runs (`42501` after a revoke, `42883`): step 8 counts every failed release as
  losing the session.
- **`ripresa_v1.wake_handover(p_channels text[])`** returns `setof text`: the handover alone, for
  shards whose arm this session gave up without one (after a `wake_release` that failed, or from a
  new listener for the shards an old one was the sentinel of, once it has ended).
- **No flush.** `wake_release` and `wake_handover` commit with the session's
  `synchronous_commit`, and their commit isn't flushed all the same: it writes no WAL before its
  commit record, but for section 3's exceptions, which flush under `on`: a read that prunes a
  page, and, with data checksums or `wal_log_hints`, a hint bit's first full-page image (3, "A
  NOTIFY-only transaction doesn't wait for a flush"). Round 4 set the setting off for their own
  transaction; it changed nothing but those exceptions (9), and round 5 took it out.
- **check-sql.** `scripts/check-sql.allow` lists `pg_try_advisory_xact_lock_shared`,
  `pg_try_advisory_lock`, `pg_try_advisory_lock_shared`, `pg_advisory_unlock` and
  `pg_advisory_unlock_shared`, each with its reason.
- **The contract** reserves objids 1000–1063 (arm), 1100–1163 (cover) and 1200–1263 (a shard's
  assignment, 1) of `lock_space()` in section 8's lock table.

## 7. The SDK listener

What each SDK's worker implements (E12, E13), step by step, written so that an SDK can be built
from this text alone (the TypeScript SDK builds its listener from it in 1.1). A worker process
serves queues on some shards (`queue_channels`), with a pool of connections for claims and
everything else, and one listener session for the wake-ups. The Python SDK's listener implements
it (`sdk/python/src/ripresa/_listener.py`, and the wake loop in `_worker.py`; its round 11 aligns
it with this round's changes); the times below are its defaults.

**The listener session.**

- A direct or session-pooled connection, never through a transaction pooler, in autocommit, opened
  with `default_transaction_isolation=read committed` (S1) and `statement_timeout=0` (round 6) in
  its startup options, appended after any `options` the DSN already gives: startup options win
  over a role's or database's default, and the last value of a setting in them wins, so no
  default applies, the DSN's included. libpq and psycopg
  `options='-c default_transaction_isolation=read\ committed -c statement_timeout=0'`;
  node-postgres `options: '-c default_transaction_isolation=read\\ committed -c
  statement_timeout=0'`. A call on it ends only at the client-side deadline (below), never at a
  server-side timeout. Its `application_name` is `ripresa-listener` unless the DSN names one.
- Connecting is bounded: 5 s per host (libpq and psycopg `connect_timeout=5`; node-postgres
  `connectionTimeoutMillis: 5000`), and 20 s for the whole connect, every host of a multi-host DSN
  included. A connect that fails is tried again after the reconnect back-off (step 8).
- Nothing runs on it but step 1's read of its own backend, `LISTEN`, the `wake_*` calls and the
  safety poll's round trip (N2). Claims, completions, enqueues, `tick`, `queue_channels`,
  `ping_listener`, the pool's view of the listener (step 1) and the end of an old listener backend
  (step 8) run on the pool. A session's own locks never conflict, so a producer transaction on a
  sentinel's session would take its own arm key shared and decide silently, and any NOTIFY it sent
  would be dropped by the session's own PID filter.
- Dead connections are noticed (S3):
  - TCP keepalives and a user timeout. libpq and psycopg: `keepalives=1`, `keepalives_idle=10`,
    `keepalives_interval=5`, `keepalives_count=3`, `tcp_user_timeout=30000` (milliseconds).
    node-postgres: `keepAlive: true`, `keepAliveInitialDelayMillis: 10000` (`pg` can't set the
    interval, the count or `TCP_USER_TIMEOUT`; the call timeout and the poll's round trip cover
    what they would).
  - A client-side deadline on every call, 5 s by default, and no statement timeout (the startup
    options' `statement_timeout=0`). At the
    deadline, drop the socket first (close the connection), then give up the call: never wait for
    a cancel request, which a blackhole never answers. psycopg answers a cancelled `execute` by
    sending one and waiting up to 5 s more for the server, so `asyncio.wait_for` around it takes
    about 10 s behind a blackhole; close the connection at the deadline, then cancel the call.
    node-postgres: on `query_timeout`'s error, end the client without waiting for the server.
    libpq: wait on the socket with a timeout, then `PQfinish`.
  - A round trip at every safety poll (step 5), under the same deadline.
  - The driver's own report of a broken connection: psycopg's `notifies()` raising or ending;
    node-postgres's `'error'` or `'end'` event on the client. A node-postgres client needs an
    `'error'` listener from the moment it's created, since an unhandled `'error'` event ends the
    process. It ends step 4's wait at once, and the next pass acts on it (step 4); only a failed
    claim's back-off holds through it (Claims).
  - A timeout, or a broken connection, counts as a lost connection (step 8).
  - Operators should set the server's `tcp_keepalives_idle`, `tcp_keepalives_interval`,
    `tcp_keepalives_count` and `tcp_user_timeout` (60, 10, 6 and 60000, say), so the server ends a
    listener whose client is gone, and frees its keys, in a minute or two instead of two hours.

**State.** The listener's backend PID and start time (step 1); whether its session is still fresh
(its first health ping not yet heard), and how many fresh sessions lost their first ping (step
9); the health ping's send time, the last one's and the last round trip; when the last
`queue_usage` warning was logged, kept across sessions (step 9); the reconnect back-off,
its delay and due time; whether the worker is in poll-only mode; the old listener backends (PID,
`started`, and when each was lost) whose end the owed handovers wait for, and the owed
handovers' back-off (steps 6 and 8). Per shard: the key it holds (none, `arm` or `cover`); a
back-off (none, `retry` or `locked`, with its current delay and due time); its give-up back-off
(whether its last claim gave up, its delay and its due time: Claims); two flags, *work* (a
notification with any payload but `handover`, producers' empty one included) and *handover*
(payload `handover`); and *owed*, a handover
this worker still owes the shard's covered workers. The claim loop's own: the next safety poll;
the failed claim's back-off; and the shards claimed right after a `work` answer.

**Notifications.** A notification sets a flag only if its sender's PID differs from the listener's
own backend PID, the one step 1 read with `pg_backend_pid()` (libpq `PGnotify.be_pid`;
node-postgres the notification's `processId`; psycopg `Notify.pid`), since a handover reaches its
sender too. Never compare it with the PID the driver reports for its connection (libpq
`PQbackendPID`, node-postgres `processID`, psycopg `conn.info.backend_pid`): behind a session
pooler that one is the pooler's, not the server's (round 10). Any payload other than `handover`
sets *work* (review 5's S6): producers send an empty one, and a payload a later protocol adds
must still wake the worker, at the cost of a claim. A *handover* sets its flag only while the
shard's key isn't the arm. Taking the arm clears the shard's *handover*, whenever the
notification arrived. A notification on the worker's ping channel is its health ping (step 9);
one on a channel the worker doesn't serve is ignored, whatever its payload. A notification that arrives during a
`wake_*` call is judged once the call has answered, against the keys that call recorded: a
handover that came during the `wake_arm` that took its shard's arm is dropped. psycopg keeps what
arrives during a call for its next read; node-postgres emits `'notification'` at once, so queue
those while a call runs and judge them when it has answered. A notification that arrives while the
worker claims or runs a task only sets its flag; the next wait returns at once. Read the socket
whenever no call runs on it, also while every slot is busy: a backend whose client doesn't read
its notifications holds back the server's notification queue for every database (contract,
section 6, item 3).

**Claims.** Claiming shard `s` means claiming every queue of the claimable set (`p_work`) in `s`,
on the pool (N1); claiming everything means every queue but those of the shards on their give-up
back-off (below), starting one queue further at each round, so no queue always goes first. A
round claims queue by queue, each for the slots still free, and stops once they're filled. After
a claim on `s`:

- a task, a row whose `task_id` isn't null: take it (step 3);
- the give-up row (`task_id` null, `more = true`): `s` takes its give-up back-off (below), keeping
  whatever key it holds, and is claimed again at its due time; no `wake_arm`. The give-up row
  never counts as a row that says `more`, though its `more` is true: it takes precedence, so it
  neither resets a back-off nor repeats the round (review 5's A3);
- nothing, right after a `work` answer on `s`: back off as `locked` (the claim lost the row the test
  found, or refused it; 6, N1);
- nothing otherwise: after a flag of `s`, its release, then `wake_arm` `s` (step 5); else
  `wake_check` `s` if it holds a key, or `wake_arm` `s` (step 2).

**The give-up back-off is per shard** (review 5's S1; STATUS, "Section 7, both reviews of wake
arming round 5"). Each shard whose last claim gave up has its own delay and due time: 10 ms at its
first give-up, doubling up to 1 s while that shard's rounds keep giving up. A give-up on another
shard leaves it alone, its delay and its due time both. Until its due time the shard is left out
of every "claim everything" (step 3's, the repeat below, a failed claim's) and isn't armed (step
2); at its due time it's claimed (step 5). A flag of the shard, a freed slot or the safety poll
claims it early, which ends that wait without resetting its delay. The delay resets, so that the
shard's next give-up waits 10 ms again, when a round that claims the shard has no give-up row from
it, fills every free slot, or returns a real task row (`task_id` not null) that says `more`. A
give-up in such a round still waits, from 10 ms: the round's repeat leaves its shard out. Until
step 0 has answered, and in poll-only mode by configuration, which never asks for the shards, the
worker knows none: its queues count as one shard for this rule.

A round that fills every free slot, or returns a real task row (`task_id` not null) that says
`more`, claims everything again at once. A claim that fails (an error, not an answer) ends its
round. The tasks the round's earlier claims obtained are taken all the same, whatever the failed
claim's error: the keys are released, then their handlers start (step 3). The failure backs off
0.1 s, doubling to 5 s while claims keep failing and reset by one that answers, then claims
everything. That back-off holds whatever the listener's flags say (review 10's L6): only a freed
slot or a stop ends it early, and the flags, like a lost connection the driver reports, wait for
the pass after it.

**Steps.**

0. **Shards.** At start, ask `queue_channels` for the worker's queues, on the pool; never compute a
   shard. Check every channel against `^ripresa_wake_([0-9]|[1-5][0-9]|6[0-3])$`: a channel that
   fails it is a protocol mismatch, and the worker stops with an error that names the channel and
   its queue. A call that fails is made again when the reconnect back-off (step 8) is next due,
   which the failure moves as a failed connect does, before step 1; meanwhile the worker polls,
   claiming every queue. The answer holds for the worker's life: a name's shard never moves
   (contract, "Notifications (E07)"). `enabled` is only logged: a switched-off queue's shard is
   armed all the same (another queue may share it, and switches change at runtime).
1. **Connect.** Open the listener (bounded as above) and, on it, before anything else, read its own
   backend's PID and start time: `select pg_backend_pid() as pid, (extract(epoch from
   backend_start) * 1000000)::bigint as started from pg_stat_activity where pid =
   pg_backend_pid()` (a session always sees its own row, whatever the pool's role may see). That
   PID is the server's, which the notifications' filter and step 8 need: behind a session pooler
   the driver's isn't (round 10). `started` is the start time as an integer, microseconds since
   the Unix epoch (review 5's S2 and C1). Keep it exactly, as a string where the language's
   numbers can't hold a 64-bit integer (node-postgres hands a `bigint` over as a string: keep the
   string), and pass it to step 8's statement, which compares it in SQL against the same
   expression. Never use the start time's text, whose form depends on the session's `TimeZone`
   and `DateStyle`, which the pool's session needn't share, nor a driver's timestamp type
   (node-postgres's `Date` drops the microseconds). Then `LISTEN` on every channel and on the
   worker's ping channel, `ripresa_ping_` and its worker id's 32 hex digits, each under the call
   deadline (each commits at once in autocommit). If any of this fails, close the session and
   connect again after the reconnect back-off: nothing was armed, so nothing is owed. Once it's
   done, clear every key, flag and back-off (the owed handovers stay), count the session as fresh,
   so its first health ping goes at once (step 9), forget the old session's outstanding ping (its
   timeout was the old session's), and claim everything.
   - **The pool's view, once.** At the first session that starts, read from the pool what the pool
     sees of it: `select (extract(epoch from backend_start) * 1000000)::bigint = $2::bigint as
     same from pg_stat_activity where pid = $1`, with step 1's PID and `started`. No row, a null or
     `false` means the pool's role can't see the listener's session (another role, without
     `pg_read_all_stats`), so step 8 could neither tell its backend from a new session that reused
     the PID nor end it. Log a warning once: owed handovers will wait for an old PID to go, up to
     2 minutes, and `listener_dsn`'s role should be the pool's role, or one the pool's role can see
     and signal (`pg_signal_backend`). A check that fails is made again at the next session.
2. **Arm.** When claims return nothing and a slot is free, call `wake_arm` with the shards that hold
   neither a key nor a back-off (a give-up back-off included), and the claimable set. Record each
   row's `key`, then per shard:
   - `armed` or `covered`: sleep on it (its back-off ends);
   - `work`: claim the shard (the recheck);
   - `locked`: back off 10 ms, doubling up to 1 s while it stays locked;
   - `retry`: back off 5 to 20 ms with jitter, doubling up to 1 s.
3. **Take a task.** Before a task's handler starts, give up every key: call `wake_release` with
   every shard that holds one, armed shards in `p_armed` and covered ones in `p_covered` (a
   sentinel's handover happens inside), and record them as holding none. A release sent beside
   the claim (step 5) gives up its shard, and the handler waits for its answer too; this release
   then gives up the keys that one didn't, after its answer, since a session runs one call at a
   time (Python round 10). The back-offs
   and flags stay. Then run it, and claim everything (but the shards on their give-up back-off)
   while a slot is free. The claimed tasks hold their slots, and their leases are renewed, from
   the claim on; their handlers start once the release has answered, so a release behind a
   blackhole delays them by up to its deadline (5 s), the cost of releasing before the handler. A
   handler started before the release answers keeps the arm through its task
   (`WakeArmingLateRelease`, 8). The handler starts whatever the release's outcome: a release that
   fails is step 8's.
4. **Wait.** Each pass of the claim loop begins with what the reader reported (a lost session is
   step 8's) and, with no session, outside poll-only mode, once the reconnect is due, connects:
   step 0 again if it never answered, then step 1.
   - **With a slot free and nothing left to claim:** first, when the safety poll is due, call
     `tick` on the pool, and set the next safety poll at the jittered poll interval (below), or at
     `tick`'s due time if that's sooner (at the jittered interval if `tick` fails); then the
     health ping (step 9) and the owed handovers (step 6); then, on the listener, `wake_check` the
     shards a claim found empty while they hold a key, and `wake_arm` those with neither a key nor
     a back-off (step 2),
     or, at a safety poll where neither call ran, `select 1` (step 5). A `work` answer claims at
     once. Then wait for a flag that counts (*work* on any shard, *handover* on a shard whose key
     isn't the arm), the earliest back-off (a shard's `locked` or `retry`, or its give-up
     back-off's due time), the safety poll, a freed slot, a stop, a lost connection the driver
     reports (step 8; review 5's S3), an owed handover's retry (step 6), the health ping's due
     time, and the reconnect's.
   - **Jitter.** The safety poll waits a uniformly random 0.8 to 1.2 times the poll interval,
     drawn afresh each time, or until `tick`'s due time if that's sooner; so does poll-only mode's
     wait when nothing was claimed (step 9), which is the same wait without a listener. So a
     fleet restarted together doesn't poll in step (STATUS, "Wake arming round 5's open
     questions").
   - **While every slot is busy:** wait for a freed slot or a stop and, while handovers are owed,
     for their next try: on the session, or, with none, at the reconnect that brings one (in
     poll-only mode, their next try from the pool: step 6). Notifications meanwhile only set
     flags. Then pay what is owed (step 6), and claim everything once a slot is free.
   - Never wait on a due nothing can act on: while no listener is connected, owed handovers aren't
     due (but in poll-only mode, step 6), and pings aren't; a reconnect is due only while no
     session is connected, outside poll-only mode.
   - **Every pass yields** to the event loop before it acts, also when a flag is already set or a
     due has passed: in JavaScript a macrotask (`await new Promise((resolve) =>
     setImmediate(resolve))`), since an awaited resolved promise lets no I/O and no timer in; in
     Python an await that reaches the loop (`await asyncio.sleep(0)`). So handlers, the stop
     request, lease renewals and the reader run between passes, and a due already past is acted
     on, never spun on (review 9's L3).
5. **Act** on what ended the wait:
   - the flags of shard `s`: clear them; claim `s`, and give up `s`'s key if it holds one
     (`wake_release` `s` alone: a sentinel unlocks, then hands over), whatever the claim returns
     (the give-up row included). The two go in either order or at once: sent together, the
     release on the listener and the claim on the pool, the wake-up costs the slower round trip
     instead of both in series, and the claim may answer first. The model checks every order
     (`WakeArmingParallel`; `WakeArmingClaimFirst`, the claim first). A task the claim took waits
     for the release (step 3), and step 3's release gives up the keys that the release sent beside
     the claim didn't: every key, `s`'s included, when the claim went first and none was sent. A
     claim that took nothing:
     release `s`, then `wake_arm` `s` (step 2), without claiming again. Every other shard keeps
     its key: releasing them too would let a handover on one shard release this worker's arm on
     another, whose handover releases another worker's arm on the first, forever
     (`WakeArmingShardsReleaseAll`);
   - a `locked` or `retry` back-off of `s`: claim `s`;
   - a shard's give-up back-off, at its due time: claim the shard;
   - a freed slot: claim everything, the shards on their give-up back-off included (a freed slot
     ends that wait early, without resetting their delays: Claims);
   - the safety poll (0.8 to 1.2 times the SDK's poll interval, or `tick`'s `next_due_at` if
     sooner, as step 4 set it): claim everything, the shards on their give-up back-off included
     (without resetting their delays), and make the listener's
     round trip: `wake_check` the shards that hold a key (as after a back-off: `locked` backs off
     again, `work` claims, `empty` sleeps); then `wake_arm` the shards with neither a key nor a
     back-off; and `select 1` only when neither call made that round's trip.
   A shard whose `wake_check` reports `empty` sleeps on it, and its back-off ends. Then go to 4.
6. **Owed handovers.** While any shard is owed one, and once the old backends have ended (step 8),
   call `wake_handover` with those shards, on the listener, while every slot is busy too: a
   covered worker may be idle beside the shard's work meanwhile. When it answers, clear them and
   reset the back-off. When it's refused (step 8: it takes no key, so the state is known), back
   off as `retry` (5 to 20 ms with jitter, doubling to 1 s) and call again on the same session;
   only no answer (step 8, second bullet) closes the listener. While an old backend hasn't ended,
   back off the same way, and look again at the next try (step 8).
   Taking the arm of a shard doesn't settle its debt: its covered workers may serve work this
   worker can't claim (2). With no listener connected the debts wait for the next session. In
   poll-only mode (step 9) there is none: the debts are paid from the pool, once the old backends
   have ended (step 8's bounded wait), and any failure there, refused or unanswered, backs off as
   `retry` until a call answers, since there's no session to close (round 10).
   `wake_handover` takes no key, and its NOTIFY is the same from any session.
7. **Stop,** first thing in the shutdown, before any pool closes and before the handlers' grace,
   once the claim loop is quiet (review 5's S8): it starts no new listener call, and the call in
   flight, if any, is awaited within its deadline before the debts are paid and the keys released,
   so that no call queued behind it (a `wake_arm`, say) can follow the release. Then:
   - pay the owed handovers: wait for the old backends to end (step 8), looking every 50 ms for at
     most 1 s, so the shutdown isn't held up; past that, log that they aren't sent, and the covered
     workers find their work at their poll. Send them on the listener if one is connected, and
     otherwise (lost, or poll-only mode) from the pool. One try: a stopping worker doesn't retry;
   - then `wake_release` every shard that holds a key. A release that fails goes through step 8,
     as anywhere else, and only its log line is extra: the reconnect step 8 schedules never comes,
     and the handovers it leaves owed are left to the covered workers' poll, since the stop has
     made its one try;
   - then close the listener.
8. **Errors.** A call is *refused* when its error carries an SQLSTATE outside classes `58` (system
   error) and `XX` (internal error), which count as no answer whatever their severity (STATUS,
   "Session-ending errors by class": node-postgres keeps only the localized severity), on a
   session that goes on: the driver still has the connection (psycopg: not `conn.broken`;
   node-postgres: no `'error'` or `'end'` event since the call began).
   - A refused `wake_handover` keeps the session: it takes no key, so the state is known (step 6).
   - Every other failure of a `wake_*` call loses the session: a refused `wake_arm` or
     `wake_check` (a `25000` or a `22023`, say); a `wake_release` that fails in any way, refusals
     included (review 5's A4); no SQLSTATE, one of class `58` or `XX`, a broken connection, the
     deadline. Close the listener (drop the socket). Owe a handover on every shard this session
     may have been the sentinel of: those holding `arm`, those passed in `p_armed` to a
     `wake_release` that failed, and those passed to a `wake_arm` that didn't answer. A release can't be
     trusted to have unlocked: one refused before its body runs (`42501` after a revoke, `42883`)
     unlocks nothing, so its shards stay possibly armed until the old backend has ended (below).
     A refused `wake_arm` or `wake_check` adds no debt of its own: an error gives back every key
     `wake_arm` took, and `wake_check` takes none. But it releases nothing either, so the arms the
     session already held stay owed once it's closed (S4, C2). A lost connection (the driver's
     report, or a call's) or a health ping not heard (step 9) counts the same. Reconnect after a
     back-off (0.1 s, doubling to 5 s, reset when a health ping comes back) and start again at 1,
     claiming on the poll meanwhile.
   - **The old backend.** Send the owed handovers only once the old backend has ended, or one could
     come before its arm is free. A loss that leaves handovers owed records the old backend, with
     the PID and `started` step 1 read and the time of the loss. At each try (step 6), the pool
     looks it up and ends it in one statement (a role may end its own backends), with `started` as
     `$1` and the PID as `$2`:

     ```sql
     select backend_start is null as hidden,
            case when (extract(epoch from backend_start) * 1000000)::bigint = $1::bigint
                 then pg_terminate_backend(pid) end as ended
       from pg_stat_activity where pid = $2
     ```

     - no row: it has ended;
     - `hidden` false and `ended` null (another start time: a new session reused the PID): it has
       ended;
     - `ended` true: it was signalled just now, so look again at the next try; `ended` false (it
       went between the read and the signal, and PostgreSQL warned): look again too;
     - `hidden` true (its start time is null): the pool's role can't see it (another role's
       session, without `pg_read_all_stats`). The pool never ends a backend matched by its PID
       alone, which may have been reused: it waits for the PID to go, and logs that once;
     - an error (the pool's role may see the backend but not signal it: another role, without
       `pg_signal_backend`): look again at the next try.
     Every one of these waits ends 2 minutes after the loss (the server's keepalives end a dead
     client's session in about one): then log a warning and pay. The server dropped the old
     session's LISTENs and keys with it.
9. **Health** (the contract's "Listener health"): while idle (step 4's first case), `ping_listener`
   on the worker's own ping channel, from the pool: at once on a fresh session, then 10 s after
   the last ping sent, a ping call that failed counting as sent (review 5's S5). Note the send
   time before the call, since its notification can reach the reader before the call returns. A
   ping not heard within 10 s of its send is a lost listener (step 8); a fresh session has none
   outstanding (step 1). A ping call that fails is the pool's trouble, not the listener's: the
   next is due 10 s after it. A heard ping ends the session's freshness, resets the reconnect
   back-off and the count below, and gives the round trip readiness checks report. The ping's
   answer carries `queue_usage`, the share of PostgreSQL's notification queue in use, which every
   database on the server shares: while it's above 0.5 (`ripresa.notify_queue_limit()`, above
   which producers stop notifying), log a warning at most once a minute (review 5's S7). The
   minute runs across reconnects, so a listener that keeps reconnecting doesn't repeat it. After three
   fresh sessions lost because their first ping never arrived, with no ping heard since, log a
   warning and only poll for the process's life (poll-only mode: no more reconnects; the debts
   are step 6's; each wait jittered as step 4 says): a single miss under load would turn wake-ups
   off for good.

The conformance tests of both SDKs drive a sentinel, a covered worker, a handover with its sender's
copy dropped, a sentinel dropping another's handover, a back-off on a row an open transaction
locks and then rolls back, a refused isolation level, a `wake_release` that fails (and its owed
handover paid while every slot is busy), a refused `wake_handover` retried on the same session, a
stop that pays its debts before it releases, a woken sentinel whose handler waits for a release
sent beside its claim, a listener closed while it was a sentinel, and a failing claim that waits
out its back-off while a flag is set (L6);
`e2e/tests/notify/listener.e2e.ts` drives the same steps on the SQL with real sessions, the claim
before the release included.

## 8. The model

`specs/WakeArming.tla`, one shard, checked by `scripts/check-tla.sh`: 41 checks, 12 minutes in all
with 2 TLC workers in round 4's run, on a machine shared with other runs (load average 9 to 13 on
8 cores; round 3's 33 checks took 14 minutes at 10 to 20, 32 at about 30). Besides workers and producers it has *lockers*, ordinary transactions that UPDATE a ready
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
| `WakeArming` | READ COMMITTED; 1 worker; 1 producer × 3 transactions; 1 locker; 1 claim rollback | 10,537 | 8 s | both | an armed sleep, a wake-up, a silent busy period, an arm refused, a sleep after a lock's commit, a claim after a lock's rollback |
| `WakeArmingRR` | REPEATABLE READ, long transactions; 2 workers; 1 × 2; 1 locker; 1 claim rollback | 258,477 | 4½ min | both | a notification past a snapshot older than the arm, a covered sleeper, a handover |
| `WakeArmingSER` | SERIALIZABLE, commit may fail; 1 worker; 2 × 2; 1 locker; 1 claim rollback | 406,046 | 3½ min | `ReadyIsClaimed` (one worker: no handover) | a notification past an older snapshot |
| `WakeArmingPair` | REPEATABLE READ; 2 workers; 2 × 2; 1 claim rollback | 5,986,443 | 100 s | none | none |
| `WakeArmingTrio` | READ COMMITTED; 3 workers; 1 × 1 | 90,208 | 21 s | both | a handover sent after another worker armed |
| `WakeArmingSplit` | READ COMMITTED; 2 workers serving two kinds of work; 1 × 2; 1 locker; 1 claim rollback | 78,009 | 24 s | both | a covered worker's recheck takes an item the sentinel can't claim; a covered worker backs off |

Trio has one producer transaction because two took over half an hour on that machine. Split gained
a claim rollback in round 3, as the round-2 review proposed.

**The wake-up's order** (round 4, 7 step 5). The configs above release a woken worker's key, then
claim. Two more orders are correct too: `claimfirst`, where the woken worker claims keeping its key
and releases once the claim has answered, whatever it took, and `parallel`, where it sends both at
once, so the claim's statement and commit and the release's unlock and handover interleave in any
order (the claim first, the release first, or one inside the other). A task's handler starts once
both have answered; a claim that took nothing is followed by the release, then the arm. The arm
is then held a few steps longer, through the claim, but never while a handler runs: `ArmedMeansIdle`
allows the claim-first steps, and `LateRelease`, whose handler starts as its claim commits, before
its release, breaks it. A woken sentinel still to release counts as one about to wake the covered
sleepers in `NoLostWakeup`, as one in its claim's transaction did.

| Config | Bounds | Distinct states | Time | Liveness | Witnesses |
|---|---|---|---|---|---|
| `WakeArmingClaimFirst` | `claimfirst` on Split's bounds | 109,187 | 33 s | both | a woken sentinel holding its claimed task and the arm |
| `WakeArmingParallel` | `parallel` on Split's bounds | 131,104 | 34 s | both | the same; a release that unlocked the arm before the claim answered |
| `WakeArmingParallelPair` | `parallel`; READ COMMITTED; 2 workers serving the same work; 1 × 2; 1 locker; 1 claim rollback | 220,065 | 47 s | both | none |
| `WakeArmingParallelTrio` | `parallel`; READ COMMITTED; 3 workers; 1 × 1 | 165,347 | 50 s | both | none |

`parallel` allows every order `claimfirst` does, and more, so its configs check claim-first too.

Broken variants, each caught. Unless stated otherwise, a variant's config runs READ COMMITTED with one
producer, no locker and no claim rollback. The states are those TLC had found when it stopped.

| Variant | What it breaks | Caught by | Bounds | States |
|---|---|---|---|---|
| `SnapshotRead` | the arm kept in a row, read through a REPEATABLE READ snapshot | `NoLostWakeup` | REPEATABLE READ; 1 worker; 1 × 2 | 136 |
| `NoRecheck` | the sentinel sleeps without a recheck | `NoLostWakeup` | 1 worker; 1 × 2 | 59 |
| `EarlyArm` | LISTEN commits after the arm | `NoLostWakeup` | 1 worker; 1 × 2 | 201 |
| `NoLock` | the producer looks at the arm and keeps nothing to its commit | `NoLostWakeup` | 1 worker; 1 × 2 | 102 |
| `RecheckHandover` | no handover after a notification | `NoLostWakeup` | 2 workers; 1 × 3 | 61,907 |
| `CoverLate` | the arm probed before the cover key is taken | `NoLostWakeup` | 2 workers; 1 × 3 | 22,169 |
| `SkipLocked` | sleeping after an empty SKIP LOCKED recheck, as at a2e5654; the review's schedule (a CONSTRAINT keeps producers that notify) | `NoLostWakeup` | 1 worker; 1 × 1; 1 locker | 71 |
| `NoCoverRecheck` | a covered worker sleeps without a recheck, as at a2e5654 | `NoLostWakeup` | two kinds of work; 2 workers; 1 × 2 | 1,251 |
| `ProducerExclusive` | producers try the arm key exclusively | `BusyMeansSilent` | 1 worker; 2 × 1 | 105 |
| `ProducerWaits` | producers wait for the shared lock | `NoCrossWait` | 1 worker; 1 × 1 | 34 |
| `WorkerWaits` | workers wait for the arm | `NoCrossWait` | 1 worker; 1 × 1 | 51 |
| `KeepArmed` | a woken sentinel keeps the arm through its task | `ArmedMeansIdle` | 1 worker; 1 × 2 | 115 |
| `OwnHandover` | a session acts on its own handover, as at a2e5654; the review's loop | `Quiescence` | 2 workers; 1 × 1 | 1,294 |
| `PidOnly` | the PID filter alone: a handover still wakes a sentinel | `Quiescence` | 3 workers; 1 × 1 | 30,535 |
| `LateRelease` | a woken sentinel claims first and starts its handler as the claim commits, before its release has run | `ArmedMeansIdle` | 1 worker; 1 × 2 | 191 |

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
transaction; one shard (two in `WakeArmingShards`, below); no safety poll, crash or reconnect.
The claim that follows a recheck (`wake_arm`'s `work`) commits and releases in one step, as
before; the woken claim of the claim-first orders keeps its statement, its commit and the
release's unlock and handover as separate steps, since their order is what those configs check.

**Two shards.** `specs/WakeArmingShards.tla` checks the listener's per-shard rule (7) on two shards:
two workers, each listening on both, with one task slot, and per shard a key (none, the arm or the
cover), a back-off and the *work* and *handover* flags; one producer per shard with one transaction;
READ COMMITTED, no lockers and no claim rollbacks (the one-shard model checks those). A
notification on a shard releases that shard alone and claims it (the release first: the order
within a shard is the one-shard model's question, and the shards' rule, which keys a wake-up
releases, is the same in every order); taking a task releases every
shard, handing over where the worker was the sentinel (the release without a notification that the
one-shard model lacks); the handover filter is per shard. The listener's calls run one at a time;
otherwise its shards' steps interleave in any order, and claims (on the pool) at any time. It checks,
per shard, `NoLostWakeup`, `SleeperHoldsKey`, `HandoverSkipsSentinel`, `BusyMeansSilent` and
`ArmedMeansIdle`, and `ReadyIsClaimed` and `Quiescence`, with fairness per worker, per worker and
shard, and per producer. 7 checks, 11 minutes in round 4's run at load 7 to 10, most of them the correct config's (39 in round 3's).

| Config | Bounds | Distinct states | Time | Liveness | Witnesses |
|---|---|---|---|---|---|
| `WakeArmingShards` | 2 shards; 2 workers; 1 producer per shard × 1 | 1,553,960 | 9 min (33 in round 3) | both | a worker asleep as one shard's sentinel and covered on the other; a release on taking a task that hands over; a handover that reaches the other shard's sentinel |

| Variant | What it breaks | Caught by | States |
|---|---|---|---|
| `WakeArmingShardsReleaseAll` | any notification releases every shard: X covered on one shard and armed on the other, Y the reverse, hand over to each other forever | `Quiescence` | 1,353,301 |
| `WakeArmingShardsAnyArmFilter` | a handover is dropped while the session holds any shard's arm, so a covered sleeper misses its sentinel's departure | `NoLostWakeup` | 194,921 |
| `WakeArmingShardsKeepOnTask` | taking a task releases only that task's shard, so a busy worker stays the other's sentinel | `ArmedMeansIdle` | 2,838 |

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
6. **Locked rows.** Idle workers, and ready tasks held by an open transaction (a cancellation
   that rolls back) for 0.1 s, 1 s and 10 s: checks and back-off claims per second, and the
   latency from the rollback to the claim, bounded by the back-off's 1 s cap. One locked row, and
   many (1,000), where the test gives up after 100 (N3).
7. **Mixed shards.** Two queues on one shard, one saturated, the other with idle workers:
   notifications per second on the busy queue, against the same two queues on separate shards
   (11, item 1), and the idle queue's wake latency, which the busy queue's producers can push to
   the `retry` back-off by holding the arm key shared through their commits. Since round 4 two
   queues share a shard only beyond 64 queues: `bench/wake.py` takes two names the old hash put
   on one shard, which now get two.

`bench/wake.py` runs items 1, 2, 6 and 7, one producer's per-commit cost, and the deferred
decision's cost on `enqueue_many(1000)`; the contract's "Cost" (section "Notifications (E07)") has
round 3's numbers. In short, on the shared dev machine: a decision adds about 40 µs to a commit
(+7% for one producer); eight producers' rates were too noisy to judge E07's 10%; the shared key
showed no contention; wake-up p99 was above 20 ms, as always-notify's was; and an idle queue
beside a busy one on its shard waited for its `retry` back-off (p99 279 ms against 12.8 ms on
separate shards), which (11) item 1 must weigh.

**Round 4: the wake-up path** (`bench/wake.py --only latency,mixed`, 18:46 to 19:09 on
2026-10-30, under the bench lock; load average 19 at the start after a spike, 6 to 15 during the
cases). The orders of 7 step 5 take turns in 2 s slots, every worker switching at once, so they
share the machine's load, which separate runs on this machine don't. Each sample is an enqueue's
commit to the moment its handler could start (the claim has returned it and the release has
answered); about 200 per order, none missed:

| Idle workers | Wake-up order | p50 | p95 | p99 | max |
|---|---|---|---|---|---|
| 1 | release, then claim (until round 4) | 2.71 ms | 12.6 ms | 24.5 ms | 39.9 ms |
| 1 | claim, then release | 2.69 ms | 10.2 ms | 22.3 ms | 37.2 ms |
| 1 | both at once | 2.32 ms | 13.3 ms | 18.9 ms | 32.5 ms |
| 1 | release, then claim, its commit with the session's setting (3) | 2.73 ms | 14.9 ms | 29.5 ms | 91.5 ms |
| 1 | always-notify (a case of its own) | 1.57 ms | 6.4 ms | 9.0 ms | 24.3 ms |
| 8 | release, then claim | 2.80 ms | 8.9 ms | 15.5 ms | 27.7 ms |
| 8 | claim, then release | 2.87 ms | 9.2 ms | 15.2 ms | 31.8 ms |
| 8 | both at once | 2.96 ms | 9.8 ms | 14.3 ms | 27.2 ms |
| 8 | release, then claim, its commit as before | 2.83 ms | 9.8 ms | 12.3 ms | 22.2 ms |
| 8 | always-notify | 2.13 ms | 7.0 ms | 10.1 ms | 21.2 ms |

- Claiming first saves nothing on one shard: the handler still waits for the release, so the path
  is the same two round trips. Sending both at once takes the release off it: 0.4 ms at the
  median with one worker. With eight, a covered worker's claim races the sentinel's in every
  order (every listener hears the producer), and the orders are within noise.
- The commit with `synchronous_commit` off saves nothing, as 3 explains: a commit that wrote no WAL
  before its commit record isn't flushed anyway. On :55442, autocommit `pg_notify` takes 0.031 ms with `synchronous_commit` on and
  0.032 ms off, against 0.065 and 0.031 ms for an INSERT. The Python SDK (`bench/wake_sdk.py` at
  round 8's listener, release first and the history prefetch, 100 samples per run), alternating
  this branch's SQL with the SQL before the change: one worker p50 13.0 and 3.4 ms with it (p99
  73 and 19 ms, load 14 and 9), 4.8 and 9.4 ms without (p99 53 and 52 ms, load 10 and 38); eight
  workers p50 15.7 and 10.7 ms with it, 15.5 and 28.7 ms without. The load swings the SDK's
  numbers far more than any setting could.
- The idle queue beside a busy one (item 7): the two names the old hash put on one shard now have
  two (10 and 11), the idle worker's `retry` back-offs fell from 1,900 to 0, and its wake-up took
  p50 1.7 ms, p99 19.4 ms, against 1.6 and 13.0 ms for two names on separate shards (round 3, on
  one shard: 42 and 392 ms). A first run during a load spike gave 7.5 and 75 ms, against 2.1 and
  12.2 ms for the separate pair.

## 10. Decisions

The coordinator's, in `epics/STATUS.md` ("Wake arming"):

1. **Lock-manager traffic.** Advisory locks never take the fast path, so every producer
   transaction takes its key's lock partition twice (acquire, release), and all producers of a
   shard share one key. E16 measures this contention on one shard ((9), item 1) before the SQL is
   accepted.
2. **Deferred decision.** Producers decide in a deferred constraint trigger, coalesced per shard
   per transaction (the first ready row of a shard queues the decision, later rows skip it), so
   the shared key is held only during commit. Constraint triggers are FOR EACH ROW, but a WHEN
   clause runs as each row is written, so the clause that marks the shard queues one event per
   shard, not one per row (6); E16 measures the cost on `enqueue_many(1000)`, and the immediate
   trigger, equally safe but holding the key from the first ready row, is the fallback.
3. **Two-phase commit.** PREPARE refuses a transaction that NOTIFYed. The deferred decision runs
   at PREPARE and notifies whenever a worker is armed, so such a transaction would fail now and
   then instead of always: queues that two-phase transactions enqueue into, or finish tasks of,
   still need their switches off (contract, "Switches"). With them on and no worker armed, a
   prepared transaction keeps its shared key until COMMIT PREPARED: its shard's workers back off
   and retry (`retry`, at most 1 s) until then.
4. **A crashed sentinel** can't hand over: its covered workers wake at their safety poll, which
   the SDK's default interval bounds.
5. **Anyone with SQL access can take the keys.** Advisory locks have no privileges: a session
   holding the arm key makes producers notify (cost), one holding a key shared makes workers back
   off (latency). And a session that holds the arm, or waits for it, is a sentinel that never
   hands over: once it lets go, the workers it covered wait for their poll (5). No wake-up is lost
   beyond the poll. The threat model has it as T29.
6. **The wake-up path's latency.** `wake_release` and `wake_handover` commit with the session's
   `synchronous_commit`: a commit that wrote no WAL before its commit record isn't flushed (3).
   Round 4 set it off for their transaction, which changed nothing, and round 5 took it out
   (review 4, F4). A woken worker's claim and release go in
   either order or at once, its handler after the release (7, step 5), once the model had checked
   every order (8).

## 11. Open questions

1. **Mixed shards cost notifications** (decided for up to 64 queues: shards are assigned, 1).
   Arming is per shard, and beyond 64 queues a shard holds several, and during a deploy several
   handler versions. A worker idle on one queue keeps the shard armed while another queue of the
   shard is busy, so that queue's producers notify, and each notification wakes the sentinel,
   which hands over or re-arms. R1 holds (covered workers recheck their own claimable set), but
   R2 holds per shard, not per queue. Options beyond 64 queues: per-queue arm keys (a key per
   queue and worker, against the lock table's size), more shards, or accepting it; (9) item 7
   measures it.
2. **One shard in the model** (closed). `WakeArmingShards` checks the listener's per-shard rule
   ((7), step 5) with two shards: each worker listens on both, a notification releases its own
   shard, taking a task releases every shard (the release without a notification that the
   one-shard model lacks), and the handover filter is per shard. Its variants `releaseall`,
   `anyarmfilter` and `keepontask` are caught (8).
3. **The test's row lock.** The SKIP LOCKED test of `wake_arm` and `wake_check` locks the row it
   finds until the call returns, and claims skip that row meanwhile. No lock-free read tells a
   locked row from an unlocked one; `FOR SHARE` would conflict with claims all the same. Fine
   unless (9) shows claims skipping rows because of it.
4. **Assignments at SERIALIZABLE** (found in round 5, decided: STATUS, "Wake arming round 5's
   open questions"; round 6). Two SERIALIZABLE transactions that each gave a new name a shard at
   once (`put_queue`, a first enqueue into a new queue, `queue_channels`) read the latest
   assignments, where each other's row goes: one of the two failed at commit with `40001`, every
   time (30 of 30 pairs of `put_queue` on PostgreSQL 17; on `main` before round 4, 0 of 30). The
   read of the 63 latest was the conflict (20 of 20 pairs with that read alone). A SERIALIZABLE
   transaction now assigns by the turn alone (1), reading no other assignment: 30 of 30 such
   pairs commit (`shards.e2e.ts`), and holes left by rolled-back turns aren't filled there. What
   remains is PostgreSQL's: its predicate locks on an index are per page, so when the two
   transactions' statements run at the same moment, each lookup of its own name before the
   other's insert of a name on that page, one can still fail with `40001` (12 of 60 pairs sent
   at once, round 6), as two transactions that each look a key up and then insert it on one
   index page can anywhere. That costs a retry, which a SERIALIZABLE application makes for any
   `40001`, and a worker's `queue_channels` is asked again after its reconnect back-off (7,
   step 0).
