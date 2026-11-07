# Rate limits

Design for E09's last scope line, "**Rate limits** per key: token buckets on the database clock,
refilled lazily. A task without a token waits for the refill time, rather than being retried", and
its Done-when "A limit of N per second holds within 1% over 10 minutes across 8 workers". Designed,
not built: no engine code exists yet. Model-checked by `specs/FlowRates.tla`; decided in
[ADR 0014](../../adr/0014-rate-limits.md); the contract's draft is the paragraph marked *Draft* in
"Flow control (E09)". It builds on flow control as slice 5 leaves it (`ws/flow-r4`:
`sql/ripresa/750`–`775`), whose words it uses: a *limit*, a *token*, *held* (T20), *admitted*
(T21), *room*, the `flow` job (tick's job 40).

Section numbers follow the brief's questions. Each section gives the decision, the alternatives,
and why.

## 1. What a limit is

**Decision.** A rate limit is a token bucket: at most `rate_limit` starts per `rate_interval_ms`,
with a burst of `rate_burst`, refilled continuously and lazily on the database clock. It is stored
as one timestamp, the bucket's *theoretical arrival time* (`tat`, GCRA's form of a token bucket),
in one row per bucket, `ripresa.flow_rates`. A queue has at most one of its own and one per
concurrency key.

- **Settings**, in `put_queue` beside `max_running` and `max_running_per_key`, each returned as a
  column of the same name; a limit is an integer or JSON `null` (the default), which removes it:

  | Option | Meaning |
  |---|---|
  | `rate_limit` | at most this many of the queue's tasks start per interval, 1–1,000,000 |
  | `rate_interval_ms` | the interval, 1–86,400,000 ms (a day); default 1,000 |
  | `rate_burst` | the most starts at once after an idle spell, 1–1,000,000; default `rate_limit` |
  | `rate_limit_per_key`, `rate_interval_ms_per_key`, `rate_burst_per_key` | the same per concurrency key; tasks without a key aren't limited by it |

  `rate_interval_ms` and `rate_burst` without their `rate_limit` are refused (`22023`), as is a
  burst over 1,000,000. The key is the task's `concurrency_key`: one key per task limits both its
  slots and its rate.
- **The bucket.** The emission interval is `T = rate_interval_ms / rate_limit` (exact: `tat` is
  `numeric` microseconds since the epoch, so 3 per second is 333,333.33… µs, with no rounding
  drift; a `timestamptz` rounded to the microsecond would drift 0.5 µs a start, 0.5% at
  10,000 a second). At time `t` the bucket holds
  `tokens(t) = burst − ceil((tat − t) / T)` tokens when `tat > t`, and `burst` otherwise. A start at
  `t` is allowed when `tokens(t) ≥ 1`, that is `tat − t ≤ (burst − 1)·T`, and sets
  `tat = greatest(tat, t) + T`. Nothing refills it: the refill is the arithmetic, done by the next
  reader, so an idle bucket costs nothing and a new one is full (`tat` = its creation time).
- **What it guarantees.** For takes serialised by the bucket's row lock (section 4), in any window
  `[a, b]` of the clock the starts number at most `(b − a)/T + burst`, whatever order the takes'
  timestamps come in (proof in section 7). Over 10 minutes at N a second with the default burst N,
  that is at most `600·N + N` starts: 0.17% over, inside the Done-when's 1%.
- **Settings are read when the claim starts**, from the queue's row, as `paused`, `retention_ms`
  and the defaults are (contract section 3): they aren't copied into the per-key buckets, so
  `put_queue` never touches a bucket row, needs no flow lock for them, and changes them at every
  isolation level (no `25000`, unlike `max_running_per_key`). A change applies to claims that start
  after it commits. The bucket's `tat` is kept across a change and read with the new `T` and
  burst: a lowered rate finds the bucket at most full (a burst of the new size, never more); a
  raised one may find it over-spent and waits at most one old burst's time, `old burst × old T`.
- **A task under both a slot limit and a rate limit** runs only with a slot of each slot limit and
  a token of each rate limit. The claim checks the slot limits first (the queue's own, then its
  key's), then the rate limits (the queue's own, then its key's), and changes nothing until every
  one has said yes: a refusal parks the task as held by the first limit that refused, and no token
  is spent and no slot moved (slots the claim locked stay as they are until it commits, as today).
  Slots first, because a slot refusal waits for an event (a free) and needn't touch the bucket row,
  which is the contended one; and the take is the claim's last step before the transition, so the
  bucket row is locked for the shortest time, from the take to the commit.

**Alternatives.**
- *A counter and a refill time* (`tokens numeric, refilled_at`), the textbook bucket: two columns,
  a fractional token count, and the same algebra. GCRA keeps one value, and its "next token at" is
  `tat − (burst − 1)·T` directly, which `explain` and the `flow` job's due time need.
- *Token rows* like the slots' (`burst` rows per bucket, each usable again `burst·T` after it was
  spent, taken `SKIP LOCKED`): claims would spread over them instead of meeting on one row. But it
  costs `burst` rows a bucket (a million for a large one), an indexed `ready_at` updated by every
  start (no HOT), and rows recycle from when they were spent, not when they were due, so a claim
  `δ` late loses `δ/(burst·T)` of the rate (0.5% at 5 ms on a 1 s cycle) unless they keep their
  schedule, which then breaks the sliding window. Section 5 measures whether one row is enough; it
  is, so the rows stay a 1.x option behind the same settings.
- *A sliding-window log* (at most N starts in any interval): exact per window, but it is a slot
  limit whose slots free themselves after the interval, and loses throughput to every late claim
  (the slot recycles from its use). E09 asks for token buckets.
- *A separate rate key* (rate per model, slots per customer): one key per task is what E09 scopes;
  a second key is a 1.x option (a column and an option, no change to the bucket).
- *Settings copied into each key's bucket*, as `max_running_per_key` is into its limit: that would
  make a change reach buckets claims are inserting, which needs the READ COMMITTED restriction and
  the queue's flow lock. Reading them from the queue's row needs neither.
- *Rate before slots*: when the rate binds (10 a second, 100 slots) a claim would skip locking
  tokens; but each refused claim would then lock the hot bucket row, and a slot refusal after a
  take would have to undo the take.

## 2. Where a token is taken and what spends it

**Decision.** The token is taken in the claim (T03), in its transaction, under the task's row
lock, after the slots: the claim locks the bucket row `FOR NO KEY UPDATE SKIP LOCKED`, decides at
its fence time `v_at` (the time the attempt records as its start), and on yes sets `tat` in the
same transaction that makes the attempt. **A token is spent by a start: every claim that makes an
attempt spends one, and nothing gives it back.**

| Event | Token |
|---|---|
| a claim that commits (first attempt, a retry's, after a release, after a lost lease, a woken or resumed task's, a continued run's) | one spent, at the claim |
| a retry, `release`, a lost lease (T17), a deadline, a cancellation | already spent; the next attempt's claim spends another |
| a claim that rolls back (a crash mid-claim, an error, `40001`) | none: `tat`'s write rolls back with the attempt |
| `continue_as_new` | ends the attempt (spent); the new run's first claim spends one |
| a suspension that keeps its slot (`keep_slots`) | the next claim is a new attempt and spends one; rates have no "kept" token |
| a claim that parks the task (no token, or a slot refused) | none |
| admission (T21) | none: admission makes room, the claim spends |
| `claim(n)` taking k tasks of one bucket | k, one `tat` update per task under the lock the first took |

**What the Done-when counts:** attempts whose start (`attempts.started_at`, the claim's `v_at`)
falls in the 10 minutes, over every task of the limit. "Holds within 1%": with demand above the
rate throughout, the count is at most `600·N + burst` (never more: the bound) and at least
`0.99 · 600·N` (the rate is used, not wasted). A per-second histogram is reported beside it.

**Alternatives.**
- *Spend at admission* (reserve a token for each admitted task): a task admitted and then refused
  a slot, cancelled or claimed late would have spent a token without a start, so the rate is
  under-used; and E09 says the start is what is limited.
- *Reservations*: park the task as `scheduled` with `run_at` = the time of the token reserved for
  it, and let promotion start it. A precise "waits for the refill time", but tokens are then spent
  at park, a change of rate can't reach reservations, a cancelled task wastes one, and after a
  `tick` outage every overdue reservation starts at once: 60 s of a stopped `tick` is 60·N starts
  in one burst, which an API quota is exactly what must not see.
- *Refund on a quick failure or a release*: the call it protects may already have been made; the
  bucket can't know. A handler that wants refunds puts the rate-limited call in a step or a child of
  its own.
- *Only a run's first attempt spends* (not retries or resumptions): retries are calls to the API
  too. Workflows that sleep often and call the API once put the call in a child task on the
  rate-limited queue.

## 3. A task without a token

**Decision.** It is **held** (T20, `held_by` = the bucket's id), out of the ready structure, exactly
as flow control holds tasks for slots, and **admitted** (T21) when the bucket has room: room is
`tokens(now)` minus the tasks the bucket admitted that no claim has taken yet (`tasks_admitted`),
so the rate is spent at the claim and admission never over-commits it. Three paths admit, and a
fourth keeps a task from overtaking the held ones:

1. **The `flow` job at the bucket's due time.** A bucket that holds tasks has `held_due`, the time
   its next admission is worth making, in a partial index (`flow_rates_due (held_due) where
   held_due is not null`). The job takes up to 100 due buckets a call in due order, each `FOR NO KEY
   UPDATE SKIP LOCKED`, admits up to its room (oldest held first, the 500-row batch shared with the
   slots' admission), and sets `held_due` to the next admission time, or NULL when no task of it is
   held any longer. Its `next_due_at` folds `min(held_due)`, one index-head probe, so unlike a slot
   hold, a rate hold has a due time, and the SDK's idle loop (`min(poll, max(10 ms, due_in_ms))`)
   ticks when it falls due.
2. **The claim that spends a token.** Holding the bucket's lock, a claim that takes a token of a
   bucket with `held_due` set admits the room left after its take (at most 100 a claim). Under
   sustained demand that keeps the pipeline full without `tick`: each take admits what accrued since
   the last one.
3. **The `flow` job's existing visit** of the limits that hold tasks (100 a call, round-robin over
   `tasks_held`), which now also visits buckets: the backstop for a task held while `held_due` was
   being cleared (below). A visited bucket with room admits; one with held tasks and no `held_due`
   gets one.
4. **No overtaking.** A claim that finds `held_due` set parks a task the bucket didn't admit
   (`held_by` isn't the bucket's id) instead of spending a token on it, so new or retried work queues behind the held
   tasks in claim order.

**The next admission time** is when the bucket will hold `q` tokens beyond those it admitted,
`q = least(burst, greatest(1, ceil(100 ms / T)))`: the time of the next token for slow rates, and
for fast ones the time of a 100 ms batch, so a bucket costs the `flow` job at most about 10 visits a
second, whatever its rate. Tokens keep accruing meanwhile (up to the burst), so nothing is lost as
long as `burst ≥ q`; a burst smaller than a tenth of a second's rate is refilled through path 2
under load, and through `tick`'s 10 ms floor when idle.

**`held_due` and stranding.** Writes of `held_due` happen under the bucket's lock: a parking claim
writes the row every time (`held_due = coalesce(held_due, v_due)`, a HOT update when it doesn't
change), and the job sets or clears it. A claim parks only holding the lock, so a park either
committed before the job locked the bucket (the job's next statement sees its task held) or locks
after the job committed (it sees `held_due` NULL and sets it): a claim's park is never stranded.
**Enqueue (T01)** holds a new task at once when the bucket it is under shows `held_due` set (a
plain read, no lock: a producer's transaction never holds a bucket, which every claim of it would
skip for as long as the application's transaction lasts), and leaves it `ready` otherwise, for the
claim to take or park. A producer that holds a task while the job clears `held_due` (it saw no held
task, the producer's being uncommitted) leaves it held with no due time: path 3 finds it within one
round of the visit, the next `tick` while at most 100 limits hold tasks, the slots' existing
`NeverStranded` bound.

**A million tasks behind an empty bucket cost claims nothing:** they are in `tasks_held`, not
`tasks_ready`; a claim's probes never see them; the job reads one index head for the due time and,
when due, `q` held tasks by index order. What a task costs once is its park: one claim iteration
when it became ready while the bucket held nothing (a burst enqueued into a fresh key), as for
slots.

**A bucket locked by another claim** (it is taking a token and hasn't committed) leaves the task
`ready`: a head not taken, as a key limit being made does. Not held: the bucket may have tokens.
Under contention a claim so passes over the admitted heads of a busy bucket (at most its room, which
is what is ready of it) and moves on.

**Alternatives.**
- *Reservations as `scheduled` tasks*: section 2, rejected (the catch-up burst).
- *Leave it ready* and let claims retry it: every claim would re-read every rate-limited head, the
  cost E04 forbids; a million tasks behind an empty bucket would cost each claim 100 heads.
- *Promote held tasks at the refill time by `run_at`*: a held task's `run_at` would order the
  index, but a task's due time changes with every take, and a million held tasks would carry a
  million stale due times; one per bucket is what matters.
- *Only `tick` admits* (no path 2): admissions at `tick`'s pace, a batch per visit; with workers busy
  the SDK ticks once a second, so a bucket whose burst is under a second's rate would lose tokens.
- *Enqueue locks the bucket to hold* (no stranding window): a producer's transaction would hold the
  bucket row against every claim for as long as it ran.

## 4. Isolation and the Snapshots rule

**Decision.** The bucket row is the witness of every decision on it (contract section 3): every
take, park and admission locks it `FOR NO KEY UPDATE SKIP LOCKED` and decides from the version the
lock returns, and every one of them writes it.

- **READ COMMITTED.** The lock returns the row's latest committed version (a lock that follows an
  update chain returns the new version); the claim decides from it and writes `tat` by id in a
  statement of its own, under the lock it holds, so no take can come between. Two claims can't
  both decide from one `tat`: the second skips the row (head not taken) until the first commits.
- **REPEATABLE READ and SERIALIZABLE.** Locking a row updated since the snapshot raises `40001`, so
  a take never decides from a stale `tat`. Every take writes the row, so on a busy bucket nearly
  every claim at these levels raises `40001` and is retried: correct, and slow. SDKs claim at READ
  COMMITTED (section 3), so only claims made inside an application's transaction at a stronger
  level pay; the contract says so. No `25000`: a claim at RR is right, only retried.
- **The `flow` job** locks the bucket the same way (rule (c): qualified by the locked version) and
  reads the held tasks in a later statement; under REPEATABLE READ a park committed after its
  snapshot wrote the bucket row (a park always writes it), so the job's lock raises `40001` and
  `tick` reruns with a fresh snapshot instead of clearing `held_due` beside a held task.
- **Enqueue** reads `held_due` without a lock (section 3): a hint for ordering, never a decision a
  guarantee rests on; its race is path 3's.
- **`put_queue`** writes only the queue's row (settings), which claims read when they start, as
  section 3 says of `paused`. It never touches a bucket, so no worker call waits for it and it
  needs no restriction at any level.
- **Making a key's bucket.** The first claim under a key's rate inserts its row with the key's
  advisory lock taken exclusively without waiting (`flow_new_key`'s, `(RIPS, hashtext(queue ||
  E'\n' || key))`; the queue's own bucket uses `hashtext(queue || E'\n')`, no key being empty), so
  one transaction at a time inserts it and an insert never waits on another's unique-index entry; a
  claim that can't take the lock leaves the task ready. Under RR an insert that conflicts with a
  row committed after the snapshot raises `40001` (contract section 3's conflict mechanism).
- **MultiXacts.** Nothing share-locks a bucket: claims and the job take `FOR NO KEY UPDATE`, which
  conflict with each other and so never coexist, and no foreign key points at it. A bucket makes no
  MultiXact.
- **HOT.** `tat` isn't indexed and the row is narrow (`fillfactor = 50`), so a take is a HOT update;
  only `held_due` is indexed, and it changes at most twice per hold episode (set, cleared) plus once
  per job visit.

**Alternatives.**
- *`FOR SHARE` plus a write elsewhere*: share locks make MultiXacts, and two takes must exclude each
  other anyway.
- *A plain `UPDATE ... SET tat = ... WHERE tat − now ≤ (burst − 1)·T RETURNING`* in one statement:
  an `UPDATE` waits for the row lock, and claims never wait (section 7).
- *Refusing RR/SER with `25000`*, as `put_queue`'s per-key change does: a take is right at every
  level, only slower; refusing would break claims made inside applications' transactions.
- *An advisory lock per bucket* instead of the row lock: it orders transactions but leaves a stale
  snapshot as it was (section 3), so RR would still need the row's `40001`.
