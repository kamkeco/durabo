# Rate limits

Design for E09's last scope line, "**Rate limits** per key: token buckets on the database clock,
refilled lazily. A task without a token waits for the refill time, rather than being retried", and
its Done-when "A limit of N per second holds within 1% over 10 minutes across 8 workers". Being
built in section 11's three rounds: round 1 (`sql/ripresa/780_flow_rates.sql`: the bucket, the take
in the claim, the park, `rate_admitted`, joint admission) and round 2 (holding and admission:
`held_due`, the four paths, enqueue's hold, removing a rate; `760_flow_tick.sql`, `755_flow_claim.sql`;
section 3's "Round 2's build" says where it differs) are on `ws/flow-rates`; visibility (round 3)
is not built yet. Model-checked by `specs/FlowRates.tla` and, for two buckets,
`specs/FlowRatesJoint.tla`; decided in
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
- **The bucket.** `tat` is `numeric` microseconds since the epoch, and so is the emission interval
  `T`. The bucket's state is its **debt** at time `t` (the fence time, `numeric` µs),
  `d = tat − t`, which may be any size: negative (idle), or above `burst·T` after a setting change
  or a backward clock step (below). Every comparison and every `tat` is `numeric`; nothing is cast
  to a bounded type before the clamp.
  - **A start at `t` is allowed** when `d ≤ (burst − 1)·T` (a product and a comparison, both exact
    in `numeric`), and sets `tat = greatest(tat, t) + T`. Nothing refills it: the refill is the
    arithmetic, done by the next reader, so an idle bucket costs nothing and a new one is full
    (`tat` = its creation time).
  - **Available tokens** (room, `flow_status`, `explain`, the gauge) are the debt's count clamped
    to `0..burst` before any conversion: `burst` when `d ≤ 0`, else
    `greatest(0, burst − c)` with `c = div(d, T) + (mod(d, T) > 0)::int` (`ceil(d / T)` from
    `numeric`'s exact integer quotient and remainder, not from a rounded quotient), and only then
    `::int` (it is in `0..1,000,000`). A debt above `burst·T` is 0 tokens, never a negative
    count, and the debt itself (`tat`) is kept as it is. The prototype's
    `burst − ceil(d / T)::int` (`proto.sql`) overflows on legal settings and goes negative after
    a clock step back (Astra's S2: `22003` at 1 a day raised to 1,000,000 a ms, and −1); it is not
    copied into the build.
  - **Rounding.** `numeric` is finite precision: a division is rounded (PostgreSQL gives 3 a
    second as 333,333.333333333333 µs, rounded down). So `T` is computed once per claim with
    integer operations and rounded **up** at 12 decimals, with no division after the ceiling:
    `T = (div(I·10¹², L) + (mod(I·10¹², L) > 0)::int) * 0.000000000001` for
    `I = rate_interval_ms · 1000` and `L = rate_limit`, the factor the exact `numeric` literal
    10⁻¹² (scale 12), so the product is the integer ceiling at scale 12, exactly (a product's scale
    is the sum of its factors'). Round 2 divided the ceiling by the integer 10¹², and a division
    rounds again at a scale PostgreSQL picks from its arguments: 13 a day gave
    6,646,153,846.15384615 (scale 8, rounded down), whose 13 multiples are
    86,399,999,999.99999995, below the day, and Astra's witness at 430 a day, burst 2, fits one
    start more than the exact bound in a window ending in year 3329 (Astra's B3). With the product,
    13 a day is 6,646,153,846.153846153847 and 430 a day 200,930,232.558139534884 (`L·T − I`
    0.000000000011 and 0.000000000120), 3 a second 333,333.333333333334 (three of them
    1,000,000.000000000002): **`L·T ≥ I` exactly for every setting**, since `T·10¹²` is the integer
    ceiling of `I·10¹²/L`, so every take adds at least the exact interval, the bound below holds
    for the exact rate, and the rate lost is under 10⁻¹² µs a start (`L·T − I < L·10⁻¹²`, at most
    10⁻⁶ µs an interval). Additions, subtractions, products and `div`/`mod` are exact; the only
    rounding is `T`'s ceiling, upward. The build writes `T` only this way (no `/` anywhere in it,
    no cast to a bounded `numeric(p, s)`, which would round the rounded quotient). A
    `timestamptz` `tat` rounded to the microsecond would instead drift 0.5 µs a start (0.5% at
    10,000 a second). Magnitudes stay small for `numeric`: `tat` is at most about
    `now + 10⁶ · 8.64·10¹⁰` µs (a full burst at one a day), 17 digits.
  - **`next_token_at`** (visibility, and the due time's base) is `t + (d − (burst − 1)·T)` when
    no token is available, converted to `timestamptz` rounded **up** to the microsecond (never
    before the token), at most one old burst's time ahead (about 2,700 years at the extremes, inside
    `timestamptz`'s range); NULL when a token is available.
- **What it guarantees.** For takes serialised by the bucket's row lock (section 4), in any window
  `[a, b]` of the clock the starts number at most `(b − a)/T + burst`, whatever order the takes'
  timestamps come in (proof in section 7). Over 10 minutes at N a second with the default burst N,
  that is at most `600·N + N` starts: 0.17% over, inside the Done-when's 1%.
- **Settings are read when the claim starts**, from the queue's row, as `paused`, `retention_ms`
  and the defaults are (contract section 3): they aren't copied into the per-key buckets, so
  `put_queue` never touches a bucket row, needs no flow lock for them, and changes them at every
  isolation level (no `25000`, unlike `max_running_per_key`). A change applies to claims that start
  after it commits. The bucket's `tat` is kept across a change and read with the new `T` and
  burst, clamped as above: a lowered rate or burst finds the bucket at most full (a burst of the
  new size, never more); a raised rate may find it over-spent (a debt above the new `burst·T`: 0
  tokens, not a negative count) and waits at most one old burst's time, `old burst × old T`, the
  transient. **A backward clock step** (a fence time below an earlier take's) makes `d` larger
  without changing `tat`: the bucket shows fewer tokens, clamped at 0, until the clock passes the
  old times again: it delays starts and never mints more (section 7's proof holds for any
  timestamps in lock order). **The bound across a change** is not one unchanged bound: a window
  that spans changes is bounded by the sum of each settings regime's bound over its part,
  `(bᵢ − aᵢ)/Tᵢ + burstᵢ`, because a change may start a new burst at once (a raised burst, or a
  raised rate that adds shards, each new shard starting full: section 5).
- **A task under both a slot limit and a rate limit** runs only with a slot of each slot limit and
  a token of each rate limit. The claim checks the slot limits first (the queue's own, then its
  key's), then the rate buckets in lock order (the queue's own, then its key's: section 3a), and
  changes nothing until every one has said yes: a refusal parks the task as held by the first limit
  that stopped it, and no token is spent and no slot moved (slots the claim locked stay as they are
  until it commits, as today). Slots first, because a slot refusal waits for an event (a free) and
  needn't touch the bucket row, which is the contended one; and the take is the claim's last step
  before the transition, so the bucket row is locked for the shortest time, from the take to the
  commit. Under two rate limits a held task is admitted by both at once (section 3a): round 1's
  admission by one bucket let tasks circulate between the two forever (Astra's B1).

**Alternatives.**
- *A counter and a refill time* (`tokens numeric, refilled_at`), the textbook bucket: two columns,
  a fractional token count, and the same algebra. GCRA keeps one value, and its "next token at" is
  `tat − (burst − 1)·T` directly, which `explain` and the `flow` job's due time need.
- *Token rows* like the slots' (`burst` rows per bucket, each usable again `burst·T` after it was
  spent, taken `SKIP LOCKED`): claims would spread over them instead of meeting on one row. But it
  costs `burst` rows a bucket (a million for a large one), an indexed `ready_at` updated by every
  start (no HOT), and rows recycle from when they were spent, not when they were due, so a claim
  `δ` late loses `δ/(burst·T)` of the rate (0.5% at 5 ms on a 1 s cycle) unless they keep their
  schedule, which then breaks the sliding window. Section 5 measures whether one row is enough: it
  isn't above a few hundred starts a second, so a fast bucket is split into at most 8 GCRA shards,
  each still one value, which spreads claims as token rows would at 8 rows instead of `burst`.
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

**Which clock.** The brief names `ripresa.now()`; the take uses `fence_now()` sampled after the
task's lock instead, the claim's `v_at`, because ADR 0003 reserves `ripresa.now()` (the statement's
start) for selecting work, and a decision recorded with a transition takes the fence time. It is
also the time the attempt records, so the bound is stated, and tested, on `attempts.started_at`.
Either is safe: an earlier time than the true one only makes a take stricter (section 7's proof
holds for any timestamps in lock order).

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
as flow control holds tasks for slots, and **admitted** (T21) when every bucket it is under has
room: a bucket's room is its available tokens (section 1, clamped: section 1's S2 note) minus the
rate-admitted tasks under it that no claim has taken yet, so the rate is spent at the claim and
admission never over-commits it. Admission under two buckets is joint (section 3a). Four paths
admit (1, 2, 3 and 5), and path 4 keeps a task from overtaking the held ones:

1. **The `flow` job at the bucket's due time.** A bucket that holds tasks has `held_due`, the time
   its next admission is worth making, in a partial index (`flow_rates_due (held_due, id) where
   held_due is not null`). The job takes up to 100 due buckets a call in due order, round robin from
   the position the previous call reached (`flow_sweep.rates_due_after_*`, wrapping once to the
   first; round 3, Astra R3), each read as one unlocked index entry and then locked by id `FOR NO KEY
   UPDATE SKIP LOCKED` (one another transaction holds costs its probe, 1, and is passed over until
   the next round), admits up to its room (oldest held first, the 500-row batch shared with the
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
   being cleared (below). A visited bucket with held tasks and no `held_due` admits up to its room
   and gets one; a bucket with a `held_due` is path 1's (round 2b, Astra6: see "Progress" below).
4. **No overtaking.** A claim that finds `held_due` set on one of the task's buckets parks a task
   its rate buckets didn't admit (`rate_admitted` false, section 3a) instead of spending a token on
   it, so new or retried work queues behind the held tasks in claim order. It applies to that case
   only: a task the rate buckets admitted is never parked by a bucket's no-overtaking, only by a
   bucket without a token (section 3a says where this matters).
5. **The claim's own admission** (round 2b, Astra6's cadence finding; `flow_rate_claim_due`). A
   claim that has slots left after its walk admits, jointly, up to that many held tasks of its
   queue's buckets whose `held_due` has come (the queue's first 10 due buckets, read in due order
   from the partial index `flow_rates_queue_due (queue, held_due)` without a lock, then each shard 0
   locked by id `FOR NO KEY UPDATE SKIP LOCKED` as path 1 locks it, each admission path 1's: at most
   10 index entries and 10 lock probes, however many of the queue's buckets are due or busy; a busy
   one is left to the job), then walks once more and takes them, each spending its token
   at its start like every start. After the walk, not before: a ready task the walk reaches first is
   parked by path 4, never left to take the token of an older held task admitted beside it. A queue
   with a rate and no due bucket costs its claims one index probe.

**The next admission time** is when the bucket will hold `q` tokens beyond those it admitted,
`q = least(burst, greatest(1, ceil(100 ms / T)))`: the time of the next token for slow rates, and
for fast ones the time of a 100 ms batch, so a bucket costs the `flow` job at most about 10 visits a
second, whatever its rate. Tokens keep accruing meanwhile (up to the burst), so nothing is lost as
long as `burst ≥ q`; a burst smaller than a tenth of a second's rate is refilled through path 2
under load, and through `tick`'s 10 ms floor when idle. (Round 2b: path 2 alone can't refill a
burst whose every token is reserved, so a claim that consumes a reservation brings `held_due`
forward to the bucket's next token, and path 5 lets the claim at that time admit and start the
next held task itself; the build note "A claim refreshes the due time" below says how.)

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
round of the visit, the slots' existing `NeverStranded` bound, now qualified by the work (round 10,
*Live limits' frontier* in section 3): the next `tick` while at most 100 limits hold tasks and no
limit holds more than a window of locked or deferred tasks ahead of it.

**A million tasks behind an empty bucket cost claims nothing:** they are in `tasks_held`, not
`tasks_ready`; a claim's probes never see them; the job reads one index head for the due time and,
when due, `q` held tasks by index order. What a task costs once is its park: one claim iteration
when it became ready while the bucket held nothing (a burst enqueued into a fresh key), as for
slots.

**A bucket locked by another claim** (it is taking a token and hasn't committed) leaves the task
`ready`: a head not taken, as a key limit being made does. Not held: the bucket may have tokens.
Under contention a claim so passes over the admitted heads of a busy bucket (at most its room, which
is what is ready of it) and moves on.

**Removing a rate** (`put_queue` with `rate_limit` or `rate_limit_per_key` null) writes only the
queue's row (section 1). The `flow` job retires the buckets the settings no longer name, in its
batches, and **releases every task a bucket holds before the bucket goes**:
1. It locks all the bucket's shards `FOR NO KEY UPDATE SKIP LOCKED` (shard 0 first); if any is
   locked (a claim taking), it leaves the bucket for its next call, so it never waits. In the same
   statement it reads the queue's settings as committed then (READ COMMITTED; the job runs at it):
   a rate set again (re-enabled) leaves the bucket live, `tat` kept, as any change of settings.
2. Otherwise it releases up to 500 held tasks of the bucket, oldest first from where its last
   release stopped (round 5, below): a task under another
   bucket still set **moves** to it (section 3a's move: `held_by` := it, its `held_due` set under its
   shard 0's lock); one under no bucket becomes `ready` with `held_by` NULL, and its claim applies
   whatever limits then exist. `rate_admitted` stays as it is: it is still counted by the remaining
   buckets, and its claim clears it.
3. When it finds no task held by the bucket, it deletes the bucket's rows, still holding them all,
   in the same transaction. Until then the bucket keeps its rows, so nothing is held by a missing
   bucket on the job's account.

- **Late holds.** A claim parks only holding shard 0, so none parks on a deleted bucket: once the
  delete commits, its lock finds no row and it leaves the head ready (as for a bucket being made).
  Enqueue holds by a plain read of `held_due`, in a transaction that may still see the old
  settings, so it can commit a task held by the deleted bucket's id after step 3. Path 3's visit,
  which walks `held_by` values round-robin, treats a `held_by` that names neither a bucket nor a
  slot limit as released and applies step 2 to its tasks (slice 5's visit already re-points tasks
  of a removed slot limit, `760_flow_tick.sql`), within one round of the visit: the slots'
  `NeverStranded` bound. Under a queue with no rate left, step 2 has no bucket to move a task to,
  and the visit makes the tasks ready through the slots' admission batch, which it fills from a
  bounded window of them (`flow_held_window`, round 6, below) that shares step 2's position.
- **Concurrent re-enable.** A `put_queue` that sets the rate again commits before step 1's
  statement (the bucket stays) or after it: then the bucket the new setting would have reused is
  retired, and the first claim under the new setting makes a fresh one, full: re-enabling is a
  change of settings, which may start a new burst (section 1). A claim with the new settings that
  finds the old bucket's rows locked by the job leaves its head ready, and finds them gone, or
  live, after the job commits.
- Not modelled (`FlowRates` keeps the settings fixed); round 2's tests below execute it.

**Round 2's build** (`e2e/tests/flow/rates-hold.e2e.ts`, `rates-model.e2e.ts`), where it differs
from the text above or fills what it left open, with the reason:
- *How the job finds a removed rate's buckets.* `put_queue` also records the queue in
  `flow_rates_retire` (a row per queue, like `flow_removed` for slot limits), and the job walks those
  queues, 100 examined a call, round robin from the queue after the last one the previous call
  examined (`flow_sweep.rates_retire_after`, round 2b: see "Progress" below; round 5: examined,
  not begun, and once round to where the call started), and 100 key buckets a queue
  by that queue's cursor, deleting the row when no bucket of a removed rate is left. Without it the job would scan every bucket to find the unnamed ones, a cost
  that grows with the buckets on every call; the row is written by `put_queue` alone, never a
  bucket, so it still never waits for a claim. The early exit probes it (six probes, not five).
- *The marker's protocol* (Astra's R2-B2: a removal of the other rate, committed while the job
  retired the first from settings it had read, left the marker unchanged, and the job then deleted
  it: no marker, the now-unnamed key buckets kept, their held tasks held for ever; and the job's
  update or delete of the row waited for an uncommitted removal). The job locks each queue's row
  `FOR UPDATE SKIP LOCKED`, one probe at a time (round 5: the next queue read without a lock, then
  locked by its key, so the probe reads one row however many before it are locked), and reads the
  queue's settings only after the lock
  (READ COMMITTED: a later statement). `put_queue` writes the row on every removal, one it already
  has too (`on conflict do update set after_key = ''`, unconditionally). So a removal committed
  before the lock is in the settings the job reads; one not yet committed holds the row, and the
  job passes it over this call without waiting; one that starts while the job holds the row waits
  for the job's commit and writes it again (re-inserts it if the job deleted it), so the next call
  retires what it removed. Under REPEATABLE READ a row written since the job's snapshot raises
  `40001` at the lock. Cost: a `put_queue` that removes a rate may wait for a running `flow` job's
  transaction, as it waits for claims making key limits; no claim or job waits for it.
- *The due time with shards and admitted tasks.* `held_due = base + (need − 1)·T`, `need =
  least(burst, admitted + q) − tokens`, `base` the earliest time a shard the admitter holds gains a
  token: exact with one shard, the bucket's mean rate with several. With room now (`need ≤ 0`) it is
  now, so a bucket a task moved to admits at the next call; with the burst all admitted (only claims
  make room) or no shard able to gain a token, `at + max(q·T, 100 ms)`. A park's due time counts no
  admitted task (the park reads none): at worst early, one visit more. After its own walk the job
  puts a due time that came out as now 100 ms on: room it kept means a task it couldn't take (locked,
  or another bucket it couldn't lock), and a tick's 10 ms floor would spin on it.
- *A claim refreshes the due time* (Astra's R2-B3). With the burst all admitted the job's due time
  is `at + max(q·T, 100 ms)`, and before round 2b nothing moved it when a claim spent the
  reservation: at 100 a second with burst 1, ticks and claims every 10 ms started 10 a second.
  Path 2 now runs its due computation after its admissions, under the shard 0 lock it holds, with
  the tokens after its take and the admitted count less its own task's (whose start clears it) plus
  what it admitted, and writes `held_due` when that is earlier (a bucket holding tasks only): the
  reservation consumed makes the bucket due at its next token; room it couldn't use is 100 ms on, as
  after the job's walk. So the 100 ms floor stays for unusable room and a burst that no claim
  consumes, and the bucket's next admission follows its tokens while claims take what was admitted.
  A claim writes `held_due` only when this brings it forward (with a burst above `q` a take moves
  the token time and the reservations together, and the due time stays). With a burst under `q`
  the job may so visit a bucket up to once per tick (the 10 ms floor), not about 10 times a second.
  That alone did not reach the rate at the SDKs' cadence (Astra6): a worker ticks, waits the
  `due_in_ms` it returns (`min(poll, max(10 ms, due))`) and then claims, so the job's admission at
  the token's time waited for the claim after the next wait, the burst stayed full meanwhile, and
  at 100 a second with burst 1 it started 10 a second. Path 5 closes the gap: the claim at the
  token's time (the `due_in_ms` the last tick returned, which this refresh set) admits the oldest
  held task and starts it, and the next tick returns the next token's time. `rates-bounds.e2e.ts`
  runs that loop with sql.ts's `TICK`: 95 to 101 starts in a second, every wait 10 ms, the bound
  of every window kept; with ticks and claims every 10 ms too.
- *The work allowance* (Astra's R2-B1: the visit gave each bucket it admitted or released its own
  500, outside the batch, and path 1 charged admissions only, so moves were free; a call whose
  budget had ended changed 1,000 tasks). The job's rate work shares rule (f)'s 500 with the slots'
  admission, counted in units, all charged before they happen: a held task the walk reads, 1 (its
  lock and its write, changed or not); a bucket used, `2·S + 1` (its shards locked, the shards a
  missing bucket's making inserts, and its shard 0's one write: `held_due` or the witness below); a
  bucket path 1 locks and can't use, 1; for retirement, a queue's marker 2 (its probe and its update
  or delete; one another transaction holds, its probe 1), a bucket's shards locked and deleted, its
  release's position written and deleted, 1 each (held back), and the round robin's cursor, 1 when it
  moves (held back before each queue is examined; a call that examined none, or came round to where
  it started, writes nothing). The first
  batch is path 1's buckets (a
  bucket probed and locked one at a time, so none is locked uncharged) and then the visit's first
  pass with what is left, whose slot admissions take held tasks up to it; every later pass is a
  batch of 500 after the check of the time budget; retirement is a batch of its own while the
  budget lasts and otherwise has what the last batch left and held back for it (below). A bucket the allowance cuts with tasks
  left is due now (path 1 goes on with it at the next call, `more`); a release it cuts is visited
  again from the same `held_by`. A bucket's walk that its row limit or the allowance cuts records
  the last task it read (shard 0's `held_after_*`, claim order) and the next walk starts after it;
  one that reaches the last task, or stops for room or `p_max`, starts the next from the first. So
  tasks another transaction holds (passed over `SKIP LOCKED`) never keep the walk from the tasks
  behind them however many they are (Astra R3: 400 of 601 held tasks locked kept the other 201
  held call after call, path 1's walk reading only locked ones), and a walk that reached the last
  task with room it couldn't use is 100 ms on: a bucket whose tasks are all locked is walked round
  once, then backs off, not a spin. The slots' deferred rows due again (rule d) don't have a batch
  of their own: they share the first batch with path 1 and the visit (pass 0, below).
- *Pass 0: the deferred rows due again* (rounds 8 and 9; contract section 8, rules c, d, f and g).
  Before round 8 they took a batch beside the first, 500 tasks and 500 deferrals' deletes on top of
  it. Now, while one is due (`tick_deferrals_due`'s head, at most 251 entries counted), `dhold` is
  held back from path 1 for them, and pass 0 has what path 1 left less the visit's 99. It charges
  before it chooses, up to `2·n + 2` for `n` deferrals read (`dhold` at most 50): a task gone, its
  deferral's delete (`tick_deferred_due`'s); one taken, its transition or quarantine and its
  deferral's delete, or a failure's report and its deferral's update, 2; one whose task isn't held
  any more, its deferral's delete, 1; one another transaction holds, skipped, counted as `locked`
  (rule c) and tried again in a second (its deferral's update, 1, reason `locked`), as `tick_failed`
  does, so locked rows never hold the ones behind them; and 2 for the halving's bookkeeping
  (`tick_bisections`' delete and write). The rest wait for the next calls (`more`). Its tasks are
  locked by id with their state tested in a scalar subquery, on the version locked: beside
  `id = any`, a plain `state = 'held'` made `tasks_listed` a candidate, which statistics taken
  before any hold cost as empty, and its scan walked every held entry and sorted them (rule g).
  *A halving the budget cut short* goes on where it stopped (rule d), however large (a visit's
  batch, up to 499 rows). `tick_batch` goes on with one only when its batch holds every row of it,
  so while the job's halving has every row due and held, pass 0's batch is that halving alone,
  all its rows, which it selects without writing; `tick_batch` halves it at once and runs its left
  half first. What the batch will commit is what it runs, so `dhold` is that first part: 2 a row and
  the 2 of the bookkeeping, up to 250 (path 1 keeping at least 46, more than its largest step), not
  2 for every row of the halving. Each slice is paid as it is about to run (its halves, should it
  raise, are paid with it); one the allowance can't pay is cut to the rows it can, the rest a slice
  of its own. When the allowance is spent, or the scopes are (as `tick_next` stops), the batch
  stops as the time budget does: what is left of the slice that raised last is the job's halving
  again, its rows keeping their deferrals, all due (not written again as `tick_next`'s `suspect`
  deferral would, one more write a row); the next call goes on with it. So each call runs at least
  one part of the halving, every batch stays within 500, and a halving of 498 behind 4 hot buckets
  shrinks 498, 374, 250, 126, 63, …, 1 at one scope a call (`rates-bounds.e2e.ts`, R9: 13 scopes in
  all; round 8 cut it to 124 rows that ran whole and dropped the halving, 26; round 7 ran the 249
  of its first part and re-deferred the other 249 beside path 1, 1,133 writes in the batch). A
  halving one of whose rows is gone, not held or another transaction's can't go on (`tick_batch`
  drops it), and its rows are taken as other deferred rows; so is a halving the visit's own batch
  replaces in the same call (`tick_next` writes the job's one halving). Rule (d) holds whole: every
  deferred row is due again and taken, a bad one costs about one halving's scopes. The charge counts
  every row the batch writes and commits; rule (f)'s only exemption is the trigger's metric deltas.
  A slice that raises writes nothing that commits: its attempts roll back with its subtransaction
  (`pg_stat_xact` still counts them, so a ledger from it is at least what commits).
- *Live limits' frontier* (round 10; the coordinator's decision of 2026-11-10, after Astra showed
  that "the next tick while at most 100 limits hold tasks" can't hold beside rules d, f and g). The
  visit of a live slot limit with room took its held tasks with `limit room … skip locked`, which
  read past every locked one, uncharged (2,000 locked: 2,000 rows read for one admission). Now
  `flow_limit_window` takes them: the limit's first 10 in claim order every visit (the head), then on
  from the position the last visit saved in `flow_rates_release` (the limit's id; bucket ids come
  from the same sequence, so the two never meet), at most the allowance left less one, and 500, in
  all; each read by its `tasks_held` entry without a lock, locked by id `FOR NO KEY UPDATE SKIP
  LOCKED`, its predicates tested on the version locked, and charged 1 whether taken, locked or
  deferred, at most the room taken; the position's write or delete 1. A look-ahead deletes the
  position when the frontier reaches the last task, and the release sweep deletes one whose limit
  holds no task any more. A window the allowance cut with nothing taken, as its pass's first limit,
  is passed over until the next round with its frontier kept, as the late-hold window is. What
  weakens, and only this: the order, for a task behind the head and before the frontier that becomes
  takeable after the frontier passed it (another transaction lets it go, or it is held with a claim
  rank before the frontier): it waits at most one round of the frontier; and the stranded-task
  bound, which is in visits of its limit, `⌈held / (window − 10)⌉`, not the next tick. The shared
  500 a batch stays; `FlowSlots!NeverStranded` holds (every held task is examined within those
  visits). `live-frontier.e2e.ts`: 2,000 locked ahead of a free one, at most 500 rows read a call
  and the free one admitted within 10 calls; 601 with the oldest 500 locked, the oldest free one
  admitted within 4; the head takes the oldest first once they are free; a task let go behind the
  head after the frontier passed it is admitted within one round.
- *The flow job's other windows* (round 10, the same decision). Four more of the flow job's reads
  took rows with `limit n … for update skip locked`, which read past every row another transaction
  held, uncharged. Each is now a charged, resumable window: a row is read by its primary key or
  index entry without a lock, then locked by its key `FOR UPDATE SKIP LOCKED`, and charged 1 whether
  taken or held; a window keeps its position, and one that reaches the last row starts over from
  the first next time, so a locked prefix never keeps the rows behind it.
  - *Paying debts* (`flow_pay_debts`): a limit's tokens, then its owed rows, through
    `flow_slot_window` (scans 1 and 2 in `ripresa.flow_windows`, by limit), within 1,000 units a
    call (a row examined 1, so at most 500 debts paid), locking no more tokens than it counts debts.
  - *Sweeping removed limits* (`flow_sweep_removed`): their tokens and owed rows through the same
    window (scans 3 and 4), at most 500 rows a call with the holders it looks at; a window cut with
    nothing deleted is passed over until the next round, and the windows' rows go with the removed
    limit.
  - *Folding admission counts* (`flow_fold_counts`): at most 1,000 count rows examined a call,
    locked or not; a call the 1,000 cut saves its queue and last row
    (`flow_sweep.fold_row_queue`/`fold_row_after`), the next goes on after it, and `o_more` makes
    `tick` due again at once (rule e).
  - *Establishing admission counts* (`flow_establish_run`): a step of at most 10 passes a call, round
    robin from the last pass row examined (`flow_sweep.establish_after_at`/`_queue`), at most 100
    examined, locked or not.
  Every window is within the job's budget (rules d and f) and plans as key probes (rule g); the
  idle job's probes of `flow_counts` and `flow_establish` read the head of their primary key. `flow-windows.e2e.ts`: for each window, a
  locked prefix larger than a call's bound ahead of free rows, the rows read a call within the bound
  and the free rows reached within a few calls; and the position resumed, then reset at the end.
- *Progress* (Astra6, contract section 8(d): with path 1 using the whole first batch call after
  call and every budget spent, a bucket with no due time, a late hold and a removed rate's tasks
  were never reached; and the retirement restarted at its first queue every call, so 59 queues
  each with one shard held by another transaction, at 9 units each, used every call's allowance
  ahead of the 60th). No path's share depends on spare time any more. In every batch, path 1 gets
  at most `500 − 100 − hold − shold − dhold`, the visit at least 100 (its cursor's unit among
  them), and while a removal waits (`flow_rates_retire` not empty) `hold = 100` is held back for
  the retirement, which with the time budget spent gets what the batch left plus it; while a release
  position is left, `shold = 4` for their sweep (round 7), which gets what the retirement's batch
  left plus it, the time read again between the two (round 8); and while deferred rows are due,
  `dhold` for pass 0 (above: at most 50, or a halving's first part up to 250): still at most 500 a
  batch, and path 1 keeps at least 46. The largest single
  step is 35 (a task under two 8-shard buckets: `2·(2·8+1) + 1`) and a removal's first at most 38
  (marker 2, 8 shards locked, a task moved for `1 + 17`, its position written and deleted, 8 shards
  deleted), so each path moves at
  least one task, bucket or marker every call. And within each path the order is fair: path 1
  takes due buckets oldest due first, and one it cuts is due at the call's time, behind those
  already due, so a due bucket is reached within as many calls as there are due buckets ahead of
  it, and goes on from the position it reached, so due buckets other transactions hold cost one
  probe each a round and never keep the ones after them waiting (Astra R3: a `LIMIT 1 … SKIP
  LOCKED` scan read past every locked one, uncharged, every call); the visit leaves buckets with a
  `held_due` to path 1 (a hot one would otherwise hold its
  cursor), passes over a released `held_by` whose every task it read is locked when it had a whole
  allowance for it, and goes on from a limit it cut only after moving something or for lack of
  allowance (then as the next call's first limit); the retirement goes round its queues, so a
  queue is begun within `⌈queues · 10 / 100⌉` calls when each costs its marker and 8 shard probes,
  and within `⌈queues / 100⌉` when their markers are held.
  A bucket with no due time, a late hold and a removed rate's held task are each reached within one
  round of the visit or the retirement, measured in calls by the work ahead of them, not by spare
  time (`rates-bounds.e2e.ts`: the first call with 12 hot buckets due; the 60th queue within 3).
- *Round 5: a removal's release and the retirement's markers* (Astra's review of round 4, contract
  section 8(d)). Step 2 read the oldest 500 held tasks every call, so with the oldest 500 of 601
  locked by another transaction the other 101 stayed held after the rate's removal, call after call
  (each read 500, released none, and was reported not cut); and the retirement found its next queue
  with `LIMIT 1 … FOR UPDATE SKIP LOCKED`, reading past every marker another transaction held,
  uncharged (100 → 2,000 held: 297 → 4,114 buffers a tick, `o_work` 0). Now step 2 keeps a position
  per `held_by` (`flow_rates_release`: the last task a walk its row limit or allowance cut read; a
  task another transaction holds is read, charged 1 and passed; a walk that reaches the last task
  deletes it, so the next starts from the first), for a bucket being retired and a late hold's id
  alike (no bucket row to keep it on), deleted with the bucket. And the retirement reads its next
  queue without a lock and then locks that row by key, charging the probe either way, at most 100 a
  call, its cursor the last queue examined: markers other transactions hold cost a call one probe
  each, and never keep the ones after them waiting (`rates-bounds.e2e.ts`: the 101 within 3 calls,
  the late hold's within 4, the free marker after 2,000 held at the 21st call). A call that started
  at the markers' end used to stop at the first queue after its wrap; it now goes round to where it
  started. The existence tests on `flow_rates_retire`, and path 1's test for a due bucket, read the
  index's head in its order (an existence test every row matches could be planned as a sequential
  scan). The cost guards on paths 1 and 5 are structural (from the actual plans: path 5 one
  candidate statement reading 10 `flow_rates_queue_due` entries and 10 exact-id probes; path 1 100
  candidates and 100 probes; nothing filtered) plus 1.2× on buffers less one page per B-tree level
  for each descent: measured 47 → 58 (normalized 47 → 47) and 609 → 810 (609 → 610) between 100 and
  2,000 locked buckets, where both indexes gain their first level above the leaves. Round 5 left
  open a late hold's position whose remaining tasks all leave held another way: round 7, below.
- *Round 6: a late hold under a queue with no rate* (bg-25's review of round 5, contract section
  8(d)). The visit selected such an id's tasks for its admission batch with
  `LIMIT room … FOR NO KEY UPDATE SKIP LOCKED`, which read past every task another transaction held,
  uncharged, every call (2,000 locked: 2,000 rows read a tick). Now it takes a window
  (`flow_held_window`): at most the allowance left less one, and 500, tasks after the id's release
  position (the same `flow_rates_release` row and claim order as step 2), read without a lock, each
  then locked by id `FOR NO KEY UPDATE SKIP LOCKED` with `state` and `held_by` checked on the
  version locked, and each examined charged 1 whether locked, deferred (the job's backoff, unless
  its deferrals are cleared) or taken; the position's write or delete is 1, held back. The tasks it
  takes go through the slots' admission batch unchanged (its subtransactions, errors and
  deferrals). A window with a task after its last (one index entry more read) records the last it
  examined, and the visit goes on from the id as step 2's cut does; one that reaches the last task
  deletes the position. So a tick reads at most one window of them (2,000 locked: at most 500
  rows), and the tasks behind a locked prefix are reached within a few calls
  (`rates-bounds.e2e.ts`: 601 with the oldest 500 locked, the 101 within 3).
- *Round 7: a release position's whole life* (round 6's follow-up). A position outlived its tasks
  two ways: step 2's walk had no look-ahead, so one whose row limit was exactly the tasks left
  recorded a position after the last (an exact cut), and a cut walk or window's id whose remaining
  tasks all then left held another way (a cancellation, a deadline, an admission by id) was never
  visited again, the visit walking only the `held_by` of held tasks; and the job's idle exit didn't
  look at positions, so with the last held task gone nothing ran. Now step 2 reads one task past
  its row limit as the window does, and the job sweeps the positions (`flow_rates_release_sweep`),
  after the retirement, every call: at most 100 positions a call, round robin
  from the last it examined (`flow_sweep.rates_release_after`, wrapping once to where it started),
  each read without a lock and locked by its key `FOR UPDATE SKIP LOCKED` (1, whoever holds it),
  then one `tasks_held` probe for a held task of its id (1): a position whose id still holds a task
  is a walk's progress and stays; one whose id holds none is deleted (1). The cursor's write, once
  a call when it moved, is 1, held back, and none is examined without room for all four, so a call
  costs at most 301 units. Like the retirement it is a batch of its own while the time budget
  lasts, else what the last batch and the retirement left, with 4 held back from every batch
  (path 1's and the visit's allowances) while a position is left, so it examines one every call
  however spent the budget and the batch that ends the call stays within 500. The idle exit also tests the positions' index head, so a position keeps the job
  running until the sweep deletes it, and then the job is idle again. It makes tick due again now
  only when it deleted positions and left some unexamined; positions another transaction holds,
  or whose ids still hold tasks, cost one or two probes each a round and never keep the ones
  after them, nor make the job spin. A position deleted while its id's late hold is still
  committing only sends that id's next walk from its first task. And every pass of the visit now
  holds back 1 for its cursor's write (`flow_sweep.after_key`, written once a call when it moved)
  before it selects anything: bg32 measured one batch over two late holds' ids (1 and 600) writing
  499 tasks, the second id's position and the cursor moved past the first, 501 rows; now 498, 1 and
  1 (`rates-bounds.e2e.ts`, "R7 (bg32's ledger)", every isolation level; "R7":
  public cancellations at 499 and 600, rated and not, a deadline, three ids at once, beside a
  locked prefix of late holds; the sweep's charges, cursor and locked prefix; 2,000 held
  positions, each call reading 100).
- *Path 2 had not been wired by round 1* (`flow_rate_admit` existed; no claim called it); round 2
  wires it (`flow_rate_claim_admit`). The room it computes adds back the claimed task's own
  admission, which the claim's start clears only after it: otherwise each such claim would admit
  one fewer than the room.
- *No overtaking's park holds shard 0* (`SKIP LOCKED`; one another transaction holds leaves the head
  ready), re-reads `held_due` under that lock and writes it unchanged: the same write witness as any
  park, so the stranding argument holds for it; `held_due` cleared by then means the take goes on.
  The admission flag is read from the task's row only when `held_due` is seen, so a claim on a bucket
  holding nothing pays nothing for it.
- *The visit admits a bucket only when it has no due time*; one with a due time costs a probe of
  `flow_rates` (section 6), and path 1 admits it at its time (round 2b: before it, the visit also
  admitted due buckets, and one that filled every batch held the visit's cursor).
- *An admitted or released task keeps its `run_at`*, as every admission (T21) does, and so its place
  in claim order (coordinator's decision, 2026-11-23, G1b). A held task was ready, so its `run_at` is
  past, and invariant I's "ready only when `run_at <= fence_now()`" holds. Claims park from the head
  of claim order (no overtaking), so what a bucket admits is ahead of any ready task a claim would
  still park: the next claims reach it, FIFO through the bucket. Before G1b an admission set
  `run_at = now`, which put the admitted tasks behind a ready backlog enqueued before the bucket held
  tasks: until claims, 100 a claim, had parked all of it, no admitted task was reached and the tokens
  past the burst were lost (G1: 183 a second of 200 over 30 s with a 9,000-task backlog and 8
  workers; `e2e/tests/flow/admitted-order.e2e.ts`). Moves keep `run_at` too. Not chosen: a separate
  lookup of admitted tasks in every claim, an index probe on every claim of a rate-limited queue.
  What reads `run_at` now counts an admitted task's time held: schedule-to-start, the oldest ready
  task's age, `ready_versions`' `oldest_run_at` and explain's `waiting_ms` (observability.md 2.2,
  2.3, 2.5); `entered_at` is the admission's time.
- *An id that names neither a bucket nor a slot limit* is released by the visit through step 2 when
  its queue has a rate (a late hold), and as slice 5 releases a removed slot limit's tasks (ready, by
  the batch with its per-row error handling) when it has none.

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

## 3a. A task under two rate limits: joint admission

Round 1 let each bucket admit by itself, with one `held_by`, and parked any task a bucket didn't
admit while it held tasks. Under a queue's rate and a key's rate (both holding tasks) a task the
queue's bucket admitted was parked on the key's, and one the key's admitted on the queue's: tasks
circulated between the two lists with both buckets full and no start, for ever (Astra's B1: queue
2/s, key 1/s, burst 1). `FlowRatesJointOneBucket` is that rule, and fails `HeldUnderBothRuns`.

**Decision.** Admission is joint; a held task waits on one bucket, the one that lacked room for it.

- **A task's buckets** are the queue's own (when `rate_limit` is set) and its key's (when
  `rate_limit_per_key` is set and the task has a `concurrency_key`; a keyless task is under the
  queue's only, and under no bucket when the queue has only a per-key rate). **Lock order:** the
  queue's bucket, then the key's; within a bucket, shard 0 first for anything that reads or writes
  `held_due` (section 5). Every lock is `FOR NO KEY UPDATE SKIP LOCKED`, so nothing waits and no
  order can deadlock; the order fixes which bucket a refusal names, and keeps two transactions from
  each holding one of a task's buckets and both giving up.
- **`rate_admitted`** (a new `boolean not null default false` on `tasks`, with a partial index
  `tasks_rate_admitted (queue, flow_key) where rate_admitted and state in ('ready', 'held')`)
  marks a task its rate buckets admitted. A bucket's room counts the rate-admitted tasks under it
  in the admission-bearing states, `ready` (claimable) and `held` (by a slot limit, which keeps
  the marker): the queue's bucket the queue's (an index prefix), the key's those of its key (one
  exact probe), each a bounded count of at most `least(burst, 1000) + 1` rows **of that index**,
  with the index's own predicate in the count's `where`, so a finished, running or waiting row is
  never in the scan and can't use up its limit (not a filter after the bounded scan); a saturated
  count means no room (conservative, as `flow_admit`'s count). One admission so charges every
  bucket the task is under, whichever list it waited in. `held_by` keeps slice 5's meaning: the
  limit a held task waits for, or the slot limit that admitted a ready one.
- **Only a live task holds room** (Astra's B2: round 2 indexed `where rate_admitted` and cleared
  it only at a rate park and a start, so a cancelled admitted task charged its buckets for ever: a
  full burst-1 bucket showed room 0 after `cancel`). The marker is true only in `ready` and `held`,
  enforced by a constraint, `tasks_rate_admitted_live check (not rate_admitted or state in
  ('ready', 'held'))` (as `tasks_cancel_request_whole` enforces a request's fields,
  `410_tick_running.sql`): every writer that moves a task out of those states clears it in the
  same `UPDATE`, and one that forgets fails with `23514` at its first test instead of leaking room.
  The state predicate on the index and the clears are each sufficient for the count; both are
  kept, the clears so that a task coming back to `ready` (resume) never returns admitted, which
  would let admissions exceed the burst (`AdmittedWithinBurst`). A slot hold keeps it
  (`ready` → `held` stays in the set). The writers of `main` (`sql/ripresa`) that can move an
  admitted task out of `ready`/`held`, and what each does:
  - the start, `claim` (`200_claim.sql:261`): clears it (round 2), with `held_by`;
  - the park, `claim` (`200_claim.sql:255`): a rate park clears it, a slot park keeps it (round 2);
  - the claim's deadline failure of a ready head (`200_claim.sql:231`, T18 before a start):
    clears it;
  - `cancel` (`950_admin.sql:176`, ready or held → `cancelled`): clears it;
  - the cascade's `cancel_tasks` (`530_wait_jobs.sql:258`, a child not running → `cancelled`):
    clears it;
  - the `deadlines` job's `deadline_rows` (`420_tick_deadlines.sql:11`, ready or held →
    `failed`): clears it;
  - `quarantine_row` (`400_tick.sql:425`, any state → `quarantined`, T13): clears it;
  - a waiting parent's quarantine for a missing child (`500_waits.sql:315`): its task is
    `waiting`, where the marker is already false (cleared at the start), but the update names no
    state, so it clears it too;
  - excluded by state, no change: `leave_running` (`300_leases.sql:83`), `running`'s moves
    (`410_tick_running.sql:125`) and `continue_as_new` (`520_children.sql:379`) leave `running`,
    whose marker the start cleared; `resume` (`950_admin.sql:225`), promote
    (`405_tick_promote.sql:20`), a wait's resolution (`500_waits.sql:261`, `530_wait_jobs.sql:81`)
    and slice 5's admissions (`750_flow.sql:257`, `760_flow_tick.sql:38`) enter or stay in
    `ready`, from states where it is false or keeping it; retention (`430_tick_retention.sql:149`)
    and purge (`435_purge.sql`) delete finished rows, whose marker is false; `rerun` inserts a
    new row at the default false; `continue_as_new` creates no row: it moves the same `running`
     row to its next run, keeping the marker the claim already cleared (Astra's N1).
  The constraint guards exits from `ready` and `held`, not a change that leaves a task in them: a
  future writer that changes a held or ready task's queue or concurrency key (an administrative
  move, say) moves it out from under the buckets that admitted it while the CHECK still holds, so
  it must clear the marker in the same update and be tested for it; the CHECK doesn't detect it.
  The constraint is added `not
  valid` with the column and validated by the upgrade's batch step (E17), so adding it doesn't scan
  `tasks` under an exclusive lock.
- **Joint admission.** A held task is admitted only when each of its buckets has room, and the
  admission takes that room in all of them at once: the admitter holds every one of the task's
  buckets (shard 0 of each, in lock order) and sets `rate_admitted` (and `state = 'ready'`) in one
  statement; a bucket it can't lock skips the task this round (all or nothing). Admitted means
  admitted by all its buckets.
- **Where a held task waits.** A claim parks a task on the first of its buckets, in lock order,
  that stopped it (no token, or `held_due` set and the task not rate-admitted). The admitter
  (path 1 at the bucket's due time, the visit of path 3) walks the bucket's held tasks oldest
  first: one whose every bucket has room is admitted; one whose holding bucket has room but
  another of its buckets hasn't is **moved** to the first such bucket (`held_by` := it, its
  `held_due` set if NULL, under its shard 0's lock, the same write as a park), so the queue's list
  never waits behind a slow key; the walk stops at the first task its holding bucket has no room
  for. A task moves only from a bucket with room to one without; it keeps its place in claim order
  (`tasks_held` orders by `claim_rank, run_at, id`, not by when it was held).
- **Path 2** (the claim that spends tokens) admits jointly too: holding shard 0 of each bucket it
  took from (when its take used another shard, it tries shard 0 `SKIP LOCKED` and skips path 2 if
  it can't), it admits held tasks whose every bucket it holds, up to the room after its take in
  each: for a keyed claim, tasks of its key (held by either bucket) and keyless tasks the queue's
  holds; for a keyless claim, keyless tasks the queue's holds. It reads at most 100 rows of each
  list and moves nothing; the job admits the rest.
- **The claim of an admitted task** checks every bucket's token as any claim does (the take, not
  admission, guards the bound: `FlowRatesJointTrust` lets an admitted task start unchecked and
  breaks the key's bound) but no bucket's no-overtaking. A bucket without a token for it (another
  start took the token after the job cleared `held_due`: section 3's no-overtaking applies only
  while a bucket holds tasks) parks it on that bucket with `rate_admitted` cleared; it is admitted
  again jointly.
- **No-overtaking applies** exactly to a task with `rate_admitted` false, on the first of its
  buckets with `held_due` set: a new, retried or slot-admitted task queues behind the held ones.
  It never applies to a rate-admitted task, in any bucket, so no rule parks a task one bucket
  admitted on another that also had room.
- **Beside slot limits.** The claim checks slots first, as slice 5 does. A rate-admitted task that
  a slot limit stops (no slot, or the slot limit's own no-overtaking) is parked on the slot limit
  and **keeps `rate_admitted`**: its rate room stays reserved while it waits for the slot (at most
  `burst` tasks a bucket, `AdmittedWithinBurst`), and when the slot limit admits it the rates
  don't park it again. A slot-admitted task a rate bucket stops is parked on the bucket and loses
  its slot admission (`held_by` names the bucket; the slot's room no longer counts it), and comes
  back through the slot check after the buckets admit it; with its rate admission kept there, a
  task crosses from slot to rate to slot at most once per refusal, never round a loop. RP005 is
  untouched: it reads slot holders and keys, not `rate_admitted`.
- **`held_due`** of a bucket is set while it holds tasks and cleared, under its shard 0's lock,
  when it holds none (section 3); a move sets the destination's.

**Why it terminates.** A task leaves a held list only admitted by all its buckets, and an admitted
task is parked again only by a bucket without a token, that is after a start took one. So in any
stretch with held tasks and no start, no token is spent: every bucket fills to its burst, the
admitted tasks (whose tokens nothing took) are claimed and start, and the due bucket's job admits
its oldest held task jointly — contradiction. Moves can't loop without a start either: a move from
`h` to `x` needs `h` with room and `x` without, the move back the reverse, and with no start rooms
only grow. `FlowRatesJointLive` checks `HeldEventuallyRuns` and `HeldUnderBothRuns` (a task held
under both runs once both have tokens) on B1's shape.

**Costs.** A claim under two rates locks one more row (the key's shard) than under one; the job's
admission of a queue bucket's batch locks the keys' shard 0 rows of the tasks it walks (row locks,
no lock-table entries), up to the 500-row batch; a move is one task update and, at most once per
hold episode, one `held_due` write. `rate_admitted` adds one bounded probe of
`tasks_rate_admitted` per bucket to each room computation (the job and path 2, never a plain take).

**Alternatives.**
- *Admission by either bucket, no overtaking per bucket* (round 1): B1's circulation.
- *Admission by either bucket, no no-overtaking for a task any bucket admitted*: no circulation,
  but the other bucket's room isn't reserved, so the admitted task's claim is often refused there
  and re-held: the queue's tokens go to tasks whose key is empty.
- *Staged reservation* (the key's bucket reserves, then the task waits in the queue's list): no
  circulation and single-bucket admissions, but a token reserved in one bucket while the task
  waits for the other, and two kinds of admitted task.
- *All of a queue's held tasks on its own bucket*, admitting those whose key has room: the walk
  reads past every task of a slow key (a million behind one empty key).
- *A counter of admitted tasks on the bucket row*: a cancelled admitted task would have to lock
  the bucket to decrement it, or leave it too high for ever. The indexed count needs no bucket
  lock at an exit: its index predicate drops the row when the state changes, and the exit's own
  `UPDATE` clears the marker.
- *An index `where rate_admitted` filtered by state after the bounded scan* (round 2 plus a
  filter): finished rows that kept the marker fill the scan's `least(burst, 1000) + 1` rows, and the
  count saturates with no live admitted task.
- *Clearing the marker by a trigger on `tasks`* when the state leaves `ready`/`held`: no writer
  could forget, but every update of `tasks` (the hot path's included) would run it; the
  constraint costs a comparison and names the writer that forgot.

## 4. Isolation and the Snapshots rule

**Decision.** The bucket row (each shard's, section 5; `held_due`'s decisions on shard 0's) is the
witness of every decision on it (contract section 3): every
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
- **An admission writes every bucket it charges** (round 2b, Astra's R2-B4). A joint admission
  counts the rate-admitted tasks of each of its buckets, so the count is a decision on each bucket,
  and its witness must be each bucket's row: the job's admission and path 2 write shard 0 of every
  bucket an admission of theirs charged (`held_due` as it is when nothing else changes it), the
  holding bucket's too when its due time didn't change. A transaction whose snapshot predates an
  admission under the queue's bucket (from key a's list, say) and that then admits from key b's
  list, or takes and admits in path 2 on another shard, locks the queue's shard 0, written since,
  and gets `40001`, instead of counting from before the admission and admitting beside it (two
  marked tasks under a burst of 1). Every row written is one the admitter already holds locked, so
  nothing waits; the write is HOT when `held_due` doesn't change.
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

## 5. Hot keys

**Decision: shard a fast bucket.** One row serialises every take on it from the take to the claim's
commit, and a claim that finds it locked passes over the head. Measured (below), one row holds
about 1,000 starts a second under 8 claimers and collapses to about 400 under 32, against 1,500 to
2,000 for the same key without a rate. So a bucket has `S = clamp(ceil(r / 100), 1, least(8,
burst))` shards, `r` its rate per second: one row up to 100 starts a second, 8 from 700. Each shard
is a GCRA bucket of its own with `T·S` and a share of the burst (the shares sum to `burst`, none
below 1), so the bound is the sum of theirs, `(b − a)/T + burst`, exactly the unsharded one.

- A take tries the shards from a per-backend offset (`pg_backend_pid() % S`), each `FOR NO KEY
  UPDATE SKIP LOCKED`, and takes the first with a token: at most `S` probes. All locked or empty with
  one locked: the head is left ready. All empty and none locked: the task is parked.
- **Shard 0 is the bucket's admission row,** shared by every admission decision: it alone carries
  `held_due`, and every step that reads or writes `held_due` or admits locks it first. A park holds
  every shard (it found them all empty and none locked) and writes shard 0's `held_due`. The job's
  paths 1 and 3, its moves, joint admission (shard 0 of each bucket, in lock order) and removal lock
  shard 0 and then the other shards they count; path 2 holds shard 0 when its take used it, and
  otherwise tries it `SKIP LOCKED` and skips admitting when it can't. So section 3's stranding
  argument and section 3a's joint admission hold on shard 0's lock, which is the modelled bucket's
  row in `FlowRates` and `FlowRatesJoint`; takes on the other shards are the modelled take on
  independent buckets. The no-overtaking check reads shard 0's `held_due` as the claim's lock or
  plain read returns it, a hint.
- **Room** of a sharded bucket is the sum of the available tokens (each clamped to its share,
  section 1) of the shards the admitter holds locked, a shard it couldn't lock counting 0, minus
  the rate-admitted tasks under the bucket.
- **`next_token_at`** of a sharded bucket is NULL when any usable shard (`s < S`) has a token, and
  otherwise the earliest usable shard's next token time (section 1's formula with `T·S` and the
  shard's share), never one arbitrary shard's; the due time's base is the same earliest time.
- `S` follows the settings, read when the claim starts; the shares are recomputed from them
  (`floor(burst / S)`, one more for the first `burst mod S` shards); shards past `S` are ignored,
  their debt kept. **A change that adds shards is a new burst:** a shard made later starts full, so
  the window spanning the change gets the new regime's bound beside the old one's, not one
  unchanged bound (section 1; the contract says so).
- Measured, never-binding rate, one key, claim(1) and complete, `:55442` (section 6): 8 shards
  give 1,309 tasks/s under 8 claimers (76% of no rate) and 1,456 under 32 (90%), against 1,053 and
  366 for one row.

**What `FlowRates` covers:** one shard. Shards are independent buckets, so their bound is the sum of
the modelled one's; their shared `held_due` on shard 0 is the modelled bucket's row. Not measured:
the Done-when's accuracy with shards (the prototype's sharded take has no park or admission); the
build measures it (section 10).

**Also in the build:** a claim that finds a bucket busy remembers it for the rest of its transaction
(a transaction-local setting, as `ripresa.flow_paid` is) and passes over that bucket's later heads
without trying its rows; with 32 claimers the 66% of empty claims above each locked up to 100 heads
of the hot key before giving up.

**Alternatives.** *One row* (measured: enough below about 200 starts a second under 8 claimers, the
Done-when's shape at 200; not above). *Token rows* (section 1). *Waiting on the bucket row* with a
short `lock_timeout`: a claim would wait for a claim made inside an application's transaction, and
catching the timeout costs a subtransaction a head.

## 6. Costs

Prototype: `/tmp/flowrates/proto.sql` and `bench_rates.py` on `ws/flow-r4`'s engine (`ab19c71`),
the bucket and the take as sections 1 to 4 have them, settings in a side table, the take called by a
redefined `flow_claim` after the slots; each run in a fresh database `flowrates_*` on `:55442`
(PostgreSQL 17, durable settings) under the bench lock, dropped after. Load average 8 to 39 during
the runs (117 in one, marked), a shared machine: indicative only.

| Measure | Result |
|---|---|
| claim(1) buffers, rolled back, median of 9 | no key 43; a key with a slot limit 60; a key with a slot limit and a rate 71 (+11: the bucket's lock, read and update, the task's `held_by`; the prototype's settings probe included, which the design reads from the queue's row) |
| a queue without a rate | nothing: the claim tests two columns of the queue's row it already read |
| hot key, never-binding rate, 8 claimers (two runs) | 904 and 1,053 tasks/s (p50 4.1 and 3.9 ms) against 2,012 and 1,715 without (p50 1.5, 1.8) |
| hot key, 32 claimers | 401 and 366 tasks/s, 66% empty claims (p50 13.5, 15.1 ms) against 1,489 and 1,615 |
| hot key, 8 shards | 1,309 (8 claimers), 1,456 (32; 1.6% empty) |
| a binding rate, 8 workers, 200/s, burst 200, 120 s, backlog held | 21,598 starts in the 108 s window after 10 s of warm-up, of 21,600 (99.99%); 179 to 220 a second; the bound never exceeded (every 1 s sliding window checked) |
| 50/s, burst 5, 8 workers, 120 s (backlog ready, parked by claims) | 5,386 of 5,400 (99.74%), 45 to 53 a second |
| 800/s, one row, 8 workers | 45% (backlog held) and 22% (ready): above one row's ceiling under load |
| 200/s, one row, 32 workers | 73% (load 117) and 67%: the hot-key collapse above |
| 200/s, one row, 8 workers, backlog ready | 95.8%: the claims spent the first seconds parking 33,000 ready tasks, 100 a claim (section 3's one-time cost) |

- **The idle tick:** the `flow` job adds one index-head probe (`flow_rates_due`'s head) inside its
  existing early exit, which `flow_sweep.active` already skips on installs without flow settings
  (`put_queue` sets it for a rate too): 0 buffers without flow control, about 2 with a limit.
- **The `flow` job with rates:** one probe for its due time; per due bucket a lock, the room's three
  probes (admitted, held, the shards' rows), and its admissions; 100 buckets a call, so its cost
  follows the buckets due, not those that exist. The visit (path 3) adds a probe of `flow_rates` per
  held limit it visits.
- **Enqueue:** a plain read of shard 0's `held_due` for a task under a rate (one probe).
- **Vacuum:** a take is a HOT update of a narrow row; `flow_rates` gets the slots' autovacuum
  settings (500 dead rows, no scale factor).

## 7. The model

`specs/FlowRates.tla` (16 checks, about 2 minutes; specs/README.md has its row). It models one
bucket in GCRA form on a finite clock, claims as three steps (the task's lock and, under
REPEATABLE READ, the snapshot; the bucket's lock and read; the decision at the clock's current time
and the commit), claims that die between them, attempts that end in a retry, release or lost lease,
enqueue's unlocked hold, and the three admission paths.

- **Properties:** `StartsWithinRate` (in every window `[a, b]` at most `(b − a)/T + B` starts:
  the guarantee, checked on the starts' own times); `TokensBounded` (tokens never above the burst
  nor below zero); `HeldEventuallyRuns` (liveness, in `FlowRatesLive`, where the clock never stops:
  at its end the bucket's times move back instead).
- **Witnesses:** a task held, the spending claim admitting (`NeverClaimAdmits`), a burst at one
  instant, a retry started, the rate's bound reached exactly, a REPEATABLE READ claim reaching the
  lock with a stale snapshot, and a task held with no due time (`NeverStrandedHeld`, burst 1).
- **Broken variants, each caught:** `UnlockedRefill`, `NoSpend` (a retry's start spends nothing)
  and `StaleSnapshot` → `StartsWithinRate`; `NoVisit` (no path 3) → `HeldEventuallyRuns`.
- **TLC runs** (host JDK 21, 2 workers, `scripts/check-tla.sh --module FlowRates`): `FlowRates`
  384,495 states 12 s, `FlowRatesB1` 237,967 / 11 s, `FlowRatesRR` 377,499 / 13 s, `FlowRatesLive`
  222,004 / 39 s; every witness reached, every broken variant caught: all 16 checks behaved as
  expected. Larger bounds (3 tasks, clock 0..5; Live with 2 claimers) didn't finish in 10 minutes.
- **The proof of the bound** for takes in lock order with any timestamps (`FlowRates` checks it on
  small bounds): after takes 1..k, `tat_k ≥ t_j + (k − j + 1)·T` for each `j ≤ k` (induction on
  `tat_k = max(tat_{k−1}, t_k) + T`). Let `m` takes have times in `[a, b]`, `j` the first and `k`
  the last of them in lock order; takes `j..k−1` include `m − 1` of them, so
  `tat_{k−1} ≥ t_j + (m − 1)·T`, and take `k` was allowed: `tat_{k−1} ≤ t_k + (B − 1)·T`. So
  `(m − 1)·T ≤ t_k − t_j + (B − 1)·T ≤ (b − a) + (B − 1)·T`, and `m ≤ (b − a)/T + B`.
- **Not modelled here:** shards (section 5), FIFO among held tasks, slot limits beside the rate (a
  slot refusal touches no bucket), changes of the settings (section 1's transient), and two buckets
  (`FlowRatesJoint`, below).

`specs/FlowRatesJoint.tla` (16 checks) models section 3a: the queue's bucket and a key's, keyed
tasks under both and a keyless task under the queue's only; a claim locks its buckets one step at a
time in lock order (`SKIP LOCKED`: one locked releases the others and leaves the head ready), then
decides all or nothing; joint admission by the job at a bucket's due time (with the move to the
bucket without room), by the spending claim, and the visit; enqueue's unlocked hold; theft of an
admitted task's token by a ready task after `held_due` was cleared. READ COMMITTED only (each
bucket's witness rule is `FlowRates`').

- **Properties:** `StartsWithinRateQ` and `StartsWithinRateK` (each bucket's bound on the starts
  under it), `TokensBounded`, `AdmittedWithinBurst` (rate-admitted tasks under a bucket never more
  than its burst), and in `FlowRatesJointLive` (B1's shape: four keyed tasks, queue `T` 1 and key
  `T` 2, burst 1 each, both spent at the start, the clock never stopping) `HeldEventuallyRuns` and
  `HeldUnderBothRuns`. **Exits** (B2): `Leave` moves a task of `Exits` from ready, held or
  admitted to a final state before its start (a cancellation, a deadline failure, a quarantine),
  clearing `rate_admitted`, and a room counts marked tasks in an admission-bearing state only;
  `FlowRatesJoint` lets t1 leave, and `FlowRatesJointExit` (B2's shape: two keyed tasks, burst 1
  each, both spent, t1 may leave) checks `HeldEventuallyRuns`, `HeldUnderBothRuns` and
  `FullBucketAdmits` (a held task whose buckets are all full is admitted) for t2.
- **Witnesses:** both buckets holding tasks at once, a keyed task admitted, a task held by the
  key's bucket, a keyless task starting while the key's bucket holds tasks, the job due to move a
  task to the bucket without room (`NeverMoveDue`, also in the Live configuration), each
  bucket's bound reached exactly, and an admitted task leaving before its start
  (`NeverLeftAdmitted`, also in `FlowRatesJointExit`).
- **Broken variants, each caught:** `FlowRatesJointOneBucket` (round 1's rule: admission by the
  holding bucket alone, room counted by `held_by`, no overtaking per bucket) → `HeldUnderBothRuns`:
  TLC's counterexample is B1's circulation, both buckets full (`tat` 0 at time 2), a task admitted
  by the queue's bucket parked on the key's and admitted there, then parked on the queue's, for
  ever, with no start; `FlowRatesJointTrust` (an admitted task starts without its buckets' check)
  → `StartsWithinRateK`: the job admits a keyed task and clears `held_due`, a ready task takes the
  key's token, and the admitted one starts too; `FlowRatesJointKeepMarker` (round 2's marker: kept
  on exit and counted `where rate_admitted`) → `FullBucketAdmits`: TLC's counterexample is
  Astra's, both buckets full (`tat` 0 at time 2), t1 admitted and cancelled with its marker, t2
  held for ever with room 0.

## 8. Visibility

- **`flow_status`** gains rows of `kind` `rate`, one per bucket of the queue (the queue's own first,
  then keys in order): `max_running` = `rate_limit`, `in_use` = the tokens spent and not yet
  refilled (`burst` minus the available tokens, clamped as section 1 says, so `0..burst` even after
  a setting change or a clock step back), `held` = the tasks it holds, and new columns
  `rate_interval_ms`, `burst`, `next_token_at` (section 1's, when no token is available, else
  NULL; a sharded bucket's: section 5), NULL on other
  kinds. Read without a lock, as of the statement: an operator's call.
- **E18's metrics** (observability.md, 2.1): T20 and T21 are counted already with their limit's
  kind; a hold for a rate counts as `held` with `reason = 'rate'`, and the scrape adds a gauge
  `ripresa_rate_tokens{queue, key}` only for buckets with held tasks (bounded by the job's due set,
  not by keys).
- **`explain(task)`** for a task held by a bucket: `held by key K's rate limit: N per I ms, burst B,
  next token at T` (the queue's own: `held by queue Q's rate limit`), from `next_token_at`; for an
  admitted one, `admitted by key K's rate limit at T, waiting for a claim`. Built in 1.0 (G1) as
  `held.rate_limit` and `held.rate_removed` (observability 2.5, `910_explain.sql`'s `explain_rate`);
  an admitted task is `ready` and explained by the ready reasons.

## 9. The SDKs and the CLI

- **Python** (`put_queue` options, and its typed `QueueOptions`): `rate_limit`, `rate_interval_ms`,
  `rate_burst` and the three `_per_key`; a `RateLimit(limit, per=timedelta(seconds=1), burst=None)`
  helper that maps to them. TypeScript the same in camel case (`rateLimit: {limit, perMs, burst}`).
  Both read the new columns back.
- **CLI:** `ripresa queues set Q --rate 100/s [--burst 200] [--rate-per-key 10/min]` (units `ms`,
  `s`, `min`, `h`, mapped to `rate_limit` and `rate_interval_ms`), `--no-rate`; `queues show` and
  `flow status` print the rate rows.
- **Doctor:** warns when `rate_burst` is below a tenth of a second's rate (`q` of section 3: tokens
  may be lost between admissions when idle), when a rate is set on a queue whose workers claim inside
  their own transactions at REPEATABLE READ (from `pg_stat_activity`: busy buckets raise `40001`),
  and when a bucket has held tasks and no `held_due` for longer than a minute (path 3 not running:
  `tick` not called).
- No new SQLSTATE: a held task is not an error. SDKs need nothing new to claim: rate-held tasks are
  never returned, and admitted ones are ordinary ready tasks.

## 10. Tests

- **The Done-when, outside the default suite** (`RIPRESA_E2E_HEAVY=1`, e2e/tests/flow/rates-heavy.e2e.ts,
  and bench/flow_rates.py for the same on `:55442`): 8 worker processes (the workbench's `procs`),
  a queue at N = 200 a second (burst 200) on one key and on the queue's own limit, demand above the
  rate throughout (a backlog of 1.5 × 600 × N, held from the start, plus 50 a second enqueued), real
  clock, 10 minutes. Asserts: starts by `attempts.started_at` in the 600 s window between `0.99 ·
  600·N` and `600·N + burst`; every 1 s sliding window at most `N + burst`; no task held without a
  due time at the end. Then again at 1,000 a second (8 shards: `clamp(ceil(1000 / 100), 1,
    least(8, 1000))`) and with 32 workers.
- **Default suite, test clock (`ripresa.fake_now`), e2e/tests/flow/rates.e2e.ts:**
  - burst then rate: with N 10 a second and burst 5, 20 ready tasks: 5 claimed at once, then none
    until the clock moves 100 ms, then one each 100 ms; the starts' times satisfy the bound;
  - spending: a retry, a release, a lost lease (the reaper) and `continue_as_new` each make the next
    claim spend one more; a claim rolled back spends none (`tat` unchanged);
  - held, not retried: the 6th task is `held` with `held_by` the bucket, absent from `tasks_ready`,
    and claims don't see it (buffers unchanged behind 10,000 held, 1,000,000 with HEAVY);
  - admission: `tick` at `held_due` admits `q` tasks; a claim spending a token admits the room
    after it; `tick`'s `due_in_ms` is the bucket's due time;
  - no overtaking: a task enqueued while the bucket holds tasks is held at once; a ready one a claim
    finds then is parked, not started;
  - stranding: enqueue's hold racing the job's clearing (two sessions, the job between enqueue's read
    and commit) is admitted by the next visit;
  - both limits: a task under a slot limit and a rate is parked by the slot without spending a
    token; under both rates, parked by the queue's own first;
    - rate-only (Astra's S1; each fails on slice 5's dispatch, which calls `flow_claim` only for
    slots): a queue with `rate_limit` 1 per second, burst 1, and no slot option: two ready tasks
    and `claim(2)` start one, hold the other, and make one bucket row; a queue with only
    `rate_limit_per_key` 1: two tasks of key `a` start one, a task of key `b` starts beside it;
    a keyless task on that queue starts with no bucket made (no limit applies to it), as do two
    more; a rate-only task's completion runs no slot free (`flow_held` false);
    - joint admission (section 3a): Astra's B1 trace in SQL (queue 2 a second, key 1 a second,
    burst 1, five tasks of one key, the fake clock stepped by 250 ms and `tick` and `claim(1)`
    after each step): the starts number at least one per second of the key's rate after the
    first second (round 1's rule makes none), every task starts, and each bucket's bound holds;
    a task the queue's job finds with an empty key moves to the key's list (`held_by`), and the
    queue's next held task of another key is admitted at once; a jointly admitted task under a
    slot limit that holds tasks is parked on the slot with `rate_admitted` kept, and starts
    when the slot admits it without being parked by the buckets;
    - only a live task holds room (Astra's B2; each fails on round 2's `where rate_admitted`
    index with no clear at the exit, the next task staying held): a queue with `rate_limit` 1 a
    second, burst 1, and two tasks A and B, A admitted (`rate_admitted`, `ready`) and B held,
    the bucket full; then, each in a test of its own, A **cancelled** (`cancel`), A failed by its
    **start deadline** before a claim (the `deadlines` job at `fake_now` past it; and once by the
    claim that finds the ready head past it), A **quarantined** (`quarantine_row` from a forced
    maintenance error, as the tick tests do), and, under a slot limit that holds A on its slot
    with the marker kept, A cancelled while `held`: each time A's row has `rate_admitted` false,
    the bucket's room is 1, and the next `tick` admits B, which `claim` starts; the room count's
    plan reads `tasks_rate_admitted` with the state predicate (no filter on a wider scan), and
    with 1,001 finished tasks that once carried the marker (made through those exits) beside a
    live admitted one, the count is 1; an `UPDATE` that sets a task with the marker `cancelled`
    without clearing it fails with `23514`; A resumed after its cancellation is `ready` with the
    marker false and is parked or admitted again like any new task (B keeps its admission);
  - isolation: a claim at REPEATABLE READ whose snapshot predates another's take raises `40001`, at
    READ COMMITTED it decides from the new `tat`; `put_queue` changing a rate at REPEATABLE READ
    succeeds and the next claim uses it;
  - round 2b (Astra's review of round 2, `e2e/tests/flow/rates-bounds.e2e.ts`; each fails on
    51417673): R2-B1, a flow job call whose budget has ended and with no exception scopes changes at
    most 500 tasks, over three key buckets' visits (300 held each) and over three due queue buckets'
    move-only walks, and the next calls finish; R2-B2, the key's rate removed while the job, gated
    after reading the settings, retires the queue's (the removal waits for the job or commits first,
    and the held tasks are all released by the next calls), and a removal left uncommitted holding
    the marker while the job runs under `lock_timeout` (the job doesn't wait); R2-B4, an admission
    from key b's list at REPEATABLE READ and SERIALIZABLE whose snapshot predates key a's admission
    under the queue's burst of 1 raises `40001` (with the queue's own bucket holding a task, and
    not), and the review's public claim schedule (one shard; two shards with the claim's take on
    shard 1) at all three levels never leaves more marked tasks than a burst; R2-B3, 100 a second
    with burst 1 and a `tick` and a claim every 10 ms of the test clock: 95 to 101 starts in a
    second, within the bound;
  - settings: validation (`22023` for interval or burst without a rate, out of range), removal (the
    job releases every task the bucket holds, moving those under the queue's bucket to it, before
    it deletes the rows; with 1,200 held, the rows survive the first two calls), removal racing a
    re-enable (two sessions: `put_queue` setting the rate again between the job's lock and its
    commit, and before it: no task left held by a missing bucket, the re-enabled bucket full),
    removal racing a late hold (enqueue with the old settings in its snapshot committing a task held
    by the deleted bucket: the next visit releases it), `flow_status`'s rate rows and `explain`'s
    text; a sharded bucket's `next_token_at` is its earliest shard's (8 shards with distinct debts);
    a raised rate adding shards: the starts in the window spanning it stay within the two regimes'
    summed bound and may exceed the new one alone by the new shards' shares;
  - arithmetic at the bounds (Astra's S2; each fails on the prototype's `int` cast or unclamped
    count): one token spent at 1 a day (debt 86,400,000,000 µs), then the rate raised to
    1,000,000 a ms (`T` 0.001 µs) and the burst to 1,000,000: no error, 0 tokens in
    `flow_status`, the task held with a `next_token_at` a day ahead, and the start allowed at that
    time; the reverse (1,000,000 a ms with a full burst spent, lowered to 1 a day, burst 1): 0
    tokens, then 1 after the old debt clears, never more than the new burst; the clock stepped
    back by 1 s (`fake_now`) after a take at burst 1: 0 tokens (not −1), `tat` unchanged, and the
    next start when the clock passes the old `tat`; 3 a second for 300,000 takes on a fake
    clock advanced by exactly 1 s per 3 takes, by SQL in one statement: every take allowed only
    at or after its exact time (`T` rounded up), `tat` within 10⁻⁶ µs of the exact value; the
    minimum and maximum intervals and rates (1 ms, a day; 1, 1,000,000) and burst 1,000,000:
    available tokens and `next_token_at` computed without error on PostgreSQL 15 to 18;
    - the interval rounded up exactly (Astra's B3; 13 and 430 a day fail on round 2's division by
    10¹²): the build's `T` for 13 a day, 430 a day, 7 an hour, 3 a second, 1 a day, 1 a ms,
    1,000,000 a day and 1,000,000 a ms, read back from the function that computes it (the take's
    own helper), each with `scale(T) = 12`, `L · T ≥ rate_interval_ms · 1000` compared exactly
    in `numeric`, and `L · T − I < L · 10⁻¹²` (the ceiling, not more); then 430 a day, burst 2:
    two takes at a bucket's creation and a take at the fake clock's `ceil(k · T)` µs for
    k = 1, 2, 3, each allowed and each the earliest allowed (refused 1 µs before); and Astra's
    long trace by its closed form, in SQL: with the build's `T` the k = 204,762,130th fence is
    41,142,902,400,000,001 µs and its k + 2 starts satisfy the window bound in multiplied form,
    `(k + 2) · I ≤ L · w + burst · I` (with round 2's `T` the fence is 1 µs short of 476,191 days
    and the inequality is false). The bound is always compared multiplied out: its divided form
    `L · w / I + burst` is itself a rounded division, and passes round 2's witness;
  - hot key: 8 claimers in-process on a sharded bucket (`S` = 8 at 1,000 a second) never exceed the
    bound (the property, not the throughput);
  - costs: claim plans stay index probes (E04's guard), a queue without a rate reads the same
    buffers as before, the idle `flow` job within the existing bound.
- The access matrix and `check-sql` for the changed functions; no new public function (rates
  ride `put_queue`, `flow_status` and `explain`).

## 11. The build plan

One builder, flow control's owner (files `750`–`799`), three rounds, each reviewed by GPT-6 Astra.

| Round | Files | What | Tests |
|---|---|---|---|
| 1: the bucket and the claim | `sql/ripresa/780_flow_rates.sql` (new: `flow_rates`, its shards, `tasks.rate_admitted` and `tasks_rate_admitted`, the take over every bucket, the park, path 2's joint admission), `755_flow_claim.sql` (`flow_claim` calls the take after the slots), `100_queues.sql` (the six options and columns; outside 750–799, 30 lines, agreed with the queue's owner), `200_claim.sql` (outside 750–799, about 15 lines, agreed with the hot path's owner: the dispatch predicate, rate settings plumbed to `flow_claim`, `rate_admitted` at the park and the start; below), and the exits that clear `rate_admitted` (outside 750–799, one assignment in each existing `UPDATE`, agreed with each file's owner: `200_claim.sql`'s deadline failure, `950_admin.sql`'s `cancel`, `530_wait_jobs.sql`'s `cancel_tasks`, `420_tick_deadlines.sql`, `400_tick.sql`'s `quarantine_row`, `500_waits.sql`'s missing-child quarantine; section 3a) | sections 1, 2, 3a, 4, 5 | rates.e2e.ts's burst, spending, isolation, both-limits, rate-only, live room, hot-key; claims' plan guard |
| 2: holding and admission | `760_flow_tick.sql` (path 1's joint admission and moves, path 3 in the visit, the due time, retiring buckets of removed settings), `755_flow_claim.sql` (`flow_enqueue_hold` reads `held_due`), `770_flow_status.sql` | section 3 | held, admission, no overtaking, stranding, removal, idle tick; FlowRates against the SQL |
| 3: visibility, SDKs, CLI, the Done-when | `770_flow_status.sql`, E18's `explain` (with its owner), `sdk/python`, `sdk/typescript`, the CLI, doctor, `bench/flow_rates.py`, rates-heavy.e2e.ts | sections 8 to 10 | the heavy run's numbers; both SDKs' option tests |

**`200_claim.sql` in round 1** (Astra's S1: slice 5 calls `flow_claim` only when the task holds
slots or the queue has a slot limit, so a take inside `flow_claim` alone would never run for a
rate-only queue):
- the dispatch becomes `v_slots or v_rates`, with `v_slots` slice 5's predicate (`v_flow_held or
  max_running is not null or (max_running_per_key is not null and v_flow_key is not null)`) and
  `v_rates := v_queue.rate_limit is not null or (v_queue.rate_limit_per_key is not null and
  v_flow_key is not null)`: a keyless task under only a per-key rate is under no bucket and skips
  `flow_claim`, as today;
- `flow_claim` takes the queue's six rate settings from the `v_queue` row the claim already read
  (new arguments; its slot arguments unchanged), so the take reads them when the claim starts
  (section 1), with no second read of the queue;
- `flow_held` at the start stays `v_slots` (it means "may hold slots" and triggers `free`): a
  rate-only task holds no slot, so its end runs no free;
- the park's update sets `rate_admitted = rate_admitted and the park is a slot limit's` (a rate
  park clears it, a slot park keeps it: section 3a); `flow_claim` returns which kind parked;
- the start's update clears `rate_admitted` with `held_by`;
- the claim's deadline failure of a ready head (T18) clears `rate_admitted` (section 3a's exits).

Each round updates the contract's "Flow control (E09)" (the draft paragraph becomes the section
"Rate limits" inside it), `docs/spec/state-machine.md` (T20's reason `rate`, T21 by a bucket), I7's
text in `docs/spec/invariants.md` (a rate's bound as I7(4)), and the bench gate's baseline if the
idle tick moves.
