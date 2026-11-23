# Observability (E18): design

> **Built** (E18's rounds 1a to 2, and the Python SDK's round 3, S4); the names of 2.5 to 2.8 are
> 1.0's, stable for 1.x and listed in [docs/stable/observability.md](../stable/observability.md)
> (release gate 2). The design history follows. **Design round 4, 2026-11-02.** Round 4 answers
> the review of round 3 (R3-B1): the `metrics` job runs once per transaction and writes each key's
> pending row once per run, so an open run leaves a READ COMMITTED reader at most one entry to pass
> per probe (2.2, "One run per transaction"), with its model, probes and the fold's throughput; how
> E11's drain count combines the per-key read's "can't answer" with its barrier (2.2); the build
> plan (2.10). Round 3 answered round 2's (R2-B1 to R2-B4): the fold's seal counts its own
> transaction (2.2), every read runs at READ COMMITTED (2.2), one live pending row per key (2.2),
> and due work past the demand walk's cap is unknown, never an exact 0 (2.4). Round 2 answered
> round 1's (B1 to B5, S1 to
> S5): provenance in the row (2.1), repairs behind a witness row (2.1), rounds that publish a
> consistent cut and reads with a physical bound (2.2), `explain`'s order (2.5), value-free spans
> (2.6), and the should-fix items where they belong. Its decisions are proposals until the
> coordinator takes them. Measurements are on the shared development
> machine (Apple M2, PostgreSQL 17, load average 7 to 15), so they are indicative; buffers are
> exact.

E18 ([epic](../../epics/E18-observability.md)) makes every workflow visible: metrics maintained
incrementally, OpenTelemetry tracing, `ripresa_v1.explain(task)`, structured logs and a demand
metric, all free and none of them scanning the backlog. Ripresa 1.0 ships the engine, the Python SDK
and the CLI (STATUS, 2026-10-31), so this design is for those three; every metric and span name is
one the TypeScript SDK can emit unchanged in 1.1. Under the versioning policy
([docs/versioning.md](../versioning.md), "Metrics and traces") the names settled here are a 1.0
promise.

- Part 1 is what exists, with what E18 reuses and what it lacks.
- Part 2 is the design, one section per question of the brief, each with its decision, the
  alternatives and why.
- Part 3 is the measurements and how they were taken; Part 4 the open questions.

Sources: `main` at b4150eb; the CLI's slice 4 (ws/cli at 7a19862) for `task_detail`'s causes and
`tasks show`; the Python SDK's round 12 (ws/python-r5 at da65435) for its logs and `Worker.health()`.

## Part 1: what exists

### 1.1 The engine's reads

| Read | Where | What it gives | E18 reuses | It lacks |
|---|---|---|---|---|
| `task_detail(p_task_id)` | `932_reads_task_detail.sql:27`; the causes at 7a19862: `flow` (:50–55), `lease_expires_at` and `lease_expired` (:56–57), `queue_paused` (:58), `sleep` (:59–61), `wait` with its first 10 `child_ids` (:62–65), the last 20 attempts (:66–70), checkpoints counted to 1,000 (:71–72), 50 audit rows (:73–76), `result` by role (:77–78) | one task's row without payload or headers, and every cause E19's walkthrough needs, each by its index: at most 4,085 entries | every read `explain` needs about the task itself: its row, lease, wait, sleep, held-by limit, attempts, audit | a verdict. `tasks show` (cli/src/commands/tasks.ts:155–226 at 7a19862) composes lines from the fields, and the reader decides which one matters. Nothing says whether any worker serves the task's version, whether `tick` is behind (a due `scheduled` task, an expired lease not yet reaped), how many ready tasks are ahead of it, or when a retry is due |
| `maintenance_lag(p_running_tasks)` | `940_reads_health.sql:15` | per `tick` job with something due: `(job, due_at, lag_ms, item, capped)`; index heads, the running set to `p_running_tasks` (default half the budget, 2,500), retention 20 rows | the `tick` lag gauge, per job, and `explain`'s "waiting for `tick`" | nothing for the scrape but its cost, bounded since S2 (E05): the scrape asks for 100 running tasks (200 entries), where the default reads up to 5,000 entries (Part 3 measured that) |
| `flow_status(p_queue, p_key)` | `770_flow_status.sql:10` | per limit: `max_running`, `in_use`, `owed`, `held` | the saturation of a queue's own limit | a bound: it counts every held task of a limit ("an operator's call") |
| `list_workers(...)` | `935_reads_fleet.sql:124` | live workers (seen within `p_live_ms`) with what they registered, most recently seen first, by `workers_seen` | the live-worker count and, from each registration's capabilities, which routing keys have a live worker (`explain`'s "no live worker for version 2") | nothing |
| `ready_versions(...)` | `935_reads_fleet.sql:265` | per routing key: ready tasks to 1,000, `oldest_run_at`, live workers registering it | the per-key probe of the oldest ready task, and its worker match | exact counts |
| `list_queues(...)`, `task_counts(...)` | `935_reads_fleet.sql:34`, `930_reads_tasks.sql:141` | settings, and counts per state to a cap within 10,000 index entries | the settings (`paused`, limits) | exact counts: "nothing counts a whole backlog (exact backlog metrics are E18's)" (contract, "Operator reads (E19)") |
| `tick`'s report | `401_tick_run.sql:237–251` (`tick_report`), `490_tick_api.sql:41` | per job: `processed`, `quarantined`, `errors`, `locked`, `deferred`, `lag_ms`, `next_due_at`, `more`, `batches`, `split`, `subxacts`, `duration_ms` | the SDK metrics of the ticks a worker runs | persistence: only the caller sees a report, and a skipped job reports nothing but its due time |
| `ping_listener(p_channel)` | `610_notify_api.sql:87–101` | `queue_usage`, `pg_notification_queue_usage()`; above 0.5 Ripresa sends no wake-ups (`600_notify.sql:296`) | the notification-queue gauge (the scrape reads the same function) and the SDK's listener health | nothing |
| `ripresa.audit` | `050_tables.sql:183–194`, written by `ripresa.audit()` (`950_admin.sql:56`), read only by `task_detail` | who cancelled, resumed or reconfigured, and for whom | `explain`'s "cancelled by `actor` for `on_behalf_of`" | nothing E18 needs |
| `ripresa.maintenance_errors` | `050_tables.sql:197–204` | rows a job could neither process nor quarantine | a counter of them, per job | an index by time (E18 counts them as they are written instead) |

`flow_counts` (`750_flow.sql:85–93`, `flow_count_add` at :139–149, folded by `flow_fold_counts`,
`760_flow_tick.sql:167–197`) is the one count the engine already keeps incrementally: a writer adds
to a row it can lock at once (`FOR UPDATE SKIP LOCKED`) or inserts one, and the `flow` job folds the
rows. Part 2.1 measures it as candidate (b′), and finds that it raises `40001` at REPEATABLE READ.

### 1.2 The Python SDK (ws/python-r5 at da65435)

**Logging** goes through the standard `logging` module under `ripresa.worker`, `ripresa.client`,
`ripresa.listener` and `ripresa.migrate` (README:440–467). Every record of an attempt goes through
one method, `Lease.log` (`_lease.py:305–320`), which tracks the application's log handlers as work
of the attempt (STATUS: user callbacks are user code). What it logs, by level:

| Level | Records (file:line) |
|---|---|
| DEBUG | task started with its epoch (`_worker.py:977`); checkpoints loaded (`_run.py:305`); the listener's notifications, arms and releases (`_listener.py:365–442`) |
| INFO | a sleep is over (`_run.py:657`); continued as new (`_run.py:785`); aborting an attempt's work (`_run.py:536`); stopping and stopped (`_worker.py:1272`, `:1347`); the health endpoint (`:261`); listener changes (`_listener.py:191`, `:483–565`) |
| WARNING | a retry, with its traceback (`_worker.py:1186`); the lease lost before the outcome (`:1197–1203`, `:1221–1224`); database calls retried (`:483–487`, `_dberrors.py:187`, `:207`); claim, tick and release failures (`_worker.py:778`, `:936`, `:953`, `:893–901`); transactional steps rolled back (`_transaction.py:246`, `:307`, `:461`); the testing observer raising (`_run.py:217`) |
| ERROR | failed for good, with its traceback (`_worker.py:1188`); quarantined (`_run.py:994`, `:558`, `_worker.py:1229`); an outcome that couldn't be reported (`:1170–1174`, `:1211–1213`); a refused claim or a fatal error stops the worker (`:882`, `:416`) |
| CRITICAL | a handler stuck past its lease (`_lease.py:768`, `_worker.py:1331`) |

The task id and the epoch are in the message text only ("task %s failed on attempt %d"), never
record attributes, and no record carries a trace or span id. `debug_values` (`_profile.py:30`, set
per task at `_worker.py:959`) shows what is otherwise held back: a database error's DETAIL, HINT,
CONTEXT and statement (`_dberrors.py:59–63`), a JSON path's keys (`_profile.py:38–39`), and pydantic
validators' messages (`_run.py:243–252`). The handler's own error message and traceback are logged
by default (STATUS, "SDK logs").

**`Worker.health()`** (`_worker.py:270`, `_health.py:29`) returns `live` and `ready` with their
reasons in fixed words, from the worker's own state without a database call, and `health_port=`
serves them as `/livez` and `/readyz` (`_health.py:58`). E18 reuses both as gauges; the SDK has no
counters or histograms today.

### 1.3 bench/gate.py

`bench/gate.py:1–30` measures, with `EXPLAIN (ANALYZE, BUFFERS)` per call (nested statements and
their triggers included), on a 2,000-task and a 100,000-task database: a claim, its growth and past
10 locked heads; an enqueue, a delayed one, one creating its queue, `enqueue_many` per task; a
heartbeat; an idle tick and its growth; promotion per task; plus recovery's overshoot and the
fresh-keys burst ratio. A number fails 10% above `bench/gate-baseline.json`. E18 reuses the method
and both databases. It lacks a `complete` and a `fail`, which every counter design touches; the
scrape's cost; `explain`'s cost; and a check that the counters equal the table (Part 2.9 adds them).

## Part 2: the design

### 2.1 Counts maintained incrementally

**Decision: count transitions, not states, in an insert-only table (candidate (c)), each
transition carrying its own provenance.** Every transition of a task writes one row to
`ripresa.metric_deltas` in its own transaction, from an `AFTER ... FOR EACH ROW` trigger on
`ripresa.tasks` (an insert; an update of `state` or of the routing key; the delete of a live task).
Every writer changes a task's state in one `UPDATE` that also writes what made the transition and
when (`entered_by`, `entered_at`), with the failure count, error, run and routing key it changes,
so the trigger reads the whole transition from `OLD` and `NEW` (below). `tick`'s new `metrics` job
folds the rows in rounds into cut rows written once per round (2.2): per queue
(`metric_queue_cut`), its transitions (`(from, to, op, cause)`), its six live-state gauges and its
histograms (`(kind, outcome, bucket)`); per routing key (`metric_key_cut`), its six gauges. A
default scrape reads the consistent cut the fold last published and never a delta; an exact-now
read adds the unfolded deltas within a physical bound (2.2). Every count is a sum of transitions: a
state's gauge is what entered it less what left it.

**Provenance at the transition point** (round 1's B1). A row trigger sees SQL updates, not API
calls. In round 1 it read a cause off the row's change (`failures` grew, a new error), which it
can't see when a writer changes a task in several statements: `fail_attempt` writes `failures` and
`error` before `leave_running` writes `state` (`300_leases.sql:107-128`), so the state change saw
neither and a zero-backoff failure read as a release; `quarantine` writes its error first too; a
zero-delay sleep and a release are both `running` → `ready`; and a routing-key move or a repair
read as a creation. So each transition now says what it is, in the row version that makes it:

- **`tasks.entered_by`** (`"char"`, one byte, a closed vocabulary): for a transition out of
  `running`, the outcome of the attempt it ends, exactly the value written to `attempts.outcome`
  (`succeeded`, `failed`, `lost`, `released`, `suspended`, `waiting`, `cancelled`, `quarantined`);
  for any other transition, its operation (`create`, `promote`, `claim`, `park`, `admit`, `wake`,
  `deadline`, `cancel`, `resume`, and `quarantined` for a task quarantined while not running).
- **`tasks.entered_at`** (`timestamptz`): the fence time of the transition. It takes the place of
  the decided `tasks.claimed_at` (Part 4, Q5) at the same cost and does more: on a transition out
  of `running`, `OLD.entered_at` is the claim's time, so the attempt's duration is
  `NEW.entered_at − OLD.entered_at` with no read of `attempts`; and `explain` knows `since` for
  every state (2.5).
- **One statement per transition.** Every writer that changes a task in more than one statement
  today does it in one (the table below): `state`, `entered_by`, `entered_at`, `failures`, `error`,
  `result`, `run` and `handler_version` change together, so `OLD` and `NEW` are the transition's
  before and after. The `UPDATE` that changes `state` writes a new row version anyway: the two
  columns cost no write and no buffer, 9 bytes a row; folding the extra statements saves a row
  version on `complete`, `fail`, `quarantine` and `continue_as_new` (Part 3.1).
- **One function ends an attempt.** `ripresa.end_running(p_task, p_outcome, p_state, p_run_at,
  p_now, ...)` replaces each pair of `end_attempt` and `leave_running` (and `fail_attempt`'s first
  update): it ends the attempt with `p_outcome`, recording the call's response as `end_attempt`
  does, and writes the task with `entered_by = p_outcome` in its one `UPDATE`, so the attempt row
  and the delta can't disagree. `tick`'s `running` job, which ends attempts set-based, takes both
  values from one column of its CTE.

The trigger derives the delta from `OLD` and `NEW` alone: `op` is `entered_by` (`create` for an
insert, `delete` for the delete of a live task); `cause` is the error's type in the fixed vocabulary
when `op` is `failed`, `lost`, `deadline` or `quarantined` (else `''`), read only then, so a large
stored error costs a claim or a completion nothing; `ms` is schedule-to-start on a claim
(`NEW.entered_at − OLD.run_at`) and the attempt's duration on a transition out of `running`. A
transition that changes the routing key (`continue_as_new` into another version,
`520_children.sql:334-376`) writes two deltas: kind `out` on the old key (its from-state's gauge,
the edge and the events) and kind `in` on the new key (its to-state's gauge only), so it is never an
enqueue. A repair writes kind `repair` (gauges only, 2.1, "Drift"). Kind `move` is the default: both
gauges, the edge and the events. A writer that forgot to set `entered_by` leaves `claim` on a
transition out of `running` (only a claim enters `running`), which the trigger records as outcome
`unknown`; the build's randomized test fails on any `unknown`.

**What is counted.** A delta is `(id, xact, queue, task, version, kind, from_state, to_state, op,
cause, ms, n)`: `from` is `-` for an insert, `to` is `-` for a delete; `xact` is the writing
transaction's top-level id (2.2). From it:

| Count | From the deltas |
|---|---|
| Tasks by queue and state, and per routing key | gauges for the six live states: in less out, over kinds `move`, `out`, `in` and `repair` |
| The ready backlog | the `ready` gauge |
| The oldest ready task's age | not a count: a probe of each routing key the `ready` gauge says has work (2.2) |
| Enqueued | op `create`: inserts only, never a key move or a repair |
| Started (claims) | op `claim` |
| Finished, by state | any → `succeeded`, `failed`, `cancelled` (monotonic: retention never subtracts) |
| Attempts, by outcome | every transition out of `running`, by `op`: equal to `attempts.outcome` by construction |
| Retries, by cause | out of `running` with op `failed` or `lost` into `scheduled` or `ready` |
| Lost leases, recoveries | op `lost`; those into `scheduled` or `ready` |
| Quarantined rows | the `quarantined` gauge; quarantines, by cause; and `maintenance_errors` rows, counted per job as `ripresa.maintenance_error` writes them (a row a job could neither process nor quarantine) |
| Resumed | op `resume` |
| Schedule-to-start, attempt duration | the `ms` of op `claim` and of every transition out of `running`, by outcome (2.3) |

The cause vocabulary is the engine's own (`lease_expired`, `deadline_exceeded`, `cancel_enforced`,
`maintenance_error`, `missing_child`, `corrupt_checkpoint`, `cancelled`, `recovery_budget_exhausted`) and the SDKs' shared one
(`nondeterminism`, `undecodable_checkpoint`, `value_profile`, `step_timeout`, `unknown_task`), else
`error`. A handler's own error type is the application's and unbounded, so it is never a label.

**Every writer, and how it supplies provenance** (`sql/ripresa` on `main` at 74e5546; every writer
of `state`, `failures`, the routing key or an attempt's outcome):

| Writer | Lines | Transition | Provenance |
|---|---|---|---|
| `enqueue`, `enqueue_many`; `ctx.spawn` and schedule fires through them (`520_children.sql`, `820_schedule_tick.sql`) | `110_enqueue.sql:178` | insert into its first state | the insert sets `entered_by = create`, `entered_at`; an idempotent reply inserts nothing |
| `claim` | `200_claim.sql:261-276` | `ready` → `running` | `claim`, `entered_at = v_at`, in its one update; the attempt row (`:286`) starts the attempt |
| claim's flow parking | `200_claim.sql:255` | `ready` → `held` | `park` |
| claim's deadline | `200_claim.sql:231-235` | `ready` → `failed` | `deadline`, the error in the same update (already one statement) |
| `complete` | `300_leases.sql:237-240` | `running` → `succeeded` | `end_running('succeeded')`, the result in the same update (today a separate one, `:237`) |
| `fail` → `fail_attempt` | `300_leases.sql:279`, `:98-138` | `running` → `scheduled`, `ready`, `failed` or `cancelled` | `end_running('failed')` with `failures + 1` and the error: today `:107` writes them before `leave_running` (B1) |
| `release` | `300_leases.sql:309-312` | `running` → `ready` or `cancelled` | `end_running('released')` |
| `acknowledge_cancel` | `300_leases.sql:336-338` | `running` → `cancelled` | `end_running('cancelled')` |
| `quarantine` | `300_leases.sql:369-372` | `running` → `quarantined` | `end_running('quarantined')` with the error: today `:371` writes it first |
| `put_checkpoint`, a corrupt stored value | `310_checkpoints.sql:169-173` | `running` → `quarantined` | `end_running('quarantined')` with the error (today `:172`, a separate update) |
| `sleep` | `310_checkpoints.sql:259-262`, `:268-270`, `:283-286` | `running` → `quarantined` (corrupt replay), `cancelled` (a pending cancel, attempt `suspended`), `scheduled` or `ready` | `end_running` with `quarantined` (and the error, today `:261`), `suspended`, `suspended`: a zero-delay sleep is `suspended`, a release `released` |
| `tick`'s quarantine of a row | `400_tick.sql:263-270` | any live → `quarantined` | `end_running('quarantined')` when running, else one update with `quarantined` and the error |
| `promote` | `405_tick_promote.sql:16` | `scheduled` → `ready` | `promote` |
| `running` job | `410_tick_running.sql:114-142` | `running` → `scheduled`, `ready`, `failed` or `cancelled` | its `ended` and `moved` CTEs take the outcome from one column (`lost`, `cancelled`, `failed`); failures and error already change in the same update |
| `deadlines` job | `420_tick_deadlines.sql:11-20` | `scheduled`, `ready`, `held`, `waiting` → `failed` | `deadline` |
| `retention` | `430_tick_retention.sql:64`, `:83` | deletes finished tasks and their attempts | none needed: the delete trigger's `WHEN` skips final tasks; finished counts are monotonic |
| `resolve_wait` (a message, the children) | `500_waits.sql:235` | `waiting` → `ready` | `wake` |
| `child_finished`, a missing child | `500_waits.sql:289` | `waiting` → `quarantined` | `quarantined`, the error in the same update (already) |
| `quarantine_corrupt` (a corrupt wait or receive replay) | `500_waits.sql:621-624` | `running` → `quarantined` | `end_running('quarantined')` with the error (today `:623` first) |
| `suspend` (`receive`, `wait_tasks`) | `500_waits.sql:674-676` | `running` → `waiting` | `end_running('waiting')` |
| `cancel_at_wait` | `500_waits.sql:690-692` | `running` → `cancelled` | `end_running('cancelled')` |
| `continue_as_new` | `520_children.sql:355-357`, `:363-376` | `running` → `cancelled`; `running` → `scheduled` or `ready`, maybe into another version | `end_running('cancelled')`; `end_running('succeeded')` writing `payload`, `handler_version`, `failures = 0`, `run + 1`, `result`, `error` in the same update (today a second update, `:373-376`): one delta, or `out` and `in` for a new version |
| wait timeouts | `530_wait_jobs.sql:77-79` | `waiting` → `ready` | `wake` |
| cascade cancellation | `530_wait_jobs.sql:230-241` | `scheduled`, `ready`, `held`, `waiting` → `cancelled` | `cancel`; a running child only gets `request_cancel` (`410_tick_running.sql:13-22`), no transition |
| flow admission | `750_flow.sql:214-220` | `held` → `ready` | `admit` |
| `flow` job | `760_flow_tick.sql:36-39` | `held` → `ready` | `admit` |
| `cancel` | `950_admin.sql:175-178` | `scheduled`, `ready`, `held`, `waiting` → `cancelled` | `cancel`; a running task only gets `request_cancel` (`:172`) |
| `resume` | `950_admin.sql:225-228` | `quarantined`, `failed`, `cancelled` → `ready` | `resume`, `failures = 0` in the same update (already) |
| `recount_metrics` (E18) | new | none: corrections | deltas of kind `repair` (2.1, "Drift") |

Nothing else writes those columns: the other updates of `ripresa.tasks` (`progress_at`,
`wait_version`, `mailbox_seq`, `parent_id`, `cascade_pending`, `notify_result`, `counted`,
`cancel_requested` at `310_checkpoints.sql:157`, `500_waits.sql:271, 330, 649`,
`510_mailboxes.sql:63`, `520_children.sql:134-148`, `530_wait_jobs.sql:599`,
`610_notify_api.sql:76`, `700_transactions.sql:107`, `765_flow_count.sql:54`,
`410_tick_running.sql:16`) change no live gauge, and the trigger's `WHEN` clause skips them in C.
No engine writer disables triggers or uses `session_replication_role` (Astra's audit). Not on
`main`: `purge` and E17's move of finished tasks out of `ripresa.tasks` (both delete final tasks,
which isn't counted; below), and flow control's next slice, whose new writers follow the same rule
(`entered_by` in the state's update), as must any later epic's.

**Handoff checklist for writers built later.** Each sets `entered_by` and `entered_at` in the
update that changes `state`, and ends an attempt only through `end_running`, so the attempt's
outcome and the delta can't disagree: flow control's next slice (its new holds and admissions);
E11's `patched`, whose corrupt-replay quarantine (contract, "Changing workflow code (E11)",
`patched`, `exists` with a stored value that isn't `{"seq": <int>}`) is `end_running('quarantined')`
with the `corrupt_checkpoint` error, recording the call's response as `put_checkpoint` does, in one
update (Astra); E17's move of finished tasks out of `ripresa.tasks`, the final state set before the
delete (below); and the CLI's slice 6 `rerun` (decided for 1.0), which, if it moves a finished task
back to a live state rather than enqueueing a new one, is a new operation code in the closed
vocabulary. The counts test (2.9) runs each through the randomized workload once it is in `main`.

The gauges per routing key give E11 exact live counts per version and state (STATUS: "the
inventory's index stays until E18's design shows exact counters per version and state"). A
`scheduled` task that sleeps and one that waits for its retry are one state, but their
`entered_by` differs (`suspended`, `failed` or `lost`), so the fold could split the gauge at no
write; as decided, E11 keeps its bounded probe for sleeping tasks (Part 4, Q3).

**The candidates, measured** (Part 3.1 has the method and every run; buffers are exact,
throughput is indicative on a machine at load 12 to 35):

| | enqueue | claim | complete | fail, retry | waits with 32 claimers | a REPEATABLE READ producer after another's enqueue | unfolded rows at the end of a run (60,000–140,000 transitions) |
|---|---|---|---|---|---|---|---|
| none (`main`) | 13 | 43 | 49–51 | 47–49 | 37–57% of samples | commits | – |
| (a) one row per key | 18 | 50 | 56–58 | 54–56 | 91–95%, 19,000–33,000 waits; throughput halved | `40001` | 10 |
| (b) 16 shards per key | 18 | 50 | 56 | 54 | 80–87%, 1,800–4,900 waits | `40001` | 88 |
| (b′) adaptive shards by `ctid`, as `flow_counts` | 20 | 51 | 59 | 57 | 46–55%, as `main` | commits (it inserts at REPEATABLE READ; `flow_counts` itself raises `40001`) | 6,425–6,540 |
| (b″) adaptive shards by id | 21 | 52 | 60 | 58 | 47–60%, as `main` | commits (likewise) | 144–169 |
| (c) insert-only deltas, no index | 15 | 46 | 52–54 | 50–52 | 45–59%, as `main` | commits | one per transition |
| (c) round 1's prototype: identity key, cause, latency, attempt probe | 17 | 49 | 57–59 | 55–57 | 41–53%, as `main` | commits | one per transition |
| **(c) as designed in round 2: provenance in the row, one statement per transition** (remeasured, `main` at 74e5546) | **17** | **49** | **44** | **41** (scheduled), **45** (ready) | as round 1's (the same insert) | commits | one per transition |
| (d) none, bounded probes | 13 | 43 | 49–51 | 47–49 | as `main` | commits | – |

Why (c):

1. **It never waits and never conflicts, at any isolation level.** An insert with a fresh identity
   key decides nothing, takes no row lock and meets no unique conflict. (a) and (b) serialize every
   transition of a key on its row: 32 claimers spent 91–95% of the time waiting with (a), and a
   producer inside a REPEATABLE READ transaction fails with `40001` whenever any other transaction
   of its queue committed first (probe `/tmp/e18/probe_rr.py`). That breaks "no new wait on a
   worker-facing call" and adds a retry to every E08 transactional step that enqueues.
2. **It is the cheapest write:** as designed in round 2, 4 buffers on an enqueue and 6 on a claim, a
   release or a sleep, and 5 to 7 fewer than `main` on a completion, a failure or a quarantine,
   whose two updates of the task become one (Part 3.1; `main`'s own count varies by two buffers
   between runs: complete 49 here, 51 in Astra's rerun, 44 with the design in both), against 5 to 9 more for every other candidate on
   every call. Provenance makes no other candidate cheaper: (a), (b) and (b″) would need the same
   two columns and the same one-statement writers, and still pay their own row on every transition.
3. **Writers never read the counters,** so a long transaction elsewhere can't slow them. (b′)'s
   probe walks every version of its row that a long transaction keeps from pruning, on every
   transition, as a claim walks dead ready entries (contract section 7).
4. **The fold shapes the totals for their readers.** One delta feeds the per-queue transitions, the
   per-key gauges (E11) and the per-queue histograms; (a), (b) and (b′) would need one write per
   shape, or a scrape that reads every key's every transition and bucket (an early prototype of
   that read 2,500 rows and planned for 12 ms a call).

Its price is that the counts lag the transitions by about a round: a default scrape reads the last
published cut, about a second old while workers call `tick`, and an exact-now scrape adds the
unfolded deltas within its bound or says it can't (2.2). (b″) is the alternative: rows
bounded by concurrency even without `tick` (144–169 after 140,000 transitions), at 8 to 9 buffers a
transition and the long-transaction walk. Its writer must update by id: by `ctid`, as `flow_counts`
does, a row another transaction updated after the statement's snapshot is missed and a new one
inserted (b′: 6,425 rows). (d) can't meet the scrape's target: a capped count of 1M ready tasks reads
1M entries.
It stays for what counters can't give: the oldest ready task's age and the demand read (2.4).

**Exactness at every isolation level** (section 3, "Snapshots"):

- *The writer* decides nothing, so the rule asks nothing of it. Its row commits or rolls back with
  the transition, in the same transaction and subtransaction: a `tick` job's per-row scope that
  rolls back takes its deltas with it, and a rollback needs no compensation. It meets no write
  conflict at any level; at SERIALIZABLE, PostgreSQL's predicate locking can still count a read of
  the deltas by another SERIALIZABLE transaction (a scrape or a fold run at that level) against it,
  as for any table both read and write, which SDKs, running their own calls at READ COMMITTED,
  never do.
- *The fold* decides that some deltas are now in the totals, in rounds (2.2): it locks the deltas a
  batch folds by id (`FOR UPDATE SKIP LOCKED`) and deletes exactly those, keeping their sums in its
  run's memory, and the run writes each key's pending row once (its flush); it later applies them
  into cut rows and publishes the round. A delta in flight is invisible and stays. The job runs at
  most once per transaction (R3-B1: a later `tick` call in the same transaction skips it, 2.2), but
  the folding transaction can still be a writer: the job runs last in a tick whose earlier jobs
  write tasks, and an application may enqueue in the transaction in which it calls `tick`. So its
  seal counts its own transaction among those that must end before the low-water mark moves, and
  its round passes over its own deltas, which wait for a later round that sees it committed (2.2,
  R2-B1). E11's barrier can leave its own backend out only because
  `drain_status` refuses a transaction that already holds an xid and writes no task. The job runs at READ COMMITTED only, where
  each statement takes a fresh snapshot: called inside a REPEATABLE READ or SERIALIZABLE
  transaction it skips, as for another caller's lock, since a transaction snapshot older than the
  round's seal would hide deltas the seal sees.
- *A read* is an observer read and returns what its snapshot has. A default read takes the newest
  published generation and its cut rows in one statement: a round's cut rows and its published row
  commit together, so it sees one whole generation. An exact-now read takes the cut rows, the open
  round's pending rows and the deltas in one statement: a batch's deletes and pending rows, and an
  apply batch's cut rows and deletes, become visible together, so the sum is exactly the
  transitions the snapshot sees. Two statements could see a batch between them and count its rows
  twice or not at all, so each read is one statement. Every E18 read runs at READ COMMITTED only
  (R2-B2, 2.2): it refuses REPEATABLE READ and SERIALIZABLE with `25000` before it reads anything,
  and is VOLATILE, so its statement's snapshot is newer than the call; exactness needs nothing
  more, a physical bound does (2.2).
- The prototype held this (`/tmp/e18/probe_full.py`, :55440): 300 one-statement comparisons of the
  gauges with the tasks table under 8 writers and a concurrent fold, no difference.

**Deletes.** Retention and `purge` delete finished tasks, which no gauge counts: the trigger's
`WHEN` clause skips them in C, without calling the function, so they cost nothing per task, and
finished counts are monotonic totals. A live task deleted outside the engine's paths is counted, so
the live gauges stay exact. `TRUNCATE ripresa.tasks` (test installs) truncates the metric tables
too, from a statement trigger. E17's layout (ADR 0010, proposed for the beta) moves a finished task
out of `ripresa.tasks` in its final transition; that move must still count as one transition, so
it sets the final state before it deletes the row (whose delete, a final task's, isn't counted), or
the history tables get the same trigger and the move's delete is skipped. E17's round decides; the
counts test (2.9) covers it.

**Drift and its repair.** The counts drift only when a transition bypasses the trigger:
`session_replication_role = replica`, a disabled trigger, writes by hand to the tasks or metric
tables (all the owner's or a superuser's), or a bug. `ripresa_v1.recount_metrics(p_queue text)`
(administrator, audited) repairs a queue, at READ COMMITTED (round 3, R2-B2), in this order:

1. It runs only at READ COMMITTED: `25000` at REPEATABLE READ or SERIALIZABLE, an imported
   snapshot included, before it reads anything, as the reads do (2.2). Round 2 ran it at
   REPEATABLE READ for its witness, which gave its lookups the old-snapshot exposure of R2-B2: a
   transaction snapshot older than the call skips every generation, cut row and pending row written
   since. At READ COMMITTED its one computing statement takes a snapshot newer than the call, so
   its lookups are bounded as the reads' are, and the witness serializes repairs instead of
   failing them.
2. **Its first statement writes the queue's witness row** (round 1's B2): `insert into
   ripresa.metric_repairs (queue, ...) ... on conflict (queue) do update set repairs = repairs + 1`,
   whose row lock it holds until it commits. A concurrent repair of the queue waits there for it to
   commit (or roll back), never computing beside it.
3. **Its second statement, one statement, computes and writes the correction** from its own
   snapshot, taken after the witness was granted, so it holds every repair of the queue that
   committed before: it counts the queue's live tasks per routing key and state through their
   indexes (`tasks_ready`, `tasks_listed`, `tasks_running`, `tasks_held`), compares them with
   everything the counts hold for that snapshot (each key's newest cut row of any generation, the
   open round's live pending row and every visible delta from `low`, uncapped), and inserts one
   correcting delta per difference, kind `repair` (`-` → state, `n` the difference), which moves
   gauges only: never an enqueue, an edge or an event. Never the default read (a published cut,
   older than the snapshot) nor `p_fresh`'s bounded read: either could count a transition twice or
   not at all. Two statements could see a fold batch between them, so it is one.

Transitions committed after its snapshot carry their own deltas and ones in flight are in neither
read, so once it commits the gauges equal the table, whatever rounds ran meanwhile. Two repairs that
both saw the same drift can't both correct it: the second computes only after the first committed,
from a snapshot that holds the first's correction. The witness is still needed at READ COMMITTED:
without it, two repairs compute from snapshots taken before either commits. It reads the queue's
live tasks, not its history: a repair, not a routine call. `ripresa doctor` compares the gauges
with the bounded counts of `task_counts` where those are exact (below their cap) and suggests it.
Monotonic totals aren't repaired: Prometheus reads a reset as a counter restart. The round-3
prototype (`/tmp/e18r3/probe_b2.py`, Part 3.3): REPEATABLE READ, SERIALIZABLE and an imported
snapshot refused with `25000`; two overlapping repairs of one missing ready task with the witness,
the second waiting on the first's row and then correcting nothing, gauge 1 for 1 task; without it
(the control), both corrected, gauge 2 for 1; a repair computing while a writer's enqueue was open
and a round sealed corrected the missing task, and the gauge ended at 2 for 2. Round 2's REPEATABLE
READ protocol had passed Astra's `40001` checks (sequential, overlapping and SERIALIZABLE); it is
replaced for the bound, not for a race.

**No new wait on a worker-facing call.** The writer is an insert; workers never read or lock a
delta or a total; the fold locks only deltas and the tables no worker touches. The measured waits
stayed at `main`'s (Part 3.1).

**The `metrics` job,** number 80 (the contract's block for E18), last in `tick`'s order, by section
8's rules. Each batch does one step of the open round (2.2): seal, fold, apply, publish.

- (a) It opens no exception scope: summing integers can't raise a row's own error. So it has its
  line in `tick` but no name in `tick_jobs()`, and the jobs before it reserve no
  `tick_min_share()` for it (round 1e: listed, it cost every earlier job 4 scopes a tick).
- (b) It catches nothing, so `40001` and `40P01` abort the tick.
- (c) It never waits: deltas `FOR UPDATE SKIP LOCKED`; its own tables are written only by this job,
  under its lock; the lock table and `pg_stat_activity`, read once per seal, take no lock.
- (d) Nothing starves: deltas go in id order; a round is bounded by its seal, so it publishes
  however fast new deltas arrive; a delta in flight at the seal goes to the next round.
- (e) It reports `next_due_at` now while a round is open (`more`), and `null` otherwise: unfolded
  deltas are never overdue work, since a default read is a published cut either way, so an idle
  install's `tick` waits as long as before. A round with nothing new to fold publishes only when
  the published cut is more than 10 s old, inserting one row of `metric_published` and rewriting no
  cut row, so an idle install writes once in 10 s and the cut's age stays meaningful. It runs once
  per transaction (R3-B1, 2.2): a later call in the same transaction reports `{"skipped": true,
  "reason": "ran_in_transaction", "next_due_at"}`, `next_due_at` now while a round is open, and
  `tick` lists it among its report's skipped jobs.
- (f) A batch touches at most 500 rows, the fold's own row included (S2 of round 1's review, R2-B3
  for a hot key, R3-B1 for the run), with one live pending row per key written once per run (2.2):
  a fold batch takes 99 deltas, each of which deletes itself, and writes nothing else, their sums
  kept in the run's memory: 99 + 1 = 100. The run's flush takes at most 248 keys a batch, two rows
  each (the key's new cumulative pending row, and either the one it supersedes, deleted, or on the
  key's first appearance its directory row): 248 × 2 + 1 = 497. An apply batch takes at most 165
  keys, three rows each (its new cut row, its pending row deleted, the cut row its newest published
  one superseded, deleted): 165 × 3 + 1 = 496; the batch that publishes has fewer keys and adds the
  published row and the one ten generations old. No key, however hot, costs a batch more than that,
  so publication never waits on a budget. The time budget is checked only between batches and the
  first batch always runs; the flush, which the run owes for the deltas it deleted, counts against
  it: the run stops folding once its time plus its flush's estimate reaches the budget, and before
  a batch could take its keys past 2,480 (ten flush batches), so the flush overruns the budget by at
  most that.
- (g) Every statement is an index probe: the deltas' primary key from `low` in id order, the pending
  rows' `(round, key, batch descending)`, the cut rows' `(key, gen)`, a batch's keys probed from
  `unnest()` through a lateral subquery as rule (g) now prescribes. An idle tick reads the head of
  the deltas' key from `low` and the newest published row: a few buffers.

Deltas are inserted and deleted at the transition rate, so the table gets `flow_free`'s autovacuum
settings (500 dead rows, no scale factor). Each round's fold scans the deltas' key from `low` to
its seal: the dead entries of about one earlier round, and, while a write transaction of this
database holds `low` back, every delta deleted since it began, which that transaction also keeps
from vacuum. That is section 7's envelope, paid by `tick`, never by a read.

### 2.2 The scrape: `ripresa_v1.metrics()`

**Decision: one function, `ripresa_v1.metrics(p_queue text default null, p_histograms boolean
default true, p_fresh boolean default false)`, returning `setof (name text, queue text, label text,
le double precision, value double precision)`: one row per sample; by default the counts of the
last published cut, reading no delta, and with `p_fresh` the counts of the scrape's own snapshot
when a physical bound lets it say so.**
`name` is the metric's name with its unit suffix (2.8);
`queue` is null for an install-wide sample; `label` is the metric's one other label, whose key 2.8
names per metric (`state`, `outcome`, `job`); `le` is a histogram bucket's upper bound. Rows map onto
any SQL exporter (sql_exporter, the OpenTelemetry Collector's `sqlquery` receiver, Grafana's
PostgreSQL source) with one query per metric family, and onto the CLI's `ripresa metrics` (2.10).
Observers call it (Part 4, Q1 asks about administrators). It is an observer read: it returns what
its snapshot has, changes nothing, and runs on a hot standby, whose counters are the primary's.

Alternatives: a `jsonb` document suits the CLI but not SQL exporters, which want rows and columns; a
few reads (counts, latencies, health) cost a round trip and a snapshot each, so their numbers
wouldn't agree with each other; a view can't take a queue, set the planner settings below or be
planned once. The role table's "`SELECT` on every view in `ripresa_v1` (E18)" stays unused.

**The published cut: the fold works in rounds** (round 1's B3). Round 1's default read was a cut
only after a fold that drained; after a fold stopped by its budget it read the deltas, and a
`LIMIT` bounds the rows a read returns, not the dead entries it visits: with an old snapshot
pinning deleted deltas, an ordered `LIMIT 20001` returned no row over 1, 165 and 816 buffers at 0,
20,000 and 100,000 pinned dead deltas (Astra). Now a default read reads no delta, ever. A round
seals a snapshot, folds exactly the deltas visible in it, over as many batches and ticks as that
takes, applies them and publishes; a default read reads the published cut alone.

1. *Seal.* The round's first statement reads the last delta id allocated so far (`last`,
   `pg_sequence_last_value()` of the deltas' sequence, 0 while it is null: a fresh sequence's
   `last_value` reads 1 before any id is allocated, which a prototype round took for an id and
   passed) and checks the low-water mark's condition (below); its second takes the snapshot `S_r`
   (`pg_current_snapshot()`), the greatest delta id visible in it (`seal_max`), and the ids of this
   database's transactions running at it, read as E11's barrier reads them (contract, "Changing
   workflow code (E11)", step 3: each backend's `backend_xid` in `pg_stat_activity` after
   `pg_stat_clear_snapshot()`, then `pg_prepared_xacts`), which leave out the caller's backend, with
   its own transaction's xid when it holds one (`pg_current_xact_id_if_assigned()`, read when the
   job starts: the job writes no delta, so an xid its own first write assigns covers none),
   recorded in the fold's own row with the sealing transaction's xid (`seal_xid`).
2. *Fold.* Batches take, in id order from `low` up to `seal_max`, the deltas `S_r` sees
   (`pg_visible_in_snapshot(xact, S_r)`: `xact` is the writer's top-level transaction id, which the
   delta records, since a row's `xmin` is a subtransaction's id when the writer ran in a savepoint
   and a snapshot lists only top-level ids) other than the sealing transaction's own (`xact <>
   seal_xid`), lock them `FOR UPDATE SKIP LOCKED`, delete them and keep their sums in the run's
   memory, one statement a batch; the run writes each key's pending row once, its flush (one live
   row per key and one run per transaction, below). A delta in flight at the seal
   is passed over; it commits later, the next seal sees it, and that round folds it. The sealing
   transaction's own deltas are passed over the same way, explicitly: a snapshot leaves its own
   transaction's xid out of its in-progress list (`GetSnapshotData`, procarray.c 15:2364–2369,
   16:2315–2320, 17:2291–2296, 18:2289–2294), so once any later xid has ended,
   `pg_visible_in_snapshot` calls them visible (probe `/tmp/e18r3/probe_ownvis.py`: false before
   another session's later xid commits, true after), and a round that folded them would publish part
   of a transaction that no snapshot sees (probe `probe_b1.py`, "own visible": a transaction that
   enqueued, folded a round and then claimed and completed its task published a `ready` of 2 when no
   committed state ever had more than 1).
3. *Apply.* Batches take the queues and routing keys with a live pending row, in key order, at most
   165 a batch, and write each one new cut row of generation `r`: its newest earlier cut row plus
   its pending row (per routing key, its six gauges; per queue, its six gauges summed over its
   keys, its transitions and its histograms). They delete that pending row and the key's cut rows
   older than its newest published one (at most one). A cut row is written once and never updated.
4. *Publish.* With the last apply batch, the round inserts `(gen = r, as_of = the seal's time,
   low)` into `ripresa.metric_published`, and deletes that table's rows ten generations old.

The published cut is the counts of `S_r`: after round `r`, the deltas folded so far are exactly
those `S_r` sees, since round `r` folds each one `S_r` sees that no earlier round folded (every
earlier seal's deltas are visible in `S_r`) and none it doesn't. A late commit is folded by the
first round whose seal sees it; a rollback's delta is never visible, nor a savepoint's rolled back
inside a writer that commits (its row is dead, though its top-level xid commits). `specs/MetricRounds.tla`
checks this, the low-water mark, the batch budget, the repair's witness and, since round 4, what an
open run costs a reader with TLC (round 4: 27 checks, all as expected, host JDK 21, two workers, one
at a time, `/tmp/e18r4/tlc_all.log`). Every run of the job is a transaction's, a tick's (committed
as the run ends) or the folder's; the folder's transaction runs the job once, before or after its
insert, and holds the fold until it commits, as long as it likes while others commit. A run seals
and publishes at most once, its fold batches take deltas into its memory, and its flush writes each
key's pending row once. The model counts, per probe a reader makes, the entries an open run's
transaction wrote that the reader can't see: generations, and per key the pending row of the round
after the committed generation, the newest cut row and the directory row; `ReaderSkipsBounded`, at
most one of each, holds in every state, open runs included, where the logical invariants hold in
the states readers see (no run's transaction open). Its correct configurations: three writers, the
first of which is also the folder, two of them on the hot key, so its live pending row spans two
batches and the apply takes more than one (2,609,452 states); two writers that may roll their insert
back in a savepoint and commit, the folder among them (88,387); the repair at READ COMMITTED beside a
running fold, one lost delta, two repairs (704,328); and, for the abort and retry histories, a run of
the folder's rolled back in a savepoint (the mark with it) and retried in its transaction, the
folder's transaction aborted after its run, and a tick's run aborted, each restoring the fold's state
at the run's start (585,164). Every reachability witness is reached: the folder passing over its own
delta and a later round folding it, the bound reached (an open run's generation, and a key's pending
and cut row, unseen at once), a writer committing while the folder holds its finished run open, a run
stopped mid-fold with the round going on in a later one, a retried run publishing in the transaction
whose savepoint rolled the first back, and a rolled-back run that had published. The broken variants
are caught: R3-B1's two, a folder's transaction running the job again after its run, as round 3
allowed (`ManyRuns`: a second uncommitted generation, `ReaderSkipsBounded`, 4,854 states), and round
3's pending row written by every fold batch of a run (`FlushPerBatch`: two uncommitted pending rows of
the hot key, `ReaderSkipsBounded`, 3,073 states); and as before: round 1's partial fold publishing its totals
(`CutIsSnapshot`), a `low` that passes the last id folded without the horizon (`ExactNowCorrect`),
a seal that leaves its own xid out (R2-B1, `ExactNowCorrect`: its own delta below `low` after it
commits, in 12 steps), a round that folds its own transaction's delta (`CutIsSnapshot`), round 2's
pending row per batch (R2-B3, `BatchBudget`), and two repairs without the witness, or computing in
the lock's statement (`NoOvercount`).

**One live pending row per key** (R2-B3). Round 2 inserted a pending row per key and batch, so a
key's pending rows grew with the round, not with a batch: 60,000 deltas of one routing key left 607
pending rows for it and 607 for its queue, and applying the key into its one insert-once cut row
deleted 607 rows in one batch (Astra). Enforcing the 500-row rule would have stalled publication
forever. Round 3 had each fold batch, for every key it touched, read the key's live pending row of
the round, insert the new cumulative row (the old sums plus the batch's) under the next batch number,
and delete the old one, in the batch's one statement; round 4 does the same once per run, in the
run's flush, with the sums of every batch of the run (R3-B1, "One run per transaction", below). The table's key is `(round, queue, task,
version, batch)` with `batch` descending, so a key's live row is the first entry of its range, as
its newest cut row is of `(key, gen)`: a pinned horizon keeps the superseded rows behind it, where
neither the fold nor a read goes. Every requirement holds: a fold batch writes at most 100 rows, a
flush batch at most 497 and an apply batch at most 496 (rule (f) above), whatever one key's share of
the round; the partial sums stay exact-now-readable in every committed state, since a run's deletes
and its flush, and an apply batch's cut rows and its pending deletes, commit together; each cut row
is still inserted once; nothing on the hot path changes. The directory row a routing key needs is
written by the flush that first gives it a pending row, so the per-key reads find a key before its
first cut row. On the round-4 prototype (`/tmp/e18r4/probe_budget.py`, runs under a 20 ms budget,
each in a transaction of its own, every batch's rows counted the same way): 60,000 deltas of one
key, 16 runs, batches of at most 99 (fold), 4 (flush) and 5 (apply) rows; 1,000 keys of 60 deltas
interleaved, two rounds (the second's flushes superseding pending rows its earlier runs wrote), 131
and 121 runs, at most 99, 496 and 330 rows; one live pending row per key and exact-now equal to the
table after every run checked, the published cut equal to the table. On the round-3 prototype (`/tmp/e18r3/probe_b3.py`, every batch in a transaction of its
own, its rows counted from `pg_stat_xact_user_tables` before and after): Astra's 60,000 deltas of one
key took 607 fold batches of at most 104 rows, left one live pending row for the key and one for
its queue, and one apply batch of 7 rows published 60,000, exact-now answering 60,000 at every
point checked (with a test-sized `K`); 1,000 keys of 600 deltas each, interleaved so that every
batch touched 99 keys, took 6,061 fold batches of at most 300 rows and 7 apply batches of at most
331 (496 in a third round, each key then also deleting a superseded cut row), exact-now 600,000
throughout; 99 queues of one key each, two deltas a key, gave the worst fold batch, 496 rows.
Round 2's protocol as the control (99 deltas and one key a batch, as Astra ran it): 607 pending rows
per key and apply batches of 609 rows.

**One run per transaction** (R3-B1). READ COMMITTED gets rid of old snapshots, not of newer rows
another transaction hasn't committed. Round 3 let the folder run any number of rounds in one
transaction (an application calling `tick` again and again), and a reader looking for the newest
committed generation passed every generation that transaction had written first (Astra: with the
folder's transaction open over 0, 2,000 and 10,000 rounds, each with newly committed work, the
newest-generation lookup cost 2, 25 and 120 buffers, a one-queue `metrics` 6, 30 and 125, `demand`
9, 33 and 128). The same holds within one run for pending rows: round 3's fold batch wrote a key's
new pending row each time, so a run of many batches over a hot key left as many uncommitted
versions of it. Round 4 bounds both by a constant:

- *The mark.* The fold's one row (`metric_fold`) records `run_xid`, the transaction whose run last
  wrote it, set with `pg_current_xact_id()` by the run's one update of that row (the run's state,
  written once as it returns). A later call compares it with `pg_current_xact_id_if_assigned()`: in
  the transaction that ran, they're equal (a run's update assigned the xid), and the job skips with
  `{"skipped": true, "reason": "ran_in_transaction", "next_due_at"}`, `next_due_at` now while a round
  is open, so `tick`'s report lists it among its skipped jobs and its `next_due_at` says when to
  call again. In any other transaction they differ (`xid8` is epoch-qualified, so a stale mark never
  matches after wraparound). A savepoint rolled back over the run restores the row, the mark with
  it, and a retry in the same transaction runs; a transaction that aborts leaves the row as it was,
  and the next transaction's call runs. The transaction keeps holding the fold (`tick_lock(80)` and
  the row's lock) until it ends, so other ticks skip the job meanwhile, as they did in round 3.
- *One seal and one publication a run.* A run that has published returns; a round spread over
  several runs takes several transactions.
- *The sums in the run's memory.* A fold batch locks and deletes its deltas, and keeps their sums
  per key in the run's own variables (arrays, compacted by key as they grow), writing nothing else.
  The run writes each key's pending row once, its *flush*, when the round's fold ends or when the
  run stops early: the key's new cumulative row under the round's next batch number, the row it
  supersedes deleted, or on its first appearance its directory row, 248 keys a batch. The memory
  exists only inside the one call of the job, whose writes commit or roll back together, so no
  statement anywhere sees deltas deleted whose sums aren't in a pending row: another transaction
  sees the deltas until the run's transaction commits, and the flush with them after; the run's own
  transaction can't read between its batches. Exact-now and the per-key read are as exact as in
  round 3, in every committed state.
- *The budget.* A run stops folding once its elapsed time plus its flush's estimate reaches the
  budget, the estimate being its keys at the flush's cost a key as earlier runs measured it (a
  running average kept in the fold's row), and before a fold batch could take its keys past 2,480
  (two keys a delta at most, so ten flush batches): the flush, which the run owes for the deltas it
  deleted, overruns the budget by at most ten batches. Rule (f) holds for every batch: 100 rows a
  fold batch, 497 a flush batch, 496 an apply batch.

So an open run's transaction leaves at most one uncommitted generation and, per key, one pending,
one cut and one directory version, however many times it calls `tick`, however many batches its
run takes and however long it then stays open, and a READ COMMITTED probe passes at most one entry
it can't see before the one it finds. The alternatives cost more: refusing `tick` in a transaction
that already ran it would break an application's retry loop, where skipping reports what happened;
committing per batch isn't open to a job inside `tick`'s one transaction (section 8); keeping a
pending row per batch and having readers skip by a stored bound would put the bound in every read
and a version per batch back into the index; and a reader that waited for or refused an open fold
would make every read depend on the folder.

Probes (`/tmp/e18r4/probe_r3b1.py` and Astra's own script run unchanged on the round-4 prototype,
`/tmp/e18r4/run_astra_open_folder.py`, PostgreSQL 17, buffers on :55442 under the bench lock; the
entries a probe returned from each index read from `pg_stat_get_xact_tuples_returned` before and
after it, so a probe that finds its row first returns 1):

| Astra's open folder: rounds attempted in one open transaction | 0 | 2,000 | 10,000 | after its commit |
|---|---|---|---|---|
| round 4: runs (the rest skipped) | 1 | 1 (1,999) | 1 (9,999) | |
| newest-generation lookup, buffers / entries returned | 2 / 1 | 2 / 2 | 2 / 2 | 2 / 1 |
| one-queue `metrics`, `demand` | 6, 9 | 6, 9 | 6, 9 | 6, 9 |
| `p_fresh`, `metric_key_now` (their committed deltas in range: 0, 2,000, 10,000) | 10, 8 | 64, 62 | 278, 276 | 278, 276 |
| control, round 3's rounds piling up (`many_runs`): lookup buffers / entries | 2 / 1 | 25 / 2,001 | 120 / 10,001 | 3 / 1 |
| control: `metrics`, `demand`, `p_fresh`, `metric_key_now` | 6, 9, 10, 8 | 30, 33, 89, 87 | 125, 128, 394, 392 | 8, 11, 69, 67 |

Astra's script itself gave 2, 6, 9 buffers at 0, 2,000 and 10,000 rounds on round 4 (its assertion
that the reader's buffers grow tenfold fails, as it should) and reproduced its own numbers on the
control. `p_fresh` and `metric_key_now` grow only by the committed deltas in their range, which
`K` bounds. One run over a hot key (5,000 deltas, 51 fold batches, one flush), its transaction then
left open while 5,000 and 10,000 further transitions committed: the lookup returned 2 entries, the
key's pending probe 1, its cut probe 1, its directory probe 1, `metrics` and `demand` 4 and 7
buffers throughout (6 and 9 after its commit); the control writing a pending row every batch
(`flush_per_batch`, round 3's protocol inside one run) made the key's pending probe return 51. A
run rolled back in a savepoint and retried in the same transaction, a run whose transaction
aborted and was retried by the next, and 200 runs rolled back in savepoints before one was kept:
every probe returned at most 2 entries, buffers 6 and 9 for `metrics` and `demand`; after each
history exact-now and the default read equal the table and no delta is left below `low`.

*What the rule costs the fold* (`/tmp/e18r4/bench_fold.py`, :55442 under the bench lock, load 14
to 31, so indicative). Round 3's fold against round 4's, 20,000 deltas after a warm-up round, runs
of a 100 ms budget each in a transaction of its own until the round publishes; deltas folded a
second of the runs' time, the median of three repetitions, with the first run's deltas (a tick's
capacity) and the longest run:

| workload | round 3 (99 a batch) | round 4 (99 a batch) | round 4, 495 a batch |
|---|---|---|---|
| one hot key | 78,000/s; first run 198–6,732; longest 105 ms | 135,000/s; 4,455–20,000; 125 ms | 229,000/s; 16,830–20,000; 105 ms |
| 100 keys over 10 queues | 9,000/s; 891–2,772; 350 ms | 62,000/s; 3,564–12,474; 124 ms | 71,000/s; 495–19,305; 337 ms |
| 10,000 keys over 10 queues | 500/s; 792–1,683; 1,220 ms | 8,900/s; 693–2,277; 384 ms | 11,100/s; 495–1,485; 279 ms |

Writing a key's pending row once a run, not once a batch, is what round 3 paid for per batch, so
round 4 folds faster on every workload (round 1's 69,000 a second was for its totals, without
pending rows). The flush's cost a key is what bounds a run with many keys: 10,000 keys flush at
about 0.05 to 0.07 ms a key, so such a run stops folding at 1,000 to 2,300 deltas. The first
prototype estimated the flush at three times a delta's fold time, and its runs on that workload
took up to 6.9 s of a 100 ms budget; it also deleted superseded pending rows through a join the planner ran
as a nested loop over the round's rows. Measuring the cost a key, and deleting by the tid each
key's own probe returned, brought the longest run to 1.4 to 3.8 times the budget, the flush of up
to 2,300 keys being the excess. Rule (f)'s 99 deltas a fold batch stay: 495 gains little and makes
a batch's time coarser. With `tick` every second (`bench_fold.py live`: `tick(null, 100)`, its
metrics job last, 32 claimers claiming 10 and completing each, 8 producers, one queue, 60 s, load
rising from 20 to 46): 1,410 transitions a second, 1,279 folded a second under load, 30 rounds
published in 60 ticks (a round sealed in one tick and published in the next whenever the first
ran out of budget), the metrics job's median 54 ms and longest 432 ms. The fold kept within 10% of
the transitions and the unfolded deltas stayed under 7,700, well inside `K`, but grew over the last
ten seconds (3,454 to 7,626) as the load rose, and were all folded two ticks after the load
stopped. Round 3 would have run a second round in the same tick; round 4 can't publish twice in a
run, so each tick folds at most one round's deltas, and a run that publishes early leaves its budget
unused (Part 4, Q18).

**The default read** takes `metric_published`'s newest row (the first entry of a backward scan of
its key) and, per queue and per routing key in scope (routing keys from an insert-only directory,
`metric_key_dir`), the newest cut row with `gen` at or below it: one index descent and one live
entry each. It reads no delta and no pending row. A pinned snapshot can't make it visit more: a cut
row is never updated; a superseded one is deleted only once a newer one is published, and lies
below it in the key's `(key, gen)` order, where a backward scan from the bound never goes; the open
round's rows lie above the bound, outside the index condition; old `metric_published` rows go from
the front of its key. What a pinned snapshot keeps is still in the index, so the index grows a
level at a time: at 100,000 pinned dead deltas a default read of 100 routing keys went from 204 to
304 buffers as the cut index grew from one level to two (Part 3.2; 204, 204 and 304 again on the
round-3 prototype, `rerun_b3.py`).

**Every read at READ COMMITTED** (R2-B2). That argument needs the reader to know the newest
generation, and finding it is a backward scan that passes every entry its snapshot can't see
first: a REPEATABLE READ reader whose snapshot is old, or imported from another transaction,
skipped every generation published since (Astra: 2, 238 and 1,186 buffers at 0, 20,000 and
100,000 later generations; 2, 238 and 1,185 on the round-3 prototype), and exact-now's lookups
of the newest cut row and pending row have the same shape. So `metrics`, `demand`, the per-key
read E11's drain calls (`metric_key_now`, below) and `recount_metrics` (2.1) run at READ COMMITTED
only: each raises `25000` at REPEATABLE READ or SERIALIZABLE before it reads anything
(`metrics: must run at READ COMMITTED, not REPEATABLE READ`, hint: call it in autocommit or a READ
COMMITTED transaction of its own, as the SDKs and the CLI do), as `drain_status` and `patched` do,
and is VOLATILE, so its statement takes a snapshot when it runs, never older than the call. An
imported snapshot exists only at those two levels (`SET TRANSACTION SNAPSHOT` needs REPEATABLE READ
or SERIALIZABLE), so it is refused too. When built, the four join section 3's isolation
restrictions, with this safety argument: they decide nothing, and the restriction bounds their
work. A READ COMMITTED statement's snapshot sees every generation committed before it began, so a
backward scan passes, above the newest it can see, only entries its snapshot can't: those committed
while it runs, and those of a transaction still open, which is at most one run of the job, holding
the fold. Round 3 claimed only the first kind; an open folder running round after round disproved
it (R3-B1), and one run per transaction now bounds the second kind at one entry per probe (below).

The envelope that remains is another session's: one that pins an old horizon keeps dead versions
from vacuum, and they cost what they cost every PostgreSQL read, the envelope of `tasks_ready`
(section 7). A READ COMMITTED read still finds the newest generation first and takes one live entry
per key, since everything that session keeps lies below it in each key's order, and its indexes
grow a level at a time. On the round-3 prototype (`/tmp/e18r3/probe_b2.py`, :55442 under the bench
lock, the same numbers on :55440), with another session
pinning its snapshot while 0, 20,000 and 100,000 later generations were published (with as many cut
rows of one routing key and dead pending rows of its open round), read on the reader itself: the
newest published row 2, 3 and 3 buffers; `metrics` 6, 8 and 9 (one queue: 6, 8, 9); with `p_fresh`
10, 15 and 16; `metric_key_now` 8, 13 and 14; `demand` 9, 11 and 12; each equal to the table, and
the pinning session's own call refused with `25000`.

**Exact now, within a physical bound.** With `p_fresh`, the read adds to each key's newest cut row
of any generation the key's live pending row of the open round and the deltas with `low ≤ id <
low + K` (`K` = 20,000), in one statement. A delta is never updated, so each id has at most one
index entry, live or dead: the range visits at most `K` entries however many dead ones another
session pins, and each key in scope costs two probes, its newest cut row and its live pending row,
each passing at most one entry an open run wrote ("One run per transaction", above). Every delta below
`low` is folded or aborted, so while the last id allocated is below `low + K` the sum is exact for
the read's snapshot. Past that the read can't answer: `metrics(p_fresh => true)` returns the
published cut with `ripresa_metrics_exact` 0. E11's per-key read is the same read for one routing
key, `ripresa.metric_key_now(p_queue, p_task, p_version)` returning `(answered, scheduled, ready,
held, running, waiting, quarantined, as_of)`, `answered` false past the bound: E11's inventory and
drain count (E18's build round 7) take it as "can't say".

**E11's drain count on the per-key read** (build round 7). E11's engine round 1 found that its
barrier's snapshot step compares each backend's `backend_xmin` with the drain's mark, and a
snapshot's xmin is cluster-wide, so a long transaction anywhere in the cluster keeps `drain_status`
`settling` while this database is busy (decided for 1.0: conservative, never a false `empty`). When
round 7 moves the count onto `metric_key_now`, the read's "can't answer" and the barrier's settling
combine in order, each conservative on its own:

1. The barrier first, as built: `settling`, with its `waiting_for`, until it has passed. No count is
   read before it passes: enqueues that missed the drain may still commit, so no count would be
   final.
2. Then the count, in a later READ COMMITTED statement of the call (versioning.md 2.6's exact
   check): `metric_key_now` for the drained key. `answered` with every live state 0 gives `empty`,
   final, since every enqueue that missed the drain has committed or aborted and the statement's
   snapshot holds its delta, folded or within the bound; `answered` with a state above 0 gives
   `draining` with the exact counts; `answered` false gives `draining` with each state of `live`
   null, as `drain_status` already reports a count it can't finish (`live` per state "exact or
   null", versioning.md 2.6, step 5), never `empty`. The next call reads the count
   again (the barrier, once passed, is recorded with `settled_at` and not run again).

What each wait means for a caller: the barrier waits on snapshots at or before the mark in this
database, whose xmin a long transaction in any database can hold back, and on this database's
transactions older than its horizon. The count declines while more than `K` = 20,000 delta ids
were allocated since `low`: under a write transaction of this database older than that (Q14), while
nothing calls `tick`, or past Q16's trail under sustained load; never for a transaction in another
database, since the fold reads only this database's. One long write transaction of this database
can cause both: while it runs the barrier waits on its xid and the count may decline; after it
commits the barrier passes at the next call and the count answers within about two rounds, once a
seal finds it ended and `low` moves past its deltas, so a caller may see `settling`, then `draining`
with `live` null for a tick or two, then the exact counts or `empty`. Neither order can give a false
`empty`, which needs the barrier passed and a count answered with zeros, in that order, in one call.
`ripresa versions status` tells the two waits apart: `settling` names the backend or transaction it
waits on (with the CLI's xmin hint, E11 round 1's decision); `draining` with `live` null says the
counts are behind, showing `ripresa_metrics_unfolded` and the `tick` lag. `version_inventory` takes
`answered` false the same way, the key's states null, as its contract's "every field says what it
knows" already allows. R3-B1's bound holds for both reads: `drain_status` refuses a transaction that
holds an xid, so it never runs inside a run of the job, and its statement passes at most one entry
per probe of another transaction's open run.

**The low-water mark.** A round's seal records `last` and the ids of this database's running
transactions, its own included when it holds one. When a later seal finds that every one of them
has ended (none is another backend's `backend_xid`, a prepared transaction's, or the checking
transaction's own xid any more, read the same way before that seal's snapshot), every delta with an
id up to the recorded `last` is
visible to the later snapshot or aborted: a delta's transaction has its id before the delta does
(the delta is written after the task row, or, for a repair, after its witness row), and the id was
allocated before `last` was read. That round folds them all and publishes `low = last + 1`.
**The sealing transaction counts** (R2-B1). Left out, as E11's reads leave out the caller's backend,
it let a second round in the same transaction find the first round's set ended and publish `low`
past its own delta, which its rounds had passed over and which, once it committed, stayed below
`low` forever (Astra's `own_writer_seal`: default 0, exact-now 0, tasks 1). Counted on both sides,
recorded at the seal and still running when the same transaction checks, its deltas wait: the
first round whose seal sees it committed folds them and moves `low` past them (probe
`/tmp/e18r3/probe_b1.py` on the round-3 prototype: Astra's case, enqueue and two rounds in one READ
COMMITTED transaction, then three rounds, gives default 1, exact-now 1, tasks 1, no delta left
below `low`; round 2's seal as the control gives 0, 0, 1 with the delta stuck below `low`; a late
READ COMMITTED writer, an older REPEATABLE READ one, a released savepoint and one rolled back
before the commit all end exact, nothing below `low`). So `low` moves at most once per transaction
that held an xid when its `metrics` job started, a tick whose earlier jobs wrote; later rounds in it
publish without moving `low`. Under load `low` trails by about a tick's deltas. A write transaction
of this database that runs longer holds `low` back, and past `K` deltas exact-now says it can't
answer until it ends; the default read is unaffected. Only this database's transactions count: transaction ids are server-wide, and with the
snapshot's `xmin` instead, a long transaction in another database on the shared server stopped
every exact-now read of the prototype.

**What one call reads,** in one statement and so one snapshot (2.1):

| Part | Reads | Bounded by |
|---|---|---|
| the published generation | the newest `metric_published` row: one entry | constant |
| cut rows | per queue in scope one probe of `metric_queue_cut`, whose row carries the queue's six gauges as well as its transitions and histograms, so `ripresa_tasks` needs no per-key row; per routing key only where a sample needs one (the oldest-ready probes below; E11's per-key read) | queues, one live entry each, whatever is pinned; per-key probes as below |
| with `p_fresh` only | per routing key in scope, the newest cut row of any generation and its live pending row of the open round; deltas with `low ≤ id < low + K` | two probes per key, one live entry each; at most `K` delta entries; else "can't answer" |
| the oldest ready task | per queue, its routing keys in directory order (`metric_key_dir`, one probe of `metric_key_cut` each) and, for each whose published `ready` is positive, one probe of `tasks_ready`; at most 1,000 keys a queue | routing keys with work, to 1,000 a queue; past it the age is a lower bound |
| queues, live workers | `ripresa.queues`; `workers_seen` from now less 30 s | queues; live workers |
| notification queue | `pg_notification_queue_usage()` | constant |
| `tick` lag | `maintenance_lag(100)`'s probes (Part 3.2) | index heads, the running set to 100 tasks (running's lag left out when none of them has expired and more run), retention 20 rows |

It is VOLATILE PL/pgSQL, refusing REPEATABLE READ and SERIALIZABLE before anything (above), with
`plan_cache_mode = force_generic_plan`, `jit`, sequential scans, bitmap scans and sorts off, as the
operator reads: a SQL function is planned again on every call on PostgreSQL
15 to 17, and the prototype spent 12 ms a call planning. Every growing table is reached through an
index. `metrics(p_queue)` reads only that queue's rows, through static branches for one queue and
for all (S5); with `p_fresh`, the deltas of the range whatever the queue (they have no queue index).

The one part whose work a long snapshot can still grow is the oldest-ready probe: it is a claim's
own head probe of `tasks_ready`, which walks the dead ready entries a long transaction pins before
any claim does, inside section 7's envelope.

**Its cost** (Part 3.2): with 1M pending and 10M finished tasks on :55442, a scrape of all 10
queues and 100 routing keys took 3.5 ms at the median (mean 4.2, p95 6.7, p99 9.3; 414 buffers), one
queue's 0.55 ms, and `maintenance_lag()`'s probes 0.5 ms more. It reads no task row but one head
per routing key with work, so the history and the backlog don't change it; the head probes are
most of its buffers. So the target holds at the median on the shared machine (load average 7 while
it timed), not at the 95th percentile, and E16's reference machine certifies it. With `p_fresh`,
unfolded deltas add 0.6 ms at 500, 2.4 ms at 2,000 and 5.3 ms at 5,000, and 20,000 dead deltas a fold
left before vacuum add 1.8 ms: hence the default. The fold took 2.2 ms per batch of 150, about
69,000 deltas a second. Those are round 1's numbers, for round 1's totals. Round 2's default read
replaces the totals' scans by one probe per queue and per routing key: on the small database its
100 routing keys cost 204 buffers, against round 1's 216 for the same counter rows (Part 3.2); its
fold adds the apply step, a second write per key and round. The build's `bench/metrics.py` times
both at 1M pending and 10M finished, and E16 certifies the 5 ms.

**Exactness, field by field:**

- Counts (gauges, totals, histograms): exact as of the published cut's snapshot, whose age the
  scrape reports (`ripresa_metrics_age_seconds`, about a second while workers call `tick`); with
  `p_fresh`, exact for the scrape's snapshot (`ripresa_metrics_exact` 1) while fewer than 20,000
  deltas were written since `low`, else the published cut (`ripresa_metrics_exact` 0).
  `ripresa_metrics_unfolded` is the deltas written since `low`, an upper bound on those not in the
  cut: it grows when `tick` stops folding, which `ripresa_tick_lag_seconds` shows too, or while a
  long write transaction holds `low` back.
- The oldest ready task's age: the oldest head of claim order over the queue's routing keys. Exact
  when a routing key's ready tasks share a priority and the queue has at most 1,000 routing keys;
  with mixed priorities or more keys a lower bound (a task behind a higher-priority head, or of a
  key past the cap, may be older). Routing keys are a parameter of the envelope (Astra): the
  one-queue read stays flat as other queues' keys grow, but a queue's own keys cost a probe each
  for this sample, which the cap bounds. The age is from the head's `run_at`: for a task a limit
  admitted, that is when it was due before it was held (T21 keeps it, G1b), so the time held counts
  (its `entered_at` is the admission). `ready_versions`' `oldest_run_at` is the same `run_at`.
- Live workers: exact (workers seen within 30 s; their registrations are bounded by the fleet).
- `tick` lag per job: `maintenance_lag()`'s answer, with its `capped`.

### 2.3 Latencies

**Decision: the engine computes schedule-to-start and attempt duration, bucketed per queue; the SDK
computes claim latency and step durations as OpenTelemetry histograms.**

| Latency | Computed by | How | Cost |
|---|---|---|---|
| schedule-to-start: from when a task was last due (its `run_at`: a release and a limit's admission keep it, so time held by a limit counts) to its claim | the engine | the trigger reads the claimed row: `NEW.entered_at` (the claim's fence time) less `OLD.run_at` | none: it rides on the claim's delta |
| attempt duration: from the claim to the attempt's end, per outcome (`succeeded`, `failed` with lost and cancelled, `suspended` for sleeps, waits and releases) | the engine | the trigger reads `NEW.entered_at − OLD.entered_at`: on a transition out of `running` the old row's `entered_at` is the claim's time (2.1) | none: it rides on the attempt's last delta, with no read of `attempts` |
| claim latency: a claim call's round trip | the SDK | `ripresa.client.operation.duration` with `ripresa.operation = claim` | a clock read per call |
| step duration, and every call's round trip | the SDK | `ripresa.step.duration`; `ripresa.client.operation.duration` by operation | a clock read per step and call |

Why: the engine sees every attempt, including the ones whose worker died (the attempt ends `lost`
when `tick` reaps it), on one clock, whichever SDK ran it; an operator sees the latencies in
`metrics()` with no SDK running, and the TypeScript SDK in 1.1 gets them for nothing. The engine
can't time its own call (section 1 allows the wall clock only in `tick`'s budget), and it never
sees a step that hasn't checkpointed, so those two stay in the SDK. A released task keeps its
`run_at` (section 7), so its next schedule-to-start includes the attempt that released it: the
metric measures how long work waited since it was first ready, which is what an operator scales on.
A task a concurrency or rate limit held and admitted keeps its `run_at` too (T21, G1b), so its
schedule-to-start includes the time it was held: a rate-limited queue's backlog shows as latency.

Alternatives: everything in the SDK costs the engine nothing, but an operator without the SDK's
exporter sees nothing, a worker that crashes reports nothing about its attempt, workers' clocks
differ, and each SDK must agree to the bucket. Everything in the engine can't see client latency.

The buckets are fixed for 1.x, in seconds: 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10,
30, 60, 300, 900, 3600, and `+Inf` (durable work waits and runs from milliseconds to an hour). The
SDK's histograms use the same boundaries, so the two can be read on one dashboard.

### 2.4 The demand read for autoscalers

**Decision: `ripresa_v1.demand(p_queue text, p_cap int default 10000)` returns one row
`(ready bigint, running bigint, counts_as_of timestamptz, counts_exact boolean, due bigint,
due_as_of timestamptz, due_unknown boolean, oldest_ready_age_ms bigint)` for one queue,** for
observers, at READ COMMITTED only (2.2). KEDA's PostgreSQL scaler runs a query that returns one
number and divides it by `targetQueryValue` to get replicas; `activationTargetQueryValue` decides
scaling from zero. So:

```yaml
triggers:
  - type: postgresql
    metadata:
      query: "select ready + running + due + case when due_unknown then 1 else 0 end from ripresa_v1.demand('orders')"
      targetQueryValue: "16"            # the worker's concurrency
      activationTargetQueryValue: "0"   # any ready or due task, or due work unknown, wakes one worker
    authenticationRef: { name: ripresa-observer }
```

- `ready` and `running` come from the published cut while it is less than 10 s old. When it is
  older, which happens when no worker runs `tick` (a deployment scaled to zero while producers
  enqueue), `ready` is counted through `tasks_ready` up to `p_cap` and `running` through the
  running set, which worker concurrency bounds.
- **`due` is the work no worker has promoted yet** (round 1's S4): `scheduled` tasks of the queue
  whose `run_at` has passed (delays, retries, sleeps) and waiting tasks whose wait timed out. A
  scaled-to-zero deployment has no `tick` to promote them, so without `due` a task delayed by a
  second stays `scheduled` forever and nothing wakes a worker (Astra). It is counted along
  `tasks_scheduled` and `waits_deadline` from their heads. Neither is led by the queue
  (`tasks_scheduled` is `(run_at, id) where state = 'scheduled'`, `waits_deadline` `(deadline_at,
  task_id)`), and no index is added (decided): each walk is global, visits due entries in due
  order, checks each one's queue (the task row, by key), and stops at the first entry not yet due,
  or after `p_cap` due entries. With workers running, `tick` keeps these heads near empty; at
  zero, they hold what came due since the last `tick`, of every queue.
- **Past the cap, due work is unknown, never an exact 0** (R2-B4). A walk that reaches an entry
  not yet due, or the end of its index, has seen every due entry: `due` is exact. One that stops
  at its cap while entries are still due can't exclude due work for a queue it found none for:
  10,000 due tasks of queue `first` ahead of one of queue `last` made round 2's walk return 0 for
  `last` on every poll, with no worker running to change it (Astra). So it sets `due_unknown`,
  with `due` what it counted, a lower bound, for every queue, and the KEDA example activates one
  worker on unknown. That worker's `tick` promotes the due work of every queue (`promote` is
  global), the ready counts then show it, and the walks, emptied, are exact again. The price is
  that past the cap every scaled-to-zero queue wakes one worker until a `tick` runs; no separate
  tick service is needed. On the round-3 prototype (`/tmp/e18r3/probe_b4.py`, Astra's fixture):
  before any `tick`, `last` read `due` 0 with `due_unknown` true on three polls (KEDA's value 1),
  `first` `due` 10,000, unknown, and a queue whose one task was due in ten minutes `due` 0,
  unknown; after one `tick` and the rounds it ran, `last` read `ready` 1 and `due` 0 exact, `first`
  `ready` 10,000, and the other queue `due` 0 exact (KEDA's value 0).
- **Each field carries its own `as_of`** (R2-B4): a field is exact only for the time it says.
  `ready` and `running` come from one source in one statement, the published cut while it is
  less than 10 s old (`counts_as_of` its seal time, `counts_exact` true), else the counts
  (`counts_as_of` the read's fence time, `counts_exact` false when `ready` reached `p_cap`). `due`
  comes from the walks, in the same statement (`due_as_of` the fence time they compared due times
  with; exact unless `due_unknown`). One snapshot for all three would make `ready` and `running`
  the exact-now read, up to `K` delta entries a poll, and the cut can't hold due work it didn't
  see. So KEDA's sum mixes the cut's time and the read's: a task promoted after the seal is in
  neither until the next round publishes, and one finished since the seal is still in `running`,
  a skew within the cut's age, never a lost activation, since due work is in `due` or unknown and
  a cut older than 10 s gives way to the counts.
- Either way the read is bounded, and the case that matters most, waking from zero, is the one
  where the cut can be stale.
- Demand is ready plus running, not the ready backlog alone: a deployment sized on the backlog
  shrinks while its tasks still run, and its workers then drain them under `shutdown_grace`.
- `oldest_ready_age_ms` is 2.2's lower bound, for scaling on latency (KEDA's `metricType: Value`).
- The cost is `metrics()`'s default read for one queue and the `due` walks, or the capped counts:
  at most `p_cap` index entries each. KEDA queries once a polling interval per scaled object (30 s
  by default).

Alternatives: `metrics()` filtered in the query works, but it can't fall back from stale counters,
and an autoscaler shouldn't parse rows; a per-queue view can't take the cap.

### 2.5 `ripresa_v1.explain(task)`

**Decision: `ripresa_v1.explain(p_task_id uuid)` returns one `jsonb` object, or `NULL` for an
unknown task: `{"task_id", "state", "reason", "since", "facts", "next", "message"}`.** `reason` is a
code from the table below, `<state>.<cause>`, covered by the versioning policy like a metric name;
`since` is when the task entered that situation when the engine knows it, else null; `facts` holds
what the reason rests on, by name; `next` says what happens next on its own (`{"at", "what"}`) and
what an operator can do (`"actions"`: `resume`, `cancel`, `resume_queue`, `raise_limit`,
`start_worker`, `run_tick`); `message` is one English sentence built from the rest, which the CLI
prints and the policy doesn't cover (like log messages). It is an observer read (Part 4, Q1).

**How it classifies** (round 1's B4). Round 1 took the first matching row over what survives in a
task's record, which can name a stale cause: a task that slept for 0 and then failed with a
one-hour retry is `scheduled`, its last attempt `failed`, but its last checkpoint is still the
sleep, and round 1 said `scheduled.sleep` (Astra). Now each state's reason comes from the row
itself and the current attempt (the one of `tasks.epoch`), in an order that mirrors what the engine
will do next:

1. **What `tick` or the next claim does first.** A passed start or total deadline of a task that
   isn't running (the next claim fails it, `200_claim.sql:221-235`, as does the `deadlines` job);
   for a running task, `tick`'s own precedence (`410_tick_running.sql:56-66`): a lost lease (with
   a pending cancellation it ends cancelled, past a total deadline failed, else reaped), then an
   enforced cancellation, then the total, run and progress deadlines.
2. **How the task entered its state:** `entered_by` (2.1), never a surviving checkpoint.
3. **Whether anything can take it now:** for a ready task, its queue's pause, then its limit's free
   slot (with none, the next claim parks it, `200_claim.sql:249-257`), then a live serving worker,
   then what is ahead of it.

A bounded read never proves an absence it didn't finish: when the scan of live registrations stops
at its cap without a match, the reason is `ready.worker_unknown`, not `ready.no_worker`. Workers
that are draining (`workers.draining`, as `ready_versions` already excludes them) serve nothing.

| State | `reason`, in order | When | `facts` |
|---|---|---|---|
| `scheduled` | `scheduled.past_deadline` | its start or total deadline has passed: `tick`'s `deadlines` job fails it | `deadline` (`start`, `total`), `at`, the `deadlines` job's lag |
| | `scheduled.overdue` | `run_at` has passed: only `tick`'s promotion is missing | `due_at`, the `promote` job's lag (as `maintenance_lag()` probes it) |
| | `scheduled.retry` | `entered_by` is `failed` (a handler's failure, OI-14): the current attempt failed and the task waits for its retry | `retry_at`, `attempt`, `failures`, `max_attempts`, the current attempt's `outcome`, `error_type`, `error_message` (500 characters) |
| | `scheduled.recovery` | `entered_by` is `lost` (OI-14): the current attempt's lease expired and the task waits for its recovery retry | `retry_at`, `attempt`, `losses`, `max_losses`, the current attempt's `outcome` |
| | `scheduled.sleep` | `entered_by` is `suspended`: the current attempt slept; the sleep is the current epoch's checkpoint whose `wake_at` is `run_at` | `step`, `seq`, `wake_at` |
| | `scheduled.continued` | `entered_by` is `succeeded`: `continue_as_new` with a delay | `run`, `run_at` |
| | `scheduled.delayed` | `entered_by` is `create`: never claimed, its first `run_at` ahead | `run_at`, `start_deadline_at` |
| | `scheduled.unknown` | none of these: a row from before provenance (`create` on a task that has run, or a code no scheduled task can have) | `run_at` |
| `ready` | `ready.past_deadline` | its start or total deadline has passed: the next claim fails it, not runs it | `deadline`, `at` |
| | `ready.queue_paused` | its queue is paused | `queue` |
| | `ready.limit_full` | its queue's or key's concurrency limit has no free slot (and it holds none of it): the next claim parks it (`held`) | `limit` (`queue` or `key`), `key`, `max_running`, `in_use` (`{"count", "capped"}`, counted to 1,000) |
| | `ready.no_worker` | the scan of live, non-draining registrations of its queue ended under its cap, and none registers `(task, version)` | `task`, `version`, the versions live workers do serve (up to 10), `live_workers` |
| | `ready.worker_unknown` | that scan reached its cap (1,000) without a match: absence unproven | `scanned`, `capped: true` |
| | `ready.behind` | a serving worker is live and ready tasks of its routing key are ahead of it in claim order | `ahead` (`{"count", "capped"}`, counted to 1,000 along `tasks_ready`), `live_workers` |
| | `ready.next` | nothing is ahead of it: the next claim of a serving worker takes it | `live_workers`, `waiting_ms` since `run_at` (for an admitted task, held time included: T21 keeps `run_at`), `entered_by` (released, retried at once, woken, admitted, resumed, promoted) |
| `held` | `held.past_deadline` | its start or total deadline has passed | `deadline`, `at`, the `deadlines` job's lag |
| | `held.concurrency` | its limit exists (`task_detail`'s `flow`) | `limit` (`queue` or `key`), `key`, `max_running`, `in_use`, `owed`, `held` (each counted to its cap) |
| | `held.rate_limit` | `held_by` names a rate bucket whose rate is set (E09, contract "Rate limits"): it waits for a token | `limit` (`queue` or `key`), `key`, `rate_limit`, `rate_interval_ms`, `rate_burst` (as a claim reads them: 1,000 ms and the limit by default), `tokens` now, `next_token_at` (null with a token now); `next.at` the bucket's next admission (`held_due`), else its next token |
| | `held.rate_removed` | `held_by` names a bucket whose rate was removed: the `flow` job retires it and releases the task | `limit`, `key`, `waiting_ms` since `entered_at` |
| | `held.limit_removed` | `held_by` names neither a slot limit nor a bucket: its concurrency limit was removed (the message says so while `flow_removed` remembers it), or a retired bucket's late hold | `waiting_ms` since `entered_at` (the `flow` job has no due head to probe) |
| `running` | `running.lease_expired` | its lease has expired on the database clock | `worker_id`, `expired_at`, `will`: what `tick` will do (`cancel`, `fail` past its total deadline or when the recovery retry would fall at or after it, `recover`: a loss charged, the recovery backoff, or `quarantine`: the loss that exhausts `max_losses`), `losses`, `max_losses`, the `running` job's lag |
| | `running.cancel_due` | its pending cancellation's one lease has passed: `tick` enforces it | `requested_at`, `enforced_at` |
| | `running.past_deadline` | its total, run or progress deadline has passed, in that order, and `tick` hasn't failed it yet | `deadline`, `at`, the `running` job's lag |
| | `running.cancel_requested` | a cancellation is pending, not yet due | `requested_at`, `enforced_at` (`cancel_requested_at` + `cancel_lease_ms`) |
| | `running.active` | otherwise | `worker_id`, its host and SDK as registered, `draining`, `seen_ms_ago`, `attempt`, `started_at` (`entered_at`), `lease_expires_at`, `deadline_at` |
| `waiting` | `waiting.past_deadline` | the task's own total or start deadline has passed: `tick` fails it | `deadline`, `at` |
| | `waiting.overdue` | its wait's deadline has passed and `tick` hasn't timed it out | `deadline_at`, the `waits` job's lag |
| | `waiting.message` | a `receive` wait | `topic`, `step`, `since`, `deadline_at` |
| | `waiting.children` | a child wait | `mode` (`all`, `first`), `children`, `open` (`{"count", "capped"}` through `tasks_open_children`), the first 10 `child_ids`, `deadline_at` |
| | `waiting.unknown` | no wait row (a row the engine never writes) | |
| `quarantined` | `quarantined.<type>` for `nondeterminism`, `undecodable_checkpoint`, `value_profile`, `unknown_task`, `maintenance_error`, `recovery_budget_exhausted` (OI-14) | its error's type is one of those | the error's own fields that hold no value (`seq`, `kind`, `name`; `job`, `sqlstate`), numbers or text cut to 255 characters, and its message (`error_message`); for `recovery_budget_exhausted`, `losses` and `max_losses` |
| | `quarantined.other` | any other type | `error_type`, `error_message` |
| `succeeded` | `succeeded` | | `finished_at`, `attempts`, `run`, `expire_at` |
| `failed` | `failed.deadline` | its error is `deadline_exceeded` | `deadline` (`start`, `run`, `progress`, `total`), `finished_at` |
| | `failed.exhausted` | `failures` reached `max_attempts`, handler failures only (OI-14: a lost lease charges `losses`) | `attempts`, `failures`, `max_attempts`, `error_type`, `error_message` |
| | `failed.not_retried` | otherwise: a non-retryable error, the `none` policy, or a retry that would fall at or after its total deadline | `error_type`, `error_message`, `attempts`, `max_attempts` |
| `cancelled` | `cancelled.requested` | `entered_by` is `cancel` and the current administrative event (`tasks.audit_id`) is the `cancel` that did it (built first: see below) | `actor`, `on_behalf_of`, `at` |
| | `cancelled.cascade` | `entered_by` is `cancel` and its error is `cancelled` (`parent_finished`, `abandoned`) | `reason`, `parent_id` |
| | `cancelled.enforced` | `entered_by` is `cancelled` and the attempt that transition ended, the current one, has error type `cancel_enforced` and was ended by `tick` (its `operation`), never `tasks.error` alone, which `resume` keeps (`950_admin.sql:225–228`) | `requested_at`, `finished_at` |
| | `cancelled.acknowledged` | `entered_by` is `cancelled` from `running`: its worker stopped at the request | `requested_at`, `finished_at`, the request's audit row |
| | `cancelled.at_end` | `entered_by` is an attempt's outcome other than `cancelled` (`failed`, `released`, `suspended`, `succeeded`, `lost`, `waiting`, `quarantined`) from `running`: the attempt ended otherwise while a cancellation was pending (a completion succeeds instead) | the attempt's `outcome`, `requested_at`, the request's audit row |
| | `cancelled.other` | none of these (a cancel that predates the audit, or a row from before `entered_by`) | `finished_at` |

Every `ready`, `scheduled`, `held` and `waiting` reason adds `queue_paused` to its facts when the
queue is paused, and every reason adds a `resumed` fact (actor, time) when the latest audit row is a
`resume`. `since` is `entered_at`, known for every state now (2.1). A task last changed before the
build (its `entered_by` the column's default for old rows) gets the state's last reason that needs
no provenance, or `<state>.unknown` where every one would.

**What it reads.** Everything `task_detail` reads, through the same internal helpers (its at most
4,085 entries), plus five probes, each bounded: the live, non-draining registrations of its queue
(`workers_seen` from now less 30 s, up to 1,000; reaching the cap proves nothing, hence
`ready.worker_unknown`), its limit's free slots (`flow_free`, one entry: is there one) and its
`in_use` counted to the limit, the tasks ahead in `tasks_ready` (to 1,000), the open children
(`tasks_open_children`, to 1,000), and one job's due head as `maintenance_lag()` probes it. At most
about 7,100 entries, within `cli_scan_rows()`, and in practice a few dozen (Part 3.2 times
`task_detail` on the large database). It keeps the operator reads' planner settings and plan guard.
Its entries are counted as the operator reads' (core contract, "Operator reads (E19)"): those the
call sees. An entry of a dead row version is passed over uncounted until vacuum removes it, and a
snapshot held in the task's database, or a transaction id held in any, keeps the scan from marking
it dead (the contract's MVCC and vacuum envelope, section 7). So the task row's own transitions
cost every lookup of it, `task_detail`'s and `explain`'s alike: after 51 `cancel` and `resume`
calls under such a hold, B2's call reads 54 entries (52 of `tasks_pkey`, the row's versions) for
the 3 it reads with nothing held or after vacuum, and 4,404 after 4,401 calls. That is the
envelope, not a larger budget.

**As built (round 2, `sql/ripresa/910_explain.sql`).** Where the build differs from the above, and
why:

- *The helpers.* `task_detail`'s reads are internal functions in `932_reads_task_detail.sql`
  (`ripresa.cli_detail_flow`, `_lease`, `_paused`, `_sleep`, `_wait`, `_attempts`, `_checkpoints`,
  `_audit`), each with the planner settings and `plan_cache_mode = force_generic_plan`, the same
  statements moved, `task_detail`'s output unchanged. `explain` calls those it needs, not all:
  the checkpoint count, and a non-held task's limit counts, tell no reason. The current attempt is
  `_attempts`' newest when its epoch is the task's; its `operation` (for `cancelled.enforced`) is
  one probe of `attempts`' primary key. Measured on the large database (the budget test: 1,000
  registrations, 1,001 tasks ahead, 1,001 open children, 1,001 held, 1,001 held by a rate, 1,001
  running): 2,004 entries for `ready.behind`, 1,005 for `waiting.children` and `held.concurrency`,
  1,006 for `held.rate_limit` (G1, 2026-11-23: shard 0, the queue's row, the shard, the held
  tasks), 2,006 for
  `running.past_deadline`, with stale and fresh statistics alike; at most about 4,100 in all.
- *The job's due head.* `running`'s probe reads the running set to 1,000 tasks (`capped` beyond),
  not `maintenance_lag()`'s quarter of the budget, to stay well within it beside the rest; the
  `flow` job has no due head, so `held.limit_removed` says how long the task has waited.
- *The current administrative event* (review B2, round 2) is the audit row `tasks.audit_id` names
  (`050_tables.sql`): `cancel` and `resume` write their audit row and, under the task's row lock
  and in the same transaction, the pointer to it (`950_admin.sql`; `ripresa.audit` returns the
  row's id). The row lock orders the transitions, so the last call to take it is the current
  event, whatever its row's `at` (the calling statement's start, which a call that waited for the
  lock has from before the transition it follows) or id (UUIDv7s tie within a millisecond, as in
  one statement); a rollback, to a savepoint too, takes back both, and a call that changes nothing
  (`already_finished`, `not_resumable`) writes neither. `explain` reads it by the audit's primary
  key, one entry however many rows the task has (`ripresa.explain_audit`), in the snapshot of the
  task's row. The id is looked up alone, behind a materialized one-row CTE, and the row's `task_id`
  is checked after it: with both in one condition a generic plan's estimates tie, and after
  `ANALYZE` of a skewed audit (one task a quarter of 20,001 rows) the planner walked `audit_task`
  and filtered by id, 5,001 entries (review B2 round 3; the regression measures one row, 5,001 hot
  rows and 15,000 unrelated ones, stale then fresh statistics). B2's call bound (round 5) is read
  against the task row's own versions: in one REPEATABLE READ snapshot with these planner settings,
  an exact-id read of the row (once to settle, then `V`, the entries of its id), the call, and the
  read again. Since the history layout (E17) a finished task's lookup follows the layout's read
  formula (core contract, "Reads over both places"): the exact-id read is `task`'s, a `tasks_pkey`
  probe and, on a miss, the finished table's id probe through its partitions, then the overflow
  table's primary key, every partition's entries counted in `V`; `explain` reads a finished row,
  its audit pointer (`audit_id`, which moves with it) and its attempts in either place by the same
  path. The call reads no `audit_task` entry, at most one of `audit_pkey`, one visible task row
  through those id indexes in at most `V` entries, and at most 9 others; vacuumed (the live table,
  the partitions and the overflow table), `V` is 1 and the original 10 holds. A same-database snapshot and another database's transaction id
  are held on purpose (25 cycles, and 2,200), then released and vacuumed. `task_detail`'s 50 rows are any 50
  and `explain` no longer reads them. No order of
  the audit's rows decides, and `audit_task` stays on `(task_id)`. The cancellation request of
  `requested`, `acknowledged` and `at_end` is that event when it is a `cancel`: a resume ends a
  cancellation's cycle, so an earlier `cancel` is a past cycle's. The fact's `at` is the audit
  row's own time. A pointer whose row is gone (none of the engine's writers deletes one) reads as
  no event. Cost: one `uuid` column on `tasks` (null until a cancel or resume), set in the update
  `resume` and a non-running `cancel` already make; a running task's `cancel` adds one update of
  an unindexed column (HOT when the page has room). `rerun` and `purge` don't set it.
- *The sleep* (review S1) is the current attempt's own sleep checkpoint (`epoch` the task's,
  `wake_at` its `run_at`), found by walking the task's checkpoints down from the highest `seq`
  by primary key, without values, to 1,000 (`ripresa.explain_sleep`), never `task_detail`'s
  highest checkpoint, which an earlier attempt's can be. `wake_at` is `run_at`. A replayed sleep
  (the attempt wrote no checkpoint) or one below 1,000 others has `step` and `seq` null, and the
  message says which sleep is unknown.
- *Error fields a reason names* (review B1): `failed.deadline`'s `deadline` is one of the engine's
  names (`start`, `run`, `progress`, `total`) when the error holds that string, else null and
  "unknown" in the message; `cancelled.cascade`'s `reason` likewise (`parent_finished`,
  `abandoned`). A worker's `fail` may write any JSON under those keys, which never reaches the
  verdict.
- *`cancelled.requested` before `cascade`.* A cascade writes no audit row and `resume` keeps the
  error it left, so a resumed cascaded task cancelled by an administrator still has error type
  `cancelled`: the current administrative event being its `cancel` decides first. For the pair below (a cascade,
  then an admin cancel attempt on the finished task, which audits nothing) the order is the design's.
- *`cancelled.at_end`* covers every attempt outcome but `cancelled` (`lost`, `waiting` and
  `quarantined` too: each ends the task cancelled when a cancellation was pending); a completion
  while one was pending succeeds, so `succeeded` appears there only for `continue_as_new`.
- *`<state>.unknown`.* Only `scheduled` (every reason of it needs provenance) and `waiting`
  (without a wait row) have one; `cancelled.other` is cancelled's.
- *OI-14* (the coordinator's decisions): `scheduled.retry` is a handler's failure, the new
  `scheduled.recovery` a lost lease's recovery retry, `running.lease_expired`'s `will` is `cancel`,
  `fail`, `recover` or `quarantine`, `quarantined.recovery_budget_exhausted` is new, and
  `failed.exhausted` counts handler failures only.
- *Left for later reasons:* the rate build (R3) adds held tasks' rate reasons before
  `held.concurrency`, E22's engine its waits' before `waiting.message`; each is marked in the code.

**Adversarial precedence tests** (`metrics/explain.e2e.ts`, beside Astra's journal fixtures, which
become tests as they are: a sleep for 0 then a one-hour retry, a ready head parked by a full slot
with a serving worker and nothing ahead, 100 such heads and the claim's give-up row, a ready head
past its start deadline failed by the claim). One test per pair of causes that can hold at once,
each built through the API and the clock fixture, asserting the reason that wins:

| Pair | Expected |
|---|---|
| sleep for 0, then a failure with a one-hour retry | `scheduled.retry` |
| a failure retried at once, then a sleep for an hour | `scheduled.sleep` |
| a failure, then `continue_as_new` with a delay | `scheduled.continued` |
| a retry due but not promoted, and a passed total deadline | `scheduled.past_deadline` |
| a sleep over but not promoted | `scheduled.overdue` |
| a passed start deadline, a paused queue and a serving worker | `ready.past_deadline` |
| a paused queue and a full limit | `ready.queue_paused` |
| a full limit, a serving worker and nothing ahead | `ready.limit_full` |
| a full limit and no worker | `ready.limit_full` |
| no worker and tasks ahead | `ready.no_worker` |
| only a draining worker registers its version | `ready.no_worker` |
| 1,000 live registrations of the queue before the one that serves it | `ready.worker_unknown` |
| a serving worker and 1,001 tasks ahead | `ready.behind`, `ahead.capped` |
| held, its start deadline passed | `held.past_deadline` |
| held behind a removed limit, its total deadline passed | `held.past_deadline` |
| a lost lease and a pending cancellation | `running.lease_expired` (`tick` will cancel) |
| a lost lease and a passed total deadline | `running.lease_expired` (`tick` will fail) |
| a cancellation due and a passed total deadline | `running.cancel_due` |
| a passed total and run deadline | `running.past_deadline`, `total` |
| a passed run and progress deadline | `running.past_deadline`, `run` |
| a pending cancellation not yet due and a passed progress deadline | `running.past_deadline` |
| waiting, its wait overdue and its total deadline passed | `waiting.past_deadline` |
| waiting on a message, its wait overdue | `waiting.overdue` |
| a lost lease on a task allowed one attempt with `retry: none`, after its first loss (retried at once) | `ready.next`, `entered_by` `lost` |
| the same, after a later loss | `scheduled.recovery` |
| the loss that exhausts the recovery budget | `quarantined.recovery_budget_exhausted` |
| a lost lease, then a handler failure retried in an hour | `scheduled.retry` |
| a failure while a cancellation was pending | `cancelled.at_end`, outcome `failed` |
| a release while a cancellation was pending | `cancelled.at_end`, outcome `released` |
| a cascade, then an admin cancel attempt | `cancelled.cascade` |

**No values.** No payload, headers, result or checkpoint value; of an error, its type, its
value-free fields and its message cut at 500 characters, as `task_detail`'s attempts show (SDK
errors carry no values, STATUS "SDK logs"). A topic and a child's id are identifiers, but like an
idempotency key a topic can carry business identifiers, which a UI's privacy review should know.

**`tasks show`.** `task_detail` stays the full record; `explain` is the verdict over it. `tasks
show` prints `explain`'s `message` and `next` as its first line (`why:`) and keeps its lines below;
`--json` adds the object as `explain`. A caller whose role can't call `explain` gets today's output
(the CLI asks `role_map`). Alternatives: building the verdict in the CLI from `task_detail` (today's
walkthrough) leaves every other client to rebuild it, can't see the live workers or `tick`'s lag
without more calls, and can't be tested across clients; folding it into `task_detail` would give the
record a second job and a result-bearing read to a value-free question.

### 2.6 OpenTelemetry in the Python SDK

**Decision: the SDK emits spans and metrics through `opentelemetry-api` only, an optional extra
(`pip install ripresa[otel]`), following the messaging conventions for enqueue and processing, with
Ripresa's own `ripresa.*` names for the rest.** Without the package, nothing changes: the SDK checks
one module-level flag set at import, and no code path imports or calls OpenTelemetry. With the
package and no SDK configured, the API's tracer and meter are no-ops; Ripresa computes attributes
only when `span.is_recording()`. `app.worker(..., tracer_provider=, meter_provider=)` and the same
options on the producer client override the global providers. The TypeScript SDK emits the same
names in 1.1 through `@opentelemetry/api`.

**Convention version.** The messaging conventions are still at "development" status, so Ripresa
pins one release: the newest semantic-conventions release when the SDK round is built, and no older
than 1.27.0, whose `messaging.operation.type` values (`create`, `send`, `receive`, `process`,
`settle`) and `messaging.operation.name` fit Ripresa's operations. The SDK round checks the pinned
release's text for every `messaging.*` name used here and records the version in the SDK. The tracer
and meter carry its schema URL (`https://opentelemetry.io/schemas/<version>`), so a collector can
translate. Ripresa's span names and `ripresa.*` attributes are the 1.0 promise; when a later
convention renames a `messaging.*` attribute, a minor release emits both until the next major, as
the policy's deprecation rule says for metrics and spans (2.8).

**Spans.**

| Operation | Span name | Kind | Parent and links | Attributes beyond the common ones |
|---|---|---|---|---|
| `enqueue`, `enqueue_many`, `ctx.spawn` | `send {queue}` | PRODUCER | the caller's current span; injects its context into the task's headers | `messaging.message.id` (the task id; for a batch, `messaging.batch.message_count` instead), `ripresa.enqueue.outcome` (`created`, `exists`) |
| an attempt | `process {queue}` | CONSUMER | child of the context in the task's `traceparent`; a root when there is none (a schedule's task) or for a run after `continue_as_new` (a link to the original context instead, so one long-lived workflow doesn't grow one endless trace) | `messaging.message.id`, `ripresa.task.epoch`, `ripresa.task.run`, `ripresa.task.failures`, `ripresa.worker.id`, at its end `ripresa.attempt.outcome` |
| a step | `step {name}` | INTERNAL | the attempt, or the enclosing step | `ripresa.step.seq`, `ripresa.step.replayed`, `ripresa.step.retry` (its try within the attempt) |
| a sleep | `sleep {name}` | INTERNAL | the attempt | `ripresa.step.seq`, `ripresa.step.replayed`, `ripresa.sleep.wake_at` |
| `receive`, `wait_tasks` | `receive {name}`, `wait {name}` | INTERNAL | the attempt | `ripresa.step.seq`, `ripresa.step.replayed`, `ripresa.wait.mode`, `ripresa.wait.children`, `ripresa.wait.deadline_at`; on the replay that answers it, `ripresa.wait.outcome` (`message`, `children`, `timeout`, `cancelled`) |
| a transactional step | `transaction {name}` | INTERNAL | the attempt; the application's own database spans nest inside | `ripresa.step.seq`, `ripresa.step.replayed`, `ripresa.transaction.isolation`, `ripresa.transaction.outcome` (`committed`, `rolled_back`, `reconciled`) |
| a durable `send` (E06) | `message {name}` (never `send`, which names an enqueue to a queue) | INTERNAL | the attempt | `ripresa.step.seq`, `ripresa.step.replayed` |

The common attributes on every span: `messaging.system = "ripresa"`, `messaging.destination.name`
(the queue), `ripresa.task.id`, `ripresa.task.name`, `ripresa.task.version`; the two messaging spans
add `messaging.operation.type` and `messaging.operation.name` (`send`, `process`). A step's name and
a task's name are code identifiers, bounded by the application, so they may name spans; a wait's
topic can carry business identifiers, so it is an attribute (`ripresa.wait.topic`), never a name.

- **Batches.** `enqueue_many` makes one span for the batch, with `messaging.batch.message_count`,
  and every task of it carries that span's context; the conventions' per-message `create` spans
  would add a span per task to the producer's trace. A batch's tasks may differ in queue, name and
  version, so the span is named `send {queue}` only when all share one queue, else `send` (the
  conventions' name without a destination); it carries `messaging.destination.name`,
  `ripresa.task.name` and `ripresa.task.version` only when all its tasks share each value, and
  never a task id (`messaging.message.id`): each task's id is on its own attempts' spans, which are
  this span's children through the task's headers. `ripresa.enqueue.outcome` counts are
  `ripresa.enqueue.created` and `ripresa.enqueue.existing`.
- **Trace context in headers.** The producer writes the W3C headers `traceparent` and `tracestate`
  (the names W3C defines; they don't start with `ripresa-`, so producers may set them) from the
  current context, unless the caller set them itself (then the caller's are kept, as given).
  Ripresa uses W3C's propagator itself, not the global one, so a TypeScript producer and a Python
  worker agree whatever else an application configures; `baggage` isn't carried (it often holds
  user data). An invalid `traceparent` is ignored: the attempt starts a root.
- **Trace context never fails an enqueue and is never cut** (round 1's S3, decided). The engine
  refuses headers over 16,384 bytes as JSON text (`22023`). When the caller's headers plus
  `traceparent` and `tracestate` would exceed it, the SDK drops `tracestate` whole, then
  `traceparent` too if still needed; it never truncates either (a cut `tracestate` member is an
  invalid one), never touches the caller's headers, logs a warning on `ripresa.client` (the task's
  queue and name, the sizes, which header it dropped) and counts it in
  `ripresa.client.trace_context.dropped`. Headers already over the limit are the caller's error,
  refused by the engine as today. The SDK measures the size as the engine does (the JSON text of
  the headers object, `octet_length(headers::text)`), so a near-limit case is decided the same way
  on both sides.
- **Between attempts.** Every attempt is a child of the producer's span, so one task's attempts are
  siblings in one trace, ordered by time and numbered by `ripresa.task.epoch`. A span link from
  attempt N+1 to attempt N needs attempt N's span context, which only its worker knew: carrying it
  takes an engine column and a parameter on every call that ends an attempt (protocol 2). Part 4,
  Q4 recommends 1.1 for it: the trace is connected without it, which is E18's Done-when.
- **Parent to child.** `ctx.spawn`'s `send` span is the child's producer span: the child's attempts
  are its children, so a workflow and its children are one trace. A spawn answered from a
  checkpoint on replay doesn't enqueue again, and the child keeps pointing at the original span.
- **Replays.** A step, sleep, wait or transactional step answered from its checkpoint is still a
  span, with `ripresa.step.replayed = true` and no error: a trace shows what an attempt replayed.
- **No values** (round 1's B5, decided). No payload, header value, result, checkpoint value,
  message body, error message or traceback in any span name, attribute, event, link or status. A
  failure sets the span's status to error with no description and `error.type`: the exception's
  type (its class's qualified name for a handler's own error, as the conventions define
  `error.type`), plus, for Ripresa's own errors, `ripresa.error.code` (`lease_lost`,
  `nondeterminism`, `undecodable_checkpoint`, `value_profile`, `step_timeout`, `unknown_task`, and
  a database error's SQLSTATE). It adds one `exception` event with `exception.type` only. An
  exception's message is the application's text, and a handler that raises
  `ValueError(payload["secret"])` puts a value in it, which no cut-off redacts. So the SDK never
  calls `record_exception`, and starts its spans with OpenTelemetry's automatic recording off
  (`record_exception=False`, `set_status_on_exception=False`), which would otherwise attach the
  message and the stack trace to any exception leaving the span. `debug_values` never applies to
  spans. Logs keep their redaction as it is (2.7): a handler's own error message and traceback are
  logged by default, as today.

**SDK metrics,** for what the engine can't see (2.3), with the engine's bucket boundaries passed as
the API's advisory `explicit_bucket_boundaries_advisory`:

| Metric | Instrument, unit | Attributes |
|---|---|---|
| `ripresa.client.operation.duration` | histogram, `s` | `ripresa.operation` (`enqueue`, `claim`, `complete`, `fail`, `renew`, `put_checkpoint`, `tick`, ...), `error.type` on failure |
| `ripresa.step.duration` | histogram, `s` | `ripresa.task.name`, `ripresa.step.kind`, `ripresa.step.outcome` |
| `ripresa.worker.slots.used`, `ripresa.worker.slots.limit` | up-down counter and gauge, `{slot}` | `ripresa.worker.id` |
| `ripresa.worker.ready` | gauge, `1` | `ripresa.worker.id` (1 when `health().ready`) |
| `ripresa.tick.duration` | histogram, `s` | `ripresa.worker.id` |
| `ripresa.client.trace_context.dropped` | counter, `{header}` | `ripresa.header` (`tracestate`, `traceparent`) |

Claim latency is `ripresa.client.operation.duration{ripresa.operation=claim}`. Step names stay out of
metric attributes (traces have them), so a metric's series are bounded by task names and kinds.

### 2.7 Structured logs

**Decision: every record the SDK logs carries Ripresa's fields as `LogRecord` attributes, and the
trace and span ids when a span is active; the messages and the redaction stay as they are.**

| Attribute | On | Value |
|---|---|---|
| `ripresa_task_id`, `ripresa_epoch` | every record of an attempt (all of `Lease.log`'s) | the task id; the attempt's epoch |
| `ripresa_queue`, `ripresa_task`, `ripresa_version` | the same | the routing key |
| `ripresa_worker_id` | every record of a worker, attempts' included | the worker's id |
| `otelTraceID`, `otelSpanID`, `otelTraceSampled` | every record of a Ripresa logger, when the record doesn't have them already | the current span context's ids in hex and its sampled flag, as OpenTelemetry's logging instrumentation names them, so formatters written for it work unchanged; a valid context that isn't recording (sampled out here, or the parent's only) still gives its ids, with `otelTraceSampled` false, so the record joins the trace an upstream service did sample; without a valid context, `"0"`, `"0"`, `False`, as that instrumentation writes, so a format string naming them never fails |

What changes in today's records: the task id and epoch, now only in the message text ("task %s
failed on attempt %d"), become attributes too, so a JSON formatter or a collector can index them;
worker-level records (claims, ticks, the listener, stopping) gain the worker id; records about
several attempts (`Lease.log_all`, a renewal batch's) carry `ripresa_worker_id` only. Ripresa's
attributes are passed as `extra` on its own loggers, under names nothing else uses; the `otel*`
attributes are set where every record passes (round 1's S1): a filter on each logger that emits
(`ripresa.worker`, `ripresa.client`, `ripresa.listener`, `ripresa.migrate`, and any the SDK adds),
since `logging` runs a logger's filters only for records created on that logger, never for those
propagated from its children, so a filter on `ripresa` alone missed every child's record (Astra).
The filter sets each attribute only when the record lacks it, so values from OpenTelemetry's own
record factory, when its logging instrumentation is installed, are kept; the `otel*` names are never
passed as `extra`, because `logging` raises `KeyError` when `extra` names an attribute a record
factory has already set (the `ripresa_*` names, which no factory sets, stay `extra`). A chained
record factory was the alternative; it is process-wide and its order against OpenTelemetry's
depends on who installs last. `ripresa.enable_logging(json=True)` adds a
stderr handler writing one JSON object a line with these fields, for deployments without a log
library. Redaction is unchanged: the new fields hold identifiers only, and `debug_values` still
governs exactly what it governs today (a database error's DETAIL, HINT, CONTEXT and statement, a
JSON path's keys, validators' messages). Log messages stay outside the versioning policy; the
attribute names are inside it (2.8). Records the application's handlers emit for an attempt stay
user code under the lease-deadline rule, as `Lease.log` tracks them today.

### 2.8 Names and versioning

**Engine metrics,** from `metrics()`, in OpenMetrics form:

| Name | Type, unit | Labels (`queue` unless said) | Meaning |
|---|---|---|---|
| `ripresa_tasks` | gauge, tasks | `state`: `scheduled`, `ready`, `held`, `running`, `waiting`, `quarantined` | live tasks; `ready` is the backlog |
| `ripresa_tasks_enqueued_total` | counter | | tasks created (enqueue, spawn, schedules) |
| `ripresa_tasks_finished_total` | counter | `state`: `succeeded`, `failed`, `cancelled` | final transitions |
| `ripresa_tasks_resumed_total` | counter | | `resume` |
| `ripresa_attempts_total` | counter | `outcome`: `succeeded`, `failed`, `lost`, `released`, `suspended`, `waiting`, `cancelled`, `quarantined` | ended attempts; `lost` is lost leases |
| `ripresa_task_retries_total` | counter | `cause`: `error`, `deadline_exceeded`, `step_timeout`, `lease_expired`, ... (2.1's vocabulary) | retries; `cause="lease_expired"` is recoveries |
| `ripresa_quarantines_total` | counter | `cause` | quarantines |
| `ripresa_schedule_to_start_seconds` | histogram, s | | 2.3 |
| `ripresa_attempt_duration_seconds` | histogram, s | `outcome`: `succeeded`, `failed`, `suspended` | 2.3 |
| `ripresa_ready_oldest_age_seconds` | gauge, s | | 2.2 |
| `ripresa_queue_paused` | gauge | | 1 when paused |
| `ripresa_flow_slots_in_use`, `ripresa_flow_slots_limit` | gauge, slots | | the queue's own concurrency limit (per-key limits are `explain`'s and `flow_status`'s: unbounded) |
| `ripresa_tick_lag_seconds` | gauge, s | `job` (no queue) | `maintenance_lag()` |
| `ripresa_maintenance_errors_total` | counter | `job` (no queue) | rows a job could neither process nor quarantine |
| `ripresa_maintainer_missing` | gauge | none | E17's status of the owner-run maintainer (STATUS, E17 decision 3: "E18 exports it") |
| `ripresa_workers_live` | gauge, workers | none | workers seen within 30 s |
| `ripresa_notification_queue_usage_ratio` | gauge, ratio | none | above 0.5 no wake-ups are sent |
| `ripresa_metrics_age_seconds` | gauge, s | none | how old the published cut is; 0 when the scrape is exact now (2.2) |
| `ripresa_metrics_exact` | gauge | none | 1 when the counts are the scrape's own snapshot's (`p_fresh` within its bound), 0 when they are the published cut |
| `ripresa_metrics_unfolded` | gauge, deltas | none | deltas written since the low-water mark: an upper bound on those not yet in the published cut |

**SDK metrics** (OpenTelemetry names; a Prometheus exporter adds the unit suffix):
`ripresa.client.operation.duration`, `ripresa.step.duration`, `ripresa.worker.slots.used`,
`ripresa.worker.slots.limit`, `ripresa.worker.ready`, `ripresa.tick.duration`,
`ripresa.client.trace_context.dropped` (2.6).

**Span names:** `send {queue}`, `process {queue}`, `step {name}`, `sleep {name}`, `receive {name}`,
`wait {name}`, `transaction {name}`, `message {name}` (E06's durable `send`, renamed so it can't be
read as an enqueue to a queue of that name). Two names drop their suffix: a batch whose tasks don't
share one queue is `send` alone (2.6, "Batches"), and a `receive` or a durable `send` whose name is
its topic (the default when the caller names none) is `receive` or `message` alone, since a topic
may carry business identifiers and is never a span name (2.6); the topic stays in
`ripresa.wait.topic`.

**Attribute keys:** `messaging.system`, `messaging.destination.name`, `messaging.operation.type`,
`messaging.operation.name`, `messaging.message.id`, `messaging.batch.message_count`, `error.type`,
`exception.type` (on the `exception` event, alone); `ripresa.error.code`;
`ripresa.task.id`, `.name`, `.version`, `.epoch`, `.run`, `.failures`; `ripresa.worker.id`;
`ripresa.attempt.outcome`; `ripresa.enqueue.outcome`, and on a batch's span its counts
`ripresa.enqueue.created` and `ripresa.enqueue.existing`; `ripresa.step.seq`, `.replayed`, `.retry`,
`.kind`, `.outcome`; `ripresa.sleep.wake_at`; `ripresa.wait.topic`, `.mode`, `.children`,
`.deadline_at`, `.outcome`; `ripresa.transaction.isolation`, `.outcome`; `ripresa.operation`;
`ripresa.header` (on `ripresa.client.trace_context.dropped`).
**Log attributes:** 2.7's table. **`explain`:** 2.5's reason codes, fact names and action names.

**How the policy covers them.** `docs/versioning.md` already covers "metric names, types, units and
label names; span names and attribute names" and says adding is minor, renaming or removing or
changing a type, unit or meaning is major. E18 adds five lines to it (2.10's contract round):

1. *Closed vocabularies:* a label's or attribute's values from a fixed list (`state`, `outcome`,
   `cause`, `job`, `explain`'s reasons and actions) are covered: a minor release may add a value (a
   new state from a later epic, a new cause), never rename or remove one.
2. *Histogram buckets* are fixed for 1.x: a minor release may add a boundary (existing series keep
   their meaning), never remove or move one.
3. *Span kinds* are part of a span's meaning.
4. *Followed conventions:* `messaging.*` and `error.type` follow the pinned semantic-conventions
   release. Moving to a newer release that renames one is minor, with both names emitted until the
   next major, as for any deprecated metric or span.
5. *Logs:* attribute names are covered; messages are not. `explain`'s `message` is not; its reason,
   facts and actions are.

A minor release may therefore add metrics, labels, label values, buckets, spans, attributes, reason
codes, facts and log attributes, and emit a renamed convention attribute beside the old one. Only a
major one renames or removes any of them, changes a unit, type, kind or meaning, or changes the
propagation headers (W3C's `traceparent` and `tracestate`). Every label's values are bounded by the
installation (queues, routing keys, fixed vocabularies), never by tasks or payloads: a design rule
for any label added later.

### 2.9 Tests and conformance

**E18's Done-when** (`e2e/tests/metrics/` for the engine, `e2e/tests/sdk-python/` for the SDK):

- *One connected trace* (`sdk-python/otel.e2e.ts`): a producer process enqueues, inside a span, a
  workflow whose first step fails once, which then sleeps (the clock fixture moves `fake_now`),
  spawns a child and waits for it; two worker processes run it, each with `opentelemetry-sdk` (test
  dependency only) exporting to a JSON-lines file. Every span has one trace id; the `send` span is
  the parent of every attempt's `process` span, across both processes; the child's `process` spans
  are children of the spawn's `send` span; the steps replayed after the retry and after the sleep
  carry `ripresa.step.replayed = true`, and their first runs `false`; no span, attribute or event
  holds the canary payload. It fails today (no span at all).
- *No value in a span, whatever fails* (`sdk-python/otel.e2e.ts`, B5): a handler raises
  `ValueError(payload["secret"])` with a canary secret, a step raises a database error whose DETAIL
  quotes the canary (a unique violation on a value of the payload), and a validator rejects a
  payload quoting it; each run once without and once with `debug_values`. In the exported JSON
  lines the canary appears in no span name, attribute, event, link or status description; each
  failed span has status error, `error.type` and one `exception` event with `exception.type` only;
  the Ripresa error carries `ripresa.error.code`. The logs are checked as they are today, not
  changed.
- *The scrape's budget* (`metrics/scrape.e2e.ts`): `metrics()` reads the same buffers with 10,000
  pending and 100,000 finished tasks as with none, and with 1M and 10M under `RIPRESA_E2E_HEAVY=1`;
  its plan reaches every growing table through an index (the operator reads' plan guard). Timing is
  never asserted in the suite (rules); the 5 ms target is the bench's (below).
- *One queue's read doesn't grow with the others* (S5): `metrics(p_queue)`, `demand(p_queue)` and
  the edges', latencies' and queues' reads go through static branches, one for one queue with an
  equality index condition and one for all, never `p_queue is null or queue = p_queue`; the test adds
  10,000 and then 100,000 routing keys of other queues and asserts that a one-queue read's buffers
  grow by at most one per probe per index level (the prototype: 24, 35 and 46 buffers for a queue of
  10 keys at 0, 10,000 and 100,000 other keys, `/tmp/e18r2/probe_s5.py`, against round 1's
  optional predicate, a sequential scan of 86 buffers at 10,000 rows that grows with every one), and
  that its plan has an index condition on `queue` (no filter on it).
- *Logs* (S1, `sdk-python/logs.e2e.ts`): a handler on `ripresa` receives a record logged on
  `ripresa.worker`, and on each other emitting logger, with the ids of the current span; again with
  OpenTelemetry's logging instrumentation installed (its factory's values kept, no `KeyError`);
  a record that already has `otelTraceID` keeps it; a valid non-recording span context gives its ids
  with `otelTraceSampled` false; no span gives `"0"`.
- *Trace headers near the limit* (S3, `sdk-python/otel.e2e.ts`): caller headers that leave room for
  both W3C headers keep both; room for `traceparent` only drops `tracestate` whole; room for neither
  drops both; each enqueue succeeds, the caller's headers arrive unchanged, the warning is logged
  and `ripresa.client.trace_context.dropped` counts it; a caller's own matching `traceparent` is
  kept as given; an invalid current context injects nothing; headers over the limit on their own are
  refused by the engine as today. A batch of two queues makes one `send` span without
  `messaging.destination.name`.
- *Waking from zero* (S4 and R2-B4, `metrics/demand.e2e.ts`): with no worker and no `tick`, a task
  delayed by a second, a retry and a sleep whose time has passed, and a wait that timed out, each
  make `due` 1 after `fake_now` moves past them, with `due_unknown` false; with `p_cap` 100, 100 due
  tasks of one queue ahead of one of another make the other read `due` 0 with `due_unknown` true and
  KEDA's query 1, on every poll; one worker's `tick` then gives it `ready` 1 and `due` 0 with
  `due_unknown` false; `counts_as_of` is the seal's time from the cut and the read's fence time when
  counted; a REPEATABLE READ call raises `25000`.
- *`explain` per state* (`metrics/explain.e2e.ts`): one test per reason of 2.5's table, each built
  through the API and the clock fixture (an overdue sleep without `tick`; a lease past its expiry; a
  worker registered for version 1 and a task of version 2; a held task behind a full key and behind
  a removed limit; each quarantine type; each final cause), asserting `reason` and `facts`; one more
  per state that no reason is missing (a property over the state machine's transitions); the
  precedence pairs of 2.5, with resume then cancel (a task cancelled by enforcement, resumed and
  cancelled again before it runs reads `cancelled.requested`, though `tasks.error` still says
  `cancel_enforced`, which `resume` keeps, `950_admin.sql:225–228`; resumed, claimed and
  enforced again reads `cancelled.enforced` from that attempt); the entry budget at two backlog
  sizes; the canary in no output; the role matrix.

**The rest of the engine's behaviour** (`metrics/counts.e2e.ts`, `metrics/fold.e2e.ts`):

- a randomized workload of every transition (E06's waits, E09's holds, E10's fires, `resume`,
  `continue_as_new` with and without a new version, lost leases through `fake_now`, zero-backoff
  retries, zero-delay sleeps, releases, quarantines of each kind, cancels at each call, retention's
  and `purge`'s deletes), with ground truth kept by the test from each call's response and
  `ripresa.attempts`: every gauge equals the table, and so do the events: `attempts_total` by
  outcome equals `attempts.outcome` counted, `task_retries_total` by cause equals the calls that
  answered `retry_scheduled` plus the leases `tick` reaped into a retry, `enqueued_total` equals the
  tasks created (never a key move or a repair), `finished_total`, `resumed_total`,
  `quarantines_total` by cause, and every histogram's `_count` and `_sum` against the attempts'
  durations and claims' waits recomputed from `entered_at` and `attempts`, empty buckets included;
  no delta has op `unknown`. Each is read with `metrics(p_fresh => true)` before any fold, after a
  partial fold and after all, and with the default read right after a round publishes (2.2);
- B1's cases one by one (Astra's probes, `/tmp/e18r2/probe_b1.py`): a zero-backoff failure is a
  retry with its cause, not a release; a zero-delay sleep is `suspended`; a release `released`; a
  quarantine its cause; `continue_as_new` into another version two deltas and no creation; a lost
  lease `lost` with `lease_expired`; and a writer that skips `entered_by` (a test-only update) is
  counted `unknown`;
- the prototype's concurrency check (8 writers, a folder, 300 one-statement comparisons,
  `/tmp/e18/probe_full.py`);
- R2-B2, the isolation restriction: `metrics` (default and `p_fresh`), `demand`, `metric_key_now`
  and `recount_metrics` called at REPEATABLE READ, at SERIALIZABLE and in a transaction that
  imported another's snapshot each raise `25000` before reading (the error's hint asserted), and
  every metric table's scan counters are unchanged by the call; at READ COMMITTED they answer;
- B3 and R2-B2, a pinned horizon (`/tmp/e18r2/probe_b3.py`, `/tmp/e18r3/probe_b2.py`): another
  session keeps a REPEATABLE READ snapshot while 20,000 and then 100,000 deltas are written,
  folded in rounds and vacuumed, and while 100,000 later generations are published; buffers are
  asserted on the READ COMMITTED reader itself, the default read, `p_fresh`, `metric_key_now` and
  `demand` each within one index level per probe of the unpinned read (one live entry per probe,
  checked from its plan) and equal to the table; `p_fresh` reads no delta below `low`; with 100,000
  under `RIPRESA_E2E_HEAVY=1`;
- B3, a long write transaction of the database: `p_fresh` answers exactly while fewer than `K`
  deltas follow it and returns `ripresa_metrics_exact` 0 past that, its buffers bounded (a
  test-sized `K` through a test-only setting); the per-key read returns `answered` false; both answer
  again within two rounds of its commit, its late delta folded; a transaction left open in another
  database doesn't stop them;
- R2-B1, the folder as a writer: in one READ COMMITTED transaction, enqueue, run `tick` twice (one
  run: the second skips), commit, then run rounds: the task is counted once, by the default read and by exact-now,
  and no delta is left below `low`; the same with the task moved on after the rounds, whose
  published cut never shows it in a state no committed snapshot had; a savepoint rolled back inside
  a writer that commits leaves nothing counted and nothing below `low`;
- R2-B3 and R3-B1, the batch budget (`metrics/fold.e2e.ts`, runs under a small time budget, each in
  a transaction of its own, every batch's rows counted from `pg_stat_xact_user_tables` before and
  after it through a test-only trace): 6,000 deltas of one routing key (60,000 under
  `RIPRESA_E2E_HEAVY=1`), 1,000 keys of 60 interleaved over two rounds (the flush superseding pending
  rows a round's earlier runs wrote), and 99 queues of two deltas each: every fold, flush and apply
  batch at most 500 rows (the round-4 prototype, `/tmp/e18r4/probe_budget.py`: 99, 496 and 330 at
  most), at most one live pending row per key after each run, exact-now equal to the table after
  every run (a test-sized `K`), the cut published equal to the table;
- R3-B1, one run per transaction (`metrics/fold.e2e.ts`): a second `tick` in a transaction reports
  the job `skipped` with `reason` `ran_in_transaction` and writes nothing of the fold's; in a
  savepoint rolled back, the run's writes and the mark go together, and a retry in the same
  transaction runs (a third call skips); a run whose transaction aborts is retried by the next
  transaction; after each history the gauges equal the table and nothing is left below `low`;
- R3-B1, the open run (`metrics/scrape.e2e.ts`, Astra's case): one transaction calls `tick` 10,000
  times (2,000 in the default suite) with an enqueue committed by another session before each, and
  then stays open while 10,000 further transitions commit (2,000 by default); a READ COMMITTED
  reader's default read, `demand`, the newest-generation lookup and each per-key probe read the same
  buffers and pass at most one entry the open run wrote (counted from
  `pg_stat_get_xact_tuples_returned` on each index, before and after the probe); `p_fresh` and
  `metric_key_now` grow only by their delta range, and say they can't answer past `K`; the same with
  a run rolled back in a savepoint and retried, a run whose transaction aborted, and 200 rolled-back
  runs before one kept (their dead entries passed once by the first reader, never again);
- rounds: a delta in flight at a seal, committed after it, is in the next round's cut and not this
  one's; a round spread over several ticks by a one-batch budget publishes the counts of its seal
  (compared with the table as of a snapshot exported at the seal); `metrics` skips inside REPEATABLE
  READ;
- a rolled-back enqueue leaves no delta; a `tick` row quarantined after its scope rolled back keeps
  only the quarantine's delta;
- no wait: with an enqueue left open in another session, `enqueue`, `claim`, `complete` and the
  fold run under `lock_timeout = 1ms` without error, and the fold leaves the open delta;
- `recount_metrics` repairs a drift made by hand (a delta deleted as the owner); two overlapping
  READ COMMITTED repairs that both see the drift: the second waits on the witness row until the
  first commits and then corrects nothing, and the gauges end equal to the table; a repair computing
  while a writer's transition is open and a round seals ends equal to the table; its corrections
  move no event counter; the `metrics`
  job's plans, its `subxacts` (0), its idle `next_due_at` (null) and its report when skipped.

**Conformance across SDKs** (E14; the Python runner in 1.0, TypeScript's in 1.1): the runner reports
the spans its SDK made, without values (name, kind, trace and parent ids, attribute keys and the
values of Ripresa's own attributes), and cases check: a producer of SDK A with a current span makes a
task whose attempt in SDK B is its child (`traceparent` and `tracestate` by those names, a
caller's own `traceparent` kept, an invalid one ignored); after a retry, replayed steps are marked
and first runs aren't; span names and attribute keys are exactly 2.8's lists; no value in any span.
The SQL reference runner runs no user code and makes no span, so these cases skip it.

**bench/gate.py adds** `complete_buffers` and `fail_buffers` (every counter design touches them),
`metrics_buffers` on the 100,000-task database and `metrics_buffers_growth` (over the 2,000-task one:
1.0 is constant cost), `explain_buffers`, and `fold_buffers_per_delta` (folding 1,000 deltas); the
idle tick it already measures covers the idle fold. The 5 ms target needs a 10M-task database, too
slow to build per merge: a new `bench/metrics.py` (the measurement of Part 3.2) runs in E16's
envelope on the reference machine.

### 2.10 The build plan

| Round | Owner | Files | Tests | 1.0 |
|---|---|---|---|---|
| **1. Engine: provenance, counts, rounds, scrape, demand, repair** | a new `ws/observability` builder; the writers' changes with each file's owner (Part 4, Q12) | **B1:** `050_tables.sql` (`tasks.entered_by`, `tasks.entered_at`, in place of the decided `claimed_at`); `ripresa.end_running` in `300_leases.sql` replacing each `end_attempt` and `leave_running` pair and `fail_attempt`'s first update; every writer of 2.1's table setting both columns in its one update (`110`, `200`, `300`, `310`, `400`, `405`, `410`, `420`, `500`, `520`, `530`, `750`, `760`, `950`); `900_metrics_counts.sql` (deltas with `xact`, `kind`, `op`; the trigger). **B3, S2, R2-B1, R2-B3:** `901_metrics_fold.sql` (rounds: seal, fold, apply, publish; the seal reading `last` through `pg_sequence_last_value()`, 0 while null, recording its own xid when the transaction held one as the job started and counting it as running when it checks, the fold passing over `seal_xid`'s deltas; one live cumulative pending row per key, `(round, queue, task, version, batch desc)`, its directory row written by the flush that first gives the key one; **R3-B1:** the job once per transaction (`metric_fold.run_xid`, written with the run's state; the skip and its report), one seal and one publication a run, the fold's sums kept in the run's memory and written once per key by the run's flush, the flush counted in the time budget at its cost a key as runs measure it (`metric_fold.flush_ms_key`) and the run's key bound (2,480), each superseded pending row deleted by the tid its key's own probe returned; 99 deltas a fold batch, 248 keys a flush batch, 165 keys an apply batch, each statement probing its keys from `unnest()` through a lateral subquery as rule (g) prescribes; `metric_published`, the cut tables, `metric_key_dir`; the `metrics` job at READ COMMITTED). **S4, S5, R2-B2, R2-B4:** `905_metrics_read.sql` (`metrics`, `demand` and `metric_key_now`, VOLATILE, each refusing REPEATABLE READ and SERIALIZABLE with `25000` and its hint before reading, one statement per static branch; `demand`'s global due walks with `due_unknown` and each field's own time). **B2, R2-B2:** `915_metrics_repair.sql` (`recount_metrics` at READ COMMITTED: the witness row, then one statement). One line in `490_tick_api.sql`; `960_roles.sql`; `scripts/check-sql.allow` (`width_bucket`, `pg_current_snapshot`, `pg_visible_in_snapshot`, `pg_snapshot_xmin`, `pg_current_xact_id`, `pg_current_xact_id_if_assigned`, `pg_sequence_last_value`, and E11's barrier reads if E18 builds them first: `pg_stat_get_activity`,
`pg_stat_clear_snapshot`, `pg_prepared_xact`); the contract's "Observability (E18)" made final, its four reads added to section 3's isolation restrictions; `docs/versioning.md`'s five lines | `metrics/counts` (the randomized events and histograms against `attempts`, B1's cases, `unknown` refused), `fold` (rounds, a late commit, a round over several ticks, REPEATABLE READ skips; R2-B1's folder as a writer, two `tick`s in one transaction (one run), and a savepoint rolled back in a committing writer; R2-B3's and R3-B1's batch budget for a hot key, many keys over two rounds and the worst batch, rows counted per fold, flush and apply batch, one live pending row per key, exact-now after every run; R3-B1's one run per transaction, its report, and abort and retry histories), `scrape` (default and heavy; B3's pinned prefix and long writer; R2-B2's refusals, an imported snapshot included, and buffers on the READ COMMITTED reader while another session pins 100,000 generations; R3-B1's open run, Astra's case: buffers and entries passed per probe flat while one transaction calls `tick` over and over with work committed between, and while one run's transaction stays open over further transitions, with abort and retry histories; S5's flat one-queue read on every static branch), `repair` (R2-B2: refused at REPEATABLE READ and SERIALIZABLE; two overlapping READ COMMITTED repairs, the second waiting; racing a writer and a round), `demand` (S4; R2-B4's capped walk reporting unknown and KEDA's query 1 until a `tick`), plans, budget, the access matrix; `bench/gate.py`'s numbers (Part 3.1's round 2 column, unchanged by round 3) | yes |
| **2. Engine: `explain`** | the same builder, after round 1 (it reads `entered_by`, the cut's routing keys and `maintenance_lag`'s probes) | `910_explain.sql` (B4's order: deadlines and `tick`'s precedence, `entered_by` and the current attempt, pause, free slot, non-draining workers with `worker_unknown`, what's ahead); `task_detail`'s reads moved into internal helpers both share (`932`, with the CLI's owner) | `metrics/explain`: a test per reason, the 27 precedence pairs of 2.5 with resume then cancel (the enforced-cancel reason read from the current attempt's error and operation, never `tasks.error`, which `resume` keeps), Astra's journal fixtures, budget, canary, access | yes |
| **3. Python SDK** | the Python SDK's builder | `ripresa[otel]` extra; the pinned semantic-conventions release verified against its published text for every `messaging.*` name, and recorded (2.6, as already required); spans in `_worker.py`, `_run.py`, `_context.py`, `_waits.py`, `_transaction.py`, started with automatic exception recording off and recording only `error.type`, `exception.type` and `ripresa.error.code` (B5); header propagation in the producer (`_app.py`, `_task.py`) with S3's drop-whole policy and its counter; batch spans for mixed queues; `message {name}`; metrics; `Lease.log`'s attributes and the `otel*` filter on every emitting logger (S1); `enable_logging(json=True)`; README sections | `sdk-python/otel` (the connected trace; B5's canary in an exception, a database error and a validator, with and without `debug_values`; S3's near-limit headers), `logs` (S1), zero cost without the package (the import graph has no `opentelemetry`) | yes |
| **4. CLI** | `ws/cli` | `tasks show`'s `why:` line and `--json` `explain`; `ripresa metrics [--queue] [--json]` printing `metrics()` as OpenMetrics text or a table; `doctor` reading `ripresa_metrics_unfolded`, `ripresa_metrics_exact`, the `tick` lag and suggesting `recount_metrics` | `cli/explain`, `cli/metrics`, `cli/doctor` | yes |
| **5. Conformance** | `ws/conformance` | span reporting in the runner protocol; the cases of 2.9, B5's and S3's included | the Python runner | yes (TypeScript's runner in 1.1) |
| **6. Bench** | the engine builder or `ws/perf` | `bench/metrics.py` (1M pending, 10M finished: the default read, `p_fresh`, the fold with its apply step, per-key cardinality to 100,000 keys); gate numbers (round 1) | the envelope run | yes |
| **7. E11's inventory and drain count** | E18's round 7, after E11's engine round (Astra's E11 round 4 review) | `version_inventory` and the drain count read `metric_key_now` at READ COMMITTED (`drain_status` already runs there) and take `answered = false` as "can't say"; `drain_status` runs its barrier first and reads the count only once it has passed: `answered` false reports `draining` with each state of `live` null (E11's "can't finish", versioning.md 2.6), never `empty` (2.2, "E11's drain count on the per-key read"); the CLI's `versions status` tells the two waits apart; E11's index dropped (decided, Part 4, Q3); `patched`'s corrupt-replay quarantine through `end_running`, if E11's engine round hasn't built it so (2.1's handoff checklist) | E11's inventory tests; a long writer making the read decline, then the barrier settling on another database's long transaction while the count answers, and both at once, `empty` only once both have cleared and never before; the per-key read refused at REPEATABLE READ | with E11 |
| 1.1 | | TypeScript SDK spans, metrics and logs under the same names; attempt-to-attempt links (protocol 2, Part 4, Q4); `baggage` as an opt-in; `ripresa metrics --listen` as an exporter | | no |

**The hot path round 1 builds** (Part 3.1, round 2, buffers of one call on `main` at 74e5546 and
with the design): enqueue 13 → 17, delayed 10 → 14, `enqueue_many` 11.13 → 16.16 a task, claim 43
→ 49, claim of 10 41.4 → 47.4 a task, complete 49 → 44, fail with a scheduled retry 46 → 41, with an
immediate one 50 → 45, final 49 → 44, quarantine 46 → 41, release 40 → 46, sleep 46 → 52, sleep for
0 50 → 56. Astra's rerun (`/tmp/rv_e18b_cost.py`, same method, under the bench lock) gave the same
numbers with the design and `main`'s complete and quarantine two higher (51, 48), so the saving on
those calls is 5 to 7 buffers, not a fixed 5. Round 3 changes none of these: its protocols are in
the fold and the reads. The gate's baseline moves to round 1's measured numbers.

**The prototype's limits, kept in view** (Astra): the prototype (`/tmp/e18r2/`, `/tmp/e18r3/`) keeps
no queue gauges in the queue's cut row and exports no histogram, so the scrape's full shape is
measured first by round 1's `bench/gate.py` numbers and round 6's `bench/metrics.py`; its exact-now
branches still filter with optional predicates (`p_queue is null or ...`), where the build writes a
static branch, with an equality index condition, for every promised path (`metrics` one queue and
all, default and `p_fresh`; `demand`; `metric_key_now`; the edges', latencies' and queues' reads),
and S5's test holds each to it; and its enqueue doesn't set creation's `entered_at`, which the build
does. Its hot-path costs are therefore indicative, and round 1's gate numbers are the acceptance
measure.

## Part 3: measurements

All timings ran on 127.0.0.1:55442 (PostgreSQL 17.11, durable settings) under the bench lock,
`select pg_advisory_lock(20261028, 1)` held by a dedicated session to `postgres` for each whole run
(bench/common.py's `bench_lock`), in bench databases created and dropped by the run. Probes ran on
:55440 in scratch databases named `e18_*`, dropped afterwards. The machine is shared: its load
average was 12 to 37 during the runs, so throughput is indicative and buffers are the exact measure.
The scripts and their JSON results are under `/tmp/e18/` (named below); nothing of them is committed.

### 3.1 The counters' write cost (`/tmp/e18/bench_counters.py`)

Each candidate is `main`'s engine (b4150eb) plus one file, `905_metric_counts.sql`
(`/tmp/e18/variants/*.sql`), installed by bench/common.py's `install_engine` from
`/tmp/e18/eng-<variant>`. Per variant, in two runs of two rounds each, interleaved forward and back:
buffers of one call from `EXPLAIN (ANALYZE, BUFFERS)` (bench/common.py's `call_buffers`: nested
statements and their triggers included, as bench/gate.py measures); 32 claimer processes draining
20,000 ready tasks (claim with limit 1, then 10; complete per task); 32 producer processes making 300
single-task enqueues each; a sampler of `pg_stat_activity` every 20 ms counting the samples in which
a session of the database waited on a lock; and at the end, every derived gauge against the table.
bench/drain.py's worker can't be reused: it passes a claim's give-up row (`task_id` null, section 7)
to `complete` and dies (`bench/drain.py:67`), so the script has its own loop.

| Variant | enqueue | delayed | `enqueue_many`, per task | claim | claim of 10, per task | complete | fail, retry |
|---|---|---|---|---|---|---|---|
| `main` | 13 | 10 | 11.13 | 43 | 41.4–43.3 | 49–51 | 47–49 |
| (a) one row per key, upsert | 18 | 16 | 16.13 | 50 | 47.5–49.4 | 56–58 | 54–56 |
| (b) 16 shards by backend, upsert | 18 | 16 | 16.13 | 50 | 47.5 | 56 | 54 |
| (b′) adaptive, by `ctid` (`flow_counts`) | 20 | 17 | 18.13 | 51 | 51.3 | 59 | 57 |
| (b″) adaptive, by id | 21 | 18 | 19.13 | 52 | 52.3 | 60 | 58 |
| (c) deltas, no index | 15 | 12 | 13.15 | 46 | 44.4–46.3 | 52–54 | 50–52 |
| (c) deltas with an identity key, through a function | 20 | 17 | 19.16 | 52 | 52.3 | 60 | 58 |
| **the prototype**: (c) with its key, cause, `ms` and the attempt probe, inserted by the trigger itself | **17** | **14** | **16.16** | **49** | 47.4–49.3 | **57–59** | **55–57** |

The prototype's `complete` and `fail` include the attempt probe of 2.3 (about 3 buffers); with
`tasks.claimed_at` (Part 4, Q5) they would cost about what a claim adds. Calling a SQL function from
the trigger cost 3 buffers more than inserting directly.

| Variant | waits, claim of 1 (`transactionid` samples) | waits, claim of 10 | waits, 32 producers | tasks/s, claim of 1 | tasks/s, claim of 10 | enqueues/s | unfolded rows at the end |
|---|---|---|---|---|---|---|---|
| `main` | 37–53% (368–791) | 56–57% | 0–13% | 892–1,356 | 1,253–1,937 | 3,706–6,856 | – |
| (a) | 94–95% (19,336–22,285) | 91–92% | 67–78% | 582–616 | 489–707 | 655–2,111 | 10 |
| (b) | 80–84% (1,842–4,907) | 84–87% | 34–44% | 562–1,057 | 1,010–1,129 | 1,800–5,631 | 88 |
| (b′) | 46% (510–534) | 48–55% | 0–3% | 1,075–1,189 | 734–1,268 | 3,517–5,218 | 6,425–6,540 |
| (b″) | 47–52% (602–640) | 51–60% | 1% | 916–954 | 1,263–1,311 | 1,374–3,440 | 144–169 |
| (c) | 45–53% (568–1,331) | 52–59% | 0–2% | 495–1,069 | 1,097–1,422 | 1,857–6,477 | 132,242–141,442 |
| the prototype | 41–50% (468–706) | 51–53% | 1–2% | 803–1,045 | 1,169–1,436 | 2,958–3,308 | 141,442 |

`main`'s own waits are a claim's: `/tmp/e18/probe_waits.py` sampled the waiting statements with
their blockers and found `complete` waiting on a concurrent `claim` (666 of 1,000 samples), holding
a tuple lock on `ripresa.tasks`. The likely cause (the probe shows the wait and the table, not the
statement inside the claim): a claim's `FOR NO KEY UPDATE SKIP LOCKED` that meets a head another
worker claimed after the claim's snapshot locks the row's newest version to recheck it, and keeps
that lock to its commit although the recheck fails, so the head's own worker's `complete` waits for
the claim to commit. It is not E18's (Part 4, Q8); the counters add no wait to it but (a)'s and
(b)'s, which wait on their own rows.
Every variant's gauges equalled the table at the end of every run.

**Isolation** (`/tmp/e18/probe_rr.py`, `probe_rr2.py`, :55440): a producer whose REPEATABLE READ
transaction took its snapshot before another session's enqueue into the same queue committed, then
enqueued: (a) raised `40001`; (b′) and (c) committed. (b′)'s update path alone raised `40001` (a
row a committed transaction updated after the snapshot can't be locked at REPEATABLE READ, `SKIP
LOCKED` or not), which is why its writer inserts at REPEATABLE READ and SERIALIZABLE; and
`flow_counts` itself, `main`'s admission count, raised `40001` the same way for a queue with
`max_outstanding` (Part 4, Q7).

**Exactness** (`/tmp/e18/probe_full.py`, :55440, the prototype): after a workload of claims,
completions, retries, final failures, sleeps, releases and quarantines, the gauges equalled the table
before any fold (289 deltas), after a fold of 37 and after folding all; under 8 writer threads and a
thread folding 10 deltas at a time, 300 comparisons in one statement each found no difference; a
REPEATABLE READ scrape gave the same answer before and after 50 other transitions and a fold.

**Round 2: the hot path with provenance** (`/tmp/e18r2/bench_r2.py`, results
`/tmp/e18r2/bench_r2.json`; :55442 under the bench lock, 20:24 on 2026-11-01, load average 7 to 9).
The same method on `main` at 74e5546 (the base), round 1's prototype on it (r1), and round 2's
design (r2: `/tmp/e18r2/make_engines.py` patches every writer of the table in 2.1 to set
`entered_by` and `entered_at` in its one update, with `ripresa.end_running`, and adds
`/tmp/e18r2/905_metric_r2.sql`'s trigger, whose delta also carries `op`, `kind` and the writer's
`xact`). Two runs, interleaved; every number was the same in both but where a range is shown:

| Call | `main` | r1 | r2 | r2 against `main` |
|---|---|---|---|---|
| enqueue | 13 | 17 | 17 | +4 |
| enqueue, delayed | 10 | 14 | 14 | +4 |
| `enqueue_many`, per task | 11.13 | 16.16 | 16.16 | +5.03 |
| claim | 43 | 49 | 49 | +6 |
| claim of 10, per task | 41.4 | 47.4–49.3 | 47.4 | +6 |
| complete | 49 | 57–59 | **44** | −5 |
| fail, retry scheduled | 46 | 54 | **41** | −5 |
| fail, retry at once (zero backoff) | 50 | 58 | **45** | −5 |
| fail, final | 49 | 57 | **44** | −5 |
| quarantine | 46 | 54–56 | **41** | −5 |
| release | 40 | 48 | 46 | +6 |
| sleep, scheduled | 46 | 54 | 52 | +6 |
| sleep for 0 | 50 | 58 | 56 | +6 |

Every call pays the delta's insert, 4 to 6 buffers, as in round 1; the attempt probe is gone
(`entered_at`); and the calls that changed the task twice (`complete`'s result, `fail`'s failures
and error, `quarantine`'s error) now change it once, which saves more than the delta costs.
`continue_as_new` loses its second update the same way. The 32-claimer waits weren't rerun: the
write is round 1's insert, which added no wait.

**Round 2: provenance** (`/tmp/e18r2/probe_b1.py`, :55440, results `/tmp/e18r2/results.jsonl`),
Astra's B1 cases on r2: a zero-backoff failure is `running` → `ready`, op `failed`, cause `error`,
its attempt `failed`; a zero-delay sleep is op `suspended`, a release op `released`, a
nondeterminism quarantine op `quarantined` with its cause; `continue_as_new` is op `succeeded`, and
into version 2 kinds `out` and `in` with one creation for one task; a lost lease is op `lost`, cause
`lease_expired`; a task that slept for 0 and then failed with a one-hour retry has `entered_by`
`failed`. A randomized workload (300 tasks in 3 queues, two versions, 40 rounds of claims ending in
every outcome, `continue_as_new` with and without a new version, cancels, resumes, lost leases,
`tick`) ended with attempts by outcome equal to the deltas out of `running` by op for all seven
outcomes (136 `succeeded`, 98 `failed`, 40 `lost`, 35 `released`, 35 `suspended`, 19 `cancelled`,
17 `quarantined`), 308 creations for 308 tasks, no `unknown`, every gauge equal to the table, and
retries by cause 80 `error` and 40 `lease_expired`.

### 3.2 The scrape (`/tmp/e18/bench_scrape.py`)

One bench database with `main`'s engine plus the prototype (`/tmp/e18/eng-full`: `905` the deltas,
trigger, totals and fold; `945` the scrape, an earlier form of 2.2's read that always adds the
unfolded deltas, so its zero-delta numbers are the default read's), built and timed under one bench
lock from 17:06 to 17:37 (load average 35 at the start, 7 during the timings):

- 10 queues × 10 task names (100 routing keys); rows written with `session_replication_role =
  replica` (no triggers): 10,000,000 `succeeded`, 900,000 `ready`, 100,000 `scheduled`; then 500
  claimed through the API, so 899,500 ready and 500 running; `ripresa.tasks` 5.6 GB. The gauges
  seeded by a recount per routing key (200 rows), the per-queue transitions with 25 kinds each (250
  rows), the histograms (680 rows); 50 registered workers. `VACUUM ANALYZE`, `CHECKPOINT`.
- Each read timed client-side over 200 calls (100 for the slower ones) after 20 unrecorded ones,
  from a fresh session per delta level, and its buffers taken from `EXPLAIN (ANALYZE, BUFFERS)`.

| Read | p50 ms | mean | p95 | p99 | buffers |
|---|---|---|---|---|---|
| `metrics()`, all queues, nothing unfolded | **3.54** | 4.20 | 6.72 | 9.34 | 414 |
| `metrics('q3')`, one queue | **0.55** | 0.60 | 0.87 | 1.25 | 54 |
| `metrics()` with 500 unfolded deltas | 4.18 | 4.38 | 5.60 | 6.81 | 414 |
| with 2,000 | 5.95 | 6.35 | 9.66 | 10.38 | 429 |
| with 5,000 | 8.88 | 9.55 | 14.25 | 15.86 | 460 |
| with 20,001 (the cap) | 22.74 | 25.59 | 34.02 | 83.13 | 615 |
| with 20,001 dead deltas just folded, before vacuum | 5.33 | 5.96 | 9.79 | 12.85 | 619 |
| `maintenance_lag()` (500 running) | 0.49 | 0.61 | 1.00 | 1.62 | 2,270 |
| `task_detail(a ready task)` (`explain`'s reads but four probes) | 0.51 | 0.61 | 1.20 | 1.85 | 27 |
| `task_counts()`, capped, for comparison | 1.29 | 1.45 | 2.74 | 2.79 | 5,325 |

The fold folded the 20,001 deltas in 134 calls of 150, 291 ms in all (2.2 ms a call, about 69,000
deltas a second); an idle fold just after read 56 buffers, the dead entries it left, until vacuum.
The scrape's buffers don't grow with the backlog or the history: it reads the totals and one head
per routing key with work (most of its 414 buffers). The same prototype on a database of about
11,000 tasks (:55440, the script's small-scale check) read 216 buffers for the same counter rows: the
difference is the head probes' depth in a 900,000-entry `tasks_ready`, not the history.

**Round 2: the reads under a pinned snapshot** (`/tmp/e18r2/probe_b3.py` on
`/tmp/e18r2/906_metric_fold_r2.sql`, the rounds, cut and reads of 2.2, gauges and transitions; :55440,
`e18r2_b3`; buffers the median of four calls after a warm-up). 100 routing keys over 10 queues;
a REPEATABLE READ reader opened and kept its snapshot while the deltas below were written, folded
in rounds and vacuumed; then a write transaction of the same database stayed open across 35,000
more. The default read and `p_fresh` were compared with the table each time ("="):

| Pinned dead deltas | default, all queues | default, one queue | `p_fresh` | round 1's ordered `LIMIT 20001` delta read, for comparison | default = table, `p_fresh` = table |
|---|---|---|---|---|---|
| none | 204 | 24 | 208 | 0 | = = |
| 20,000 | 204 | 24 | 210 | 263 | = = |
| 100,000 | 304 | 34 | 311 | 1,567 | = = |

The step at 100,000 is the cut index growing from one level to two, one more buffer per probe; the
read visits one live entry per probe at every level (its plan: 100 backward index-only probes, 303
buffers). `p_fresh` read nothing below `low`, which passed the pinned prefix, since a read-only
snapshot holds no transaction id. With the write transaction open, `low` stayed at its first delta:
`p_fresh` answered exactly after 5,000 more deltas (443 buffers, the range's dead entries
included), said it couldn't after 30,000 (305 buffers: the published cut), and answered exactly
again two rounds after the transaction committed, its late delta folded and every gauge equal to
the table. The pinned reader read its own snapshot's cut throughout. A first version took `low`'s
condition from the snapshot's `xmin`, and a transaction left open in another database of the shared
server (xid 20360662) stopped `low` for the whole run: hence this database's running transactions
(the prototype read them from `pg_locks` joined with `pg_stat_activity`; the build reads them as
E11's barrier does, the same set of top-level ids).

### 3.3 Probes, in short

| Probe (`/tmp/e18/`) | Server | Shows |
|---|---|---|
| `probe_rr.py` | :55440, `e18_a`, `e18_b2`, `e18_c` | a REPEATABLE READ producer after another's enqueue: (a) `40001`, (b′) and (c) commit; every variant's gauges equal the table |
| `probe_rr2.py` | :55440, `e18_b2` | (b′)'s update path and `flow_counts` raise `40001` at REPEATABLE READ |
| `probe_full.py` | :55440, `e18_full` | the prototype exact before, during and after folds, under 8 writers, and at REPEATABLE READ |
| `probe_waits.py` | :55440, `e18_waits` | `main`'s `complete` waiting on a concurrent `claim`, a tuple lock on `ripresa.tasks` |
| `bench_counters.py`, `bench_scrape.py` | :55442, bench lock | Parts 3.1 and 3.2 (`bench_counters1.json`, `bench_counters2.json`, `bench_scrape.json`) |
| round 2 (`/tmp/e18r2/`): `make_engines.py`, `905_metric_r2.sql`, `906_metric_fold_r2.sql` | | the prototype of round 2's design: every writer patched for provenance; the trigger; rounds, cut and bounded reads |
| `bench_r2.py` | :55442, bench lock | the hot path's buffers, `main`, round 1, round 2 (3.1, `bench_r2.json`) |
| `probe_b1.py` | :55440, `e18r2_b1` | Astra's B1 cases and a randomized check of events against `attempts` (3.1) |
| `probe_b3.py` | :55440, `e18r2_b3` | the reads under a pinned dead prefix and a long write transaction (3.2) |
| `specs/MetricRounds.tla` (committed) | TLC, host JDK 21 | round 3: the folder as a writer, per-key pending rows applied in bounded batches, a savepoint rolled back in a committing writer, the repair at READ COMMITTED: 19 checks, the seven broken variants caught (2.2) |
| `probe_s5.py` | :55440, `e18r2_s5` | a one-queue read at 0, 10,000 and 100,000 other queues' keys: 24, 35, 46 buffers (2.9) |
| `probe_b2.py` | :55440, `e18r2_b2` | two REPEATABLE READ repairs without the witness (gauge 2 for 1 task) and with it (`40001`, sequential and overlapping; gauge 1), a repair racing a writer and a round (2 for 2), `25000` at READ COMMITTED (2.1) |
| round 3 (`/tmp/e18r3/`): `make_r3.py`, `906_metric_fold_r3.sql`, `common.py` | | round 2's prototype engine with round 3's protocols: the seal's own xid, READ COMMITTED reads, one live pending row per key, `demand`'s unknown; the controls `own_out`, `own_visible`, `pending_per_batch` and `no_witness` through the setting `e18r3.variant` (results in `results.jsonl`) |
| `probe_ownvis.py` | :55440, `e18r3_ownvis` | a transaction's own xid in its own `pg_current_snapshot()`: not visible before another session's later xid commits, visible after (2.2) |
| `probe_b1.py` | :55440, `e18r3_b1*` | R2-B1: Astra's own-writer case (1, 1, 1; control 0, 0, 1), the own-visible case (published `ready` 1; control 2), Astra's four late and savepoint writers, all exact (2.2) |
| `probe_b2.py` | :55440; :55442 under the bench lock (`bench_locked.py`), the same buffers; `e18r3_b2` | R2-B2: every read and the repair refused at REPEATABLE READ, SERIALIZABLE and on an imported snapshot (`25000`, with the hint); READ COMMITTED reads on the reader itself under a pinned horizon at 0, 20,000 and 100,000 later generations (newest row 2, 3, 3; `metrics` 6, 8, 9; `p_fresh` 10, 15, 16; `metric_key_now` 8, 13, 14; `demand` 9, 11, 12; the pinned session's raw lookup 2, 238, 1,185); the repair at READ COMMITTED: overlapping with the witness (waited, gauge 1 for 1), without (2 for 1), racing a writer and a round (2 for 2) (2.1, 2.2) |
| `probe_b3.py` | :55440, `e18r3_b3*` | R2-B3: rows per batch from `pg_stat_xact_user_tables`; 60,000 deltas of one key (607 fold batches of at most 104 rows, one live pending row per key, one apply batch of 7, exact-now 60,000 throughout), 1,000 keys of 600 (fold batches of at most 300 rows, apply 331, and 496 once superseded cut rows are deleted), the worst fold batch (496); round 2's control: 607 pending rows a key, apply batches of 609 (2.2) |
| `probe_b4.py` | :55440, `e18r3_b4` | R2-B4, Astra's fixture through the prototype's `demand`: before a `tick`, `last` `due` 0 and `due_unknown` on three polls (KEDA 1), `first` 10,000 unknown, a not-yet-due queue 0 unknown; after one `tick` and its rounds, `last` `ready` 1, `due` 0 exact, the not-yet-due queue 0 exact (KEDA 0); a stale cut counted, `first` at `p_cap` with `counts_exact` false (2.4) |
| `rerun_b3.py`, `rerun_s5.py` | :55440; :55442 under the bench lock, the same buffers; `e18r3_r2b3`, `e18r3_r2s5` | round 2's B3 and S5 probes on the round-3 prototype: default 204, 204, 304 buffers at 0, 20,000, 100,000 pinned dead deltas (one queue 24, 24, 34), `p_fresh` 307, 409, 509 (a pending-row probe per routing key added), all equal to the table, the pinned session refused; the long writer exact at 5,000 more, declining at 30,000, exact two rounds after its commit; one queue 24, 35, 46 at 0, 10,000, 100,000 other keys (2.2, 2.9) |

## Part 4: open questions for the coordinator

1. **Roles.** The brief gives `metrics()` and `explain()` the observer role. The nine operator reads
   go to observers and administrators, and `tasks show`, an administrator's tool, would lose its
   `why:` line for an administrator who isn't also an observer. *Recommendation:* `explain` and
   `metrics` for both operator roles (neither holds a value an administrator can't already read
   through `task_detail`); `demand` for observers (an autoscaler's login); `recount_metrics` for
   administrators, audited.
2. **Insert-only deltas (c) or adaptive shards (b″).** (c) is the cheapest write (+4 buffers on an
   enqueue, +6 on a claim, as built), never reads the counters, and lets the fold shape the totals;
   the scrape's cost then follows the unfolded deltas, which `tick` keeps to about a second of
   transitions. (b″) keeps the scrape bounded even when nothing calls `tick`, at +8 to +9 buffers a
   transition, one write per shape, and a probe that walks the row versions a long transaction
   keeps. *Recommendation:* (c).
3. **E11's inventory index.** The per-key gauges give exact counts per version for every live state
   but "sleeping" (a kind of `scheduled` a promotion can't tell apart). *Recommendation:* E11 reads
   the gauges, keeps a bounded probe for sleeping tasks (a lower bound past its cap), and drops its
   partial index; if sleeping must be exact, a `tasks.sleeping` flag set by `sleep` and read by the
   trigger would split the gauge, at no extra write (the transitions write the row anyway).
4. **Links between attempts.** A link from an attempt's span to the previous attempt's needs that
   span's context, which only its worker knew. *Recommendation:* 1.1, protocol 2: the calls that end
   an attempt take its `traceparent`, stored on the attempt row, and the next claim returns it. 1.0
   connects the attempts as siblings under the producer's span, which E18's Done-when asks for.
5. **`tasks.claimed_at`.** The attempt-duration histogram reads the attempt's `started_at` by its key
   at every attempt's end (about 3 buffers). A column the claim sets in the update it already makes
   costs nothing and removes the probe. *Recommendation:* add it, in round 1 with the engine core's
   owner (`050_tables.sql`, `200_claim.sql`).
6. **The scrape's semantics and the buckets.** By default a scrape gives the counts as of the last
   published cut (about a second old under load, at most about 10 s when idle, its age reported),
   reading no delta; `p_fresh` gives this instant's within its bound of 20,000 deltas, else says it
   can't (round 2: rounds replace "the last drained fold", B3). With the
   16 boundaries of 2.3, these become 1.0 promises. The alternative, always exact-now, costs about a
   microsecond per unfolded delta (over 5 ms past about 1,000). *Recommendation:* as proposed.
7. **Flow control's admission count at REPEATABLE READ** (found in passing). `flow_count_add`
   raises `40001` for a REPEATABLE READ producer whenever another enqueue into its queue (with
   `max_outstanding`) committed after its snapshot (probe `/tmp/e18/probe_rr2.py`), which "Flow
   control (E09)", Admission, doesn't say; and its update by `ctid` misses rows updated after its
   statement's snapshot, inserting new ones. *Recommendation:* E09's owner makes it insert at
   REPEATABLE READ and SERIALIZABLE and update by id, as (b″) does, or documents both.
8. **`main`'s claim/complete wait** (found in passing, 3.1): with 32 claimers on one queue, a
   `complete` waits for a concurrent `claim` that stepped over its task. *Recommendation:* E04's
   owner confirms the cause and either documents it in section 7 or has the claim release such a
   row (a short subtransaction would cost a scope; skipping by `xmax` before locking may not).
9. **The role table's views line.** "`SELECT` on every view in `ripresa_v1` (E18)" anticipated E18
   views; E18 adds none (2.2). *Recommendation:* keep the mechanism, reword the line.
10. **The bench's drain.** `bench/drain.py` dies on a claim's give-up row (3.1). *Recommendation:*
    the bench's owner fixes its worker loop; until then no 32-worker drain on `main` is trustworthy.
    (Decided and fixed on `main`, 6979fab.)

Round 2 adds:

11. **`entered_at` in place of `claimed_at`** (Q5 refined). Q5 decided a `claimed_at` the claim
    sets. Provenance needs the transition's time in every state-changing update anyway, and on an
    exit from `running` the old row's `entered_at` is the claim's time, so `claimed_at` would be a
    second column for one of its values. *Recommendation:* `entered_at` alone, as 2.1 designs it
    (same cost, 8 bytes a row; `explain`'s `since` known for every state).
12. **The writers' changes outside E18's range.** B1 changes every writer of a task's state: the
    engine core's files, waits' (`500`, `520`, `530`) and flow control's (`750`, `760`), each a
    one-update change or `end_running`. *Recommendation:* round 1 makes them with each file's
    owner, as the brief already planned for `claimed_at`, and the contract's "Provenance" paragraph
    binds every later writer (flow control's next slice, E11, E17's move).
13. **The low-water mark reads this database's running transactions.** Exact-now's bound needs
    them at each round's seal, once per round. E11's barrier (now in `main`) already reads exactly
    that set (`backend_xid` per backend of the database, then `pg_prepared_xacts`); the snapshot's
    `xmin` alone would be server-wide, and a transaction left open in another database stopped every
    exact-now read of the prototype on the shared server. *Recommendation:* E18 shares E11's reads
    (a helper returning the set, beside `xact_barrier`), whichever round builds it first.
14. **Exact-now's envelope.** A write transaction of the database older than 20,000 deltas makes
    `p_fresh` and E11's per-key read say they can't answer until it ends (the default read is
    unaffected). Narrowing it to transactions that wrote a delta would need each writing
    transaction to announce itself (a shared advisory lock, a lock-manager call per transaction on
    the hot path). *Recommendation:* accept the envelope for 1.0; E11's reads already treat "can't
    say" as a result.
15. **The `metrics` job only at READ COMMITTED.** A round's seal needs a fresh snapshot after it
    reads the last delta id, so the job skips inside a REPEATABLE READ or SERIALIZABLE transaction.
    SDKs call `tick` at READ COMMITTED; a caller who wraps `tick` at REPEATABLE READ gets every other
    job and this one's skip. *Recommendation:* as designed, stated in section 8's job table.

Round 3 adds:

16. **`low` moves at most once per tick transaction that wrote before the job** (R2-B1's fix, a
    consequence). The sealing transaction counts as running when the same transaction checks, so a
    second round in one `tick` publishes without moving `low`, and under load `low` trails by about a
    tick's deltas. Exact-now declines past `K` = 20,000 of them: at more than about 20,000
    transitions between ticks, sustained, `p_fresh` and `metric_key_now` say they can't answer
    until load drops (the default read is unaffected). A tick whose earlier jobs wrote nothing
    records no own xid and keeps moving `low` every round. *Recommendation:* accept for 1.0, as Q14
    accepted the long writer's envelope; the bench's envelope run (round 6) records how far `low`
    trails at the reference load, and if it nears `K`, a later round drops the own xid from the
    recorded set when the round passed over none of its own deltas (the fold already visits them).
17. **`demand`'s columns** (R2-B4): `(ready, running, counts_as_of, counts_exact, due, due_as_of,
    due_unknown, oldest_ready_age_ms)` replace `exact` and `as_of`, since no single time makes the
    three counts exact without exact-now's cost; they become 1.0 names with the function.
    *Recommendation:* as designed; the KEDA example in the docs uses `due_unknown`.
18. **One publication a run caps a tick at one round** (R3-B1's rule, a consequence). A run that
    publishes returns, its budget unused, and a run that runs out of budget mid-round leaves the
    publication to the next tick, so with `tick` every second a round takes one or two ticks. In the
    live run (2.2, "What the rule costs the fold") the fold kept within 10% of 1,410 transitions a
    second and the unfolded deltas under 7,700, but they grew as the machine's load rose, and Q16's
    trail adds to them before exact-now declines at `K`. The way out keeps R3-B1's bound: after it
    publishes, a run may seal the next round and fold into its memory and flush, without applying
    or publishing (its pending rows are of the round above the one a reader probes, so they add
    nothing to its probes), at the cost of a second seal per run in the model and the build.
    *Recommendation:* build the one-seal rule in round 1 as designed, measure the fold's lag at the
    reference load in the bench's envelope run (round 6), and take the second seal only if the
    unfolded deltas trail by more than a tick's transitions there.
