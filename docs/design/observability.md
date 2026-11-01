# Observability (E18): design

> **Design round, 2026-11-01. Draft for Astra's review: nothing here is built.** Its decisions are
> proposals until the coordinator takes them. Measurements are on the shared development machine
> (Apple M2, PostgreSQL 17, load average 11 to 15), so they are indicative; buffers are exact.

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
| `maintenance_lag()` | `940_reads_health.sql:12` | per `tick` job with something due: `(job, due_at, lag_ms, item, capped)`; index heads, the running set to half the budget, retention 20 rows | the `tick` lag gauge, per job, and `explain`'s "waiting for `tick`" | nothing for the scrape but its cost: the running job's probe reads up to 5,000 entries (Part 3 measures it) |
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
