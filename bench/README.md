# Benchmarks

Durabo's benchmark suite ([E16](../epics/E16-performance-envelope.md)) and its CI regression gate.
Benchmarks normally drive the engine through its SQL API (`durabo_v1.*`), installed from
`sql/durabo` into a database of its own that is dropped when the run ends, so it measures the
engine on whatever commit is checked out. The suite uses Python with psycopg 3.
The SDK wake benchmarks also run Python workers.

Numbers from a shared machine are indicative only. The envelope's published numbers come from the
reference environment (E16), and every result file says which environment it came from.

## Setup

- [uv](https://docs.astral.sh/uv/). `uv sync --project bench` creates `bench/.venv` with the one
  dependency, psycopg 3, at the version `bench/uv.lock` pins (Python 3.11 or newer).
- A PostgreSQL 15 to 18 server and a superuser, since each run creates and drops its own database.
  `DURABO_BENCH_ADMIN_URL` names it; the default is the durable dev server,
  `postgresql://durabo:durabo@127.0.0.1:55442/postgres`.

## Running

```sh
scripts/bench.sh                                   # every benchmark, one at a time, then the tables
scripts/bench.sh claims tick                       # some of them
DURABO_BENCH_CLAIMS_ARGS='--sizes 10000,100000' scripts/bench.sh claims
uv run --project bench python bench/drain.py --help
uv run --project bench python bench/render.py      # the newest result of each benchmark, as markdown
scripts/bench-gate.sh                              # the regression gate
```

Each run writes `bench/results/<time>-<benchmark>.json` (`DURABO_BENCH_OUT` moves it; the
directory isn't committed: documents copy the files they cite under `docs/performance/results/`).
`DURABO_BENCH_ENV` (`dev`, the default, `ci` or `reference`) is recorded with it, and
`DURABO_BENCH_SQL_DIR` measures another engine (a directory of `NNN_area.sql` files) for
before-and-after runs.

On the shared dev machine:

- Timings run only on 127.0.0.1:55442, which has durable settings; 127.0.0.1:55440 runs with
  `fsync` off for tests and hides the cost of commits.
- Every run holds the bench lock, `select pg_advisory_lock(20261028, 1)` in a dedicated session to
  the server's `postgres` database, from before it creates its database until after it drops it
  (`bench/common.py` does this; a run waits up to 30 minutes for the lock). `scripts/bench.sh`
  releases it between benchmarks, so other worktrees' runs can go in between.
- Runs stay short (a few minutes at most), and every result records the load average at its start
  and end and beside each measurement. Several builders share the machine: never present its
  numbers as certified.

## The benchmarks

| file | measures | default size | took on the dev machine |
|---|---|---|---|
| `claims.py` | claim latency and buffers by backlog shape: fresh, behind 1 to 100 locked heads, drained (before and after VACUUM) | 10k, 100k and 1M pending | 4 min |
| `drain.py` | drain throughput, per-call latency, WAL and row versions per task, by checkpoints per task (0, 3), workers (1, 8, 32) and claim batch (1, 10, 100) | 5,000 tasks per shape | 2 min |
| `enqueue.py` | `enqueue` (with and without an idempotency key) and `enqueue_many` (batches of 10, 100, 1,000) on 1 and 8 connections | 2,000 calls | 1 min |
| `tick.py` | an idle tick (empty, and over 100k ready, 20k scheduled for tomorrow, 20k finished), and ticks over promote, reap and retention backlogs until each queue is clear | 100k | 2 to 5 min |
| `recovery.py` | lease expiry + reap + reclaim after a worker is killed with SIGKILL right after its claim | leases of 1 s and 3 s, 8 trials each | 40 s |
| `wake.py` | wake arming (E07): enqueue-to-claim latency with 1 and 8 idle workers, armed and always-notified; enqueue throughput with wake-ups off, arming and always-notify (one task, `enqueue_many(1000)`); advisory-lock contention on one shard; the deferred decision's cost per task; an idle queue beside a busy one; checks over locked rows and the rollback-to-claim latency | 200 wake-ups per shape, 6 rounds per mode | 20 min |
| [`compare/drain.py`](compare/README.md) | six raw SQL drains in isolated databases on the same server with Durabo and pinned versions of pgtask and Absurd | 5,000 tasks per shape | depends on hardware |
| `scale.py` | empty and adversarial queues, idle maintenance, retention, scrapes, payloads, many queues and a pinned snapshot | 1M pending, 10M finished | use `--smoke` locally |
| `wake_sdk.py` | enqueue-to-start and send-to-resume with Python workers (below) | 200 samples per shape | depends on mode |
| `wake_cost.py` | warmed comparison of three fleets and fan-out by offered load (below) | 8 producers, 4 and 16 workers | depends on mode |
| `flow_rates.py` | a rate limit under sustained demand (E09's third "done when", the shape of `e2e/tests/flow/rates-heavy.e2e.ts`): a queue's own rate and one key's at `--rate` with `--burst`, a backlog held from the start (or `--backlog ready`), `--workers` processes claiming 100 at a time; the achieved rate, the worst 1 s window and whether the bounds hold. The Done-when is `--seconds 600`, then `--rate 1000 --burst 1000` and `--workers 32` | 200 a second, 8 workers, 60 s | 2 min (10 min for the Done-when) |
| `reads.py` | reads of finished tasks by id (`durabo_v1.task`, the SDKs' read), pgbench `-M prepared` at 16 and 32 clients: reads/s, the share of active backend samples waiting on `LWLock:LockManager` and `Lock:*`, and the relation locks one read takes (in and out of the fast path). E17's acceptance of the history layout: run it again with `DURABO_BENCH_SQL_DIR` at main's last pre-layout engine for L1's numbers ([`docs/performance/history-reads.md`](../docs/performance/history-reads.md)). Needs `pgbench` on PATH or `DURABO_BENCH_PGBENCH` | 200k finished, 20k pending, 20 s a shape | 3 min |
| `gate.py` | the CI regression gate (below) | 2k and 100k pending | 20 to 40 s |

The times grow with the machine's load: a run that's cut short (Ctrl-C or SIGTERM) still drops
its database and releases the lock.

Method, common to all:

- Latency is client-side wall time over TCP from a client on the same machine, after unrecorded
  warm-up calls. Percentiles are interpolated linearly. A measured
  call that would change the backlog (a claim) runs in a transaction that is rolled back, so every
  repetition sees the same backlog, as `e2e/tests/claims` does.
- Buffers are the shared buffers (hit + read) a whole call touches, nested statements included,
  from `EXPLAIN (ANALYZE, BUFFERS)`: the median of 5, after 10 warm-up calls, because PL/pgSQL plans
  a statement afresh for its first five calls before it settles on a generic plan (an idle tick
  touches 2,211 buffers on a session's first call, 112 to 185 on the next five, and 73 from then on).
- Shapes that need a given state of `durabo.tasks` vacuum it explicitly and turn its autovacuum
  off for the run; throughput runs leave autovacuum on, as in production.
- Most backlogs use `enqueue_many`, 1,000 tasks per call on 4 connections. The comparison uses
  each engine's single-task API. The scale and held-key fixtures use bounded inserts for the
  large synthetic backlogs, following the plan tests. Timed operations use the public API.

### Python worker wake-ups

Run these from the repo root. Use a **local Linux server** in the same PID namespace for
`wake_cost.py` so it can sample PostgreSQL CPU from `/proc`. Add `--smoke` to exercise the
measurement path with short windows or four latency samples. Smoke numbers have no timing target.

```sh
uv sync --frozen --project sdk/python --python 3.13
sdk/python/.venv/bin/python bench/wake_sdk.py --mode all --workers 1,8 --samples 200
sdk/python/.venv/bin/python bench/wake_cost.py --mode fleets --ks 16,4 --pace 50 --rounds 16 --warm 3 --phase 4
sdk/python/.venv/bin/python bench/wake_cost.py --mode fanout --points 16:8,16:16,16:32,16:64,16:128,16:256,4:8,4:64 --rounds 3 --warm 3 --phase 4
```

**Latency.** `--mode enqueue` (default) times commit through the first handler line.
`--mode send` prepares a batch of tasks, waits until all are suspended in `receive("go")`,
then requires each send to report `delivered`. The endpoint is the first instruction after
`await ctx.receive` on replay. A single producer spaces calls uniformly from 0 to 500 ms.
Commit means the client observed the autocommit reply. All processes share one monotonic
clock. Each worker has concurrency 1 and the default arm delay. Push has a 30 s safety poll.
Send also runs with listeners disabled and a 1 s jittered poll. Check misses alongside p50/p99.

**Cost.** Eight continuously paced producers each enqueue one task per transaction.
A and B share SDK workers at default concurrency. A has notifications enabled and B disables
them in the engine. C uses poll-only workers on another shard. At 16 workers or more the
A/B fleet stops during C to fit 200 connections. Producers continue while fleets change.
After exercising each fleet once, the comparison cycles through all six orders, warming
under load after each switch. For X against Y, the paired call cost is 1 − mean(Y)/mean(X),
the throughput cost is 1 − rate(X)/rate(Y). Each triple reports median, lower and upper
order statistics for a distribution-free 95% interval (range for short runs).

**Fan-out.** One fleet A per worker count stays up across all its rates. Each point gives
total tasks/s across the eight producers. After warming at that pace, measure consecutive
windows. Overhead is arms plus empty claims. Work is nonempty claims plus completions.
Release calls and handover notifications are separate from arms and producer notifications.
A plain listener counts the two payloads without arming. The SDK call counters wrap the real
methods inside each worker process. Each result reports window medians and pooled start
latencies. The JSON `traces` retain each window, including producer call starts and durations,
arm overlap, nearby notifications, handler delays, server and outside CPU, renewal outcomes
and lost-lease warnings. A notification is nearby if observed during a call or up to 20 ms
afterward. Latencies use calls started inside the window. Rates use calls committed inside it.
The compact evidence keeps each window's duration, call count, start count, commit count
and mean call time in `rounds`. The signing check uses those windows to verify
`paired_costs` and `paired_throughput_costs` before recomputing both intervals.

## Result files

One JSON object per run (`"schema": 1`):

- `benchmark`, `params`, `started_at`, `duration_s`;
- `environment` and `certified` (always `false`; only the reference environment's runs can be
  published as the envelope), with a `note` saying so;
- `machine`: OS, architecture, CPU model, logical CPUs, memory, Python, psycopg and libpq versions;
- `postgres`: server address, `version()`, `server_version_num`, and the settings timings depend
  on (`fsync`, `synchronous_commit`, `shared_buffers`, `max_connections`, WAL and autovacuum
  settings, and more);
- `git`: commit, branch, whether `sql` or `bench` had uncommitted changes, and the engine's SQL hash
  (the same key as the e2e template, `e2e/fixtures/db.ts`);
- `load_avg`: the 1, 5 and 15-minute load averages at the start and end;
- `results`: one entry per measurement, with `name`, `labels` (shape, sizes, workers...),
  `latency_ms` (`n`, `mean`, `min`, `p50`, `p90`, `p95`, `p99`, `max`) and/or `value` and `unit`
  (a rate or a duration), `buffers` where measured, extra counts, and `load_avg_1m` when it was
  taken.

`render.py` prints each file as a provenance list and a table.

## The CI regression gate

`gate.py` (`scripts/bench-gate.sh`, the `bench-gate` job in `.github/workflows/ci.yml`) is a small,
fast run, about 35 s on the dev machine, of the numbers that stay put on a shared runner. It builds
two databases, S with 2,000 ready tasks and L with 100,000, so each has a ready index of its own
size, and measures:

| number | what | check |
|---|---|---|
| `claim_buffers` | buffers of a claim (limit 1) on L | baseline + 10% |
| `claim_buffers_growth` | that over the same on S; 1.0 is constant cost, and each extra index level adds a buffer per probe | baseline + 10%, ceiling 1.5 |
| `claim_locked10_buffers` | a claim on L that steps over 10 heads another transaction holds | baseline + 10% |
| `claim_p50_ratio` | claim p50 on L over p50 on S, 300 calls each, alternating | ceiling 1.5 |
| `claim_park_buffers` | a claim that meets a ready task in a queue whose one slot is taken, and parks it (E09): a transition into `held`, which the CLI's `tasks_listed` (E19) and E11's `tasks_versions` each index (E11's engine review, B1) | baseline + 10% |
| `complete_buffers` | one `complete` of a task claimed in a queue that exists: a final transition, which also ends the attempt, drops the lease and stores `expire_at` | baseline + 10% |
| `enqueue_buffers` | one `enqueue`, into a queue without version drains: E11's drain check reads nothing more there (its queue row's `drains` counter is 0) | baseline + 10% |
| `enqueue_new_queue_buffers` | the first `enqueue` under a new queue name: it also creates the queue and assigns its wake shard (E07) | baseline + 10% |
| `enqueue_delayed_buffers` | one `enqueue` with `delay_ms`: a scheduled task, which `tasks_scheduled`, the CLI's `tasks_listed` (E19) and E11's `tasks_versions` each index | baseline + 10% |
| `enqueue_held_buffers` | one `enqueue` that flow control holds, since its queue's one slot is taken (E09): a held task, which `tasks_listed` and `tasks_versions` each index (E11's engine review, B1) | baseline + 10% |
| `enqueue_many_buffers_per_task` | `enqueue_many` of 100 tasks, per task | baseline + 10% |
| `heartbeat_buffers` | one `heartbeat_worker` among 500 registered workers; the CLI's `workers_seen` (E19) indexes `last_seen_at`, so heartbeats aren't HOT | baseline + 10% |
| `sleep_buffers` | one durable `sleep` of a claimed task: a transition into `scheduled`, which suspends the attempt and takes entries in `tasks_scheduled`, `tasks_listed` and E11's `tasks_versions` | baseline + 10% |
| `metrics_buffers` | the scrape on L, `metrics()` of all queues, the default read (E18): the published cut, each queue's head probes and the tick-lag sample. Measured, like every number below it, once the metrics job has folded every delta the backlog wrote | baseline + 10% |
| `metrics_buffers_growth` | that over the same on S | baseline + 10%, ceiling 1.5 |
| `metrics_queue_buffers` | `metrics(queue)` on L, one queue's default read | baseline + 10% |
| `metrics_fresh_buffers`, `metrics_fresh_queue_buffers` | `metrics` with `p_fresh` on L, all queues and one: the newest cut, the pending rows and the unfolded deltas (none here) | baseline + 10% |
| `demand_buffers` | `demand(queue)` on L, the autoscalers' read (E18) | baseline + 10% |
| `metric_key_now_buffers` | `durabo.metric_key_now` on L, the per-key read of E11's drain count (E18) | baseline + 10% |
| `tick_idle_buffers` | an idle tick on L, the metrics job's idle check included: nothing unfolded, the cut published within 10 s | baseline + 10% |
| `tick_idle_buffers_growth` | that over an idle tick on S | baseline + 10%, ceiling 1.5 |
| `fold_buffers_per_delta` | on S, the tick whose metrics job folds exactly 1,000 committed deltas (one per task enqueued, every older delta folded first), its flush, apply and publication included, per delta; the gate checks the report says 1,000 folded and the round published. The rest of the tick is an idle tick's, about 0.1 a delta (E18, [metric publication](../.ael/telemetry.k)) | baseline + 10% |
| `tick_promote_buffers_per_task` | on S, the tick that promotes 5,000 due tasks, per task, and nothing else: their enqueues' deltas are folded while they're still 20 s in the future, and the promoting tick is measured while another session holds the metrics job's lock (`tick_lock(80)`), so the report must say 5,000 promoted and the metrics job skipped (review B1 of E18's round 1c). It includes the promotions' own deltas (one per task), which the metrics job folds later | baseline + 10% |
| `tick_promote_fold_buffers_per_task` | on S, both at once, as a busy install's tick meets them: 5,000 due tasks with their enqueues' 5,000 deltas unfolded, promoted and folded in one tick, per task; the report must say 5,000 promoted and 5,000 folded. Each part above is gated on its own, so a regression in one can't hide behind the other's allowance | baseline + 10% |
| `log_append_buffers` | a `log_append` of one 20 KB entry to a log of 500 (E22, [message logs](../.ael/agents.k)) | baseline + 10% |
| `log_window_buffers` | a `log_tail` of 40 over a log of 500 entries of 20 KB, the values read: a turn's window (E22) | baseline + 10% |
| `stream_append_buffers`, `stream_append_full_buffers`, `stream_append_watched_buffers` | a `stream_append` of one 200-byte chunk to a stream of 400 whose ring keeps 500, unwatched; with the ring full (the append trims the oldest chunk); full and watched (the watch probe finds the watch and notifies) (E22, [streams](../.ael/agents.k)) | baseline + 10% |
| `budget_reserve_buffers`, `budget_settle_buffers` | a `budget_reserve` of 100 tokens under a task's own budget and a key budget (two rows locked in id order, two holds), and its `budget_settle` (E22, [budgets](../.ael/agents.k)) | baseline + 10% |
| `recovery_overshoot_ms` | recovery past a 1 s lease after a killed worker, worst of 3 trials | ceiling 1,000 ms beyond lease expiry |
| `burst_fresh_keys_ratio` | on S, last: 32 threads claim 1,000 tasks of fresh concurrency keys one at a time, at READ COMMITTED and again at once whatever they get; claim calls per task, over the same for 1,000 tasks of keys whose limits exist (review B7). Only calls made while more than 128 tasks were left count | baseline + 10%, ceiling 1.5 |

How it stays steady on shared CI runners:

- **Work, not time.** A buffer count depends on the engine and PostgreSQL's major version, not on
  the runner's speed or its neighbours. The baseline (`bench/gate-baseline.json`) was measured on
  the dev machine's durable server, and the test server with `fsync` off gives the same numbers
  (repeated runs differ by at most 2 buffers, on the locked-heads claim), so a 10% margin is
  regression, not noise.
- **Ratios, not milliseconds.** The one latency number is a ratio of two medians measured in the
  same job, alternating call by call between the two databases, so a slow or busy runner slows
  both sides alike; its ceiling is a design limit with room for noise rather than a baseline.
- **The same sequence every time.** Each database is vacuumed right before it's measured, with
  autovacuum off on `durabo.tasks`, and every buffer count follows the same warm-up.
- **Margins where time is unavoidable.** Recovery's overshoot is 10 to 100 ms against a 1,000 ms
  criterion. A failed timing check is measured once more before the gate fails.
- **Counts with their tail cut off.** The burst's claims are counted, not timed. While more than
  128 tasks are left, a claim always has a ready task no other claim holds, so a claim that comes
  back empty then means the claims were serialized; the tail, where claimers spin while the last
  tasks go, varies from run to run with thread scheduling (130 to 2,500 empty claims) and isn't
  counted. Its baseline, 1.0045, is the median of three runs on `main`'s engine (1.0011, 1.0056,
  1.0045) on the durable server under the bench lock; ws/snapshots round 2 measured 1.0000,
  0.9989 and 1.0011, and 8.44, 6.74 and 6.40 on 05867b2, whose key creation wrote the queue's row.
- **One PostgreSQL version.** The job runs on the PostgreSQL 17 service only; on another major
  version, `gate.py` reports the baseline checks and skips them, and checks the ceilings.
- **Not gated:** raw latencies and throughput, which only the reference environment can certify.
  The job keeps its result file as an artifact, so trends stay visible.

A change that moves a gated number on purpose updates the baseline in the same commit:
`scripts/bench-gate.sh --write-baseline` on PostgreSQL 17 rewrites `bench/gate-baseline.json`, and
the commit says why. The gate marks a number that fell more than 10% below its baseline as
improved, so the baseline can be tightened. As a check of the gate itself, an engine whose claim
also counts the queue's ready tasks fails four numbers (claim buffers 1,300 against a limit of 53,
growth 18.8, p50 ratio 11.5).

The gate doesn't cover what needs size or a quiet machine: claims at 1M and 10M pending,
throughput, and the wake-up p99. Those are E16's reference-environment runs (see
[`docs/performance/envelope-draft.md`](../docs/performance/envelope-draft.md)).

## S9 reference measurements and signing

The [publication checklist](../docs/performance/envelope-draft.md#s9-reference-publication-checklist)
lists the commands printed by `python3 bench/reference.py --plan`. Run the full matrix
on a quiet local Linux machine with durable PostgreSQL 17 and 18, `pgbench`, Git and
enough disk for the 10M-row fixtures. Document the hardware and keep it and the server
settings fixed between releases. Set `DURABO_BENCH_ADMIN_URL` (17) and
`DURABO_BENCH_PG18_URL` (18) in the environment. The B6 reads use both versions.
Every other measurement uses 17.

From a clean checkout, [prepare the pinned Absurd checkout](compare/README.md) and run
the matrix directly on the machine. No cloud VM or Actions runner is required.

```sh
uv sync --frozen --project sdk/python --python 3.13
DURABO_BENCH_ENV=reference sdk/python/.venv/bin/python bench/reference.py --run
```

The script writes the individual files including call traces under `bench/results/` and
the compact `<engine_sql_hash>.json` under `docs/performance/results/`.
[reference.yml](../.github/workflows/reference.yml) automates this on a machine labelled
`self-hosted` and `reference` with both URLs in the runner environment. Manual dispatch
and `v*` tags run the matrix and upload the two artifacts separately. The workflow never
commits results. Before tagging, review the measurements and run
`python3 bench/reference.py --check-stdin < path/to/result.json`. Commit a passing result
under `docs/performance/results/` with its original filename. The signing job runs
`python3 bench/reference.py --check` against the committed file for the SQL in the release.
The tag-triggered artifact cannot substitute for a missing file in that commit.

The checker requires a complete matrix from the reference environment, durable settings
and a matching engine. It recomputes the claim, recovery, push latency, warmed fleet cost,
idle tick, empty history pass, scrape, held-key and eight-worker 200/s targets. Other loads
and comparison results are for publication and diagnosis. The release's CI suites cover
stale commits under faults. They remain required independently of the timing measurements.

For a short rate run, use `bench/flow_rates.py --smoke` with the benchmark interpreter.
It runs two workers for four seconds at 20 starts/s per queue with a burst of 20.
The CLI aborts without writing results if a worker, the producer or the ticker fails,
or if either queue still has no starts after 60 seconds of startup.
