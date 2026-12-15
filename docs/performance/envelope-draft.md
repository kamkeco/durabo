# Performance envelope: first draft

> **Draft, and not certified.** These numbers come from a laptop shared by several builders, with
> a 1-minute load average of 13 to 33 on 8 cores while they ran. They show the shape of the costs
> and where the limits are, not what to promise. The envelope that gets published comes from E16's
> reference environment (see the last section).

## Where the numbers come from

- **Engine:** `main` at 4ae6d86 (engine SQL hash `4fbc499eb62c4d05`), driven through its SQL API
  by the benchmark suite in [`bench/`](../../bench/README.md). No SDK was involved.
  This draft uses current names (`durabo_v1.*`, `DURABO_*`) even for runs that predate the
  rename. The cited commits and engine hashes identify the code measured.
- **Machine:** Apple M2 (8 cores), 16 GiB, macOS (Darwin 25.6).
- **Server:** PostgreSQL 17.11 on 127.0.0.1:55442, the durable server: `fsync`,
  `synchronous_commit` and `full_page_writes` on, `shared_buffers` 512MB, `max_connections` 200,
  `wal_sync_method` `open_datasync`, which on macOS doesn't flush the drive's cache, so commits cost
  less here than with a real flush on Linux.
- **Runs:** one at a time under the bench lock, each in a database of its own, dropped afterwards.
  The files are in [`results/2026-10-29/`](results/2026-10-29/README.md), rendered there as
  tables with each run's load average; every number below names its file.
- **Reading them:** buffer counts don't depend on the machine's load and repeat to within 2
  buffers between runs; medians wobble; p99s and throughput follow the load (two drain runs five
  minutes apart differed by up to 2.7×).

## Against the exit criteria

HANDOFF's exit criteria for the SQL core, and the targets the epics add:

| criterion | target | today, on the dev machine | verdict |
|---|---|---|---|
| Claim p50 at 1M pending (HANDOFF, E04) | under 2 ms | **1.22 ms** (fresh backlog, limit 1, 300 calls, load 33); 54 buffers, against 46 at 10k [claims] | met here; to certify |
| Claim p50 at 0, 10k and 1M pending (E04) | under 2 ms | 1.85 ms at 10k, 1.35 ms at 100k, 1.22 ms at 1M [claims]; 0 not measured separately (the gate's 2k backlog: 42 buffers [gate]) | met here; to certify |
| Claim p99 at the same sizes (E04) | under 10 ms | 55 ms at 10k, 21 ms at 100k, 16 ms at 1M [claims] | not met here: the p99s follow the load (the buffers don't move), so only the reference environment can tell |
| Recovery after a killed worker (HANDOFF) | within the lease plus 1 s | 1 s lease: p50 1,015 ms, worst 1,031 ms; 3 s lease: p50 3,023 ms, worst 3,035 ms; 16 of 16 trials within [recovery] | **met**, with a ticker that follows `next_due_at` and a 100 ms claim poll |
| Wake-up p99 (HANDOFF, E07) | under 20 ms | unavailable on the original 4ae6d86 engine | pending on the reference host with [the SDK benchmark](../../bench/wake_sdk.py) |
| Stale checkpoint commits under fault injection (HANDOFF) | none | a correctness property: the e2e fencing tests check it, not the benchmarks | outside this suite |
| Idle `tick` with 1M pending and 1M finished (E05) | under 1 ms | p50 1.79 ms empty and 2.22 ms over 100k ready, 100k scheduled and 20k finished (load 15); 73 and 79 buffers [tick A] | not met here, and not yet at E05's sizes; the buffer count stays flat |
| Every drain shape against Absurd and pgtask (E16) | at least as fast as the faster of the two, same hardware | the same-server run below covers Durabo and pgtask | pending Absurd on the reference host |
| A gated number regressing more than 10% fails CI (E16) | | the `bench-gate` job ([`bench/README.md`](../../bench/README.md#the-ci-regression-gate)) | required by CI and releases after [run 49534271386](https://github.com/kamkeco/durabo/actions/runs/49534271386) passed the gate |

[claims] `20261029T145421-claims.json`; [gate] `20261029T153248-gate.json`;
[recovery] `20261029T145934-recovery.json`; [tick A] `20261029T150924-tick.json`.

## The numbers

### Claims

`20261029T145421-claims.json` (load 15 to 33). Every claim ran in a transaction that was rolled
back, so it measures the same backlog each time; buffers are per call, nested statements included.

| shape | 10k pending | 100k pending | 1M pending |
|---|---|---|---|
| fresh, limit 1 | 1.85 ms p50, 55 ms p99, 46 buffers | 1.35 ms, 21 ms, 56 buffers | 1.22 ms, 16 ms, 54 buffers |
| fresh, limit 10 | 4.80 ms, 447 buffers | 6.40 ms, 549 buffers | 3.72 ms, 525 buffers |
| behind 1 locked head | 0.98 ms, 55 buffers | 1.25 ms, 67 buffers | 1.51 ms, 65 buffers |
| behind 10 locked heads | 1.41 ms, 136 buffers | 1.38 ms, 167 buffers | 2.07 ms, 164 buffers |
| behind 50 locked heads | 3.34 ms, 494 buffers | 2.61 ms, 602 buffers | 4.14 ms, 603 buffers |
| behind 100 locked heads (gives up, no rows) | 3.03 ms, 897 buffers | 3.59 ms, 1,090 buffers | 6.38 ms, 1,096 buffers |
| after a drain of 1k / 10k / 20k, before VACUUM | 1.24 ms, 65 buffers | 2.16 ms, 178 buffers | 1.42 ms, 313 buffers (first call 6.6 ms) |
| the same after VACUUM | 1.32 ms, 50 buffers | 0.83 ms, 54 buffers | 0.95 ms, 54 buffers |

- **The cost is constant in the backlog.** From 10k to 1M pending a claim touches 46 to 56 buffers;
  each extra level of the ready index adds about one buffer per probe. The gate measures the same
  growth from 2k to 100k: 48 over 42 buffers, 1.14, and a p50 ratio of 1.03.
- **A claim pays for what it takes and what it steps over:** a batch of 10 costs about ten times
  one, and each locked head costs about 10 buffers, up to the cap of 100 heads (1,096 buffers,
  6.4 ms at 1M).
- **Dead entries cost until vacuum.** After 20k tasks were drained from the head of a 1M backlog,
  the first claim took 6.6 ms and the next ones touched 313 buffers (6× fresh); VACUUM, 247 ms on
  the 450 MiB table, brought it back to 54.
- **A claim that gives up returns no rows**, so the `more = true` meant to make the caller retry at
  once reaches nobody: with 100 locked heads the caller sees an empty queue (see "For the
  coordinator" in the report).

### Drain throughput

`20261029T150144-drain.json` (load 14 to 26), 5,000 tasks per shape, every call committing on its
own: claim, `checkpoints()` and `put_checkpoint` per step when there are steps, then `complete`.
The earlier run of the same matrix, `20261029T145532-drain.json`, is in brackets.

| checkpoints | workers | batch | tasks/s | claim p50 / p99 | WAL per task |
|---|---|---|---|---|---|
| 0 | 1 | 1 | 99 (256) | 1.9 / 77 ms | 2.2 KB |
| 0 | 8 | 1 | 1,547 (1,597) | 1.3 / 38 ms | 2.2 KB |
| 0 | 32 | 1 | 815 (2,222) | 8.4 / 208 ms | 2.3 KB |
| 0 | 1 | 10 | 641 (436) | 3.4 / 11 ms | 2.1 KB |
| 0 | 8 | 10 | 2,720 (1,645) | 5.0 / 77 ms | 2.4 KB |
| 0 | 32 | 10 | 1,131 (3,851) | 38 / 448 ms | 2.6 KB |
| 0 | 8 | 100 | 2,170 (4,637) | 29 / 166 ms | 2.5 KB |
| 3 | 8 | 1 | 1,429 (1,931) | 0.7 / 10 ms | 3.4 KB |
| 3 | 32 | 1 | 1,409 (1,572) | 1.2 / 116 ms | 3.4 KB |
| 3 | 8 | 10 | 1,293 (1,573) | 4.4 / 87 ms | 3.5 KB |

- **What a task writes:** three versions of its task row (the claim, then `complete`'s update of
  the result and its move out of running; one of the three is HOT when the page has room), a lease
  row inserted and deleted, and an attempt inserted and updated (HOT); each checkpoint adds a row
  and about 380 bytes of WAL. `complete` writing the row twice is worth folding into one
  update: a row version, its index entries and its WAL per task.
- **Scaling:** 8 workers drain 6 to 16 times as fast as one, and batches of 10 help; 32 workers
  on 8 busy cores do no better than 8, sometimes worse.
- **Against the research numbers** (a 2-vCPU VM, so not comparable): pgtask drained 181, 379, 309,
  1,095, 219 and 230 tasks/s on `p2_throughput.py`'s six shapes, and Absurd with its index fix
  219, 376, 417, 2,685, 413 and 434. E16's comparison needs all three on the reference
  environment.

### Same-server drain comparison (2026-12-14, indicative)

[Raw measurements](results/2026-12-14/20261214T195857-compare.json) from
[`bench/compare/drain.py --tasks 5000`](../../bench/compare/README.md) at `882f7b8e`
(engine hash `d941526253c7fd03`). One run on a shared Apple M2, eight cores, Linux,
PostgreSQL 17.11 on :55442, `fsync`, `full_page_writes` and `synchronous_commit` on.
The 1-minute load average went from 0.81 to 2.83. Each engine and shape used a fresh
database under the same bench lock. The timer includes the empty polls at the end and
excludes setup. The run took 572.4 s. All 60,000 completions matched the stored states.

| checkpoints | workers | claim batch | Durabo tasks/s | pgtask tasks/s |
|---:|---:|---:|---:|---:|
| 0 | 1 | 1 | 83.1 | 78.1 |
| 0 | 8 | 1 | 379.4 | 133.7 |
| 0 | 32 | 1 | 1,243.6 | 133.4 |
| 0 | 8 | 10 | 657.5 | 190.4 |
| 3 | 8 | 1 | 151.5 | 111.2 |
| 3 | 32 | 1 | 567.3 | 117.6 |

Durabo was faster than pgtask on these six runs. The pgtask schema was present in
the research archive at the `4de9289` pin. Absurd's `3cfc64f` SQL lives in a separate
checkout (`research/src/absurd/sql/absurd.sql`) that was unavailable offline.
The reference run requires that pin. For each shape, compare Durabo with the faster
peer and explain any shortfall in the published envelope. These two-engine measurements
leave that criterion open.

### Enqueue

`20261029T145628-enqueue.json` (load 17 to 21).

| call | connections | per call p50 / p99 | tasks/s |
|---|---|---|---|
| `enqueue` | 1 | 0.71 / 8.4 ms | 846 |
| `enqueue` | 8 | 0.49 / 15 ms | 6,177 |
| `enqueue` with an idempotency key | 1 | 1.23 / 24 ms | 422 |
| `enqueue_many`, 10 a call | 1 | 2.96 / 12 ms | 2,810 |
| `enqueue_many`, 100 a call | 1 | 14.0 / 34 ms | 6,586 |
| `enqueue_many`, 1,000 a call | 1 | 174 / 351 ms | 5,586 |
| `enqueue_many`, 100 a call | 8 | 31 / 368 ms | 13,546 |
| `enqueue_many`, 1,000 a call | 8 | 705 / 1,578 ms | 10,499 |

On one connection `enqueue_many` spends 140 to 175 µs per task, validating each item and inserting
it in PL/pgSQL (11.2 buffers per task [gate]), so batching saves round trips and commits but not
that; an idempotency key adds its reservation row and about 0.5 ms. Wake arming will add its
trigger to this path, and STATUS asks E16 to measure its per-row cost on `enqueue_many(1000)`.

### tick

Two runs: [tick A] `20261029T150924-tick.json` at a load average of about 15, and [tick B]
`20261029T152920-tick.json` at about 30. Every tick is `tick(null, 100)`, a 100 ms budget.

| shape | tick A | tick B |
|---|---|---|
| idle, empty database | 1.79 ms p50, 6.0 ms p99, 73 buffers | 3.30 ms, 128 ms, 73 buffers |
| idle, 100k ready, 100k (B: 20k) scheduled for later, 20k finished | 2.22 ms, 6.2 ms, 79 buffers | 3.83 ms, 126 ms, 77 buffers |
| promote 100k due tasks | 55,900 rows/s; 16 ticks of 112 ms p50 | 13,100 rows/s; 43 ticks of 130 ms |
| reap 20k expired leases | 19,900 rows/s; 8 ticks of 120 ms | 842 rows/s; 50 ticks of 496 ms |
| delete 20k finished tasks | 29,800 rows/s (19,900 of them, see the results' notes) | 5,800 rows/s; 21 ticks |

- **Idle cost is flat in the backlog** (73 to 79 buffers; the gate's idle tick over 100k ready
  tasks alone is 51). `tick` doesn't force generic plans as the claim does, so each session's
  first six ticks plan afresh: 2,211 buffers on the first call, 112 to 185 on the next five, then
  73 (an empty database on the test server; buffer counts don't depend on the server). Workers
  keep their sessions, so it's paid once per connection.
- **The budget holds to about one batch when the machine is calm** (tick A's longest job, 154 ms),
  not under load: in tick B a reap tick ran for 1,167 ms and a promote tick for 486 ms. Promotion
  costs about 14 buffers per task [gate].
- **A batch the budget cuts short defers what's left by a second**, labelled `history` in
  retention even when the tasks have none, so a tick can report nothing processed and a
  `next_due_at` a second away while rows are due. It only delays maintenance.

### Recovery

`20261029T145934-recovery.json` (load 13 to 14). A victim claims a task and is killed with SIGKILL
as soon as its claim returns; a survivor ticks when `next_due_at` says (at least every second,
from a random phase) and claims every 100 ms, and at once after a tick that reaped.

| lease | recovery p50 / worst | past the lease, p50 / worst | within the lease plus 1 s |
|---|---|---|---|
| 1 s | 1,015 / 1,031 ms | 15 / 31 ms | 8 of 8 |
| 3 s | 3,023 / 3,035 ms | 23 / 35 ms | 8 of 8 |

The overshoot is the survivor's timer firing late, one tick and one claim. It depends on the SDK's
ticker following `next_due_at`: a ticker on a fixed period adds up to that period. The gate's
worst of three trials was 98 ms at a load of 30 [gate].

### Later measurements (2026-11-13, indicative: another machine)

> **Indicative only.** Measured on 2026-11-13 by the S5 round on the dev laptop under Linux: Apple
> M2 (8 cores, aarch64), 15 GiB, shared with the desktop and other builders' suites, PostgreSQL
> 17.11 built locally, each test under `run_serial.py --lane all` (nothing else of the agents ran).
> Commits flush for real here (`wal_sync_method` `fdatasync`; `pg_test_fsync`: one 8 kB write and
> `fdatasync` 346 µs, two 491 µs), unlike the macOS numbers above. Branch `ws/engine-s5` at b89638f3.

**A million waiting tasks (E06, Done-when 6).** `DURABO_E2E_HEAVY=1`
`tests/waits/scale.e2e.ts` on the test server (127.0.0.1:55455, `fsync` off), 1,000,000 tasks
waiting on a message, shared buffers from `EXPLAIN (ANALYZE, BUFFERS)`:

| | claim | idle `tick` |
|---|---|---|
| empty install | 35 | 98 |
| the same tasks finished | 42 | 98 |
| 1,000,000 waiting | 40 | 103 |

Passed (1 test, 61 s; built in 55 s): waiting tasks hold no lease, and a claim or an idle tick reads
what the larger indexes' levels add and nothing per waiting task (the test's bounds: 10 buffers on
the tick, the B-tree levels on a claim).

**What wake-ups cost enqueue throughput (E07, Done-when 4).** `DURABO_E2E_HEAVY=1`
`tests/notify/throughput.e2e.ts` on the durable server (127.0.0.1:55442, `fsync` and
`synchronous_commit` on), holding the bench lock: one enqueue per transaction, an armed listener on
the shard so that every commit notifies, wake-ups on against the switch off, six rounds in
alternating order.

| producers | off, tasks/s per round | on, tasks/s per round | median cost | paired per-round costs |
|---|---|---|---|---|
| 8 | 3489, 4157, 2863, 2954, 5716, 3910 | 1106, 991, 1133, 959, 1282, 1263 | 69.7% | 60.4% to 77.6% |
| 32 | 9100, 9372, 9049, 8044, 9267, 7509 | 992, 1078, 1565, 1307, 1302, 1827 | 85.6% | 75.7% to 89.1% |

E07's target, under 10% at 8 producers, doesn't hold here, and the test's own smoke bound (60%) failed.
The rate with notifications on is flat in the number of producers (about 1,100 to 1,300 tasks/s at
both 8 and 32): the signature of a serialized section, NOTIFY's cluster-wide lock held until the
commit ends (contract, "Notifications (E07)", **Cost**), so notifying commits can't share a WAL
flush, and at about 0.8 ms each (the flush and the commit's work under the lock) the ceiling is
about 1,200 a second whatever the producer count; without notifications group commit lets the
rate grow with the producers. This is the worst case, every commit notifying; wake arming
notifies only while a worker of the shard is armed, so producers of a busy shard pay nothing
(`bench/wake.py`). The reference environment's disks decide the published figure.

**The same cost with workers, in the arming regime (2026-11-14, indicative).** A scratch script on
the same server under the bench lock: the same 8 producers, at full speed, one enqueue per
transaction, plus K Python SDK worker processes (the defaults: concurrency 10, `poll_interval` 1 s,
wake-ups on) with a handler that returns at once, and no listener that arms. Wake-ups on against off
in alternating order, six rounds of 3 s, the workers draining between rounds. NOTIFYs were counted at
a plain listener; enqueue-to-start runs from the enqueue call's return to the handler's first line.

| K workers | off, median tasks/s | on, median tasks/s | median cost (paired) | commits that notify | enqueue-to-start p50 / p99, off | on |
|---|---|---|---|---|---|---|
| 4 | 1,965 | 1,785 | 9.2% (6.4% to 15.0%) | 0.3% | 1,356 / 2,149 ms | 618 / 1,415 ms |
| 16 | 1,225 | 1,225 | 0.0% (−23.7% to 9.3%) | 0.9% | 45 / 645 ms | 17 / 134 ms |

Only about 1 commit in 100 to 300 notifies. That's because busy workers aren't armed, and a shard
whose workers are all busy notifies nothing. The NOTIFY ceiling above doesn't apply in this regime.
These numbers are bound by the machine, not by notifications. The laptop has 8 cores, and the
workers' CPU takes most of it: the producers' rate with the switch off falls from 3,700 a second
without workers to 1,965 with 4 and 1,225 with 16. At K = 4 the workers don't keep up (a backlog of
up to 3,167 tasks when the producers stop, so the latencies are queueing). At K = 16 the backlog
stays at 239 or under, but four leases were lost to CPU starvation. K = 4's 9.2% doesn't come from
notifications either: 0.3% of commits notify. With wake-ups on, the workers drain more during the
round (backlogs of 1,253 to 2,101 against 2,577 to 3,167), so they compete harder with the
producers. Neither p99 meets E07's 20 ms on this machine. The reference environment, with workers
on hosts of their own, decides the published figure.

A second run (2026-11-16, the same script, server and settings) repeated full speed with eight
rounds, K = 4, 8 and 16:

| K workers | off, median tasks/s | on, median tasks/s | median cost (paired) | commits that notify | enqueue-to-start p50 / p99, off | on |
|---|---|---|---|---|---|---|
| 4 | 1,793 | 1,414 | 21.1% (−1.1% to 31.6%) | 0.3% | 2,119 / 3,688 ms | 827 / 2,370 ms |
| 8 | 1,376 | 1,037 | 24.6% (10.4% to 39.4%) | 0.5% | 992 / 1,947 ms | 103 / 643 ms |
| 16 | 1,135 | 1,010 | 11.0% (1.0% to 26.4%) | 1.3% | 23 / 414 ms | 18 / 154 ms |

Run 1's 9.2% and 0.0% became 21.1% and 11.0%. At full speed the workers can't keep up, so this is
still the CPU contention described above, not NOTIFY: at most 1.3% of commits notify.

The regime E07's Done-when 4 is judged in (coordinator, 2026-11-13) is different. There the workers
outpace the producers and arm between tasks. To get it, the same 8 producers ran **paced**, at 50 or
125 enqueues a second each (400 or 1,000 a second in all), evenly spaced. Six rounds of 3 s each,
in alternating order. At a fixed pace the throughput mostly holds. The cost shows up instead in the
producers' **enqueue call time** (the service time, from the call to its return). The tables give
the median of the per-round means, the cost as 1 − off/on, and in parentheses the paired per-round
costs:

| K workers | per producer | commits that notify, on | tasks/s off / on | enqueue call, off | on | call-time cost (paired) | call p50 / p99, off | on |
|---|---|---|---|---|---|---|---|---|
| 4 | 50/s | 17.6% | 400 / 400 | 3.77 ms | 4.17 ms | 9.5% (−1.3% to 51.6%) | 3.11 / 11.98 ms | 3.27 / 15.54 ms |
| 16 | 50/s | 56.7% | 400 / 400 | 4.24 ms | 5.38 ms | 21.3% (−25.9% to 55.6%) | 3.11 / 12.78 ms | 3.94 / 34.52 ms |
| 4 | 125/s | 1.2% | 999 / 999 | 4.22 ms | 3.48 ms | −21.4% (−63.3% to 28.4%) | 3.25 / 13.59 ms | 3.06 / 13.62 ms |
| 16 | 125/s | 1.5% | 999 / 927 (7.2%, paired 0.3% to 27.2%) | 4.88 ms | 6.79 ms | 28.1% (−5.5% to 64.6%) | 3.50 / 22.16 ms | 4.80 / 33.03 ms |

The paced half was run twice. The earlier attempt played K = 4 and 16 at 50/s in full before one of
the script's producers died at 125/s, and it agrees with the table above. At K = 16 and 50/s, 34% to
58% of commits notified. The per-round call means were 2.4 to 4.2 ms with the switch off and 6.0 to
10.3 ms with it on, about 48% (`wake_cost2.log`). At K = 4 and 50/s the earlier attempt measured
about 21%.

**Verdict for E07's Done-when 4 at 8 producers: the cost is 10% or more on this machine.** Its
realistic worst case is K = 16 at 400 tasks/s. There every worker idles and arms between tasks, and
about half the commits notify. That case costs 21% (this run) to 48% (the earlier attempt) of the
producers' mean enqueue call time, measured as 1 − off/on: each call takes 1.3 to 1.9 times as long.
It also nearly triples the call's p99 (12.8 to 34.5 ms), though the throughput holds at the pace. At
1,000/s, 16 workers on 8 busy cores also lose 7.2% of throughput. The paired spreads are wide (single
3 s rounds on a shared laptop), and some cross zero. Still, the case where the most commits notify
(K = 16 at 50/s) lands above 10% in both attempts. K = 4 at 50/s, where 18% notify, measured 9.5%
and 21%. K = 4 at 125/s, where 1.2% notify, measured −21%.
The fix is on the worker's side: a worker that lingers before it arms notifies only when it has
really gone idle. That's S5b, together with a re-anchored smoke bound.

**With the arm delay (S5b, 2026-11-16, indicative).** The Python worker's `arm_delay` (0.25 s by
default): after its last task an idle worker claims again about every 10 ms (jittered 0.8 to 1.2)
and arms only once the delay has passed with nothing claimed. The same script, adapted: it also
counts the workers' claims and `wake_arm` calls a second (inside the worker processes) and the
server's CPU (the postmaster and its backends), and plays **16 rounds of 4 s** per point instead of
6 of 3 s. S5's paired ranges ran from −26% to 56%, so the median of 6 pairs moved by tens of points
between runs; 16 pairs give the median a distribution-free 95% interval (the 4th to the 13th of
them), shown in parentheses. Before is eb9e60e1's SDK, after is this branch's, at the same settings,
the same day.

| point | commits that notify, on: before / after | call-time cost, before | after | enqueue-to-start p50 / p99, on: before | after | claims a second, on (off): before | after | server CPU, on: before / after |
|---|---|---|---|---|---|---|---|---|
| K = 16, 50/s | 58.4% / 4.0% | 25.1% (2.9% to 44.4%) | 3.4% (−8.9% to 23.6%) | 3.8 / 17.9 ms | 3.3 / 25.9 ms | 3,417 (483) | 1,833 (1,361) | 2.87 / 2.23 cores |
| K = 4, 50/s | 14.4% / 0.4% | 6.4% (−6.8% to 10.9%) | 0.8% (−5.9% to 6.8%) | 4.3 / 118 ms | 4.2 / 18.1 ms | 601 (315) | 645 (557) | 1.71 / 1.79 |
| K = 16, 125/s | 1.5% / 0.4% | 15.0% (−19.5% to 40.1%) | 13.4% (−4.6% to 17.7%) | 5.6 / 58.5 ms | 12.0 / 82.3 ms | 895 (739) | 1,133 (1,120) | 3.99 / 4.27 |
| K = 4, 125/s | 0.8% / 0.2% | −2.9% (−16.9% to 6.9%) | −2.7% (−13.0% to 4.7%) | 5.5 / 504 ms | 13.8 / 2,375 ms | 548 (456) | 617 (313) | 3.39 / 4.16 |
| K = 8, full speed | 0.3% / 0.3% | 10.4% (0.0% to 21.7%) | 9.2% (1.0% to 16.4%) | 66 / 523 ms | 25 / 276 ms | 435 (348) | 507 (319) | 4.95 / 4.68 |

Throughput held at every paced point, before and after (within 0.4%); at full speed it fell 12.5%
before and 7.7% after with the switch on (1,497 to 1,310 and 1,309 to 1,208 tasks/s). The after run's
machine was slower overall: with the switch off the producers' mean call took 3.04 ms before and 5.17
ms after at K = 4 and 125/s, and the workers fell behind there (a backlog of up to 2,085 at the
producers' stop against 131), so its p99s are queueing, not the delay.

A calibration before it (8 rounds of 3 s, K = 16 at 50/s): a 0.1 s delay still let 17.7% of commits
notify; 0.25 s, 4.4%; 0.5 s, 2.5%. Claiming every 5 ms instead of 10 cost 40% more claims (2,638
against 1,891 a second) and moved the p99 within noise (21.4 against 22.6 ms); every 20 ms, 29% fewer
claims, a p99 of 20.5 ms, and a call-time cost of 20.5%, where 8 pairs can't tell it from 10 ms's 9.4%.

**What it does in the realistic worst case** (K = 16 at 400 tasks/s): the share of commits that
notify falls from 58% to 4%, and the producers' call-time cost from 25.1% to 3.4% (median of 16 pairs;
its interval, −8.9% to 23.6%, still includes 10%). The workers' claims fall too, from 3,417 to 1,833
a second, and the server's CPU from 2.87 to 2.23 cores, since a notified sentinel no longer wakes, claims
and arms for each task. With the switch off, which is how the delay is paid for when no wake-up would
come anyway, the claims rise from 483 to 1,361 a second (2.08 against 1.89 cores). Each idle worker
claims about 100 times a second for at most 0.25 s after its last task; at a load where every worker's
tasks come just under 0.25 s apart it claims that often all the time.

**Its latency.** A task enqueued during the delay waits for the next claim: at most 12 ms plus the
claim's round trip. On this machine that round trip is the problem: the producers' own enqueue call
has a p99 of 13 to 29 ms here, so the delay's p99 at K = 16 and 50/s, 25.9 ms, is over E07's 20 ms,
where the notified path measured 17.9 ms before. The p50 is the same (3.3 against 3.8 ms). Whether
the delay fits the budget is for the reference environment, where a claim's round trip is about a
millisecond.

**Against a poll-only fleet (S5b, 2026-11-16, indicative).** The switch-off side above still pays the
delay's claims, which a fleet without push wake-ups never makes, so it flatters the cost. A second
script plays three fleets in the same run, each started and stopped for its own phase and drained
after it, in the six orders in turn: **A**, the shipped worker (`arm_delay` 0.25 s), notifications on;
**B**, the same worker, notifications off engine-side; **C**, a poll-only worker (`wake_ups=False`, the
same K and `poll_interval`), notifications on. 8 producers at 50/s each, 16 rounds of 4 s, :55442 with
fsync on. Costs are paired medians of the producers' mean enqueue call time (1 − the baseline's over
the fleet's), with their 95% intervals; throughput held in every pair (median 0.0%, every interval
within ±0.1%).

| pair | K = 16 | K = 4 |
|---|---|---|
| A against C: push wake-ups as shipped | **20.2% (3.6% to 41.1%)** | 6.9% (0.1% to 18.9%) |
| A against B: the NOTIFY side | 27.9% (10.6% to 34.2%) | 7.3% (−14.7% to 14.0%) |
| B against C: the delay's polling | −4.9% (−30.0% to 19.7%) | 1.9% (−16.6% to 22.8%) |

| fleet | commits that notify | mean call | enqueue-to-start p50 / p99 | claims a second | `wake_arm` a second | server CPU |
|---|---|---|---|---|---|---|
| A, K = 16 | 3.3% | 4.71 ms | 4.2 / 61.3 ms | 1,593 | 17 | 2.48 cores |
| B, K = 16 | 0 | 3.18 ms | 3.8 / 66.7 ms | 1,340 | 2 | 2.31 |
| C, K = 16 | 0 | 3.54 ms | 7.9 / 115 ms | 160 | 0 | 2.36 |
| A, K = 4 | 0.5% | 3.49 ms | 4.0 / 19.9 ms | 666 | 0 | 1.81 |
| B, K = 4 | 0 | 3.41 ms | 4.3 / 383 ms | 566 | 0 | 1.75 |
| C, K = 4 | 0 | 3.30 ms | 9.6 / 590 ms | 117 | 0 | 1.82 |

At K = 16 push wake-ups as shipped cost 10% or more of the call time on this machine, and it isn't
the delay's polling: B against C is within noise either way, while 1,180 more claims a second cost
the server no measurable CPU. It's what an armed fleet does. A's workers still call `wake_arm` 17
times a second (B's, 2), and a notification wakes every covered worker on the shard to claim (A makes
250 more claims a second than B). Phases that start their fleet fresh also open armed, since a worker
arms at once before its first task; the earlier run, whose fleet stayed up, measured the NOTIFY side
at 3.4%. The per-round means spread widely (C alone from 2.66 to 15.9 ms at K = 16), so this is
indicative. The poll-only fleet's p99 is its safety poll's.

**Warmed (S5b, 2026-11-16, indicative; the median decides).** The run above opened each window on a
fresh fleet. A third script (`wake_cost4.py`, scratch) keeps the 8 producers at 50/s each running
without a pause and opens every 4 s window only after its fleet has been under that load for 3 s. A
and B are one fleet with the engine's switch toggled; C, the poll-only fleet, runs on a queue of
another shard. At K = 16 two fleets of 16 workers passed `max_connections` 200, so there the A and B
fleet stopped for each C phase and started again after it (still warmed 3 s). Recorded per call: its
start and duration; per window: the plain listener's NOTIFYs, every `wake_arm` call, and the machine's
busy CPU from `/proc/stat` against the measured processes'. AC power throughout; :55442, fsync on.

| pair | K = 16 | K = 4 |
|---|---|---|
| A against C: push wake-ups as shipped | **−21.5% (−39.5% to −5.1%)** | 2.2% (−25.2% to 21.1%) |
| A against B: the NOTIFY side | 2.3% (−19.4% to 13.1%) | −7.2% (−24.5% to 26.8%) |
| B against C: the delay's polling | −20.2% (−29.7% to 2.5%) | 0.7% (−28.8% to 13.5%) |

| fleet | commits that notify | mean call | enqueue-to-start p50 / p99 | claims a second | `wake_arm` a second | server CPU |
|---|---|---|---|---|---|---|
| A, K = 16 | 4.7% | 3.48 ms | 3.5 / 21.9 ms | 1,904 | 15.1 | 2.27 cores |
| B, K = 16 | 0 | 3.63 ms | 3.9 / 54.2 ms | 1,490 | 2.1 | 2.21 |
| C, K = 16 | 0 | 4.28 ms | 10.1 / 309 ms | 147 | 0 | 2.10 |
| A, K = 4 | 0.0% | 3.51 ms | 4.0 / 14.9 ms | 668 | 0 | 1.92 |
| B, K = 4 | 0 | 3.47 ms | 4.1 / 15.8 ms | 674 | 0 | 1.90 |
| C, K = 4 | 0 | 3.54 ms | 9.2 / 220 ms | 118 | 0 | 1.92 |

Throughput held in every pair (medians within ±0.2%). Warmed, push wake-ups as shipped cost less than
10% of the call time at both points: at K = 16 the shipped fleet's enqueues were faster than the
poll-only fleet's in 13 of 16 rounds (round means 3.0 to 4.2 ms against 3.8 to 4.7 ms in the 12 rounds
with at most 2.4 cores busy outside); why isn't established. The 20.2% above came from the fresh
phases. Where A's extra call time sits against B: in the calls that overlap a `wake_arm` call, 4.3% of
them, 4.0 ms over B's round mean each (2.9 ms when a NOTIFY arrived too), where A's other calls are
1.7 ms under it and those near a NOTIFY alone 0.9 ms under it; and spread over the window's seconds
(31%, 20%, 15% and 33% of it), not at its start. The same run with the fleets side by side (A and B never stopped) measured A against
B at 4.7% (−10.3% to 16.2%), 69% of the excess in calls overlapping a `wake_arm` call. The machine was
busy outside the measured processes with 1.0 to 4.8 cores per window (the desktop and other agents),
and three rounds at K = 16 with 3.5 cores or more outside carry the widest swings (B's mean 13 to 15
ms), so the intervals still span 0%: the reference environment publishes the figure.

At low traffic the arming cost shows. With 8 producers at 1/s each and K = 16 (6 rounds of 8 s), two
NOTIFYs reach the plain listener per enqueue, and a notification wakes every covered worker; the
ones whose claim finds nothing arm again at once: 197 `wake_arm` calls (about 25 per task) and 443
claims a second for 8 tasks (B: 1.1 and 121; C: 0 and 23). A against C is 15.0% (−6.3% to 24.2%) of a 4.6 ms
call, all of it in the calls that overlap a NOTIFY and a `wake_arm` call.

**The fan-out, swept (S5c, 2026-11-16, indicative).** PostgreSQL delivers a NOTIFY to every session
listening on the channel, and every covered worker of the shard acts on it: it claims, and if the claim
finds nothing, arms again. A sweep of the shipped worker alone (`arm_delay` 0.25 s, notifications on;
scratch `wake_cost5.py`) with one long-lived fleet per K and 8 paced producers whose total load steps
from 8 to 256 tasks a second; each point warmed 3 s under its load, then 3 windows of 4 s (medians).
:55442, fsync on, AC power, 1.5 to 4.2 cores busy outside the measured processes. Overhead calls are
`wake_arm` calls and claims that took nothing; the work's own calls are claims that took a task and
`complete`s. NOTIFYs per enqueue count every notification on the shard's channel: the producers' and
the `handover` that `wake_release` sends when the arm's holder gets work, so 200% means one of each.

| K | tasks/s | `wake_arm`/s | claims/s (empty) | overhead : work | NOTIFYs per enqueue | server CPU | enqueue-to-start p50 / p99 |
|---|---|---|---|---|---|---|---|
| 16 | 8 | 194 | 440 (432) | 622 : 16, **38.9×** | 200% | 0.43 cores | 9.0 / 36.0 ms |
| 16 | 16 | 355 | 761 (745) | 1,097 : 32, **34.3×** | 200% | 0.62 | 5.7 / 23.2 ms |
| 16 | 32 | **480** | 1,327 (1,295) | 1,775 : 64, **27.6×** | 205% | 0.97 | 6.9 / 17.6 ms |
| 16 | 64 | 389 | 2,078 (2,014) | **2,399** : 128, **18.7×** | 181% | 1.34 | 5.1 / 18.7 ms |
| 16 | 128 | 168 | 2,125 (2,007) | 2,175 : 248, 8.8× | 81% | 1.47 | 4.3 / 14.9 ms |
| 16 | 256 | 45 | 1,975 (1,754) | 1,799 : 478, 3.8× | 17% | 1.78 | 3.9 / 20.0 ms |
| 4 | 8 | 26 | 184 (176) | 203 : 16, **12.7×** | 178% | 0.19 | 5.5 / 16.9 ms |
| 4 | 64 | 7 | 396 (340) | 347 : 120, 2.9× | 12% | 0.53 | 6.0 / 17.7 ms |

At 8 to 64 tasks a second the overhead is 19 to 39 times the work's own calls for 16 workers, and 13
times for 4 at 8 tasks a second. `wake_arm` peaks at 32 tasks a second (480 a second, 15 per task), and
all the overhead at 64, which is K / `arm_delay` (16 / 0.25 s): below it, every idle worker arms between
tasks and each enqueue wakes all of them (24 arms per task at 8 tasks a second); above it, the workers
find their next task within the delay, stop arming, and what's left is the delay's own polling (about
100 claims a second per idle worker). The cost scales with worker processes, not slots: 4 processes at 8
tasks a second make a third of 16's overhead. No renew calls were made (no task outlived a third of its
lease) and no lost-lease warning was logged. Mitigations in 1.0: fewer worker processes with more
`concurrency` each; poll-only workers (`wake_ups=False`) where a start within the poll interval is fast
enough; `arm_delay`, which a fleet whose tasks come closer together than it never arms past. Waking one
worker per work notification changes wake arming's protocol and its TLA+ models, so it's for 1.1. The
reference environment replaces these figures.

### Hot-key contention (E09, indicative)

The 2026-11-07 flow slice 4 run used [flow_hot.py](../../bench/flow_hot.py) at
`d7002ed1` with `--tasks 20000 --clients 8,32` on the durable server at :55442
(load 5–30). The table comes from `report_flow_r4.md:74–87`, which records
`bench/results/20261107T002655-flow_hot.json`. Both are local run records.
Each READ COMMITTED client claimed one task and immediately completed
it. Latency includes empty calls. Peak concurrency is sampled.

| keys (8 slots per key) | clients | tasks/s | claim p50 / p95 / p99 (ms) | empty | peak per key |
|---|---:|---:|---:|---:|---:|
| 1 | 8 | 1,758 | 1.89 / 4.76 / 7.63 | 0.1% | 8 |
| 8 | 8 | 2,153 | 1.58 / 3.45 / 6.00 | 0.1% | 7 |
| unlimited | 8 | 2,493 | 1.40 / 3.08 / 5.12 | 0.1% | — |
| 1 | 32 | 611 | 0.88 / 13.0 / 99.9 | 89.0% | 8 |
| 8 | 32 | 1,604 | 6.38 / 35.5 / 76.2 | 12.5% | 8 |
| unlimited | 32 | 2,665 | 4.05 / 16.0 / 43.1 | 6.7% | — |

At 32 clients on one key, the median mostly measures empty claims. Throughput fell to
611 tasks/s even as the median fell below 1 ms.

A separate **rate bucket prototype** measured contention within one key. Its source is
`git show fd0c6214:docs/design/rate-limits.md`, lines 847–865, preserved in Git history.
`bench_rates.py` used the prototype over engine `ab19c71` on PostgreSQL 17 at :55442.
With a nonbinding rate and one shard, eight claimers drained 904 and 1,053 tasks/s
(p50 4.1 and 3.9 ms), against 2,012 and 1,715 without the rate (1.5 and 1.8 ms).
At 32 claimers the two runs reached 401 and 366 tasks/s (66% empty, p50 13.5 and
15.1 ms), against 1,489 and 1,615. Eight shards reached 1,309 and 1,456 tasks/s
at 8 and 32 claimers respectively (1.6% empty at 32). The runs below measure the
subsequent implementation under binding rates.

### Rate limits (E09's third "done when", 2026-11-23, G1 and G1b)

`e2e/tests/flow/rates-heavy.e2e.ts` under `DURABO_E2E_HEAVY=1` ([rate limits](../../.ael/limits.k)) runs
real worker processes that claim up to 100 at a time from two queues and complete at once, one queue
at the rate on its own limit and one at the same on one key, demand above the rate throughout (a
backlog of 1.5 · S · N held from the start, plus 50 a second), real clock, `tick` every 20 ms. The
laptop of this page's later measurements (8 cores, shared with other builders), PostgreSQL 17.11
with `fsync` off (the builder's e2e cluster), one run each through the `all` lane. Bounds: starts
from the first in S seconds between 0.99 · S · N and S · N + burst; every 1 s window at most N +
burst; no held task without a due time at the end.

| shape | engine | starts (own / key) | per second | worst 1 s window (bound) | verdict |
|---|---|---|---|---|---|
| 200 a second, burst 200, 8 workers, 600 s (the Done-when) | b9e222cd | 120,183 / 120,181 | 200.31 / 200.30 | 380 / 381 (400) | **holds** |
| the same | 3886344b (G1b) | 120,175 / 120,154 | 200.29 / 200.26 | 373 / 355 (400) | **holds** |
| 200 a second, 32 workers, 600 s | 3886344b | 118,032 / 117,227 | 196.72 / 195.38 | 337 / 368 (400) | short by 1.6% / 2.3%, once |
| the same, rerun | 3886344b | 119,944 / 119,672 | 199.91 / 199.45 | 373 / 352 (400) | holds: the first run was a flake |
| 1,000 a second, burst 1,000 (8 shards), 8 workers, 600 s | b9e222cd | 404,714 / 420,592 | 674.52 / 700.99 | 1,373 / 1,300 (2,000) | short |
| the same, after G1b | e619337e | 434,542 / 445,695 | 724.24 / 742.83 | 1,266 / 1,326 (2,000) | short: the laptop's (below) |
| 500 a second, burst 500 (5 shards), 8 workers, 600 s: the largest round rate within the laptop's margin | e619337e | 300,342 / 300,374 | 500.57 / 500.62 | 882 / 897 (1,000) | **holds** |
| no rate, the same 8 workers and queues, 60 s (the ceiling) | 3886344b | 71,946 / 73,995 | 1,199 / 1,233 | | 2,432 a second together |

1,000 a second on two queues asks 2,000 starts a second of the same 8 workers. Their ceiling with no
rate is 2,432, at the 20% margin (2,400) rather than well above it, and a rate-limited start costs
them more than a plain one (a shard's take and update per start, and the held-to-ready write of its
admission): 1,467 starts a second over 600 s (1,724 over a 31 s run). The run's once-a-second samples
put the bound on the claims, not on the engine's admission: the bucket had 593 / 547 admitted tasks
waiting for a claim at the median (354 / 286 at p10) and was at its burst in 3 of 598 seconds. So the
shortfall is this laptop's: its ceiling for rate-limited work is about 1,400 to 1,700 starts a second
over both queues, and the largest rate it sustains with a 20% margin is about 570 a queue. The
reference environment repeats 1,000 a second; whether a rate-limited start can cost less is a
performance question for it, not a correctness one.

The 32-worker shortfall didn't repeat on the same engine; the rerun's once-a-second samples show the
admitted pool empty in 98% of seconds (claims take what is admitted at once) and the key's bucket at
its burst in 3 of 600, seconds in which nothing admitted for it, which is where a run loses tokens.

A ready backlog under a new rate (the bucket holds nothing when it is enqueued) used to lose the
bucket's tokens past its burst until claims had parked all of it: 183 a second of 200 over 30 s with
9,000 tasks and 8 workers, before G1b made an admitted task keep its place in claim order. The
default suite now runs that shape too (30 s: 6,186 / 6,176 starts, bounds 5,940 to 6,200).

## What runs out first

In the order this machine hit them:

1. **CPU.** Every call is PL/pgSQL, and the drain stopped scaling at 8 workers on 8 cores already
   busy with other work; 32 workers did worse. `enqueue_many` is bound by its 140 to 175 µs per
   task. On a dedicated machine this moves, but the per-call CPU cost stays the first limit for
   throughput.
2. **Commits.** A task costs at least two commits (claim and `complete`) and one more per
   checkpoint, so one worker's rate is bounded by round trips and commit latency (about 2 ms per
   call here under load). macOS doesn't flush the drive's cache on commit; on Linux with real
   flushes commit latency matters more, and claiming in batches and group commit are the levers.
3. **Vacuum.** Each task leaves five dead row versions: three of its task row (two of them
   non-HOT, so with entries in every index of `durabo.tasks`), a lease row and an attempt version.
   At 2,000 tasks/s that's 10,000 dead tuples a second, and a claim stays constant only while
   vacuum keeps the ready index clean (20k dead entries: 6× the buffers until VACUUM). The
   aggressive per-table autovacuum settings run on a 1M-row table after about 11,000 dead rows,
   about every second at that rate.
4. **WAL volume.** 2.1 to 3.5 KB per task: 4 to 7 MB/s at 2,000 tasks/s, which didn't limit
   anything here.
5. **Connections.** Not reached: 32 workers and a ticker on `max_connections` 200. Each worker holds
   one connection, and the `tick` and claim paths need no more.
6. **Locked heads.** Each locked head a claim steps over costs about 10 buffers, bounded by the
   100-head cap; under heavy claim contention that's the claim's worst case (6.4 ms at 1M here).

## S9 reference publication checklist

Use a quiet, fixed Linux host with durable local PostgreSQL. Record CPU, memory, storage,
OS, PostgreSQL versions and settings, load, the engine SQL hash, commit and sample counts.
Run from the repository root with `sdk/python/.venv/bin/python` before each command below.
Use PostgreSQL 17 throughout and repeat the B6 reads on 18. The same host runs all engines.
Publish costs even where a target is missed, explain each gap and identify the limiting
resource. The earlier laptop runs remain indicative.

| Publish | Exact command |
|---|---|
| E04 and E16 fresh claim p50/p99, buffers, locked heads, drain before/after VACUUM, size and VACUUM time through 10M. At 10k and 1M the single claim targets are <2 ms p50 and <10 ms p99. | `bench/claims.py --sizes 10000,100000,1000000,10000000 --reps 300` |
| E04 and E11 empty queue and one claimable head against 1M due tomorrow, stranded version 1 or lower priority tasks. Same p50/p99 targets. Verify version inventory. | `bench/scale.py --pending 1000000 --finished 10000000 --reps 300` |
| E05 idle tick at 1M ready and 1M finished (<1 ms), E17 empty retention and bucket jobs at 10M finished (<1 ms combined), E18 all-queue scrape at 1M ready and 10M finished (<5 ms). Publish p50/p99. | `bench/scale.py --pending 1000000 --finished 10000000 --reps 300` |
| E16 payload sweep (64 B, 4 KiB, 64 KiB), scrape at 1 and 1,000 queues, relation sizes before and after vacuum with and without a pinned snapshot. | `bench/scale.py --pending 1000000 --finished 10000000 --reps 300` |
| E05 and E16 SIGKILL recovery p50, worst and overshoot in all 16 trials (≤ lease + 1 s). | `bench/recovery.py --leases 1000,3000 --trials 8 --poll-ms 100 --tick-cap-ms 1000` |
| E07 and E16 enqueue-to-start and send-to-resume p50/p99, misses, push (<20 ms p99) and send's polling control. | `bench/wake_sdk.py --mode all --workers 1,8 --samples 200` |
| E07 enqueue cost for 8 producers, single and batch of 1,000, with arming and always notifying, and shard contention. | `bench/wake.py --only throughput,contention --scale 1` |
| E07 warmed call and throughput cost, paired intervals, CPU and loaded start p99 (especially A at K=16). Compare shipped A to poll-only C against the 10% budget. | `bench/wake_cost.py --mode fleets --ks 16,4 --pace 50 --rounds 16 --warm 3 --phase 4` |
| Fan-out overhead/work, arm, release, empty and successful claim rates, producer and handover notifications, CPU and latency per point. | `bench/wake_cost.py --mode fanout --points 16:8,16:16,16:32,16:64,16:128,16:256,4:8,4:64 --rounds 3 --warm 3 --phase 4` |
| Producer cost against poll-only at the previous overhead peak (64 tasks/s). | `bench/wake_cost.py --mode fleets --ks 16 --pace 8 --rounds 16 --warm 3 --phase 4` |
| E09 claim p50 (<2 ms) and buffers behind one full key. | `bench/flow_held.py --held 1000000 --reps 500` |
| E09 hot key, eight keys, unlimited. Tasks/s, claim percentiles, empty share, peak running. | `bench/flow_hot.py --tasks 20000 --clients 8,32` |
| E09 own and key starts, achieved rate, worst sliding second, remaining demand, bounds and stranded held tasks over ten minutes. | `bench/flow_rates.py --seconds 600 --rate 200 --burst 200 --workers 8 --backlog held` |
| Repeat at 32 workers and at 1,000/s (eight shards). | `bench/flow_rates.py --seconds 600 --rate 200 --burst 200 --workers 32 --backlog held` and `bench/flow_rates.py --seconds 600 --rate 1000 --burst 1000 --workers 8 --backlog held` |
| E16 enqueue rate and call latency by batch size, connection count and idempotency. | `bench/enqueue.py --scale 1` |
| E16 drain tasks/s, WAL and row versions per task, 32-way claim p99 and per-call latencies. | `bench/drain.py --tasks 5000 --shapes 0:1:1,0:8:1,0:32:1,0:1:10,0:8:10,0:32:10,0:8:100,3:8:1,3:32:1,3:8:10` |
| E16 all six raw SQL drains against both pinned engines, including any shortfalls against the faster peer. | `bench/compare/drain.py --tasks 5000 --require-all` |
| E17 B6 reads/s, fast-path locks and share waiting on the lock manager (about 10% budget), 17 and 18. | `bench/reads.py --finished 200000 --active 20000 --clients 16,32 --seconds 20` on each server |

The history fixture follows the plan tests and populates unexpired overflow rows and the
retention due index in bounded batches. The idle tick and scrape include the client round trip.
The two history job durations come from each tick's report and are summed per pass before
taking percentiles. The separate fencing scenarios in release CI check for stale commits
under faults. The ordinary CI bench gate continues to compare work and ratios.
