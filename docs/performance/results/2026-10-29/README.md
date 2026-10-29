# Benchmark results, 2026-10-29 (dev machine, indicative only)

The result files [`envelope-draft.md`](../../envelope-draft.md) cites, rendered below with
`uv run --project bench python bench/render.py docs/performance/results/2026-10-29/*.json`.
Every run used the durable server (127.0.0.1:55442) under the bench lock, in a database of its own
that it dropped afterwards, on the engine of `main` at 4ae6d86 (engine SQL hash
`4fbc499eb62c4d05`). The machine was shared with several builders: the 1-minute load average was
13 to 33 on its 8 cores during these runs. None of these numbers is certified.

Notes on particular files:

- `20261029T145628-enqueue.json` says "with uncommitted changes": `bench/README.md` was still
  untracked and `bench/drain.py` had its WAL counters uncommitted when it ran; neither is read by
  `enqueue.py`.
- The two drain runs, five minutes apart with the same code, show how far throughput moves on this
  machine: from 256 to 99 tasks/s for one worker, and from 2,222 to 815 tasks/s for 32 workers.
  The first predates the WAL and row-version counters.
- The two tick runs were at load averages of about 15 and 30. In the first, the retention shape
  stopped with 100 of 20,000 tasks left: a batch the tick's budget cuts short defers its rest by
  a second, and the benchmark then stopped at the first tick without work (since fixed: it now
  ticks until the queue is empty).

### claims (20261029T145421-claims.json)

- **Environment:** dev (indicative only, never certified)
- **Machine:** Apple M2, 8 logical CPUs, 16.0 GiB, Darwin 25.6.0 arm64
- **PostgreSQL:** PostgreSQL 17.11 (Homebrew) at 127.0.0.1:55442; fsync on, synchronous_commit on, full_page_writes on, shared_buffers 512MB, max_connections 200
- **Load average (1, 5, 15 min):** [19.4, 20.68, 18.6] at the start, [20.47, 20.92, 19.11] at the end
- **Commit:** 80ea2ea93694 on ws/perf, engine SQL 4fbc499eb62c4d05
- **Run:** 2026-10-29T07:50:42+00:00, 219.2 s, parameters `{"sizes": [10000, 100000, 1000000], "reps": 300, "lock_depths": [1, 10, 50, 100], "lease_ms": 30000}`

| measurement | labels | n | p50 ms | p90 ms | p99 ms | max ms | value | buffers | other | load |
|---|---|---|---|---|---|---|---|---|---|---|
| backlog_build | pending=10000, added=10000, connections=4, batch=1000 |  |  |  |  |  | 4,850 tasks/s |  |  | 19.3 |
| table_size | pending=10000 |  |  |  |  |  |  |  | tasks_heap_mib 3.10; tasks_total_mib 4.50; tasks_ready_index_mib 1.00 | 19.3 |
| claim | shape=fresh, pending=10000, limit=1 | 300 | 1.85 | 10.4 | 55.2 | 155 |  | 46 | rows 1 | 19.3 |
| claim | shape=fresh, pending=10000, limit=10 | 300 | 4.80 | 7.59 | 11.8 | 24.1 |  | 447 | rows 10 | 18.5 |
| claim | shape=locked-1, pending=10000, locked=1, limit=1 | 300 | 0.98 | 2.02 | 5.25 | 9.92 |  | 55 | rows 1 | 18.5 |
| claim | shape=locked-10, pending=10000, locked=10, limit=1 | 300 | 1.41 | 2.08 | 3.30 | 8.04 |  | 136 | rows 1 | 18.5 |
| claim | shape=locked-50, pending=10000, locked=50, limit=1 | 300 | 3.34 | 6.23 | 17.8 | 22.5 |  | 494 | rows 1 | 18.5 |
| claim | shape=locked-100, pending=10000, locked=100, limit=1 | 300 | 3.03 | 4.68 | 7.26 | 54.9 |  | 897 | rows 0 | 18.5 |
| drain_for_shape | pending=10000, drained=1000 |  |  |  |  |  | 507 tasks/s |  |  | 17.6 |
| claim_first_after_drain | shape=drained-unvacuumed, pending=10000, dead=1000, limit=1 | 1 | 1.51 | 1.51 | 1.51 | 1.51 |  |  | rows 1 | 17.6 |
| claim | shape=drained-unvacuumed, pending=10000, dead=1000, limit=1 | 300 | 1.24 | 2.98 | 13.0 | 31.1 |  | 65 | rows 1 | 17.6 |
| claim | shape=drained-unvacuumed, pending=10000, dead=1000, limit=10 | 300 | 4.70 | 8.24 | 14.7 | 31.3 |  | 513 | rows 10 | 17.6 |
| vacuum_after_drain | pending=10000, dead=1000 |  |  |  |  |  | 18.5 ms |  |  | 17.6 |
| claim | shape=drained-vacuumed, pending=10000, dead=1000, limit=1 | 300 | 1.32 | 4.42 | 13.7 | 72.6 |  | 50 | rows 1 | 17.4 |
| claim | shape=drained-vacuumed, pending=10000, dead=1000, limit=10 | 300 | 4.85 | 7.85 | 13.4 | 22.6 |  | 488 | rows 10 | 17.4 |
| backlog_build | pending=100000, added=90000, connections=4, batch=1000 |  |  |  |  |  | 9,726 tasks/s |  |  | 17.2 |
| table_size | pending=100000 |  |  |  |  |  |  |  | tasks_heap_mib 32.8; tasks_total_mib 46.2; tasks_ready_index_mib 10.0 | 17.2 |
| claim | shape=fresh, pending=100000, limit=1 | 300 | 1.35 | 4.13 | 21.2 | 51.6 |  | 56 | rows 1 | 17.2 |
| claim | shape=fresh, pending=100000, limit=10 | 300 | 6.40 | 17.1 | 109 | 223 |  | 549 | rows 10 | 17.8 |
| claim | shape=locked-1, pending=100000, locked=1, limit=1 | 300 | 1.25 | 2.87 | 9.56 | 19.1 |  | 67 | rows 1 | 17.8 |
| claim | shape=locked-10, pending=100000, locked=10, limit=1 | 300 | 1.38 | 2.21 | 6.23 | 10.2 |  | 167 | rows 1 | 17.8 |
| claim | shape=locked-50, pending=100000, locked=50, limit=1 | 300 | 2.61 | 4.18 | 7.73 | 13.3 |  | 602 | rows 1 | 16.9 |
| claim | shape=locked-100, pending=100000, locked=100, limit=1 | 300 | 3.59 | 5.75 | 18.6 | 43.1 |  | 1090 | rows 0 | 16.9 |
| drain_for_shape | pending=100000, drained=10000 |  |  |  |  |  | 644 tasks/s |  |  | 15.2 |
| claim_first_after_drain | shape=drained-unvacuumed, pending=100000, dead=10000, limit=1 | 1 | 1.56 | 1.56 | 1.56 | 1.56 |  |  | rows 1 | 15.2 |
| claim | shape=drained-unvacuumed, pending=100000, dead=10000, limit=1 | 300 | 2.16 | 7.40 | 43.2 | 86.2 |  | 178 | rows 1 | 15.3 |
| claim | shape=drained-unvacuumed, pending=100000, dead=10000, limit=10 | 300 | 5.57 | 15.3 | 65.4 | 155 |  | 787 | rows 10 | 15.3 |
| vacuum_after_drain | pending=100000, dead=10000 |  |  |  |  |  | 55.0 ms |  |  | 15.3 |
| claim | shape=drained-vacuumed, pending=100000, dead=10000, limit=1 | 300 | 0.83 | 1.43 | 3.13 | 3.98 |  | 54 | rows 1 | 15.3 |
| claim | shape=drained-vacuumed, pending=100000, dead=10000, limit=10 | 300 | 2.86 | 4.20 | 5.59 | 12.0 |  | 524 | rows 10 | 14.5 |
| backlog_build | pending=1000000, added=900000, connections=4, batch=1000 |  |  |  |  |  | 11,266 tasks/s |  |  | 33.5 |
| table_size | pending=1000000 |  |  |  |  |  |  |  | tasks_heap_mib 318; tasks_total_mib 450; tasks_ready_index_mib 100 | 33.5 |
| claim | shape=fresh, pending=1000000, limit=1 | 300 | 1.22 | 3.63 | 15.8 | 120 |  | 54 | rows 1 | 33.5 |
| claim | shape=fresh, pending=1000000, limit=10 | 300 | 3.72 | 7.12 | 11.8 | 22.7 |  | 525 | rows 10 | 33.5 |
| claim | shape=locked-1, pending=1000000, locked=1, limit=1 | 300 | 1.51 | 3.26 | 8.77 | 26.3 |  | 65 | rows 1 | 33.1 |
| claim | shape=locked-10, pending=1000000, locked=10, limit=1 | 300 | 2.07 | 4.68 | 12.1 | 21.5 |  | 164 | rows 1 | 33.1 |
| claim | shape=locked-50, pending=1000000, locked=50, limit=1 | 300 | 4.14 | 6.94 | 18.8 | 111 |  | 603 | rows 1 | 33.1 |
| claim | shape=locked-100, pending=1000000, locked=100, limit=1 | 300 | 6.38 | 19.2 | 153 | 360 |  | 1096 | rows 0 | 30.8 |
| drain_for_shape | pending=1000000, drained=20000 |  |  |  |  |  | 385 tasks/s |  |  | 20.9 |
| claim_first_after_drain | shape=drained-unvacuumed, pending=1000000, dead=20000, limit=1 | 1 | 6.61 | 6.61 | 6.61 | 6.61 |  |  | rows 1 | 20.9 |
| claim | shape=drained-unvacuumed, pending=1000000, dead=20000, limit=1 | 300 | 1.42 | 3.60 | 7.22 | 12.3 |  | 313 | rows 1 | 20.9 |
| claim | shape=drained-unvacuumed, pending=1000000, dead=20000, limit=10 | 300 | 3.49 | 5.23 | 7.96 | 13.8 |  | 811 | rows 10 | 20.9 |
| vacuum_after_drain | pending=1000000, dead=20000 |  |  |  |  |  | 247 ms |  |  | 20.9 |
| claim | shape=drained-vacuumed, pending=1000000, dead=20000, limit=1 | 300 | 0.95 | 2.07 | 6.19 | 12.0 |  | 54 | rows 1 | 20.9 |
| claim | shape=drained-vacuumed, pending=1000000, dead=20000, limit=10 | 300 | 3.86 | 5.14 | 6.80 | 18.2 |  | 527 | rows 10 | 20.5 |

### drain (20261029T145532-drain.json)

- **Environment:** dev (indicative only, never certified)
- **Machine:** Apple M2, 8 logical CPUs, 16.0 GiB, Darwin 25.6.0 arm64
- **PostgreSQL:** PostgreSQL 17.11 (Homebrew) at 127.0.0.1:55442; fsync on, synchronous_commit on, full_page_writes on, shared_buffers 512MB, max_connections 200
- **Load average (1, 5, 15 min):** [20.47, 20.92, 19.11] at the start, [20.07, 20.67, 19.15] at the end
- **Commit:** 80ea2ea93694 (with uncommitted changes) on ws/perf, engine SQL 4fbc499eb62c4d05
- **Run:** 2026-10-29T07:54:21+00:00, 70.3 s, parameters `{"tasks": 5000, "shapes": [[0, 1, 1], [0, 8, 1], [0, 32, 1], [0, 1, 10], [0, 8, 10], [0, 32, 10], [0, 8, 100], [3, 8, 1], [3, 32, 1], [3, 8, 10]], "lease_ms": 60000}`

| measurement | labels | n | p50 ms | p90 ms | p99 ms | max ms | value | buffers | other | load |
|---|---|---|---|---|---|---|---|---|---|---|
| drain | checkpoints=0, workers=1, batch=1, tasks=5000 |  |  |  |  |  | 256 tasks/s |  | done 5000; errors 0; elapsed_s 19.5 | 17.8 |
| drain_claim_latency | checkpoints=0, workers=1, batch=1, tasks=5000 | 5000 | 1.41 | 3.56 | 8.49 | 134 |  |  |  | 17.8 |
| drain_complete_latency | checkpoints=0, workers=1, batch=1, tasks=5000 | 5000 | 1.41 | 3.47 | 7.47 | 58.6 |  |  |  | 17.8 |
| drain | checkpoints=0, workers=8, batch=1, tasks=5000 |  |  |  |  |  | 1,597 tasks/s |  | done 5000; errors 0; elapsed_s 3.13 | 19.1 |
| drain_claim_latency | checkpoints=0, workers=8, batch=1, tasks=5000 | 5000 | 1.25 | 4.51 | 26.3 | 214 |  |  |  | 19.1 |
| drain_complete_latency | checkpoints=0, workers=8, batch=1, tasks=5000 | 5000 | 1.11 | 4.08 | 22.9 | 129 |  |  |  | 19.1 |
| drain | checkpoints=0, workers=32, batch=1, tasks=5000 |  |  |  |  |  | 2,222 tasks/s |  | done 5000; errors 0; elapsed_s 2.25 | 23.1 |
| drain_claim_latency | checkpoints=0, workers=32, batch=1, tasks=5000 | 5000 | 1.77 | 14.1 | 131 | 330 |  |  |  | 23.1 |
| drain_complete_latency | checkpoints=0, workers=32, batch=1, tasks=5000 | 5000 | 1.23 | 9.30 | 114 | 306 |  |  |  | 23.1 |
| drain | checkpoints=0, workers=1, batch=10, tasks=5000 |  |  |  |  |  | 436 tasks/s |  | done 5000; errors 0; elapsed_s 11.5 | 20.6 |
| drain_claim_latency | checkpoints=0, workers=1, batch=10, tasks=5000 | 500 | 4.73 | 7.73 | 17.4 | 35.7 |  |  |  | 20.6 |
| drain_complete_latency | checkpoints=0, workers=1, batch=10, tasks=5000 | 5000 | 1.26 | 3.13 | 8.76 | 93.9 |  |  |  | 20.6 |
| drain | checkpoints=0, workers=8, batch=10, tasks=5000 |  |  |  |  |  | 1,645 tasks/s |  | done 5000; errors 0; elapsed_s 3.04 | 20.3 |
| drain_claim_latency | checkpoints=0, workers=8, batch=10, tasks=5000 | 501 | 6.37 | 21.7 | 118 | 158 |  |  |  | 20.3 |
| drain_complete_latency | checkpoints=0, workers=8, batch=10, tasks=5000 | 5000 | 1.49 | 6.47 | 41.6 | 175 |  |  |  | 20.3 |
| drain | checkpoints=0, workers=32, batch=10, tasks=5000 |  |  |  |  |  | 3,851 tasks/s |  | done 5000; errors 0; elapsed_s 1.30 | 20.3 |
| drain_claim_latency | checkpoints=0, workers=32, batch=10, tasks=5000 | 536 | 10.9 | 79.1 | 166 | 252 |  |  |  | 20.3 |
| drain_complete_latency | checkpoints=0, workers=32, batch=10, tasks=5000 | 5000 | 1.81 | 11.6 | 55.9 | 212 |  |  |  | 20.3 |
| drain | checkpoints=0, workers=8, batch=100, tasks=5000 |  |  |  |  |  | 4,637 tasks/s |  | done 5000; errors 0; elapsed_s 1.08 | 19.3 |
| drain_claim_latency | checkpoints=0, workers=8, batch=100, tasks=5000 | 88 | 21.6 | 35.7 | 53.4 | 62.3 |  |  |  | 19.3 |
| drain_complete_latency | checkpoints=0, workers=8, batch=100, tasks=5000 | 5000 | 0.81 | 1.86 | 4.83 | 24.8 |  |  |  | 19.3 |
| drain | checkpoints=3, workers=8, batch=1, tasks=5000 |  |  |  |  |  | 1,931 tasks/s |  | done 5000; errors 0; elapsed_s 2.59 | 19.3 |
| drain_claim_latency | checkpoints=3, workers=8, batch=1, tasks=5000 | 5000 | 0.82 | 1.55 | 6.30 | 105 |  |  |  | 19.3 |
| drain_put_latency | checkpoints=3, workers=8, batch=1, tasks=5000 | 15000 | 0.36 | 0.85 | 3.38 | 109 |  |  |  | 19.3 |
| drain_complete_latency | checkpoints=3, workers=8, batch=1, tasks=5000 | 5000 | 0.71 | 1.41 | 4.91 | 72.2 |  |  |  | 19.3 |
| drain | checkpoints=3, workers=32, batch=1, tasks=5000 |  |  |  |  |  | 1,572 tasks/s |  | done 5000; errors 0; elapsed_s 3.18 | 20.3 |
| drain_claim_latency | checkpoints=3, workers=32, batch=1, tasks=5000 | 5000 | 1.24 | 3.27 | 145 | 419 |  |  |  | 20.3 |
| drain_put_latency | checkpoints=3, workers=32, batch=1, tasks=5000 | 15000 | 0.43 | 1.61 | 52.7 | 401 |  |  |  | 20.3 |
| drain_complete_latency | checkpoints=3, workers=32, batch=1, tasks=5000 | 5000 | 0.87 | 2.44 | 127 | 503 |  |  |  | 20.3 |
| drain | checkpoints=3, workers=8, batch=10, tasks=5000 |  |  |  |  |  | 1,573 tasks/s |  | done 5000; errors 0; elapsed_s 3.18 | 20.1 |
| drain_claim_latency | checkpoints=3, workers=8, batch=10, tasks=5000 | 501 | 4.50 | 8.72 | 43.1 | 92.8 |  |  |  | 20.1 |
| drain_put_latency | checkpoints=3, workers=8, batch=10, tasks=5000 | 15000 | 0.38 | 1.41 | 7.33 | 81.5 |  |  |  | 20.1 |
| drain_complete_latency | checkpoints=3, workers=8, batch=10, tasks=5000 | 5000 | 0.77 | 2.15 | 10.2 | 99.5 |  |  |  | 20.1 |

### enqueue (20261029T145628-enqueue.json)

- **Environment:** dev (indicative only, never certified)
- **Machine:** Apple M2, 8 logical CPUs, 16.0 GiB, Darwin 25.6.0 arm64
- **PostgreSQL:** PostgreSQL 17.11 (Homebrew) at 127.0.0.1:55442; fsync on, synchronous_commit on, full_page_writes on, shared_buffers 512MB, max_connections 200
- **Load average (1, 5, 15 min):** [20.07, 20.67, 19.15] at the start, [20.09, 20.43, 19.15] at the end
- **Commit:** 80ea2ea93694 (with uncommitted changes) on ws/perf, engine SQL 4fbc499eb62c4d05
- **Run:** 2026-10-29T07:55:32+00:00, 56.0 s, parameters `{"scale": 1.0, "shapes": [["enqueue", 1, 1, 2000], ["enqueue", 1, 8, 1000], ["enqueue+key", 1, 1, 2000], ["enqueue_many", 10, 1, 1000], ["enqueue_many", 100, 1, 300], ["enqueue_many", 1000, 1, 50], ["enqueue_many", 100, 8, 100], ["enqueue_many", 1000, 8, 20]]}`

| measurement | labels | n | p50 ms | p90 ms | p99 ms | max ms | value | buffers | other | load |
|---|---|---|---|---|---|---|---|---|---|---|
| enqueue | call=enqueue, batch=1, connections=1 | 2000 | 0.71 | 1.84 | 8.44 | 58.9 | 846 tasks/s |  | per_task_us_p50 705; tasks 2000 | 20.9 |
| enqueue | call=enqueue, batch=1, connections=8 | 8000 | 0.49 | 1.60 | 15.2 | 103 | 6,177 tasks/s |  | per_task_us_p50 489; tasks 8000 | 20.9 |
| enqueue | call=enqueue+key, batch=1, connections=1 | 2000 | 1.23 | 4.26 | 23.5 | 76.2 | 422 tasks/s |  | per_task_us_p50 1,228; tasks 2000 | 20.2 |
| enqueue | call=enqueue_many, batch=10, connections=1 | 1000 | 2.96 | 5.40 | 12.2 | 50.5 | 2,810 tasks/s |  | per_task_us_p50 296; tasks 10000 | 19.3 |
| enqueue | call=enqueue_many, batch=100, connections=1 | 300 | 14.0 | 21.0 | 34.1 | 45.2 | 6,586 tasks/s |  | per_task_us_p50 140; tasks 30000 | 19.1 |
| enqueue | call=enqueue_many, batch=1000, connections=1 | 50 | 174 | 255 | 351 | 368 | 5,586 tasks/s |  | per_task_us_p50 174; tasks 50000 | 17.3 |
| enqueue | call=enqueue_many, batch=100, connections=8 | 800 | 30.7 | 144 | 368 | 486 | 13,546 tasks/s |  | per_task_us_p50 307; tasks 80000 | 17.7 |
| enqueue | call=enqueue_many, batch=1000, connections=8 | 160 | 705 | 1,179 | 1,578 | 1,936 | 10,499 tasks/s |  | per_task_us_p50 705; tasks 160000 | 20.1 |

### recovery (20261029T145934-recovery.json)

- **Environment:** dev (indicative only, never certified)
- **Machine:** Apple M2, 8 logical CPUs, 16.0 GiB, Darwin 25.6.0 arm64
- **PostgreSQL:** PostgreSQL 17.11 (Homebrew) at 127.0.0.1:55442; fsync on, synchronous_commit on, full_page_writes on, shared_buffers 512MB, max_connections 200
- **Load average (1, 5, 15 min):** [13.52, 18.35, 18.58] at the start, [13.87, 17.83, 18.37] at the end
- **Commit:** 6589ba2339b4 on ws/perf, engine SQL 4fbc499eb62c4d05
- **Run:** 2026-10-29T07:58:56+00:00, 37.6 s, parameters `{"leases": [1000, 3000], "trials": 8, "poll_ms": 100, "tick_cap_ms": 1000}`

| measurement | labels | n | p50 ms | p90 ms | p99 ms | max ms | value | buffers | other | load |
|---|---|---|---|---|---|---|---|---|---|---|
| recovery | lease_ms=1000, poll_ms=100, tick_cap_ms=1000 | 8 | 1,015 | 1,025 | 1,031 | 1,031 |  |  | within_lease_plus_1s 8/8; kill_delay_ms_max 0.90 | 12.6 |
| recovery_overshoot | lease_ms=1000, poll_ms=100, tick_cap_ms=1000 | 8 | 15.2 | 24.5 | 30.7 | 31.4 |  |  | trials (8 items in the file) | 12.6 |
| recovery | lease_ms=3000, poll_ms=100, tick_cap_ms=1000 | 8 | 3,023 | 3,031 | 3,035 | 3,035 |  |  | within_lease_plus_1s 8/8; kill_delay_ms_max 1.00 | 13.9 |
| recovery_overshoot | lease_ms=3000, poll_ms=100, tick_cap_ms=1000 | 8 | 22.7 | 30.6 | 34.7 | 35.2 |  |  | trials (8 items in the file) | 13.9 |

### drain (20261029T150144-drain.json)

- **Environment:** dev (indicative only, never certified)
- **Machine:** Apple M2, 8 logical CPUs, 16.0 GiB, Darwin 25.6.0 arm64
- **PostgreSQL:** PostgreSQL 17.11 (Homebrew) at 127.0.0.1:55442; fsync on, synchronous_commit on, full_page_writes on, shared_buffers 512MB, max_connections 200
- **Load average (1, 5, 15 min):** [13.87, 17.83, 18.37] at the start, [26.42, 21.3, 19.67] at the end
- **Commit:** 6589ba2339b4 on ws/perf, engine SQL 4fbc499eb62c4d05
- **Run:** 2026-10-29T07:59:34+00:00, 129.1 s, parameters `{"tasks": 5000, "shapes": [[0, 1, 1], [0, 8, 1], [0, 32, 1], [0, 1, 10], [0, 8, 10], [0, 32, 10], [0, 8, 100], [3, 8, 1], [3, 32, 1], [3, 8, 10]], "lease_ms": 60000}`

| measurement | labels | n | p50 ms | p90 ms | p99 ms | max ms | value | buffers | other | load |
|---|---|---|---|---|---|---|---|---|---|---|
| drain | checkpoints=0, workers=1, batch=1, tasks=5000 |  |  |  |  |  | 98.9 tasks/s |  | done 5000; errors 0; elapsed_s 50.5; wal_bytes_per_task 2161; row_versions_per_task {tasks {ins 0.00, upd 3.00, hot 1.00, del 0.00}, leases {ins 1.00, upd 0.00, hot 0.00, del 1.00}, attempts {ins 1.00, upd 1.00, hot 1.00, del 0.00}} | 20.8 |
| drain_claim_latency | checkpoints=0, workers=1, batch=1, tasks=5000 | 5000 | 1.89 | 7.81 | 76.9 | 291 |  |  |  | 20.8 |
| drain_complete_latency | checkpoints=0, workers=1, batch=1, tasks=5000 | 5000 | 2.01 | 7.33 | 79.7 | 275 |  |  |  | 20.8 |
| drain | checkpoints=0, workers=8, batch=1, tasks=5000 |  |  |  |  |  | 1,547 tasks/s |  | done 5000; errors 0; elapsed_s 3.23; wal_bytes_per_task 2229; row_versions_per_task {tasks {ins 0.00, upd 3.00, hot 0.91, del 0.00}, leases {ins 1.00, upd 0.00, hot 0.00, del 1.00}, attempts {ins 1.00, upd 1.00, hot 0.97, del 0.00}} | 21.4 |
| drain_claim_latency | checkpoints=0, workers=8, batch=1, tasks=5000 | 5000 | 1.29 | 4.20 | 38.2 | 128 |  |  |  | 21.4 |
| drain_complete_latency | checkpoints=0, workers=8, batch=1, tasks=5000 | 5000 | 1.15 | 3.55 | 31.7 | 130 |  |  |  | 21.4 |
| drain | checkpoints=0, workers=32, batch=1, tasks=5000 |  |  |  |  |  | 815 tasks/s |  | done 5000; errors 0; elapsed_s 6.13; wal_bytes_per_task 2285; row_versions_per_task {tasks {ins 0.00, upd 3.00, hot 0.89, del 0.00}, leases {ins 1.00, upd 0.00, hot 0.00, del 1.00}, attempts {ins 1.00, upd 1.00, hot 0.94, del 0.00}} | 26.3 |
| drain_claim_latency | checkpoints=0, workers=32, batch=1, tasks=5000 | 5000 | 8.40 | 67.0 | 208 | 472 |  |  |  | 26.3 |
| drain_complete_latency | checkpoints=0, workers=32, batch=1, tasks=5000 | 5000 | 6.16 | 41.8 | 160 | 284 |  |  |  | 26.3 |
| drain | checkpoints=0, workers=1, batch=10, tasks=5000 |  |  |  |  |  | 641 tasks/s |  | done 5000; errors 0; elapsed_s 7.80; wal_bytes_per_task 2114; row_versions_per_task {tasks {ins 0.00, upd 3.00, hot 1.00, del 0.00}, leases {ins 1.00, upd 0.00, hot 0.00, del 1.00}, attempts {ins 1.00, upd 1.00, hot 0.87, del 0.00}} | 23.2 |
| drain_claim_latency | checkpoints=0, workers=1, batch=10, tasks=5000 | 500 | 3.42 | 5.81 | 10.7 | 18.6 |  |  |  | 23.2 |
| drain_complete_latency | checkpoints=0, workers=1, batch=10, tasks=5000 | 5000 | 0.85 | 2.01 | 6.50 | 32.7 |  |  |  | 23.2 |
| drain | checkpoints=0, workers=8, batch=10, tasks=5000 |  |  |  |  |  | 2,720 tasks/s |  | done 5000; errors 0; elapsed_s 1.84; wal_bytes_per_task 2406; row_versions_per_task {tasks {ins 0.00, upd 3.00, hot 0.61, del 0.00}, leases {ins 1.00, upd 0.00, hot 0.00, del 1.00}, attempts {ins 1.00, upd 1.00, hot 0.83, del 0.00}} | 23.1 |
| drain_claim_latency | checkpoints=0, workers=8, batch=10, tasks=5000 | 500 | 5.00 | 13.1 | 77.0 | 267 |  |  |  | 23.1 |
| drain_complete_latency | checkpoints=0, workers=8, batch=10, tasks=5000 | 5000 | 1.05 | 3.14 | 18.0 | 171 |  |  |  | 23.1 |
| drain | checkpoints=0, workers=32, batch=10, tasks=5000 |  |  |  |  |  | 1,131 tasks/s |  | done 5000; errors 0; elapsed_s 4.42; wal_bytes_per_task 2585; row_versions_per_task {tasks {ins 0.00, upd 3.00, hot 0.42, del 0.00}, leases {ins 1.00, upd 0.00, hot 0.00, del 1.00}, attempts {ins 1.00, upd 1.00, hot 0.75, del 0.00}} | 28.0 |
| drain_claim_latency | checkpoints=0, workers=32, batch=10, tasks=5000 | 559 | 38.1 | 221 | 448 | 585 |  |  |  | 28.0 |
| drain_complete_latency | checkpoints=0, workers=32, batch=10, tasks=5000 | 5000 | 6.42 | 45.0 | 151 | 437 |  |  |  | 28.0 |
| drain | checkpoints=0, workers=8, batch=100, tasks=5000 |  |  |  |  |  | 2,170 tasks/s |  | done 5000; errors 0; elapsed_s 2.30; wal_bytes_per_task 2541; row_versions_per_task {tasks {ins 0.00, upd 3.00, hot 0.58, del 0.00}, leases {ins 1.00, upd 0.00, hot 0.00, del 1.00}, attempts {ins 1.00, upd 1.00, hot 0.27, del 0.00}} | 27.3 |
| drain_claim_latency | checkpoints=0, workers=8, batch=100, tasks=5000 | 70 | 29.1 | 73.0 | 166 | 216 |  |  |  | 27.3 |
| drain_complete_latency | checkpoints=0, workers=8, batch=100, tasks=5000 | 5000 | 0.88 | 2.51 | 9.16 | 97.9 |  |  |  | 27.3 |
| drain | checkpoints=3, workers=8, batch=1, tasks=5000 |  |  |  |  |  | 1,429 tasks/s |  | done 5000; errors 0; elapsed_s 3.50; wal_bytes_per_task 3395; row_versions_per_task {tasks {ins 0.00, upd 3.00, hot 0.90, del 0.00}, leases {ins 1.00, upd 0.00, hot 0.00, del 1.00}, attempts {ins 1.00, upd 1.00, hot 0.96, del 0.00}, checkpoints {ins 3.00, upd 0.00, hot 0.00, del 0.00}} | 26.5 |
| drain_claim_latency | checkpoints=3, workers=8, batch=1, tasks=5000 | 5000 | 0.72 | 1.51 | 10.2 | 196 |  |  |  | 26.5 |
| drain_put_latency | checkpoints=3, workers=8, batch=1, tasks=5000 | 15000 | 0.31 | 0.82 | 5.97 | 173 |  |  |  | 26.5 |
| drain_complete_latency | checkpoints=3, workers=8, batch=1, tasks=5000 | 5000 | 0.64 | 1.35 | 7.95 | 126 |  |  |  | 26.5 |
| drain | checkpoints=3, workers=32, batch=1, tasks=5000 |  |  |  |  |  | 1,409 tasks/s |  | done 5000; errors 0; elapsed_s 3.55; wal_bytes_per_task 3418; row_versions_per_task {tasks {ins 0.00, upd 3.00, hot 0.92, del 0.00}, leases {ins 1.00, upd 0.00, hot 0.00, del 1.00}, attempts {ins 1.00, upd 1.00, hot 0.94, del 0.00}, checkpoints {ins 3.00, upd 0.00, hot 0.00, del 0.00}} | 27.0 |
| drain_claim_latency | checkpoints=3, workers=32, batch=1, tasks=5000 | 5000 | 1.24 | 4.51 | 116 | 457 |  |  |  | 27.0 |
| drain_put_latency | checkpoints=3, workers=32, batch=1, tasks=5000 | 15000 | 0.42 | 2.31 | 65.9 | 425 |  |  |  | 27.0 |
| drain_complete_latency | checkpoints=3, workers=32, batch=1, tasks=5000 | 5000 | 0.85 | 3.11 | 108 | 501 |  |  |  | 27.0 |
| drain | checkpoints=3, workers=8, batch=10, tasks=5000 |  |  |  |  |  | 1,293 tasks/s |  | done 5000; errors 0; elapsed_s 3.87; wal_bytes_per_task 3468; row_versions_per_task {tasks {ins 0.00, upd 3.00, hot 0.78, del 0.00}, leases {ins 1.00, upd 0.00, hot 0.00, del 1.00}, attempts {ins 1.00, upd 1.00, hot 0.77, del 0.00}, checkpoints {ins 3.00, upd 0.00, hot 0.00, del 0.00}} | 26.4 |
| drain_claim_latency | checkpoints=3, workers=8, batch=10, tasks=5000 | 502 | 4.42 | 10.9 | 87.3 | 131 |  |  |  | 26.4 |
| drain_put_latency | checkpoints=3, workers=8, batch=10, tasks=5000 | 15000 | 0.38 | 1.54 | 13.4 | 146 |  |  |  | 26.4 |
| drain_complete_latency | checkpoints=3, workers=8, batch=10, tasks=5000 | 5000 | 0.80 | 2.39 | 15.4 | 151 |  |  |  | 26.4 |

### tick (20261029T150924-tick.json)

- **Environment:** dev (indicative only, never certified)
- **Machine:** Apple M2, 8 logical CPUs, 16.0 GiB, Darwin 25.6.0 arm64
- **PostgreSQL:** PostgreSQL 17.11 (Homebrew) at 127.0.0.1:55442; fsync on, synchronous_commit on, full_page_writes on, shared_buffers 512MB, max_connections 200
- **Load average (1, 5, 15 min):** [17.18, 16.61, 17.77] at the start, [13.68, 15.57, 17.22] at the end
- **Commit:** 6bcf9ec3b071 on ws/perf, engine SQL 4fbc499eb62c4d05
- **Run:** 2026-10-29T08:07:29+00:00, 114.8 s, parameters `{"backlog": 100000, "reps": 300, "max_ms": 100}`

| measurement | labels | n | p50 ms | p90 ms | p99 ms | max ms | value | buffers | other | load |
|---|---|---|---|---|---|---|---|---|---|---|
| tick | shape=idle-empty | 300 | 1.79 | 3.28 | 5.99 | 7.54 |  | 73 |  | 16.4 |
| tick | shape=idle-backlog, ready=100000, scheduled=100000, finished=20000 | 300 | 2.22 | 3.67 | 6.21 | 10.2 |  | 79 |  | 15.8 |
| tick | shape=promote, rows=100000 | 16 | 112 | 121 | 123 | 124 | 55,867 rows/s |  | rows 100000; ticks 16; elapsed_s 1.79; ticks_without_work 0; expected 100000; rows_per_tick_max 10500; job_duration_ms_max 111; left {ready 100000} | 14.1 |
| tick | shape=reap, rows=20000 | 8 | 120 | 141 | 165 | 168 | 19,900 rows/s |  | rows 20000; ticks 8; elapsed_s 1.00; ticks_without_work 0; expected 20000; rows_per_tick_max 2875; job_duration_ms_max 154; left {ready 20000} | 13.7 |
| tick | shape=retention, rows=20000 | 7 | 103 | 116 | 119 | 119 | 29,761 rows/s |  | rows 19900; ticks 7; elapsed_s 0.67; ticks_without_work 0; expected 20000; rows_per_tick_max 4800; job_duration_ms_max 98.2; left {cancelled 100} | 13.7 |

### tick (20261029T152920-tick.json)

- **Environment:** dev (indicative only, never certified)
- **Machine:** Apple M2, 8 logical CPUs, 16.0 GiB, Darwin 25.6.0 arm64
- **PostgreSQL:** PostgreSQL 17.11 (Homebrew) at 127.0.0.1:55442; fsync on, synchronous_commit on, full_page_writes on, shared_buffers 512MB, max_connections 200
- **Load average (1, 5, 15 min):** [30.61, 27.2, 23.48] at the start, [29.67, 28.41, 25.1] at the end
- **Commit:** 2a9d9b8450a0 on ws/perf, engine SQL 4fbc499eb62c4d05
- **Run:** 2026-10-29T08:24:28+00:00, 292.1 s, parameters `{"backlog": 100000, "reps": 300, "max_ms": 100}`

| measurement | labels | n | p50 ms | p90 ms | p99 ms | max ms | value | buffers | other | load |
|---|---|---|---|---|---|---|---|---|---|---|
| tick | shape=idle-empty | 300 | 3.30 | 17.1 | 128 | 314 |  | 73 |  | 33.2 |
| tick | shape=idle-backlog, ready=100000, scheduled=20000, finished=20000 | 300 | 3.83 | 38.6 | 126 | 191 |  | 77 |  | 26.1 |
| tick | shape=promote, rows=100000 | 43 | 130 | 318 | 434 | 499 | 13,085 rows/s |  | rows 100000; ticks 43; elapsed_s 7.64; ticks_without_work 0; expected 100000; rows_per_tick_max 6000; job_duration_ms_max 486; left {ready 100000} | 29.1 |
| tick | shape=reap, rows=20000 | 50 | 496 | 692 | 1,085 | 1,183 | 842 rows/s |  | rows 20000; ticks 50; elapsed_s 23.8; ticks_without_work 0; expected 20000; rows_per_tick_max 1000; job_duration_ms_max 1,167; left {ready 20000} | 29.7 |
| tick | shape=retention, rows=20000 | 21 | 126 | 276 | 366 | 387 | 5,788 rows/s |  | rows 20000; ticks 21; elapsed_s 3.46; ticks_without_work 0; expected 20000; rows_per_tick_max 2600; job_duration_ms_max 266; left {} | 29.7 |

### gate (20261029T153248-gate.json)

- **Environment:** dev (indicative only, never certified)
- **Machine:** Apple M2, 8 logical CPUs, 16.0 GiB, Darwin 25.6.0 arm64
- **PostgreSQL:** PostgreSQL 17.11 (Homebrew) at 127.0.0.1:55442; fsync on, synchronous_commit on, full_page_writes on, shared_buffers 512MB, max_connections 200
- **Load average (1, 5, 15 min):** [30.58, 29.23, 26.02] at the start, [31.2, 29.49, 26.25] at the end
- **Commit:** 30709ea4dd33 on ws/perf, engine SQL 4fbc499eb62c4d05
- **Run:** 2026-10-29T08:32:08+00:00, 39.5 s, parameters `{"small": 2000, "large": 100000, "tolerance": 0.1}`

| measurement | labels | n | p50 ms | p90 ms | p99 ms | max ms | value | buffers | other | load |
|---|---|---|---|---|---|---|---|---|---|---|
| gate | number=claim_buffers |  |  |  |  |  | 48 pass |  | baseline 48; limit 52.8 | 31.2 |
| gate | number=claim_buffers_growth |  |  |  |  |  | 1.14 pass |  | baseline 1.14; limit 1.26 | 31.2 |
| gate | number=claim_locked10_buffers |  |  |  |  |  | 159 pass |  | baseline 160; limit 176 | 31.2 |
| gate | number=claim_p50_ratio |  |  |  |  |  | 1.03 pass |  | baseline ; limit 1.50 | 31.2 |
| gate | number=enqueue_buffers |  |  |  |  |  | 18 pass |  | baseline 18; limit 19.8 | 31.2 |
| gate | number=enqueue_many_buffers_per_task |  |  |  |  |  | 11.2 pass |  | baseline 11.2; limit 12.3 | 31.2 |
| gate | number=tick_idle_buffers |  |  |  |  |  | 51 pass |  | baseline 51; limit 56.1 | 31.2 |
| gate | number=tick_idle_buffers_growth |  |  |  |  |  | 0.84 pass |  | baseline 0.84; limit 0.92 | 31.2 |
| gate | number=tick_promote_buffers_per_task |  |  |  |  |  | 13.7 pass |  | baseline 13.6; limit 14.9 | 31.2 |
| gate | number=recovery_overshoot_ms |  |  |  |  |  | 97.5 pass |  | baseline ; limit 1000 | 31.2 |
