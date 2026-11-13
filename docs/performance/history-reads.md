# Reads of finished tasks: the history layout against L1 (E17, B6)

> **Indicative, not certified.** A laptop shared with other builders and the desktop (8 cores,
> load average 8 to 19 during the runs), on test clusters with `fsync` off. Reads don't commit, so
> `fsync` doesn't change them, but the load does: compare L1 and L2 within a version, which ran
> alternately, not the absolute numbers.

The acceptance of the history layout ([design B, "Partitions and reads"](../design/upgrades-and-history.md)):
at 16 and 32 clients on PostgreSQL 17 and 18, lock-manager waits (`LWLock:LockManager` and
`Lock:*` samples) under about 10% of active backend time, and reads of finished tasks not halved
against L1 on 17.

## How it was measured

- **Benchmark:** [`bench/reads.py`](../../bench/reads.py) with its defaults: 200,000 succeeded tasks
  (claimed and completed through the API) and 20,000 pending ones beside them; pgbench
  `-M prepared` for 20 s a shape, each transaction reading one random finished task through
  `ripresa_v1.task(id)`, the SDKs' read; `pg_stat_activity` sampled every 10 ms.
- **L2:** ws/e17-upgrade at 4310fe03 (main 1377cc7c merged), engine SQL hash `16596b071b2455e6`:
  every finished task moved to `ripresa.finished`, 6 partitions, the install's cap at the default
  `max_locks_per_transaction = 64`.
- **L1:** main's last pre-layout engine, ca4dd108 (`git archive`'s `sql/ripresa` through
  `RIPRESA_BENCH_SQL_DIR`), hash `ef2458f2437285c2`: finished tasks stay in `ripresa.tasks`.
- **Servers:** PostgreSQL 17.11 and 18.6, native builds, `shared_buffers` 256MB, `max_connections`
  200. Runs went L1, L2, L1, L2 on each version, one at a time under the bench lock and
  `run_serial.py --lane all`. The result files are in [`results/2026-11-13-reads/`](results/2026-11-13-reads/)
  (`git.dirty` is true there: bench/README.md was being edited).

## Results

Reads per second, the mean of the two rounds (each round's number in brackets), and the share of
active samples waiting on `LWLock:LockManager` (no sample waited on `Lock:*` in any run):

| PostgreSQL | clients | L1 reads/s | L2 reads/s | L2 / L1 | L1 LockManager | L2 LockManager |
|---|---:|---:|---:|---:|---:|---:|
| 17.11 | 16 | 93.2k (92.3k, 94.1k) | 28.3k (28.2k, 28.4k) | 0.30 | 17% | 30% |
| 17.11 | 32 | 79.0k (77.8k, 80.2k) | 22.7k (23.5k, 21.8k) | 0.29 | 54% | 67% |
| 18.6 | 16 | 167k (159k, 176k) | 123k (120k, 127k) | 0.74 | 0% | 0% |
| 18.6 | 32 | 161k (142k, 181k) | 119k (122k, 117k) | 0.74 | 0% | 0% |

Relation locks one read takes, on a session's first read and after ten (outside the fast path in
brackets):

| PostgreSQL | L1 first | L1 after ten | L2 first | L2 after ten |
|---|---:|---:|---:|---:|
| 17.11 | 18 (2) | 18 (2) | 42 (26) | 42 (26) |
| 18.6 | 18 (0) | 3 (0) | 42 (0) | 12 (0) |

## What it means

- **On 17 the acceptance fails on both counts.** L2 reads finished tasks at 0.30 of L1's rate at 16
  clients and 0.29 at 32 (the criterion: not under 0.5), and 30% and 67% of its active samples
  wait on the lock manager (the criterion: under about 10%). L1 itself waits 17% and 54% here, so
  on this 8-core machine the threshold isn't met at 32 clients even without partitions.
- **On 17 every read takes the cold footprint.** `ripresa_v1.task` is a `language sql` function,
  which PostgreSQL 15 to 17 plan afresh on every call: each read locks every relation of the
  statement and every index on each, 42 locks at 6 partitions, 26 past the 16 fast-path slots, on
  the tenth read as on the first. The design's steady state of 17 locks (5 + 2P, a cached generic
  plan) assumed a plan kept across calls, which 18 has for SQL functions (12 locks after ten
  reads) and 15 to 17 have only for PL/pgSQL. That is a decision for the layout, not for the
  benchmark: a cached plan for the finished read on 15 to 17, or the layout decision reopens
  (design B, "The acceptance is the benchmark").
- **On 18 the lock manager drops out:** every lock takes the fast path (18 sizes the slots by
  `max_locks_per_transaction`), no sample waits on it, and L2 reads at about 0.74 of L1's rate:
  the cost of reading three places (live, finished, overflow) and six partitions instead of one
  table.

To run it again: `uv run --project bench python bench/reads.py` for L2, and the same with
`RIPRESA_BENCH_SQL_DIR` at a `git archive` of ca4dd108's `sql/ripresa` for L1; `RIPRESA_BENCH_ADMIN_URL`
names the server and `pgbench` must be on PATH (or `RIPRESA_BENCH_PGBENCH`).
