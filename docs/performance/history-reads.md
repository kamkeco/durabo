# Reads of finished tasks: the history layout against L1 (E17, B6)

> **Indicative, not certified.** A laptop shared with other builders and the desktop (8 cores,
> load average 15 to 20 during the runs), on test clusters with `fsync` off. Reads don't commit, so
> `fsync` doesn't change them, but the load does: compare L1 and L2 within a version, which ran
> alternately, not the absolute numbers, and read the rounds' spread as the noise.

The acceptance of the history layout ([design B, "Partitions and reads"](../design/upgrades-and-history.md),
"The acceptance is the benchmark"): at 16 and 32 clients on PostgreSQL 17 and 18, lock-manager
waits (`LWLock:LockManager` and `Lock:*` samples) under about 10% of active backend time, and
reads of finished tasks not halved against L1 on 17 (L2 / L1 not under 0.5).

## How it was measured

- **Benchmark:** [`bench/reads.py`](../../bench/reads.py) with its defaults: 200,000 succeeded tasks
  (claimed and completed through the API) and 20,000 pending ones beside them; pgbench
  `-M prepared` for 20 s a shape, each transaction reading one random finished task through
  `ripresa_v1.task(id)`, the SDKs' read; `pg_stat_activity` sampled every 10 ms. Relation locks a
  read takes are counted in one session on its first read and on its eleventh.
- **L2:** ws/e17-upgrade at 5e0b109a, engine SQL hash `9a9036c011a26106`: every finished task moved
  to `ripresa.finished`, 6 partitions (the cap at the default `max_locks_per_transaction = 64`).
- **L1:** main's last pre-layout engine, ca4dd108 (`git archive`'s `sql/ripresa` through
  `RIPRESA_BENCH_SQL_DIR`), hash `ef2458f2437285c2`: finished tasks stay in `ripresa.tasks`, and
  `ripresa_v1.task` is a `language sql` function, which PostgreSQL 15 to 17 plan afresh on every
  call (18 keeps its plan).
- **Servers:** PostgreSQL 17.11 and 18.6, native builds, `shared_buffers` 256MB, `max_connections`
  200. Runs went L1, L2, L1, L2 on each version, one at a time under the bench lock and
  `run_serial.py --lane all`, on 2026-11-16 between 14:17 and 14:35 (+07). The result files are in
  [`results/2026-11-16-reads-2/`](results/2026-11-16-reads-2/), with the 17-only run that decided
  5e0b109a (13:39 to 13:48, from a scratch commit of the same tree) in its `scratch-17/`; the
  earlier runs' in [`results/2026-11-16-reads/`](results/2026-11-16-reads/) (f3349620) and
  [`results/2026-11-13-reads/`](results/2026-11-13-reads/) (before any fix).

## Results (5e0b109a)

Reads per second, the mean of the two rounds (each round's number in brackets), and the share of
active samples waiting on `LWLock:LockManager` (no sample waited on `Lock:*` in any run):

| PostgreSQL | clients | L1 reads/s | L2 reads/s | L2 / L1 | L1 LockManager | L2 LockManager |
|---|---:|---:|---:|---:|---:|---:|
| 17.11 | 16 | 76.6k (64.5k, 88.7k) | 115k (113k, 116k) | 1.50 (1.76, 1.31) | 17% (17, 18) | 13% (14, 12) |
| 17.11 | 32 | 65.5k (58.0k, 73.0k) | 96.8k (95.8k, 97.9k) | 1.48 (1.65, 1.34) | 55% (54, 56) | 53% (59, 48) |
| 18.6 | 16 | 154k (161k, 148k) | 114k (116k, 112k) | 0.74 (0.72, 0.76) | 0% | 0% |
| 18.6 | 32 | 160k (169k, 151k) | 96.1k (98.7k, 93.5k) | 0.60 (0.58, 0.62) | 0% | 0% |

The 17-only run from the scratch commit: at 16 clients L1 80.7k reads/s with 17% (17, 16), L2 125k
with 11% (11, 10), L2 / L1 1.55; at 32, L1 72.6k with 55% (55, 55), L2 106k with 48% (50, 47),
1.47.

Relation locks one read takes, on a session's first read and after ten (outside the fast path in
brackets):

| PostgreSQL | L1 first | L1 after ten | L2 first | L2 after ten |
|---|---:|---:|---:|---:|
| 17.11 | 18 (2) | 18 (2) | 39 (23) | 16 (0) |
| 18.6 | 18 (0) | 3 (0) | 39 (0) | 16 (0) |

## What it means

- **On 17 the read rate passes:** L2 reads finished tasks at 1.50 of L1's rate at 16 clients and
  1.48 at 32 (lowest round 1.31; the criterion: not under 0.5).
- **L2's steady read takes every lock on the fast path,** 16 relation locks after ten reads (the
  live table and its key, `ripresa.finished`, its 6 partitions and the key of each; the benchmark's
  count has one more than `e2e/tests/layout/reads.e2e.ts`'s 3 + 2P = 15), none past 15 to 17's 16
  slots. L1's read is re-planned on every call and locks `ripresa.tasks` with all its indexes: 18,
  2 past the fast path.
- **L2's lock-manager share is at or below L1's own on 17:** 13% against 17% at 16 clients, 53%
  against 55% at 32, and 11% against 17%, 48% against 55% in the scratch run. One round at 32
  clients (59%) was above L1's rounds (54 and 56%); the other three of L2's rounds there were 46 to
  50%.
- **The absolute "under about 10%" fails on 17 on this machine for both layouts:** L1 17% and 55%,
  L2 10 to 14% at 16 clients and 46 to 59% at 32 (the four rounds of both runs). With no relation lock past the fast path, L2's
  remaining waits are not its read's relation locks spilling into the shared lock table; on this
  8-core machine 17 is judged against L1's own share, and the absolute bound on the reference
  environment (E16; release gate 5).
- **On 18 the acceptance passes:** every lock takes the fast path, no sample waits on the lock
  manager, and L2 reads at 0.74 and 0.60 of L1's rate (0.77 and 0.62 at f3349620), the cost of
  three places and six partitions against one table whose plan 18 keeps at 3 locks.

## How the read got here

### Before any fix (2026-11-13, 4310fe03)

The first run (L2 at 4310fe03, hash `16596b071b2455e6`, same setup) failed the acceptance on 17 on
both counts:

| PostgreSQL | clients | L1 reads/s | L2 reads/s | L2 / L1 | L1 LockManager | L2 LockManager |
|---|---:|---:|---:|---:|---:|---:|
| 17.11 | 16 | 93.2k (92.3k, 94.1k) | 28.3k (28.2k, 28.4k) | 0.30 | 17% | 30% |
| 17.11 | 32 | 79.0k (77.8k, 80.2k) | 22.7k (23.5k, 21.8k) | 0.29 | 54% | 67% |
| 18.6 | 16 | 167k (159k, 176k) | 123k (120k, 127k) | 0.74 | 0% | 0% |
| 18.6 | 32 | 161k (142k, 181k) | 119k (122k, 117k) | 0.74 | 0% | 0% |

L2's `ripresa_v1.task` was then `language sql` too, re-planned on every call before 18: each read
locked every relation of the statement and every index on each, 42 locks at 6 partitions, 26 past
15 to 17's 16 fast-path slots, on the tenth read as on the first. The design's steady state (5 + 2P
locks, a cached generic plan) assumed a plan kept across calls, which 15 to 17 keep only for
PL/pgSQL. So 1eea17cf made `ripresa_v1.task()` and `ripresa.history_place()` PL/pgSQL with
`plan_cache_mode = force_generic_plan`. Its own run showed a warm read of 12 locks only because
the cached plan scanned the five empty partitions sequentially, a plan a session keeps once they
fill; f3349620 gave both functions the operator reads' settings (`jit`, `enable_seqscan` and
`enable_bitmapscan` off), so every place is probed by its key.

### After the cached plan (2026-11-16 01:15 to 01:40, f3349620, hash `67a45f1681a5d959`)

| PostgreSQL | clients | L1 reads/s | L2 reads/s | L2 / L1 | L1 LockManager | L2 LockManager |
|---|---:|---:|---:|---:|---:|---:|
| 17.11 | 16 | 77.8k (74.2k, 81.3k) | 80.3k (93.7k, 67.0k) | 1.03 (1.26, 0.82) | 17% (18, 16) | 28% (33, 22) |
| 17.11 | 32 | 73.0k (71.9k, 74.0k) | 67.9k (76.4k, 59.4k) | 0.93 (1.06, 0.80) | 55% (54, 55) | 66% (74, 57) |
| 18.6 | 16 | 147k (138k, 156k) | 114k (113k, 114k) | 0.77 (0.82, 0.73) | 0% | 0% |
| 18.6 | 32 | 159k (153k, 166k) | 98.3k (97.5k, 99.1k) | 0.62 (0.64, 0.60) | 0% | 0% |

The read rate passed, but L2's steady read still took 18 locks (5 + 2P = 17 by the e2e count), 2
past the fast path: one statement over the three places, and a cached plan locks every relation
of its statement, the overflow table and its key included. Its lock-manager share was above L1's
own by 5 to 16 points at 16 clients. So 5e0b109a reads one place a statement, live, then finished,
then the overflow table only on a miss, each a statement of the STABLE function and so under the
calling query's one snapshot, with the same signatures and results: 3 + 2P for a finished task,
15 at the cap. `e2e/tests/layout/reads.e2e.ts` asserts 3 + 2P after ten reads and after the empty
partitions are analyzed, and that at the cap the tenth read's locks fit the 16 fast-path slots
(whether each takes its slot also depends on other backends' strong locks, so it logs those that
don't).

To run it again: `uv run --project bench python bench/reads.py` for L2, and the same with
`RIPRESA_BENCH_SQL_DIR` at a `git archive` of ca4dd108's `sql/ripresa` for L1; `RIPRESA_BENCH_ADMIN_URL`
names the server and `pgbench` must be on PATH (or `RIPRESA_BENCH_PGBENCH`).
