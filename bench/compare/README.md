# Same-server SQL drains

Run from the repository root against an isolated PostgreSQL server with durable commits.
The harness never fetches sources. The research checkout is ignored by Git.

```sh
# Prepare the pinned checkout once on a connected machine if needed.
sh research/fetch-sources.sh
uv run --frozen --project bench python bench/compare/drain.py --smoke
uv run --frozen --project bench python bench/compare/drain.py --tasks 5000 --require-all
```

The [research pins](../../research/README.md) select the Absurd SQL blob at
`3cfc64f10b0bef7ff159ec4e01a4ae76424c8d05:sql/absurd.sql` and pgtask at
`4de9289baf620b995650d2713374edc6c7265079`. The latter uses the checked-in schema
dump from that study. The installer checks its SHA-256, omits psql's restrict commands
and leaves ownership with the installer. Without the Absurd checkout a local run records
`unavailable` and still exercises both other engines. The reference run requires all three.
A failed installation or incomplete drain always fails the run.

The shape matrix is the raw SQL loop in `research/pgtask/p2_throughput.py:27-57,177-182`
and `research/opus/bench/e5_throughput.py:14-34,66-71`. Each shape starts with an empty
database for each engine on the same server, one at a time under the shared bench lock.
Eight sessions enqueue the same indexed JSON payloads before timing. All worker processes
connect before a barrier. Wall time runs from the first worker leaving the barrier through
the last worker's third consecutive empty claim, including two 10 ms waits. Each worker has
its own autocommit connection and a 60 s lease. Every shape checks both worker counts and
the database's terminal counts. The smoke run uses 40 tasks, the full run 5,000.

| checkpoints per task | workers | claim batch |
|---:|---:|---:|
| 0 | 1, 8, 32 | 1 |
| 0 | 8 | 10 |
| 3 | 8, 32 | 1 |

The checkpoint shapes use each engine's replay read before writing the same three values.
Ripresa and Absurd read the task's checkpoint list once. The pgtask probe reads each
step individually. Each write and completion commits separately. No experimental indexes,
claim rewrites, SDK workers or notification switches are applied. Compare only rows from
the same run. The JSON includes the pins, server settings, hardware and engine hash.
