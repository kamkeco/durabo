# Same-server SQL drains

Run from the repository root against an isolated PostgreSQL server with durable commits
([setup](../README.md#setup)). The harness never fetches sources. The smoke run works
offline with Durabo and the bundled pgtask schema once dependencies are installed.

```sh
uv run --frozen --project bench python bench/compare/drain.py --smoke

# Add Absurd for the full reference comparison. Git ignores bench/compare/src/.
git clone --no-checkout https://github.com/earendil-works/absurd.git bench/compare/src/absurd
git -C bench/compare/src/absurd checkout --detach 3cfc64f10b0bef7ff159ec4e01a4ae76424c8d05
uv run --frozen --project bench python bench/compare/drain.py --tasks 5000 --require-all
```

The installer reads `sql/absurd.sql` directly from the pinned Git commit above.
The [pgtask 0.4.0 schema](schema/pgtask-0.4.0-schema.sql) is a PostgreSQL 16.15 dump
of the migrations from `Kludex/pgtask` at `4de9289baf620b995650d2713374edc6c7265079`
([upstream MIT licence](https://github.com/Kludex/pgtask/blob/4de9289baf620b995650d2713374edc6c7265079/LICENSE)).
The installer verifies its SHA-256 (`57332a8d8ff48bdb4488ea34a62f64368fddbad45025b4087643d3485f69d843`),
omits psql's restrict commands and leaves ownership with the installer.
Without the Absurd checkout a local run records `unavailable` and still exercises both
other engines. The reference run requires all three.
A failed installation or incomplete drain always fails the run.

Each of the six raw SQL workloads starts with an empty database for each engine on
the same server, one at a time under the shared bench lock.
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
Durabo and Absurd read the task's checkpoint list once. The pgtask probe reads each
step individually. Each write and completion commits separately. No experimental indexes,
claim rewrites, SDK workers or notification switches are applied. Compare only rows from
the same run. The JSON includes the pins, server settings, hardware and engine hash.
