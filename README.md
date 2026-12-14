# Durabo

Durable execution on plain PostgreSQL. Workflows survive crashes, wait for days without holding a worker, and recover on any worker, with no coordinator service to run. Everything correctness depends on stays free.

> **Status: pre-alpha.** Nothing has been released. The engine and the SDKs are being written now, and every interface can still change, so don't run it in production yet.

**Durabo** is the project's name (formerly **Ripresa**). The canonical repository is
[github.com/kamkeco/durabo](https://github.com/kamkeco/durabo).

The pre-alpha SDK imports, CLI command, SQL schemas and environment variables still use
`ripresa` / `RIPRESA_*`. Their coordinated rename is separate from this branding change; do
not replace persisted protocol names or rewrite migration checksums by hand. See
`BACKUP_RESTORE.md` before restoring development work on another machine.

## What Durabo will be

- **Durable workflows as ordinary code.** Python and TypeScript functions whose steps are checkpointed in PostgreSQL. When a worker dies, any other worker resumes its workflows from the last completed step, and a worker that has lost its lease can't change anything.
- **Waits that don't hold a worker.** A workflow can sleep for days while its worker gets on with other work.
- **The database is the coordinator.** The state machine lives in versioned SQL functions (`ripresa_v1`), so an SDK in any language can run complete workers, and there's no extra service to deploy.
- **Plain PostgreSQL.** Every major version still supported upstream, managed services included, with no extensions.
- **Correctness is never paid for.** Recovery, leases and fencing, retries, timeouts, cancellation, upgrades and observability stay open source. [GOVERNANCE.md](GOVERNANCE.md) makes that a promise.
- **Proven guarantees.** Each guarantee names the TLA+ spec and the fault-injection test that prove it, and all of them run before every release.
- **Stable interfaces.** From 1.0.0, the SQL API, the SDKs, the CLI, and metric and span names follow semantic versioning, as [docs/versioning.md](docs/versioning.md) describes.

## Design rules

1. **The database is the coordinator, and the state machine lives in SQL.** SDKs run user code and call versioned SQL functions.
2. **Whatever the engine accepts, every worker can process.** Values and settings are validated and bounded when they're written.
3. **One bad row never blocks another.** Maintenance runs off the claim path, one row at a time, and anything that can't be processed is quarantined where an operator can see it.
4. **Cost follows the work, not the backlog or the history.** Claims, wake-ups, metrics and retention cost the same with a million tasks waiting.
5. **The database clock is the only clock.** A worker's clock never decides when a sleep ends or a lease expires.
6. **Never silent.** Every failure is logged, counted and explainable.
7. **Nothing correctness depends on is ever paid for.**

## Layout

| Path | What |
|---|---|
| `sql/ripresa/` | The engine: SQL files applied in lexical order |
| `sdk/python/` | The Python SDK, on psycopg 3 |
| `sdk/typescript/` | The TypeScript SDK |
| `e2e/` | The test suite: end-to-end scenarios on the [e2e framework](https://e2e.tester.army) |
| `conformance/` | Scenarios every SDK must pass |
| `bench/` | Benchmarks behind the performance envelope |
| `tools/` | The CLI and the UI |
| [`.ael/`](.ael/README.md) | Machine-checked architecture, behavior, invariants and design decisions |
| `docs/` | Documentation, starting with the [contract between the engine and the SDKs](docs/design/core-contract.md) |
| `specs/`, `adr/` | TLA+ models and architecture decision records |
| `scripts/` | `check.sh`, `lint.sh`, `e2e.sh`, `dev-postgres.sh` and `install-hooks.sh` |
| `.github/` | CI and the release dry run |

Some of these directories don't exist yet. They appear as the work lands.

## Running the tests

Ripresa has no unit tests. Every test is an end-to-end scenario that drives the engine through its SQL API or an SDK against a real PostgreSQL, often with a worker killed or paused on purpose.

You need Docker, Node.js 24 (the scripts switch to it through [nvm](https://github.com/nvm-sh/nvm) when it's installed), [uv](https://docs.astral.sh/uv/) for the Python SDK, and [ShellCheck](https://www.shellcheck.net).

```sh
scripts/check.sh                 # lint, build and test everything, as CI does
scripts/e2e.sh                   # only the e2e suite
scripts/e2e.sh tests/engine      # one directory
scripts/e2e.sh --grep "fenced"   # tests whose title matches
```

The suite starts a disposable PostgreSQL 17 container, `ripresa-dev-pg` on 127.0.0.1:55440, and gives each test a database of its own. To use another server, set `RIPRESA_TEST_ADMIN_URL` to a connection string for a role that can create databases. CI runs the suite on every PostgreSQL major version still supported upstream, 14 to 18 today.

## Contributing

[CONTRIBUTING.md](CONTRIBUTING.md) covers the DCO sign-off (there's no CLA), commit messages, the testing policy and the rules for AI-assisted contributions. Please follow the [code of conduct](CODE_OF_CONDUCT.md), and report security problems privately, as [SECURITY.md](SECURITY.md) describes.

## Licence

[Apache-2.0](LICENSE).
