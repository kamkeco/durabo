# Durabo: instructions for agents

Durabo (formerly the working name Ripresa) is an open-source durable-execution library on Postgres, a DBOS/Absurd competitor that Duy is building as a personal project. It has nothing to do with his employer. Never bring employer code, data, credentials or internal names into this repo.

## Where things stand

- Development started on 2026-10-28. The plan for 1.0.0 is in `epics/`, starting at `epics/README.md`. `epics/STATUS.md` shows which epics are in progress, on which branch.
- [`.ael/`](.ael/README.md) describes the architecture, behavior, invariants and design decisions. Start with `ael map --no-daemon`, then run `ael contract --no-daemon <file>` before editing. For SQL, also look up the file's bindings in `.ael/*.k`.
- `docs/design/core-contract.md` is the contract between the SQL engine and the SDKs: task states, fencing, the value profile and the `durabo_v1` functions. Read it before touching `sql/` or an SDK.
- `HANDOFF.md` covers how the project started, what the research found and the decisions so far.
- `research/` holds the 2026-10-28 deep dives and their evidence: `opus-report.md` (the engine, with benchmarks), `astra-report.md` (SDKs, developer experience, market and open-source strategy) and `pgtask-report.md` (pgtask run through the same failure scenarios). `research/README.md` explains the layout. Its probe scripts are a good source of e2e scenarios.

## Layout

| Path | What |
|---|---|
| `sql/durabo/` | The engine: `NNN_area.sql` files applied in lexical order. The contract assigns the number ranges |
| `sdk/python/` | The Python SDK (E12), plain Python on psycopg 3, managed with uv |
| `sdk/typescript/` | The TypeScript SDK (E13) |
| `e2e/` | The only test suite, on the e2e framework |
| `docs/` | `design/` (the contract), `spec/` (E02), and later the user documentation (E21) |
| `specs/`, `adr/` | TLA+ models and architecture decisions (E02) |
| `scripts/` | `dev-postgres.sh` starts the shared test database; `e2e.sh` runs the suite |

## Testing

- **No unit tests.** Duy decided on 2026-10-28 to iterate fast and test end to end only, with the e2e framework (https://e2e.tester.army, npm package `e2e`). Don't add pytest, vitest, pgTAP or any other test runner, and don't write tests of internal functions.
- **Every behaviour that matters gets an e2e scenario** in `e2e/tests/<area>/*.e2e.ts` before it's called done, ideally with a fault injected: a killed or paused worker, a lost connection, a forced race. The research probes (`research/pgtask/p*.py`, `research/opus/bench/e*.py`) show the scenarios that broke Absurd and pgtask.
- **Run it** with `scripts/e2e.sh` (everything), `scripts/e2e.sh tests/engine` (one directory) or `scripts/e2e.sh --grep "<title>"`. The script switches to Node 24 and starts `durabo-dev-pg` (PostgreSQL 17 on 127.0.0.1:55440), which every worktree shares.
- **Write tests like users use Durabo:** drive it through `durabo_v1` functions or an SDK. Reading internal tables to assert is fine. Import `test` and `expect` from `e2e/fixtures/index.ts`; the `db` fixture gives each test a fresh database cloned from a template with `sql/durabo` installed. Put reusable helpers in `e2e/support/` or new fixtures in `e2e/fixtures/`.
- **No model calls.** Don't use `agent.*` steps: they need a model and an API key.
- `cd e2e && npm run typecheck` checks the test code.

## Working in parallel

- Each workstream has its own git worktree on its own branch (`ws/<name>`) and one agent. Work only inside your worktree: never edit the main checkout or another worktree.
- Commit early and often on your branch, as conventional commits with a DCO sign-off (`git commit -s`). Never commit to `main`, merge or rebase other branches, push, or add remotes. The coordinator merges into `main` after review.
- Stay in the areas your task assigns. If you must change something another stream owns, make the smallest change and say so in the commit message and your final report.
- Keep `docs/design/core-contract.md` true: changing a public function, a state or a rule changes the contract in the same commit.
- Keep the relevant `.ael/` modules in sync with the implementation. Run `ael check --no-daemon` before finishing. Review drift before updating `.ael/ael.lock` with `ael lock --no-daemon`.
- Python: `uv` with Python 3.13 (`uv run`, `uv add`). Node: 24 (`nvm use 24`); the scripts switch automatically.

## Rules

- Cite claims about Absurd, DBOS or pgtask as `file:line` at the pinned commits in `research/README.md`, or as a measured result we can re-run.
- Correctness comes first. Follow the design rules in `epics/README.md`: the state machine lives in SQL, whatever the engine accepts every worker can process, one bad row never blocks another, cost follows the work, the database clock is the only clock, and no failure is silent.
- Nothing that recovery, correctness or safe upgrades depend on may ever sit behind a paid tier. That promise is the reason the project exists.
- Licence: Apache-2.0 with a DCO, no CLA.
- Ask Duy before anything public or paid: pushing, creating GitHub repos or orgs, publishing packages, registering names or domains, signing up for services, opening issues or PRs on other projects, or contacting maintainers.
- `research/` and `HANDOFF.md` are private working material. Don't publish them as they are.
- Conventional commits. Workstream agents commit only on their own branch; only the coordinator commits to `main`.
