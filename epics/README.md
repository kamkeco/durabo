# Durabo 1.0.0 epics

Durabo 1.0.0 ships the SQL engine, Python SDK and CLI. The [TypeScript SDK](E13-typescript-sdk.md), [web UI](E19-cli-and-ui.md) and [agent SDK integrations](E22-durable-ai-agents.md) are planned for 1.1. The TypeScript tests already run against the engine.

These epics define what must hold before recommending Durabo for production. The [core contract](../docs/design/core-contract.md) specifies the SQL and SDK guarantees. The [fault catalog](../docs/spec/research-faults.md) links failure scenarios to regression tests.

## What 1.0.0 promises

- **Correct recovery, for free.** Any worker recovers a dead worker's workflows, with no coordinator, and a worker that has lost its lease can't change anything. None of it is ever behind a paid tier.
- **Stable interfaces.** The SQL API (`durabo_v1`), the Python SDK, the CLI, and metric and span names follow semantic versioning. The TypeScript SDK joins them in 1.1. Releases in 1.x only add.
- **Online upgrades.** Every 1.x release upgrades from any earlier 1.x while workers keep running, and workers on different 1.x versions run side by side.
- **Proven guarantees.** Each guarantee in the failure model names the spec, the fault-injection test and the conformance scenario that prove it, and all of them run before every release.
- **A published performance envelope**, enforced in CI.
- **Plain PostgreSQL.** Every major version still supported upstream at release, managed services included, with no extensions.

## Design rules

1. **The database is the coordinator, and the state machine lives in SQL.** SDKs run user code and call versioned SQL functions, so an SDK in any language can run complete workers.
2. **Whatever the engine accepts, every worker can process.** Validate and bound values and settings when they are written.
3. **One bad row never blocks another.** Maintenance runs off the claim path. Quarantine rows that cannot be processed and make them visible to operators.
4. **Cost follows the work.** Claims, wake-ups, metrics and retention must stay bounded as the backlog and history grow.
5. **The database clock is the only clock.** A worker with a fast clock must never wake a task early.
6. **No failure is silent.** Every failure is logged, counted and explainable.
7. **Nothing correctness depends on is ever paid for.** The [governance pledge](../GOVERNANCE.md) also protects recovery and safe upgrades.

## Epics

| | Epic | Size | Depends on | Wave |
|---|---|---|---|---|
| [E01](E01-project-foundation.md) | Project foundation | M | | 1 |
| [E02](E02-specification.md) | Specification and failure model | L | | 1 |
| [E03](E03-task-lifecycle-and-fenced-leases.md) | Task lifecycle and fenced leases | L | E02 | 1 |
| [E04](E04-constant-cost-claims.md) | Constant-cost claims | L | E03 | 1 |
| [E05](E05-maintenance-off-the-hot-path.md) | Maintenance off the hot path | M | E03 | 1 |
| [E06](E06-durable-waits-and-child-workflows.md) | Durable waits and child workflows | L | E03, E05 | 1 |
| [E07](E07-push-wake-ups.md) | Push wake-ups | M | E03 | 1 |
| [E08](E08-transactional-steps.md) | Transactional steps and the outbox | M | E03, E06 | 1 |
| [E09](E09-flow-control.md) | Flow control | L | E04, E05 | 2 |
| [E10](E10-schedules.md) | Schedules | M | E05 | 2 |
| [E11](E11-changing-workflow-code.md) | Changing workflow code safely | L | E04, E12 | 2 |
| [E12](E12-python-sdk.md) | Python SDK | L | E03 | 1 |
| [E13](E13-typescript-sdk.md) | TypeScript SDK | L | E12, E14 | 1.1 |
| [E14](E14-conformance-suite.md) | Conformance suite | M | E02, E12 | 1–2 |
| [E15](E15-fault-injection-workbench.md) | Fault-injection workbench and testing kit | L | E03, E12 | 1 |
| [E16](E16-performance-envelope.md) | Performance envelope and benchmarks | M | E04, E07 | 1–3 |
| [E17](E17-schema-upgrades-and-retention.md) | Schema upgrades and retention | L | E03, E05 | 2 |
| [E18](E18-observability.md) | Observability | M | E03, E12 | 2 |
| [E19](E19-cli-and-ui.md) | CLI and web UI | L | E17, E18, E20 | 3 (the UI in 1.1) |
| [E20](E20-security.md) | Security | M | E03 | 2 |
| [E21](E21-documentation.md) | Documentation and examples | L | all | 1–3 |
| [E22](E22-durable-ai-agents.md) | Durable AI agents | M | E06, E09, E12 | 3 |

For one experienced engineer, S is days, M is weeks and L is a month or more. Together they come to roughly two to three person-years.

## Order

- **Wave 1, the engine and its proof:** E01–E08, E12 and E15, and the start of E14, E16 and E21. It ends in **0.1**, a private alpha with the Python SDK. The targets are claim p50 under 2 ms at 1M pending, no stale checkpoint commits under fault injection, recovery within the lease plus 1 s, and wake-up p99 under 20 ms.
- **Wave 2, production features:** E09, E10, E11, E17, E18 and E20, and the rest of E14. It ends in a beta with the Python SDK.
- **Wave 3, running and adopting it:** E19's CLI, E22, the public benchmark from E16 and the rest of E21. It ends in a release candidate.

## Design priorities by epic

| Recommendation | Epic |
|---|---|
| Fenced leases with automatic heartbeats | E03, E12, E13 |
| Claims that cost the same at any backlog, maintenance in `tick()` | E04, E05 |
| Recorded wait outcomes, mailboxes, suspending child waits | E06 |
| Push wake-ups with a safety poll | E07 |
| Transactional steps | E08 |
| Safety rails: typed policies, payload limits, uncatchable control flow, nondeterminism detection | E03, E11, E12, E13 |
| A failure-and-replay workbench, golden traces, retention and upgrades as safety features | E15, E14, E17 |
| Flow control in SQL | E09 |
| Cron with time zones and catch-up | E10 |
| Versioning and `patched()` | E11 |
| OpenTelemetry and an open UI | E18, E19 (the UI in 1.1) |
| A testing and simulation kit | E15 |
| Online migrations with partitioned history | E17 |
| Primitives for AI agents | E22 |
| Roles | E20 |
| A published scaling envelope | E16 |

The [conformance suite](E14-conformance-suite.md) lets authors of additional SDKs test workers against the same SQL protocol.

## Not in 1.0.0

- **SDKs beyond Python.** The TypeScript SDK (E13) comes in 1.1, and the conformance suite (E14) is how others get added in 1.x.
- **The web UI** (the UI half of E19) comes in 1.1. In 1.0 the CLI and the SQL operator reads cover the same reads and actions.
- **Broadcast events** that wake every task waiting on a name. Mailboxes addressed by task ID or idempotency key cover correlation.
- **Weighted fair scheduling** across keys, and debouncing or throttling enqueues.
- **Tenant isolation** with row-level security.
- **Sharding** with Citus or PgDog. No operation spans queues, so it stays possible.
- **Large payloads** in object storage. Payloads are capped; pass references.
- **A PostgreSQL extension**, workflows defined in SQL, or a visual builder.
- **A hosted service** or a fleet control plane.

## Release gate for 1.0.0

The release uses free public GitHub hosting, GitHub Actions and GitHub Pages, public GHCR, PyPI and npm packages, Sigstore signing and documented local or freely available hardware. No gate requires a paid account.

1. Every “Done when” item in the 1.0 scope is complete.
2. The interfaces are reviewed and marked stable: `durabo_v1`, the Python SDK's API, the CLI, and metric and span names.
3. The TLA+ models check clean, and a 24-hour randomised soak finds no invariant violations (E02, E15).
4. The Python SDK passes the full conformance suite (E14).
5. Measurements with [`bench/reference.py`](../bench/reference.py) on documented local or freely available hardware meet the [E16](E16-performance-envelope.md) targets. The evidence for the release SQL hash is committed and the envelope is published.
6. A mixed-version fleet upgrades from the last release candidate with no failed tasks (E17).
7. The maintainer has reviewed the [threat model](../docs/security/threat-model.md) and resolved findings as described in [E20](E20-security.md). The full [security test matrix](../e2e/tests/security/), [static SQL checks](../scripts/check-sql.sh) and engine and SDK canary leak checks pass. The public [`SECURITY.md`](../SECURITY.md) explains private reporting and coordinated disclosure.
8. The documentation is complete, with every sample tested (E21).
9. A public release candidate is available for community use and feedback. Reported correctness issues are resolved before 1.0. No private partner programme or minimum deployment period is required.
10. [`GOVERNANCE.md`](../GOVERNANCE.md) is published with Duy Nguyen (`@duykamke`) as sole maintainer. Future nominations are open to public comment. No additional maintainer is required for 1.0.
