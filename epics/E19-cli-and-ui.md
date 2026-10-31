# E19 · CLI and web UI

**Size:** L · **Wave:** 3 · **Depends on:** [E17](E17-schema-upgrades-and-retention.md), [E18](E18-observability.md), [E20](E20-security.md)

**The web UI moved to 1.1** (Duy, 2026-10-31). 1.0.0 ships the CLI. The UI pages, the `ui` command and the UI's safe defaults come in 1.1, and in 1.0 the walkthrough below uses the CLI.

## Goal

Run Ripresa without writing SQL: a CLI for migrations, diagnosis and administration, and a web UI for seeing and acting on workflows. Both are open source and free.

## Why

- The CLI and a basic UI are on the list of things that will never be paid for, and DBOS's UI is commercial ([HANDOFF](../HANDOFF.md#licence-governance-and-money)).
- Absurd's Habitat UI is genuinely useful, but unauthenticated ([Astra report](../research/astra-report.md), §3):
  - its retry endpoint changes data without authentication;
  - it listens on all interfaces by default;
  - its docs call it read-only.
- Absurd's CLI failed with a raw traceback when `psql` was missing.

## Scope

- **Language and packaging:** TypeScript, sharing the protocol client with the TypeScript SDK, compiled to a single executable. It's published on npm and as a container image, and wrapped in a PyPI wheel so Python users can `pip install` it.
- **CLI commands:**
  - `migrate`, with a dry run;
  - `doctor`, which checks the PostgreSQL version, privileges, schema version, pooler mode, whether LISTEN works, worker health, retention settings, stranded versions and quarantined tasks;
  - `status`, `queues`, `schedules` and `workers`;
  - `tasks`: list, search by idempotency key, inspect, explain, and cancel, retry or rerun, one at a time or by filter;
  - `versions`, for the inventory and draining, and `export`, which writes recorded histories for each SDK's replay ([E11](E11-changing-workflow-code.md): replay runs the application's own handler code, so it lives in each SDK, not in the CLI);
  - `ui`.
- **UI pages:**
  - an overview of queues, throughput, backlog, failures and quarantine;
  - a filterable task list;
  - a task page with a timeline of attempts, steps and waits, inputs and outputs (redacted by default), the child tree, `explain()`, and trace links;
  - schedules, workers and versions, and flow-control keys;
  - administrative actions, with confirmation.
- **Safe defaults:** the UI listens on localhost only, and is read-only unless administrative mode is turned on with authentication ([E20](E20-security.md)). Every administrative action is audited.
- **Every list** is paginated and backed by an index.

## Done when

- [ ] `doctor` diagnoses each problem in a seeded set of broken setups with a specific fix, and never prints a raw stack trace.
- [ ] Every administrative action from the CLI is audited with who did it. In 1.1 the same holds for the UI, and none of its actions is possible without authentication when it listens beyond localhost.
- [ ] (1.1) UI pages load in under 500 ms with 10M tasks in history.
- [ ] In a walkthrough, an operator finds a stuck task, sees why it's stuck, and resumes or cancels it, using only the CLI in 1.0, and using only the UI in 1.1.

## Open questions

- TypeScript for the CLI and UI is an assumption. It reuses the TypeScript SDK's protocol client, and adds no language beyond SQL, Python and TypeScript. A Go binary, as Temporal, Hatchet and River ship, is the main alternative.
