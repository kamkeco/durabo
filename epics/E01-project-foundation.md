# E01 · Project foundation

**Size:** M · **Wave:** 1 · **Depends on:** nothing

## Goal

An open-source project that's ready for outside contributors and users from its first public commit: the licence, contribution rules, the governance pledge, CI across every supported PostgreSQL version, and a release process that produces signed, reproducible packages.

## Why

- The project exists because DBOS put cross-executor recovery, auto-upgrade and sharding behind a paid tier. The promise that correctness stays free has to be written down before anyone relies on it ([HANDOFF](../HANDOFF.md#licence-governance-and-money)).
- Absurd's pull-request template gives its company the right to choose the licence terms of contributions ([Opus report](../research/opus-report.md), §b). Ripresa asks for a DCO sign-off and nothing more.
- Maintainer concentration and AI-generated contribution noise are named risks: 285 of Absurd's 313 commits come from one person, and Absurd now requires contributors to disclose AI use ([Opus report](../research/opus-report.md), §b and §d).

## Scope

- A monorepo: `sql/` (the engine), `sdk/python/`, `sdk/typescript/`, `conformance/`, `workbench/`, `bench/`, `tools/` (CLI and UI), `specs/` (TLA+), `adr/` and `docs/`.
- `LICENSE` (Apache-2.0) and `NOTICE`, a DCO sign-off checked in CI, and no CLA.
- `GOVERNANCE.md`:
  - the list of what will never be paid for: recovery, including from other workers; leases and fencing; retries, timeouts and cancellation; flow control; versioning and upgrade safety; migrations and retention; OpenTelemetry, metrics, the CLI and the UI; and sharding primitives;
  - how decisions are made, and how maintainers are added.
- `CONTRIBUTING.md` with a policy for AI-assisted contributions, `SECURITY.md` with private reporting, and a code of conduct.
- A versioning policy:
  - what semantic versioning covers: the SQL API, the SDK APIs, the CLI, metric and span names, and configuration;
  - how long old minor versions get fixes, and how deprecations work;
  - one version number shared by the engine, the SDKs and the tools, so "Ripresa 1.4" means one thing.
- CI: lint and test the SQL, Python and TypeScript, against every PostgreSQL major version still supported upstream, and behind PgBouncer.
- Release engineering: signed artifacts (Sigstore), SBOMs and build provenance for PyPI, npm and the tools' container image, plus a changelog.
- A smoke test on managed PostgreSQL services (RDS, Cloud SQL, Neon and Supabase) before each release. The accounts cost money, so that part waits for Duy.

## Not in this epic

- Choosing and reserving the name, packages, GitHub organisation and domain. They're public and some cost money, so they wait for Duy (HANDOFF open decision 1).

## Done when

- [ ] A fresh clone builds, lints and tests every component with one command.
- [ ] CI runs on every supported PostgreSQL major version, and behind PgBouncer, and blocks merges on failure.
- [ ] A dry-run release produces signed, reproducible PyPI and npm packages and the tools image, with SBOMs and provenance, without publishing anything.
- [ ] `GOVERNANCE.md`, `CONTRIBUTING.md`, `SECURITY.md`, the code of conduct and the versioning policy are written and approved by Duy.
- [ ] CI rejects commits without a DCO sign-off.
