# E01 · Project foundation

**Size:** M · **Wave:** 1 · **Depends on:** nothing

## Goal

An open-source project that's ready for outside contributors and users from its first public commit: the licence, contribution rules, the governance pledge, CI across every supported PostgreSQL version, and a release process that produces signed, reproducible packages.

## Why

- Users need to know which guarantees will remain free before they entrust workflows to Durabo. The [governance pledge](../GOVERNANCE.md) covers recovery, correctness and safe upgrades.
- A contributor should be able to reproduce CI locally, sign off a change under the DCO and see how the maintainer decides whether to merge it.

## Scope

- One repository for the engine, SDKs, CLI, conformance suite, e2e workbench, benchmarks, specifications and documentation.
- `LICENSE` (Apache-2.0) and `NOTICE`, a DCO sign-off checked in CI, and no CLA.
- `GOVERNANCE.md`:
  - the list of what will never be paid for: recovery, including from other workers; leases and fencing; retries, timeouts and cancellation; flow control; versioning and upgrade safety; migrations and retention; OpenTelemetry, metrics, the CLI and the UI; and sharding primitives;
  - how Duy Nguyen (`@duykamke`), the sole maintainer, makes decisions. Anyone can suggest candidates. With the candidate’s private consent, a maintainer opens a nomination pull request for at least seven days of public comment.
- `CONTRIBUTING.md` with a policy for AI-assisted contributions, `SECURITY.md` with private reporting, and a code of conduct.
- A versioning policy:
  - what semantic versioning covers: the SQL API, the SDK APIs, the CLI, metric and span names, and configuration;
  - how long old minor versions get fixes, and how deprecations work;
  - one version number shared by the engine, the SDKs and the tools, so "Durabo 1.4" means one thing.
- CI: lint and test the SQL, Python and TypeScript, against every PostgreSQL major version still supported upstream, and behind PgBouncer.
- Release engineering: signed artifacts (Sigstore), SBOMs and build provenance for PyPI, npm and the tools' container image, plus a changelog.
- Use free public GitHub hosting, Actions and Pages, public GHCR, PyPI and npm packages, and Sigstore. Run large benchmarks on documented local or freely available hardware ([E16](E16-performance-envelope.md)).
- Test with local PostgreSQL and PgBouncer. Community reports from managed PostgreSQL installations are welcome. No managed database account is required for release.

## Not in this epic

- Registering names or accounts and publishing packages require Duy's approval. No custom domain is required.

## Done when

- [x] A fresh clone builds, lints and tests every component with one command.
- [ ] CI runs on every supported PostgreSQL major version, and behind PgBouncer, and blocks merges on failure.
- [ ] A dry-run release produces signed, reproducible PyPI and npm packages and the tools image, with SBOMs and provenance, without publishing anything.
- [x] `GOVERNANCE.md`, `CONTRIBUTING.md`, `SECURITY.md`, the code of conduct and the versioning policy are written and approved by Duy.
- [x] CI rejects commits without a DCO sign-off.
