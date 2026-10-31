# E21 · Documentation and examples

**Size:** L · **Wave:** 1–3 · **Depends on:** runs alongside every epic

## Goal

Documentation that teaches the failure model before the happy path, and links every guarantee to the test that proves it. It gets a new user from installing Ripresa to watching a crashed workflow recover in ten minutes.

## Why

- Absurd's docs and code disagree: `maxDelay` is documented as time without a checkpoint, but means time before the first start. Its UI is documented as read-only when it isn't ([Opus report](../research/opus-report.md), §b; [Astra report](../research/astra-report.md), §3).
- Astra's advice: teach crash windows and deployment compatibility before showing off the payment example ([Astra report](../research/astra-report.md), §5 item 14).

## Scope

- **A documentation site** with tutorials for Python (TypeScript's come with 1.1), concepts, how-to guides, API references generated from the code, and the SQL protocol reference.
- **A failure-model page:** every guarantee and every non-guarantee, with measured behaviour and a link to the workbench test that proves it.
- **Guides:**
  - transactional outbox, approval with a timeout, fan-out and fan-in, and sagas with compensation;
  - scheduled jobs, rate-limited API calls, an AI agent loop, and idempotent external calls;
  - changing workflow code, and testing workflows.
- **Operations:**
  - deployment: Kubernetes, containers, and caveats for serverless;
  - a matrix of PostgreSQL providers and poolers, tuning, and the performance envelope;
  - upgrades and retention;
  - incident runbooks for stuck tasks, quarantine, lease storms, bloat and listener problems.
- **Migration guides from Absurd and DBOS,** by routing new work to Ripresa rather than moving live workflows.
- **Executable samples:** every code sample runs in CI.

## Done when

- [ ] Every code sample in the docs is tested in CI.
- [ ] Every guarantee on the failure-model page links to a passing test.
- [ ] Someone outside the project goes from installing Ripresa to watching a killed worker's workflow finish on another worker in under ten minutes, following the quickstart alone.
- [ ] The Absurd and DBOS migration guides are each validated by moving one example application.
