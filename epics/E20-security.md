# E20 · Security

**Size:** M · **Wave:** 2 · **Depends on:** [E03](E03-task-lifecycle-and-fenced-leases.md)

## Goal

Least privilege by default: each component gets only the database rights it needs, administrative actions are authenticated and audited, and nothing leaks payloads by accident.

## Why

- Absurd's CLI once had a SQL injection (#68, since fixed), and its UI changes data without authentication ([Opus report](../research/opus-report.md), §c; [Astra report](../research/astra-report.md), §3).
- pgtask's role model is worth matching: producer, worker, observer and administrator roles that reach the data only through `SECURITY DEFINER` functions and security-barrier views ([pgtask README](../research/opus/pgtask-README.md)).

## Scope

- **Roles:**
  - owner, for migrations;
  - producer: enqueue, send and read results;
  - worker: claim, the lease-owned transitions, and `tick`;
  - observer: read-only views;
  - administrator: cancel, retry and configure.

  `configure_grants` maps them onto the deployment's own roles.
- **Clients never touch tables:** `SECURITY DEFINER` functions with a fixed `search_path`, `PUBLIC` revoked, and security-barrier views for reading.
- **No dynamic SQL** built from user input anywhere, and identifiers are never interpolated.
- **No payloads** in notifications, logs or telemetry by default, with hooks for redaction.
- **An encryption hook:** SDK codecs can encrypt payloads, results and checkpoints end to end, with key rotation.
- **Authentication** for remote use of the CLI, and of the UI in 1.1 (OIDC and static tokens), and an audit log of administrative actions that records who acted.
- **A threat model and a security review** before 1.0, on top of the supply-chain work in [E01](E01-project-foundation.md). An external review costs money, so that part waits for Duy.

## Not in this epic

- Tenant isolation with row-level security, a 1.x candidate.

## Done when

- [x] An access-matrix test proves each role can do exactly what it should and nothing more.
- [x] A static check fails CI if any function builds dynamic SQL from its parameters.
- [ ] The threat model is written, and every finding from the security review is fixed or accepted in writing.
- [x] A test runs a workload with a canary value in every payload, and finds it in no notification, log line or span.
