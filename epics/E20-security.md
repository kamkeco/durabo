# E20 · Security

**Size:** M · **Wave:** 2 · **Depends on:** [E03](E03-task-lifecycle-and-fenced-leases.md)

## Goal

Least privilege by default: each component gets only the database rights it needs, administrative actions are authenticated and audited, and nothing leaks payloads by accident.

## Why

- A producer needs to submit work without gaining permission to claim tasks. An observer needs to diagnose a stalled task without gaining permission to retry it.
- Even a correctly authorised operation can copy sensitive data into a notification, error or trace. Exercise those paths with a recognisable canary.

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
- **Authentication** through the PostgreSQL login for the CLI, with the acting user recorded in the audit log. Remote authentication for the web UI (OIDC and static tokens) comes in 1.1.
- **The 1.0 security review** complements [E01](E01-project-foundation.md)'s supply-chain checks. The maintainer reviews the [threat model](../docs/security/threat-model.md), runs the full [security test matrix](../e2e/tests/security/) and [static SQL checks](../scripts/check-sql.sh), and checks for leaks using [engine](../e2e/tests/security/canary.e2e.ts) and [Python SDK](../e2e/tests/sdk-python/canary.e2e.ts) canaries. No paid external audit is required.
- **Disclosure.** Publish the process for private reporting and coordinated disclosure in [`SECURITY.md`](../SECURITY.md).

## Not in this epic

- Tenant isolation with row-level security, a 1.x candidate.

## Done when

- [x] An access-matrix test proves each role can do exactly what it should and nothing more.
- [x] A static check fails CI if any function builds dynamic SQL from its parameters.
- [ ] The maintainer has reviewed the threat model, all security checks pass, every finding is fixed or accepted in writing, and the disclosure process is public.
- [x] A test runs a workload with a canary value in every payload, and finds it in no notification, log line or span.
