# E14 · Conformance suite

**Size:** M · **Wave:** 1–2 · **Depends on:** [E02](E02-specification.md), [E12](E12-python-sdk.md)

## Goal

A suite of scenarios, independent of any language, that every SDK must pass with identical results. Behaviour is defined once, and adding an SDK doesn't mean working out the semantics again.

## Why

- A shared engine still leaves room for SDKs to disagree on zero values, timeouts, step identities or what they can decode. A producer in one language may enqueue work for a worker in another.
- Comparing the recorded calls as well as the outcome catches differences that surface only after a retry or replay.

## Scope

- **A scenario format:** a workflow described as data (steps, waits, spawns, faults to inject, and the expected history and outcome). Each SDK provides a small runner that maps it onto its API.
- **Golden traces:** the exact sequence of SQL protocol calls and the history each scenario produces, compared across SDKs.
- **Coverage:** every guarantee in the [E02](E02-specification.md) traceability table, plus:
  - codec round trips: Unicode, large integers, nesting at the depth limit, null versus absent, and timestamps;
  - timeout edge cases: zero, negative, NaN, infinite and huge;
  - retries and non-retryable errors, cancellation, shutdown, reconnection and slot refill;
  - nondeterminism, patches, transactional steps and poll-only mode.
- **A runner that drives the SQL functions directly,** as the reference for SDK authors.
- **Packaged** so others can run it against their own SDK.

## Done when

- [x] Every guarantee in the traceability table names at least one scenario.
- [x] Python passes every scenario with the golden traces. TypeScript, whose runner already exists, joins in 1.1 with [E13](E13-typescript-sdk.md).
- [x] Adding a scenario needs no SDK code beyond what the runners already map.
- [x] A guide for SDK authors explains how to write a runner, using the SQL runner as its example.
