# E14 · Conformance suite

**Size:** M · **Wave:** 1–2 · **Depends on:** [E02](E02-specification.md), [E12](E12-python-sdk.md)

## Goal

A suite of scenarios, independent of any language, that every SDK must pass with identical results. Behaviour is defined once, and adding an SDK doesn't mean working out the semantics again.

## Why

- A shared SQL engine doesn't give shared SDK behaviour by itself. Absurd's Python, TypeScript and Go SDKs differ on zero values, timeouts and step names ([Astra report](../research/astra-report.md), §2).
- pgtask's worst faults came from its entry points disagreeing about what's valid ([pgtask report §4](../research/pgtask-report.md#4-one-bad-value)).
- Golden traces that every SDK must pass were one of Astra's top proposals ([Astra report](../research/astra-report.md), §5 item 3).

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

- [ ] Every guarantee in the traceability table names at least one scenario.
- [ ] Python passes every scenario with the golden traces. TypeScript, whose runner already exists, joins in 1.1 with [E13](E13-typescript-sdk.md).
- [ ] Adding a scenario needs no SDK code beyond what the runners already map.
- [ ] A guide for SDK authors explains how to write a runner, using the SQL runner as its example.
