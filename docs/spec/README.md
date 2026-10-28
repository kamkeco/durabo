# Specification (epic E02)

What Ripresa guarantees, written down before and beside the engine. The normative source for the API is the core contract ([`docs/design/core-contract.md`](../design/core-contract.md), as revised on `ws/engine-core` at 93add9e); these documents expand it and never override it.

| Document | What it holds |
|---|---|
| [state-machine.md](state-machine.md) | every task and attempt state and transition (T01–T22), with actor, preconditions and effects; the fence; pending cancellation; counters |
| [invariants.md](invariants.md) | the invariants I1–I8 and the state predicates S1–S6, each as a statement and, where possible, a SQL query returning the violating rows |
| [invariant-catalog.ts](invariant-catalog.ts) | the same queries in the shape of the workbench's `invariants` fixture, validated against the engine; a drop-in for `e2e/support/invariant-catalog.ts` |
| [failure-model.md](failure-model.md) | what crashes, lost leases, partitions, lost notifications, clock jumps, failovers and pooler restarts do to each guarantee |
| [sql-protocol.md](sql-protocol.md) | the `ripresa_v1` protocol as a reference: functions, arguments, results, statuses, SQLSTATEs, value profile |
| [traceability.md](traceability.md) | each guarantee mapped to its spec section, TLA+ properties, catalog check, workbench test and conformance scenario |
| [open-issues.md](open-issues.md) | gaps and flaws found in the contract, with proposals and their status |

The TLA+ models are in [`specs/`](../../specs/) (run `scripts/check-tla.sh`), and the founding decisions in [`adr/`](../../adr/).
