# Specification (epic E02)

What Ripresa guarantees, written down before and beside the engine. The normative source for the API is the core contract ([`docs/design/core-contract.md`](../design/core-contract.md), as it stands on `main`, where the engine core is merged); these documents expand it and never override it. They are the reviewed core specification for E03; what they say for E06 (waits, children), E07 (notifications) and E09 (flow control) is **provisional** until those epics land and revalidate it, and is marked so.

| Document | What it holds |
|---|---|
| [state-machine.md](state-machine.md) | every task and attempt state and transition (T01–T22), with actor, preconditions and effects; the fence; pending cancellation; counters |
| [invariants.md](invariants.md) | the invariants I1–I8 and the state predicates S1–S6, each as a statement and, where possible, a SQL query returning the violating rows |
| [invariant-catalog.ts](invariant-catalog.ts) | the same queries in the shape of the workbench's `invariants` fixture, validated against the engine; a drop-in for `e2e/support/invariant-catalog.ts` |
| [failure-model.md](failure-model.md) | what crashes, lost leases, partitions, lost notifications, clock jumps, failovers and pooler restarts do to each guarantee |
| [sql-protocol.md](sql-protocol.md) | the `ripresa_v1` protocol as a reference: functions, arguments, results, statuses, SQLSTATEs, value profile |
| [traceability.md](traceability.md) | each guarantee mapped to its spec section, TLA+ properties and what each model assumes, broken variant, catalog check, workbench test and conformance scenario; which rows are provisional, and what CI doesn't check |
| [research-faults.md](research-faults.md) | every fault the research reproduced in pgtask and Absurd, each with the Ripresa tests that show Ripresa doesn't have it (E15); `e2e/tests/docs/research-faults.e2e.ts` checks every link |
| [open-issues.md](open-issues.md) | gaps and flaws found in the contract, with proposals and their status |
| [runner-guide.md](runner-guide.md) | how an SDK author writes a conformance runner (E14): the SQL runner as the example, the Python runner as the worked case, and what a runner must never do on the SDK's behalf |

The TLA+ models are in [`specs/`](../../specs/) (run `scripts/check-tla.sh`), and the founding decisions in [`adr/`](../../adr/).
