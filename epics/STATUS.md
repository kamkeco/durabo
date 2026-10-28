# Status

Kept by the coordinator on `main`; workstream agents don't edit it. Last update: 2026-10-28.

## How the team works

- **Coordinator:** the main Forge tab (Claude Opus 5.5). It splits the epics into workstreams, gives each its own git worktree and branch, keeps `main` green, and merges reviewed branches.
- **Builders:** one Claude Opus 5.5 agent at max effort per workstream, working only in its worktree on branch `ws/<name>`.
- **Reviewer:** GPT-6 Astra at max effort reviews each finished branch against its epic, [the contract](../docs/design/core-contract.md) and the design rules. Findings go back to a builder. A branch merges once the review passes and `scripts/e2e.sh` is green on the merged result.
- **Tests:** end to end only, on the e2e framework. No unit tests.

## Workstreams

| Workstream | Branch | Epics | State |
|---|---|---|---|
| Engine core | `ws/engine-core` | E03, with a basic claim and `tick` that E04 and E05 replace | building |
| Python SDK | `ws/python-sdk` | E12, first slice: client, worker, leases, steps and sleep | building |
| Specification | `ws/spec` | E02 | building |
| Foundation | `ws/foundation` | E01 | building |
| Workbench | `ws/workbench` | E15, first slice: process, network, race and invariant fixtures | building |

## Next

- **Round 2**, once the engine core is merged: E04 constant-cost claims, E05 maintenance, E06 waits and child workflows, E07 push wake-ups, and the rest of E12.
- **Round 3:** E08 transactional steps, E14 conformance suite, E16 benchmarks, and the documentation skeleton (E21).
