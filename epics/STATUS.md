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
| Engine core | `ws/engine-core` | E03, with a basic claim and `tick` that E04 and E05 replace | building (second attempt) |
| Python SDK | `ws/python-sdk` | E12, first slice: client, worker, leases, steps and sleep | building (second attempt) |
| Specification | `ws/spec` | E02 | building (second attempt) |
| Foundation | `ws/foundation` | E01 | built (14 commits); in review by Astra |
| Workbench | `ws/workbench` | E15, first slice: process, network, race and invariant fixtures | building |

## Incidents

- **2026-10-28, first launch:** four of the five builders failed after about 30 minutes without writing anything, each with "Failed after 4 attempts. Last error: The operation timed out." Background agents sent non-streaming requests, so a long max-effort turn showed no output until it finished and was cut off. Fix: helper streaming turned on for the `subscriptions` provider (Empryo setting `subagentStreamProviders`, global). The four were relaunched with instructions to write early and in small edits.

## Next

- **Round 2**, once the engine core is merged: E04 constant-cost claims, E05 maintenance, E06 waits and child workflows, E07 push wake-ups, and the rest of E12.
- **Round 3:** E08 transactional steps, E14 conformance suite, E16 benchmarks, and the documentation skeleton (E21).
