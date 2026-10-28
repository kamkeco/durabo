# Status

Kept by the coordinator on `main`; workstream agents don't edit it. Last update: 2026-10-28.

## How the team works

- **Coordinator:** the main Forge tab (Claude Opus 5.5). It splits the epics into workstreams, gives each its own git worktree and branch, keeps `main` green, and merges reviewed branches.
- **Builders:** one Claude Opus 5.5 agent at max effort per workstream, working only in its worktree on branch `ws/<name>`.
- **Reviewer:** GPT-6 Astra at max effort reviews each finished branch against its epic, [the contract](../docs/design/core-contract.md) and the design rules. Findings go back to a builder. A branch merges once the review passes and `scripts/e2e.sh` is green on the merged result.
- **Tests:** end to end only, on the e2e framework. No unit tests.

## Workstreams

| Workstream | Branch | Base | Epics | State |
|---|---|---|---|---|
| Foundation | `ws/foundation` | `main` | E01 | review found 4 blockers and 1 should-fix; being fixed |
| Engine core | `ws/engine-core` | `main` | E03, with a basic claim and `tick` that E04 and E05 replace | built (9 commits, 56 e2e tests); in review |
| Workbench | `ws/workbench` | `main` | E15, first slice: process, network, race, clock, ledger and invariant fixtures | built (17 commits, 57 harness tests); in review |
| Specification | `ws/spec` | `main` | E02 | built (15 commits; TLC finds no violation in 4 models and catches all 7 broken variants); in review |
| Python SDK | `ws/python-sdk` | `main` | E12, first slice: client, worker, leases, steps and sleep | built (28 SDK tests, 140 on the branch; merged the engine core and the workbench); in review |
| Hot path | `ws/hot-path` | `int/round1` | E04, E05 | building |
| Waits | `ws/waits` | `int/round1` | E06 | building |
| Notifications and security | `ws/notify-security` | `int/round1` | E07 (SQL side), E20 | building |
| TypeScript SDK | `ws/typescript-sdk` | `int/round1` | E13, first slice mirroring the Python one | building |
| Schedules | `ws/schedules` | `int/round1` | E10 | building |

`int/round1` is `main` plus `ws/engine-core` and `ws/workbench`, merged before their reviews finished (112 of 112 e2e tests pass on it), so round 2 didn't have to wait for the reviews. Review fixes reach the round-2 branches through `main`. File ranges keep the round-2 streams apart: the hot path owns `sql/ripresa/200–299` and `400–499`, waits `500–599`, notifications `600–699` and security `950–999`.

## Decisions taken by the coordinator

- `ripresa.fake_now` will be honoured only on installs marked as test installs (assigned to `ws/notify-security`); today any session can set it.
- Findings from the engine review in the claim or `tick` go to `ws/hot-path`, which is rewriting those files, rather than to a fixer on `ws/engine-core`.

## Incidents

- **2026-10-28, first launch:** four of the five builders failed after about 30 minutes without writing anything, each with "Failed after 4 attempts. Last error: The operation timed out." Background agents sent non-streaming requests, so a long max-effort turn showed no output until it finished and was cut off. Fix: helper streaming turned on for the `subscriptions` provider (Empryo setting `subagentStreamProviders`, global). The four were relaunched with instructions to write early and in small edits.
- **2026-10-28, round 2:** creating three worktrees at once collided on `.git/config.lock`, leaving a branch without a worktree. Create worktrees one at a time.

## Next

- **Round 3**, as capacity frees up: E10 schedules; the Python SDK's second slice (the E07 listener and safety poll, the E06 wait and child APIs, the rest of E12); E08 transactional steps, after waits; E14 conformance suite; E16 benchmarks; E17 migrations.
