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
| Foundation | `ws/foundation` | `main` | E01 | **merged into `main`** (62b69b7). The re-review passed the five fixes and found two small gaps (comma-separated scopes in the commit hook, the Node 22.22.3 floor), which the coordinator fixed (4184a94) and checked by replaying all 158 commits on every branch through the hook |
| Engine core | `ws/engine-core` | `main` | E03, with a basic claim and `tick` that E04 and E05 replace | review found 8 blockers and 5 should-fix, each reproduced (the statement-start clock lets an expired lease be renewed; two live tasks sharing one idempotency key; a producer transaction stalling every `tick`; accepted values that later throw; a numeric profile not closed under JSON round trips); being fixed. Claim and `tick` findings went to `ws/hot-path` |
| Workbench | `ws/workbench` | `main` | E15, first slice: process, network, race, clock, ledger and invariant fixtures | review found 7 harness bugs, each reproduced (a gate race, teardown and wait hangs, cleanup that can drop a live database, a ledger false pass, a cross-database backend lookup, a pooler assertion); all 9 findings fixed in 10 commits, each of 1–7 with a regression test (68 pass, 1 skip); re-review under way, with trial merges into every branch that builds on the harness |
| Specification | `ws/spec` | `main` | E02 | review found 5 blockers and 6 should-fix (invariants that flag legal behaviour or miss corruption, wrong failure-model guarantees, a lease model that still passes with expiry removed, a runner that accepts a deadlocked model); being fixed |
| Python SDK | `ws/python-sdk` | `main` | E12, first slice: client, worker, leases, steps and sleep | review found lease-safety blockers (handlers that ignore cancellation wrote effects 2.2–2.7 s after a takeover; a late claim reply ran a task another worker had finished), a replay bug with caught step failures, error reports that fail, and value-profile gaps; being fixed |
| Hot path | `ws/hot-path` | `int/round1` | E04, E05, plus the engine review's claim and `tick` findings | building |
| Waits | `ws/waits` | `int/round1` | E06 | built (7 commits, 39 new tests, 151 on the branch). The review reproduced a blocker: under REPEATABLE READ a child's completion doesn't write the parent row, so a parent registering its wait, or two siblings finishing together, can leave the parent waiting forever. The reviewer stopped before writing up its other probes; a second Astra is finishing the review from them, and a fixer has started on the blocker and the decisions below |
| Notifications and security | `ws/notify-security` | `int/round1` | E07 (SQL side), E20 | built (11 commits, 24 new tests, 136 on the branch); in review. Notifications cost 1–9% of enqueue throughput alone but 20–39% on the saturated VM, so the review measures NOTIFY's commit-time lock |
| TypeScript SDK | `ws/typescript-sdk` | `int/round1` | E13, first slice mirroring the Python one | built (7 commits, 35 new tests, 147 on the branch): leases renewed and watched from a worker thread, so handlers that block the event loop stay safe; in review, including parity with the Python SDK |
| Schedules | `ws/schedules` | `int/round1` | E10 | building |
| Conformance | `ws/conformance` | `int/round1` | E14, first slice: scenario format, runner protocol, SQL reference runner, golden histories and wire-observed traces, the engine core's guarantees | building |

`int/round1` is `main` plus `ws/engine-core` and `ws/workbench`, merged before their reviews finished (112 of 112 e2e tests pass on it), so round 2 didn't have to wait for the reviews. Review fixes reach the round-2 branches through `main`. File ranges keep the round-2 streams apart: the hot path owns `sql/ripresa/200–299` and `400–499`, waits `500–599`, notifications `600–699` and security `950–999`.

## Decisions taken by the coordinator

- Findings from the engine review in the claim or `tick` go to `ws/hot-path`, which is rewriting those files, rather than to a fixer on `ws/engine-core`.
- The specification's open issues, resolved as follows (the spec review is checking these):

  | Issue | Resolution | Owner |
  |---|---|---|
  | OI-8: any session can set `ripresa.fake_now` | honoured only on installs marked as test installs | `ws/notify-security` |
  | OI-14: an outage longer than a lease charges every running task an attempt | lost leases are charged to a separate recovery budget (see below), never to `max_attempts`. The first plan, extending leases that expired during a `tick` gap, was withdrawn: the spec review showed it revives revoked authority (the same epoch and token got `lease_lost`, then `ok`) | follow-up after round 2 merges |
  | OI-15: a retry after a lost reply returns `lease_lost` though the first call committed | a lease-owned call whose fence fails returns the outcome its own attempt already recorded | engine fixer, after the engine review |
  | OI-17: nothing can raise `RP002` | `hello(p_protocol, p_client)`, the first call an SDK makes | `ws/notify-security` |
  | OI-7: a worker that never acknowledges a cancellation keeps the task | `tick` cancels the task one lease after the request | `ws/hot-path` |
  | OI-9: `tick` doesn't report jobs it skipped | already reported as `{"skipped": true}` in the engine core; kept | done |
  | OI-12: results or errors too big for the value profile | rejected; the SDK fails the task as non-retryable | engine fixer and SDKs |

- **The recovery budget** (revised OI-14, agreed with the spec reviewer): an expired lease is never extended or revived. The reaper closes and fences the attempt as `lost`. `failures` (against `max_attempts`) counts handler failures only; `losses` (against a new `max_losses`, snapshotted at enqueue from a queue default, proposed 10, bounds 1–1000) counts lost leases. Recovery retries use their own backoff, independent of the handler's retry policy, so `retry: none` doesn't disable crash recovery. Precedence when a lease is reaped: a requested cancellation ends the task `cancelled`, then a passed total deadline fails it, then the loss is charged; exhausting the recovery budget quarantines the task (`recovery_budget_exhausted`), because a task that keeps losing its lease is probably killing its workers. `resume` resets both counters, not the epoch. The spec's I5, T17 and LeaseFencing need the matching changes.
- **Two clocks.** `ripresa.now()` is the statement start, for selecting work and reporting. `ripresa.fence_now()` is the current database time, sampled after taking a task's row lock, for every expiry check, eligibility check and newly computed lease or due time. Both honour `fake_now` only on test installs. Every lease-owned function and the claim use it.
- **Numbers:** every JSON number is finite with |n| ≤ 2⁵³ − 1, integers and fractions alike, and sizes are measured on jsonb's rendering. This is closed under JavaScript and Python round trips; larger exact numbers go as strings.
- **Checkpoints:** generic `put_checkpoint` accepts only kind `step`; every other kind is written only by its own function, which validates its schema. A step value is `{"ok": value}` or `{"error": {...}}`. A step failure the handler survives is checkpointed before its next durable operation or completion, and replays re-raise it; one that propagates out of the handler isn't, so a task retry runs the step again.
- **SDK lease safety:** if an aborted handler is still running at its local lease deadline, the worker process exits, so no user code runs after another worker can take over (on by default; `stuck_handler` turns it off). A claim reply that arrives with less than half the lease left is dropped without running the task. Error reports are sanitized and can't fail; a result too large for the profile fails the task as non-retryable (OI-12).
- **Errors:** input-decoding SQLSTATEs (22P02, 22P05, 22007, 22008) can arrive before a function body runs; SDKs validate client-side and map them, with 22023, to their value-profile error. Deadlocks (40P01) and serialization failures (40001) are retried by SDKs; every engine call is one transaction and safe to retry, and OI-15 makes lease-owned calls return their original answer.
- **Retention and children:** retention must not delete a finished task that a live descendant or an unresolved wait still needs. `ws/waits` defines the rule race-safely; `ws/hot-path` wires it into retention.
- **Resume** keeps history: a task resumed after being cancelled while waiting replays `cancelled` at that wait. Quarantine drops an open wait, and a resumed task re-registers it on replay. Rerun-as-new, for a fresh history, is deferred.
- **Timestamps** the engine records for a transition come from the post-lock clock, so the spec's ordering invariants hold under a monotonic database clock.
- **Wait resolutions** carry provenance: checkpoints gain `written_by` (`holder` or `resolver`), and a resolver's row carries the registering attempt's epoch.
- **Deadlines:** run and progress deadline expiries count as handler failures (`deadline_exceeded`); start and total deadline expiries fail the task terminally.
- **Forced cancellation (OI-7):** `cancel_requested_at` is recorded once; one lease later `tick` cancels the task under its lock, charging nothing. Renewals don't postpone it.
- **Replayed answers (OI-15)** need a durable record (token, operation, argument hash, exact response); they're read-only acknowledgements, and different arguments get `lease_lost`.
- **`hello()`** is stateless, because poolers move sessions. A full NOTIFY queue can abort a commit, so notifications are skipped above a queue-usage threshold.
- **PostgreSQL versions:** each major is supported until its upstream end of life and dropped in the next Ripresa minor; today 14 to 18.
- **The specification's scope:** E02 is the reviewed core spec for E03. Its E06, E07 and E09 parts stay provisional until those epics land and revalidate them. The eight ADRs are accepted once the review's corrections are made.
- `tick`'s report keeps `now` and gains `due_in_ms`, so SDKs compute idle waits correctly under virtual time, and each claimed row carries `now`, the post-lock sample its lease was computed from (`ws/hot-path`). `ripresa.installation.source_hash` is recorded from the installer (`ws/notify-security`).
- **Sleeps keep their wake time on replay (T8):** a sleep replayed before its wake time, by the database clock at claim, suspends again until that same time, for example after an administrator resumes a task cancelled while asleep. The TypeScript SDK does this; the Python SDK is being fixed.
- **Isolation levels:** engine calls run at the session's isolation level and can't choose it, so the engine must be correct under READ COMMITTED, REPEATABLE READ and SERIALIZABLE. Every operation that can affect a wait writes the waiting task's row before reading the state the wait depends on, so a stale snapshot surfaces as 40001, which SDKs retry, rather than as a lost wake-up.
- **Shutdown with a stuck handler:** a handler that ignores the abort isn't released (another worker could run the task beside it); the worker exits at the lease deadline, and the expired lease is charged to the recovery budget once that lands.
- **The step envelope** (`{"ok": value}` or `{"error": {...}}`, and when a caught failure is checkpointed) is documented in the contract by the engine fixer. Wait provenance (`written_by`, the registering epoch) is added by `ws/waits` with ALTER TABLE in its own file, until E17's migrations consolidate the schema.
- `spec` is an allowed commit type, for specification and TLA+ work.
- **Notifications and roles at merge:** the coordinator renumbers the contract's new sections (ws/notify-security's 8 and 9 collide with ws/hot-path and ws/waits) and places every `ripresa_v1` function other branches add in `ripresa.role_functions` and the access-matrix test, which fails on any function it doesn't know.
- **Result notifications** may become opt-in per task (an enqueue option, plus a producer call that opts in later: listen, then mark, then read, serialized on the task row), because NOTIFY serializes every notifying commit in the cluster. Decided after the review's measurements.
- **`on_behalf_of`:** every administrative function takes it explicitly, falling back to the session setting `ripresa.on_behalf_of`; `put_queue` gains it once `ws/engine-core` merges. It is the caller's unauthenticated claim; `session_user` is the authenticated identity.
- **Scenarios before goldens:** conformance scenarios follow these decisions; where the engine doesn't implement one yet, the scenario stays pending instead of recording current behaviour.
- The eight ADRs will be marked accepted when `ws/spec` merges, unless the review disagrees.

## Incidents

- **2026-10-28, first launch:** four of the five builders failed after about 30 minutes without writing anything, each with "Failed after 4 attempts. Last error: The operation timed out." Background agents sent non-streaming requests, so a long max-effort turn showed no output until it finished and was cut off. Fix: helper streaming turned on for the `subscriptions` provider (Empryo setting `subagentStreamProviders`, global). The four were relaunched with instructions to write early and in small edits.
- **2026-10-28, round 2:** creating three worktrees at once collided on `.git/config.lock`, leaving a branch without a worktree. Create worktrees one at a time.
- **2026-10-28, waits review:** the reviewer ran its probes for 24 minutes and stopped without a report, leaving one posted finding and its logs. A second reviewer is writing the review from those logs. Reviewers now append each finding to their report file as soon as it's confirmed.

## Next

- **Merge order:** the workbench, the engine core and the spec into `main` as their reviews pass (the foundation is in); then the Python SDK; then each round-2 branch merges `main` and goes to review or re-review.
- **Follow-ups queued:** the recovery budget; spawn writing the child row twice (`enqueue_one` takes no parent argument); a waits test at a million waiting tasks; rerun-as-new; a one-way blackhole in the harness, so a claim reply can arrive late instead of never (E15); the TypeScript fixture in `e2e/README.md`; `tests/engine/hot.e2e.ts` failing at 93% against its 95% bound under load (sent to the engine fixer).
- **Round 3**, as capacity frees up: the Python SDK's second slice (the E07 listener and safety poll, the E06 wait and child APIs, the rest of E12), once its review fixes merge; E08 transactional steps, once the engine fixes merge; E16 benchmarks; E17 migrations; E18's SQL side. E14 started first, because E13 depends on it and both SDKs are moving.
- **Capacity:** the Docker VM (Rancher Desktop) has 2 of the Mac's 8 cores and 4 GB, and every suite and review shares it; timing tests degrade when several run at once.
