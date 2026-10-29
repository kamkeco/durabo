# Conformance coverage

Which scenarios exercise each guarantee of the specification's traceability table (`docs/spec/traceability.md` on `ws/spec`), and the coverage topics of epic E14. The coordinator copies the scenario column into the traceability table's Conformance (E14) column. `tests/conformance/coverage.e2e.ts` checks this file against the scenarios: every guarantee in scope names at least one scenario that runs, every scenario listed declares the guarantee in its `guarantees`, and every guarantee a scenario declares is listed here. Add each new scenario to the rows of the guarantees it declares (README.md, "Adding a scenario"). A row says `partial:` where a part of its guarantee has no scenario yet, and what that part is: the scenarios listed prove what they exercise, not the whole row.

| Guarantee | What | Scenarios |
|---|---|---|
| T1 | At most one live lease per task; only the current epoch changes a running task | `fencing/clock-back-after-takeover`, `fencing/clock-jumps-back`, `fencing/clock-jumps-forward`, `fencing/lease-ends-at-expiry`, `fencing/lost-reply-replayed`, `fencing/paused-past-lease`, `fencing/renewal-hangs`, `fencing/stale-renewal`, `lifecycle/concurrent-tasks`; partial: two workers racing to claim one task is left to the engine's own claim tests |
| T2 | A holder checkpoint commits only through the fence, under the task row lock; first write wins (the resolver half waits for E06) | `fencing/first-write-wins`, `fencing/lease-ends-at-expiry`, `fencing/paused-past-lease`, `lifecycle/two-steps`, `recovery/kill-after-checkpoint`, `replay/parallel-steps`, `replay/renamed-step-quarantines`, `replay/unreplayed-checkpoint-quarantines`, `retries/caught-step-failure`; partial: the resolver half (a wait resolution racing the holder for a seq) waits for E06 |
| T3 | Fencing holds whatever the clock does; the clock only decides who wins near expiry | `fencing/clock-back-after-takeover`, `fencing/clock-jumps-back`, `fencing/clock-jumps-forward`, `fencing/lease-ends-at-expiry`, `fencing/paused-past-lease`, `fencing/stale-renewal` |
| T4 | Every wait resolves exactly once, with outcome value, timeout or cancelled | waits for E06 (waits, mailboxes, child workflows): instructions `wait`, `send`, `receive` |
| T5 | A message is consumed by at most one wait | waits for E06: instructions `send`, `receive` |
| T6 | A parent waiting for its children is woken exactly once, with every child's result | waits for E06: instruction `spawn` and a child wait |
| T7 | Cancelling a task cancels every descendant, level by level | waits for E06: instruction `spawn` |
| T8 | No task runs before its run_at, nor after a durable sleep before its wake time | `codec/timestamps`, `lifecycle/delayed-enqueue`, `lifecycle/run-at-in-the-past`, `recovery/kill-after-sleep`, `sleep/durable-sleep`, `sleep/resumed-before-wake-time`, `sleep/sleep-until`, `timeouts/at-their-time`, `timeouts/enqueue-delay`, `timeouts/sleep-durations`; pending: `sleep/wake-time-passes-during-replay` |
| T9 | Epochs only increase; attempts are numbered 1..epoch; an attempt's outcome is written once | `fencing/clock-jumps-forward`, `fencing/lost-reply-replayed`, `fencing/paused-past-lease`, `lifecycle/two-steps`, `recovery/kill-after-checkpoint`, `recovery/kill-after-claim`, `recovery/kill-after-effect`, `recovery/kill-before-complete`, `recovery/kill-before-step`, `retries/retryable-then-success`, `sleep/durable-sleep`; partial: that an attempt's outcome is written once is read from final histories only: the suite's trigger logs task states, not attempt rows, and no scenario races two writers of one attempt's outcome |
| T10 | Only failed attempts and lost leases use up max_attempts; suspending or releasing never does | `recovery/kill-after-sleep`, `retries/attempts-exhausted`, `retries/retryable-then-success`, `shutdown/release-running-task`, `sleep/durable-sleep`, `sleep/resumed-before-wake-time`, `timeouts/sleep-durations`; partial: lost leases using the recovery budget instead of `max_attempts` waits for that budget; pending: `recovery/lost-lease-uses-recovery-budget`, `sleep/wake-time-passes-during-replay` |
| T11 | A committed task is never lost: every task finishes, even when every worker crashes | `cancel/requested-then-lease-expires`, `fencing/lost-reply-replayed`, `lifecycle/concurrent-tasks`, `recovery/kill-after-checkpoint`, `recovery/kill-after-claim`, `recovery/kill-after-complete`, `recovery/kill-after-effect`, `recovery/kill-after-sleep`, `recovery/kill-before-complete`, `recovery/kill-before-step`, `shutdown/idle-worker`, `shutdown/release-running-task`; partial: finite crash points at exact kill points, not liveness in general; SDK runners need the testing observer (runner-protocol.md) for the same gates; pending: `recovery/lost-lease-uses-recovery-budget` |
| T12 | A rolled-back enqueue never becomes visible and leaves its idempotency key free | `enqueue/caller-transaction-rolled-back`, `enqueue/rolled-back` |
| T13 | Terminal states are stable, except for an administrator's resume and retention | `cancel/finished-task`, `cancel/scheduled-task`, `enqueue/key-after-retention`, `lifecycle/two-steps`, `recovery/kill-after-complete`, `retries/attempts-exhausted`, `retries/non-retryable`, `sleep/resumed-before-wake-time` |
| T14 | Flow-control slots are never over-allocated | waits for E09 (flow control): slot refill and held tasks |
| T15 | Slots are freed with the attempt, and a dead holder's slot by the first reaper pass | waits for E09 |
| T16 | A task held by flow control is eventually admitted | waits for E09 |
| T17 | Every accepted value can be processed by every conforming SDK | `codec/fractions-beyond-safe-range`, `codec/integers`, `codec/integers-out-of-range`, `codec/malformed-stored-values`, `codec/nesting-depth`, `codec/non-finite-numbers`, `codec/null-and-absent`, `codec/results-out-of-profile`, `codec/timestamp-values`, `codec/timestamps`, `codec/unicode`, `timeouts/deadlines`, `timeouts/enqueue-delay`; partial: values at the size bound, and stored values too deep for the profile, have no scenario |
| T18 | Each state has its predicate (finish time, lease columns, attempts) | `lifecycle/delayed-enqueue`, `lifecycle/empty-handler`, `lifecycle/two-steps`, `replay/renamed-step-quarantines`, `replay/unreplayed-checkpoint-quarantines`; partial: the specification's cancellation and error predicates aren't checked, and attempt outcomes aren't logged as they change |
| T19 | A pending cancellation ends the task on every exit but complete | `cancel/forced-one-lease-after-request`, `cancel/requested-then-complete`, `cancel/requested-then-fail`, `cancel/requested-then-lease-expires`, `cancel/requested-then-shutdown`, `cancel/requested-then-sleep`, `cancel/running-acknowledged`, `cancel/scheduled-task`; partial: a pending cancellation that ends in a quarantine has no scenario |
| T20 | One bad row never blocks another: tick quarantines it and carries on | no runner behaviour: an engine property, tested by the workbench (E05, E15) |
| T21 | External side effects are at least once (stated, not guaranteed away) | `fencing/lease-ends-at-expiry`, `fencing/paused-past-lease`, `recovery/kill-after-effect`, `retries/uncaught-step-failure-reruns`; partial: effects are what the runner reports from inside each step body; the order of concurrent effects is no guarantee and isn't compared |
| T22 | Notifications are hints: losing or duplicating one costs only latency | waits for E07 (the SDK listener and poll-only mode) |
| T23 | An idempotent enqueue returns the original task while the key's reservation lives | `enqueue/caller-transaction-rolled-back`, `enqueue/idempotency-key`, `enqueue/key-after-retention`, `enqueue/rolled-back` |
| codec | Codec round trips: Unicode and escapes, integers at ±(2^53 − 1) and beyond, nesting at the depth limit, null versus absent, timestamps | `codec/fractions-beyond-safe-range`, `codec/integers`, `codec/integers-out-of-range`, `codec/malformed-stored-values`, `codec/nesting-depth`, `codec/non-finite-numbers`, `codec/null-and-absent`, `codec/results-out-of-profile`, `codec/timestamp-values`, `codec/timestamps`, `codec/unicode`; partial: values at the size bound have no scenario |
| timeouts | Durations of zero, negative, NaN, infinite and huge, in enqueue delays, deadlines and sleeps | `codec/timestamps`, `sleep/sleep-until`, `timeouts/at-their-time`, `timeouts/deadlines`, `timeouts/enqueue-delay`, `timeouts/sleep-durations`, `timeouts/step-timeout` |
| retries | Retries, retry delays, exhausted attempts, non-retryable errors, caught and uncaught step failures | `codec/results-out-of-profile`, `replay/parallel-steps`, `retries/attempts-exhausted`, `retries/caught-step-failure`, `retries/non-retryable`, `retries/retryable-then-success`, `retries/uncaught-step-failure-reruns`, `timeouts/step-timeout` |
| cancellation | Cancelling scheduled, running and finished tasks, on every exit path | `cancel/finished-task`, `cancel/forced-one-lease-after-request`, `cancel/requested-then-complete`, `cancel/requested-then-fail`, `cancel/requested-then-lease-expires`, `cancel/requested-then-shutdown`, `cancel/requested-then-sleep`, `cancel/running-acknowledged`, `cancel/scheduled-task`, `sleep/resumed-before-wake-time`; partial: a pending cancellation that ends in a quarantine has no scenario |
| shutdown | Graceful shutdown releases running tasks without using an attempt | `cancel/requested-then-shutdown`, `shutdown/idle-worker`, `shutdown/release-running-task`; partial: the stuck-handler exit (a handler that ignores the abort) is left out of the SQL runner by decision; SDK runners must show it |
| recovery | Crash recovery and the recovery budget for lost leases | `recovery/kill-after-checkpoint`, `recovery/kill-after-claim`, `recovery/kill-after-complete`, `recovery/kill-after-effect`, `recovery/kill-after-sleep`, `recovery/kill-before-complete`, `recovery/kill-before-step`; partial: the recovery budget for lost leases waits for that budget; pending: `recovery/lost-lease-uses-recovery-budget` |

## Pending scenarios

Written to the coordinator's decisions, which the engine on this branch doesn't implement yet. They are validated but not run, and get a golden once their decision lands.

| Scenario | Waits for |
|---|---|
| `recovery/lost-lease-uses-recovery-budget` | the recovery budget (STATUS, revised OI-14): losses and max_losses |
| `sleep/wake-time-passes-during-replay` | the engine's elapsed answer to a sleep repeated at or after its stored wake time (decided by the coordinator, not built yet) |

## Fields left out of goldens

Some scenarios leave a history field out of the golden while a decision is pending (the scenario's `compare.ignore` gives the reason). The scenario's own `expect` still checks what the decision doesn't change.

| Scenario | Fields | Why |
|---|---|---|
| `cancel/requested-then-lease-expires` | attempts, failures | a lost lease is charged to the recovery budget (losses), not to failures, and recovers with its own backoff (STATUS: the recovery budget, revised OI-14); the reaper and the forced cancellation one lease after the request (OI-7, ws/hot-path) may each close the attempt |
| `codec/integers` | failures, transitions | a lost lease is charged to the recovery budget (losses), not to failures, and recovers with its own backoff (STATUS: the recovery budget, revised OI-14) |
| `codec/null-and-absent` | failures, transitions | a lost lease is charged to the recovery budget (losses), not to failures, and recovers with its own backoff (STATUS: the recovery budget, revised OI-14) |
| `codec/unicode` | failures, transitions | a lost lease is charged to the recovery budget (losses), not to failures, and recovers with its own backoff (STATUS: the recovery budget, revised OI-14) |
| `fencing/clock-jumps-forward` | failures, transitions | a lost lease is charged to the recovery budget (losses), not to failures, and recovers with its own backoff (STATUS: the recovery budget, revised OI-14) |
| `fencing/lease-ends-at-expiry` | failures, transitions | a lost lease is charged to the recovery budget (losses), not to failures, and recovers with its own backoff (STATUS: the recovery budget, revised OI-14) |
| `fencing/paused-past-lease` | failures, transitions | a lost lease is charged to the recovery budget (losses), not to failures, and recovers with its own backoff (STATUS: the recovery budget, revised OI-14) |
| `recovery/kill-after-checkpoint` | failures, transitions | a lost lease is charged to the recovery budget (losses), not to failures, and recovers with its own backoff (STATUS: the recovery budget, revised OI-14) |
| `recovery/kill-after-claim` | failures, transitions | a lost lease is charged to the recovery budget (losses), not to failures, and recovers with its own backoff (STATUS: the recovery budget, revised OI-14) |
| `recovery/kill-after-effect` | failures, transitions | a lost lease is charged to the recovery budget (losses), not to failures, and recovers with its own backoff (STATUS: the recovery budget, revised OI-14) |
| `recovery/kill-before-complete` | failures, transitions | a lost lease is charged to the recovery budget (losses), not to failures, and recovers with its own backoff (STATUS: the recovery budget, revised OI-14) |
| `recovery/kill-before-step` | failures, transitions | a lost lease is charged to the recovery budget (losses), not to failures, and recovers with its own backoff (STATUS: the recovery budget, revised OI-14) |
| `fencing/clock-back-after-takeover` | failures, transitions | a lost lease is charged to the recovery budget (losses), not to failures, and recovers with its own backoff (STATUS: the recovery budget, revised OI-14) |
| `fencing/renewal-hangs` | failures, transitions | a lost lease is charged to the recovery budget (losses), not to failures, and recovers with its own backoff (STATUS: the recovery budget, revised OI-14) |
| `fencing/stale-renewal` | failures, transitions | a lost lease is charged to the recovery budget (losses), not to failures, and recovers with its own backoff (STATUS: the recovery budget, revised OI-14) |

## Later slices

- Runners for the Python SDK (once `ws/python-sdk` reaches `main`) and the TypeScript SDK (`ws/typescript-sdk`): a line each in `runners.json`.
- E06: the reserved instructions `wait`, `send`, `receive` and `spawn`, for T4 to T7.
- E08: `transaction` (transactional steps). Traces already mark calls whose transaction rolled back (normalization.md, rule 11).
- E11: `patch` (patches and versioned handlers).
- E07: poll-only mode and the SDK listener (T22): a runner option, and a fault that drops notifications.
- E09: slot refill and flow control (T14 to T16): held tasks, and slots freed with their attempts.
