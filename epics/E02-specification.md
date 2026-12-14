# E02 · Specification and failure model

**Size:** L · **Wave:** 1 · **Depends on:** nothing

## Goal

Write down what Durabo guarantees before building it: the task state machine, the invariants, the failure model and the SQL protocol, with model-checked specs of the concurrent protocols.

## Why

- Credible correctness is the reason the project exists, and proving it is one of its biggest risks ([Opus report](../research/opus-report.md), §d).
- Every engine fault the research found was an invariant nobody had written down:
  - Absurd writes checkpoints without checking the lease.
  - pgtask checks its checkpoint fence without locking the task row ([pgtask report §2](../research/pgtask-report.md#2-leases-and-fencing)).
  - pgtask's protection against lost wake-ups rests on a foreign-key lock that nothing documents ([§3](../research/pgtask-report.md#3-waits-and-timeouts)).
- pgtask added TLA+ models, a linearizability checker and SQL mutation testing in September and October 2026, alongside fixes for a lost wake-up (#23) and a task stranded on its final attempt (#28). The same discipline belongs in Durabo from the start.

## Scope

- **State machine** for tasks and attempts: every state, every transition, who may make it (a producer, the worker holding the lease, `tick`, an administrator) and its preconditions.
- **Invariants**, at least:
  - at most one live lease per task, and only the current lease epoch can change a running task;
  - no checkpoint commits without the current epoch, checked under the task's row lock;
  - every wait resolves exactly once with a recorded outcome (`value`, `timeout` or `cancelled`), and every replay sees that outcome;
  - no task runs before its `run_at` by the database clock;
  - attempts only increase, and suspending or releasing a task never uses up a retry;
  - a committed task is never lost, and a rolled-back enqueue never becomes visible;
  - flow-control slots are never over-allocated and never stay leaked past one reaper pass;
  - every value the engine accepts can be processed by every conforming SDK.
- **Failure model**: what each of these does to each guarantee:
  - a crash at each boundary, and a lost lease;
  - a silent or noisy network partition;
  - lost notifications, a clock jump, a failover, a pooler restart.

  External side effects are at least once, and the spec says so plainly.
- **SQL protocol** for `durabo_v1`:
  - every public function, with its arguments, its errors (with SQLSTATE codes) and its guarantees;
  - the value profile: JSON depth and size, number ranges, timestamp bounds and string limits.
- **ADRs** for the founding choices:
  - shared tables rather than tables per queue (Absurd needed 14,000 catalogue rows for 500 queues);
  - PL/pgSQL with static SQL, so plans are cached;
  - the database clock as the only clock;
  - the notification policy, the ID scheme (UUIDv7) and the history layout;
  - no extensions, and workers in any language.
- **TLA+ models** of claims, leases, fencing and recovery; waits and mailboxes; child results and cancellation cascades; and flow-control slots. Checked in CI at bounded sizes.
- **Traceability**: a table mapping each guarantee to its spec section, its TLA+ property, its workbench test ([E15](E15-fault-injection-workbench.md)) and its conformance scenario ([E14](E14-conformance-suite.md)).

## Done when

- [x] The state machine, invariants, failure model and SQL protocol are written and reviewed.
- [x] An ADR is accepted for each founding choice.
- [x] The TLA+ models check every invariant in CI with no violations, and each model has a deliberately broken variant that the checker catches.
- [x] The traceability table lists every guarantee, with the spec and model columns filled in.

Done (updated 2026-12-15): the spec merged after four reviews (4ae6d86), ADRs 0001 to 0014 are accepted, `scripts/check-tla.sh` checks all 19 TLA+ models with broken variants and reachability witnesses, the invariant catalog checks every test's database at teardown on PostgreSQL 15 to 18, and `docs/spec/traceability.md` maps T1–T41 with no provisional rows remaining.
