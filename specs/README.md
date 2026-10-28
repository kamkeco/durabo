# TLA+ models

Model-checked specifications of Ripresa's concurrent protocols (epic E02). Each model has a correct configuration, which must check with no violation, and at least one deliberately broken variant, which TLC must catch; a model whose broken variant stops failing has gone vacuous. Run them all with:

```sh
scripts/check-tla.sh            # about two minutes; needs Docker
scripts/check-tla.sh FlowSlots  # one config
```

The script runs TLC 2.19 (TLA+ Tools jar in `specs/.tools/`, pinned by SHA-256, git-ignored) on the public `eclipse-temurin:21-jre` image and writes each run's output to `specs/.out/`.

| Model | Protocol | Correct config, bounds | Broken variants: what must fail |
|---|---|---|---|
| [`LeaseFencing`](LeaseFencing.tla) | claims, leases, fencing, lease recovery, retries, cancellation of a running task | one task, `max_attempts` 2, 2 releases or sleeps, 1 renewal, 2 checkpoint seqs | `NoLock`: put_checkpoint checks the fence without locking the task row (pgtask) → `CheckpointsFenced`. `NoFence`: no lease check at all (Absurd) → `CheckpointsFenced` |
| [`WaitMailbox`](WaitMailbox.tla) | waits on a mailbox, deadlines, cancellation, replay | 3 messages, 3 sequential receives | `WaiterNoLock`: the wait is registered without the row lock → `NoLostWakeup`. `SenderNoLock`: the sender never locks the waiter's row (pgtask's result waits) → `NoLostWakeup` |
| [`ChildCancel`](ChildCancel.tla) | child results, wait for children, cancellation cascade | the tree r → {c1 → g1, c2} | `ChildNoLock`: a child's terminal transition doesn't lock the parent row → `NoLostChildWakeup`. `NoCascade`: cancel doesn't reach descendants → `CascadeTerminates` (liveness) |
| [`FlowSlots`](FlowSlots.tla) | concurrency slots, held tasks, the reaper pass | 3 tasks, limit 2, 1 lost lease each | `NoKeyLock`: claim counts holders without the key-row lock → `SlotsNeverOverAllocated`. `ReapLeaks`: expiry frees the attempt but not its slot → `LeakReclaimedInOnePass` |

## How the models treat SQL

- **One transaction is one step only when it can't interleave.** A transaction that reads, then writes, is split wherever another transaction's commit could fall between the two under READ COMMITTED: each statement sees what was committed when it started, and writes become visible at commit. A row lock held from the read to the commit is modelled explicitly, so the models show what each lock is for.
- **Time is abstract.** Booleans say whether a lease has expired or a `run_at` has passed. `LeaseFencing` lets the fence's clock test pass or fail freely once a lease has expired, which covers every clock behaviour, including jumps: its safety properties hold whatever the clock does.
- **Fairness** is given to the clock, `tick`, claiming workers and any transaction that holds a lock (PostgreSQL ends a dead session's transaction). Handlers get none: a worker may crash or stall at any step.
- `E06` and `E09` are not designed yet, so `WaitMailbox`, `ChildCancel` and `FlowSlots` model the protocol the spec proposes for them ([state-machine](../docs/spec/state-machine.md) T10, T11, T20, T21); they must be revisited when those epics fix their tables.

Which invariant each property checks is in [invariants.md](../docs/spec/invariants.md) and [traceability.md](../docs/spec/traceability.md).
