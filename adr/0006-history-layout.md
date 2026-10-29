# ADR 0006 · Current state in one row, history in narrow append-only tables

**Status:** accepted at the E02 review (2026-10-28), with its corrections · **Date:** 2026-10-28 · **Epic:** E02

## Context

Durable execution needs history: every attempt, every durable operation's result, every administrative action. But design rule 4 says claims, renewals and wake-ups must cost the same with a million tasks waiting or a million finished, so the hot paths must never scan history. Renewals are the most frequent write of all and must be HOT updates, which means they may not touch an indexed column. An event-sourced log (one row per transition, replayed to get the state) makes every read pay for history.

## Decision

- `ripresa.tasks` holds each task's current state in one row, updated in place by each transition.
- `ripresa.leases` holds the lease expiry of running tasks, one narrow row each, at `fillfactor = 10` and in no index, so a renewal is a HOT update of a small row.
- `ripresa.attempts` (one row per claim, keyed by `(task_id, epoch)`) and `ripresa.checkpoints` (one row per durable operation, keyed by `(task_id, seq)`, first write wins) are append-only; an attempt's outcome is written once when it ends.
- `ripresa.audit` is the append-only record of administrative actions. `ripresa.maintenance_errors` is the append-only record of rows `tick` could neither process nor quarantine; a successful maintenance quarantine is recorded on the task itself (its `error`), in a warning and in the tick report's counters.
- Retention (`tick`) deletes a finished task with its attempts and checkpoints once its queue's `retention_ms` has passed; its idempotency reservation outlives it by another `retention_ms`. With child workflows (E06) it keeps a finished task while its parent isn't final and no resolved wait of the parent has recorded it, and while it has any descendant, so a live descendant or an unresolved wait never loses what it needs; a child wait's per-child records (`ripresa.wait_results`) are immutable snapshots, which is what lets the child be deleted after its parent recorded it.

## Consequences

- Claims and transitions touch only current-state rows and their partial indexes; replays read checkpoints by `(task_id, seq)`, in pages.
- There is no complete per-transition event log: attempts, checkpoints and the audit trail are the history, which is what operators and replays need. E18 derives metrics from them.
- A workflow that runs for months accumulates checkpoints. E06's `continue_as_new` bounds it: the task keeps its id, mailbox and attempts, and its checkpoints and child records are deleted, with the failure count reset (its attempt's response record says so, I5). Retention of a running task's history beyond that is E17's.
