# ADR 0011 · Changing workflow code: patches outside the numbering, drains without locks, encodings in the value

**Status:** proposed, design round 2, for GPT-6 Astra's design review · **Date:** 2026-11-01 · **Epic:** E11 · **Design:** [versioning](../docs/design/versioning.md)

## Context

Deployed workflow code changes while old tasks still run. Ripresa already routes claims by `(task, handler_version)` (E04), identifies each durable operation by its position in the run (a global sequence number with the kind and name checked), and quarantines a replay that diverges. Four things were missing for E11: a way to change code in place that old tasks survive (Temporal's `patched`), a way to retire a version safely (drain it, and know when it's empty), a way to check a change before deploying it (offline replay), and a record of how stored values were encoded. The protocol must stay implementable by the TypeScript SDK (1.1) from the contract alone, and nothing may slow the hot paths for rare administrative actions.

## Decision

1. **A patch is a change id the run records, outside the operations' numbering.** `ctx.patched(id)` answers true when the run recorded `id`, false when the run's history holds a checkpoint at or after the seq the next call would take, and otherwise true, recording `id` with that seq before any later durable call records anything. The first call of an id decides for the run. Patches are rows of `ripresa.checkpoints` of kind `patch` at negative seqs, which `checkpoints()` never returns, so every rule that handles a run's history handles them unchanged. The engine refuses to record a patch while the run holds a checkpoint at or after its seq (`conflict`). Retiring a patch is deleting the call and the old branch, once no live task can still take the old path; there is no `deprecate_patch` step.
2. **Step identity stays the global sequence number,** with the kind and name checked and never used as keys: a sequence per name would accept reorders, which E11 requires to be caught.
3. **A nondeterminism quarantine records exactly** `type`, `message`, `seq`, `replayed {kind, name}` and `recorded {kind, name}`, in every SDK.
4. **Offline replay:** the engine exports histories through an observer's read, the CLI writes them as JSON lines, and each SDK replays them with the application's code, answering every durable call from the history. The CLI has no `replay`.
5. **Draining** refuses every new task of a `(queue, task, version)` with `RP004`, with no lock on the enqueue path. Its report says `empty` only after a barrier and an exact count. The barrier has three steps:
   - no backend holds a snapshot at or before the drain's own xid;
   - a new xid, assigned by a call that held none, is the horizon (not `pg_snapshot_xmax`, which is `latestCompletedXid + 1` and can equal a running xid);
   - no backend's xid, and then no prepared transaction's, is older than that horizon. Each comes from `pg_stat_activity` and `pg_prepared_xacts`, which any role can read, read in that order.

   The barrier is one engine function, `ripresa.xact_barrier`, which E17's sealing calls too. `drain_status` runs at READ COMMITTED, on a primary, in a transaction holding no xid. `specs/VersionDrain.tla` checks it, with the SQL's horizon.
6. **The version inventory** counts each key's live tasks by state through one partial index over scheduled, held, waiting and quarantined tasks, `tasks_ready` and the running set, within the operator reads' budget.
7. **A stored value records its encoding:** plain JSON, or `{"$codec": "<name>/<version>", "data": ...}` at its top level, with plain values that look like an envelope escaped. An SDK quarantines a value whose codec it doesn't know.

## Consequences

- Small changes ship in place behind `ctx.patched`, with one deploy to add a patch and one to retire it; large ones ship as a new handler version, drained when its tasks are done. Long-lived workflows move to a new version through `continue_as_new`, which a drain of their old version requires.
- Each attempt above epoch 1 reads a two-probe outline of its history with its first page of checkpoints; a patch costs one engine call per run that takes it.
- An enqueue on a queue without drains reads nothing more; a drained key costs one index probe. The report of a drain can be held up by any old transaction of the database, which it names, as `CREATE INDEX CONCURRENTLY` can.
- Transitions into scheduled, held, waiting and quarantined add one index entry (the bench gate measures it); claims, completions and immediate enqueues don't.
- `RP004` and the codec envelope's reader rule must ship in 1.0: adding a SQLSTATE to `enqueue` later would break older SDKs, and a 1.0 SDK without the reader rule would misread values a later codec writes.
- E17's sealing wait (design round 2, P2) has the prepared-transaction case of the drain's race; it calls the same `xact_barrier`, and its "autovacuum workers aside" needs `pg_read_all_stats` (probe P2). `drain_status` can't run on a hot standby, which assigns no xids; the inventory and the export can.
