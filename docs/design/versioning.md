# Changing workflow code safely (E11): design

Status: **draft, design round 1** (branch `ws/e11-design`), for GPT-6 Astra's review before anything is built. Nothing here is built yet unless Part 1 says so. The contract's draft section "Changing workflow code (E11)" carries the protocol this note decides; ADR 0011 records the decisions.

Scope: [E11](../../epics/E11-changing-workflow-code.md), for Ripresa 1.0's engine, Python SDK and CLI. The TypeScript SDK and the web UI come with 1.1 (Duy, 2026-10-31), so every protocol here must be one TypeScript can implement from the contract alone.

Contents:

- Part 1, what exists: an inventory of E11's scope in `main` at b647037.
- Part 2, the design: one section per question, each with the decision, the alternatives and why.
- Part 3, models and probes.
- Part 4, the build plan.

## Part 1: what exists

What `main` has at b647037 for each line of E11's scope, with what is built, what is tested, and what is missing. "Python E06" means the Python SDK's E06 round on `ws/python-r5` (7e38503, in review, not in `main`).

### 1.1 Handler versions and routed claims (E04)

Built and tested; the SDK side has one gap.

- **Recorded at enqueue.** `ripresa.tasks.handler_version int not null default 1` (`sql/ripresa/050_tables.sql:42`); the enqueue option `handler_version` (1 to 2,147,483,647, default 1) is checked in `ripresa.check_enqueue` (`110_enqueue.sql:62-64`) and inserted by `ripresa.enqueue_checked` (`110_enqueue.sql:178-185`), the one funnel for `enqueue`, `enqueue_many`, `spawn` (`520_children.sql:142`) and schedule occurrences (`820_schedule_tick.sql:240`).
- **Routed claims.** `tasks_ready (queue, task, handler_version, claim_rank, run_at, id) where state = 'ready'` (`050_tables.sql:116-117`); `claim` probes the head of each `(task, version)` in `p_capabilities` (`200_claim.sql:174-179`, contract section 7, "Cost follows capabilities"), so work of a version nobody serves is never stepped over. `register_worker`'s `capabilities` (`[{"task", "version"}]`) are stored in `ripresa.workers.capabilities` (`050_tables.sql:173`).
- **Tested:** `e2e/tests/claims/capabilities.e2e.ts:47` (50 capabilities cost about what one does) and `:98`; `e2e/tests/claims/backlog-shapes.ts:61-69`, run by `backlogs-unserved.e2e.ts`: a claim for version 2 costs the same over 0, 1k and 10k ready tasks of version 1 that no worker serves, and over 1M with `RIPRESA_E2E_HEAVY=1`, also when they are older than any starvation window. That is the first half of E11's last Done-when line, already met.
- **Python SDK:** `@app.task(name, version=...)` (`sdk/python/src/ripresa/_app.py:72-86`) sends the version with every enqueue (`_task.py:93`) and registers `{"task", "version"}` capabilities (`_worker.py:173`). **Gap:** an `App` holds one handler per task name (`_app.py:66`, `register` refuses a second registration of a name at `:89-91`), so one deployment can't serve versions 1 and 2 of a task side by side; today that takes two deployments.

### 1.2 The `patch` checkpoint kind

Reserved, nothing built.

- `ripresa.checkpoints.kind` accepts `patch` (`050_tables.sql:149-150`); `put_checkpoint` refuses it (`310_checkpoints.sql:128-130`, "the engine writes ... patch ... itself"); `check_checkpoint_value` holds kinds without a schema to the JSON profile (`310_checkpoints.sql:71-88`, replaced by E06 at `500_waits.sql:548` and by E08 at `700_transactions.sql:16-27`, neither of which knows `patch`).
- The contract reserves the kind and the function name `patched` (section 5, "Kinds", core-contract.md:212) and the file range 850-899 (section 1). The scenario format reserves the instruction `patch` (`conformance/scenario-format.md:89`).
- No SDK, engine function, test or scenario uses it.

### 1.3 Step identity

Built and tested.

- Every durable operation of a run has a sequence number, its position among the run's durable operations, assigned by the SDK in program order (contract section 5, "Durable operations", core-contract.md:196; section 6 item 11). The checkpoint at `(task_id, seq)` stores the operation's `kind` and `name` (`050_tables.sql:146-156`), and every durable-operation call answers `exists` for the same kind and name and `conflict` for another (`put_checkpoint` at `310_checkpoints.sql:178`; `sleep` at `:243-247`; E06's calls through `ripresa.replayed`, `520_children.sql:112`; E08's `transaction_checkpoint`).
- Python reserves the seq synchronously at the call (`_run.py:239-250`) and compares kind and name when the call runs (`_run.py:272-284`). Idempotency keys are `<task_id>:<seq>:<name>`, or `<task_id>:r<run>:<seq>:<name>` from the second run (section 6 item 20).
- **Tested:** `e2e/tests/sdk-python/flow.e2e.ts:170-185` (steps `x`, `x`, a sleep that forces a replay, `x` return `[1, 2, 3]` with keys at seqs 0, 1 and 3); `replay.e2e.ts:23` (steps awaited through `asyncio.as_completed` keep their numbers across a replay). Not tested: Absurd's exact case, a user's `x#2` after two `x` steps.

### 1.4 Nondeterminism detection

Built and tested in Python and in the SQL reference runner; three conformance gaps.

- **Python** (`_run.py`): a replay meeting another kind or name at a seq (`diverged`, `:679-691`); a handler returning with recorded checkpoints left, looking one page ahead (`returned`, `:286-305`); a recorded failure whose class can't be imported (`unreplayable`, `:693-709`); a survived failure whose record finds another outcome stored (`flush`, `:325-344`); `conflict` from any engine call. Each quarantines with `{"type": "nondeterminism", "message", "seq", "replayed": {"kind", "name"}, "recorded": {...}}`; `recorded` sometimes carries more than kind and name (`note` at `:342`, the failure's `module` and `type` at `:697`). `Nondeterminism` and `NONDETERMINISM` at `_errors.py:140,157`. Python E06 adds the child-wait checks of E06 rule 3 (mode, count, index, the child at each `idx`, a recorded timeout without one).
- **Tested:** `flow.e2e.ts:41-59` (another step at a seq, the error's exact shape, no value in it), `:61-76` (returned early, at page sizes 500 and 1), `:91` (no value in errors or logs); `step-failures.e2e.ts:95`; `transactions.e2e.ts:272`; `replay.e2e.ts:96` (a race's recorded winner the code no longer passes).
- **Conformance:** `conformance/scenarios/replay/renamed-step-quarantines.json` and `unreplayed-checkpoint-quarantines.json`, with goldens; the SQL reference runner's checks (`e2e/tests/conformance/runners/sql/runner.ts:112`, `:150-158`, `:521`, `:802-809`). **Missing:** a reordered step, a step removed from the middle of a history, and a step whose name looks like a suffix (`x`, `x`, `x#2`).

### 1.5 `ready_versions`, the start of a version inventory

Built and tested, for ready tasks only.

- `ripresa_v1.ready_versions(p_live_ms, p_limit, p_after)` (`935_reads_fleet.sql:242-343`, contract "Operator reads (E19)", core-contract.md:582): routing keys of the ready structure, found by skipping along `tasks_ready` one key at a time, each key's ready tasks counted to 1,000, the head's `run_at`, and the live workers (seen within `p_live_ms`, not draining) whose registration names the queue and the task at that version. Bounded by `cli_scan_rows()` (10,000 entries).
- `ripresa doctor`'s `versions` check flags ready keys no live worker serves (`docs/cli.md:99`, `e2e/tests/cli/doctor.e2e.ts:150`); `budget.e2e.ts` and `plans.e2e.ts` hold it to the reads' rules.
- **Missing:** scheduled, held, waiting, running and quarantined tasks of a version (a workflow asleep for a week needs its version as much as a ready one), the oldest live task, drains, and a CLI command of its own.

### 1.6 The codec

Nothing recorded. The Python SDK has one codec, JSON (`sdk/python/src/ripresa/_codec.py:1-10`), type-driven: a stored value doesn't say how it was encoded, and decoding follows the handler's declared types. E20's encryption hook (`epics/E20-security.md:27`, threat model T20, "Open: comes with the SDKs") would change stored values' encoding, and nothing would tell an old value from a new one.

### 1.7 Versions where tasks are created by the engine or by workflows

Built, with no drain to refuse them.

- **`continue_as_new`**'s option `handler_version` (default: unchanged), checked at `520_children.sql:334-336` and applied at `:374` (contract section 5, core-contract.md:208; E06 rule 11). Python E06: `ctx.continue_as_new(payload, handler_version=...)` (`_context.py:932-940` on `ws/python-r5`).
- **Schedules:** `options.handler_version` in a definition (`810_schedules.sql:148`, `:161-164`; contract "Schedules (E10)", core-contract.md:605), copied to every occurrence.
- **`spawn`:** the child's `handler_version` option (`520_children.sql:17`, `:44-45`); E06 rule 4: a spawn of a task the application defines sends that definition's version, one given by name sends version 1 unless the caller says otherwise. Python E06: `spawn_request` (`_waits.py:133-161` on `ws/python-r5`).
- A task enqueued at version 1 runs at version 1 for its whole run: nothing moves a live task to another version but `continue_as_new`.

### Summary

| E11 scope line | Built | Tested | Missing for 1.0 |
|---|---|---|---|
| Handler versions and routed claims | engine and Python | claims at 1M of an unserved version (heavy) | several versions of a task in one Python `App` |
| `ctx.patched` | the kind is reserved | no | everything |
| Step identity | global seq, kind and name checked | Python | the `x`, `x`, `x#2` scenario |
| Nondeterminism detection | Python, SQL reference runner | Python, two scenarios | one canonical diff, scenarios for reorder and removal |
| Offline replay | no | no | export, replay, report |
| Inventory and draining | ready keys only (`ready_versions`) | reads' budget and plans | every live state, drains, the CLI |
| Codec changes | no | no | an encoding marker, the reader's rule |

## Part 2: the design

(being written)
