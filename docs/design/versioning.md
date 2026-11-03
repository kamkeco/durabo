# Changing workflow code safely (E11): design

Status: **draft, design round 4** (branch `ws/e11-design`), for GPT-6 Astra's review before anything is built. Round 2 answered the review of round 1 (B1 to B3, S1 to S3: section 2.10 lists where each went), round 3 the review of round 2 (B3 to B5, S4: section 2.11), and round 4 answers the review of round 3 (B3 through a savepoint, S5: section 2.11 too). Nothing here is built yet unless Part 1 says so. The contract's draft section "Changing workflow code (E11)" carries the protocol this note decides; ADR 0011 records the decisions.

Scope: [E11](../../epics/E11-changing-workflow-code.md), for Ripresa 1.0's engine, Python SDK and CLI. The TypeScript SDK and the web UI come with 1.1 (Duy, 2026-10-31), so every protocol here must be one TypeScript can implement from the contract alone.

Contents:

- Part 1, what exists: an inventory of E11's scope in `main` at b647037.
- Part 2, the design: one section per question, each with the decision, the alternatives and why, ending with the build plan (2.9).
- Part 3, models and probes.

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

### 2.1 `ctx.patched("change-id")`

**Decision: a patch is a change id the run records, outside the operations' numbering.** Taking a patch never takes a seq, so nothing after it has to stay aligned with it.

`ctx.patched(id)`, called when the run has reserved `k` seqs (the next durable call would take seq `k`), answers:

1. the answer this attempt already gave for `id`, if it gave one (the first call of an id decides for the run);
2. otherwise **true** if the run's history records `id`;
3. otherwise **false** if the history holds a checkpoint at seq `k` or later: the run passed this point before, without the patch;
4. otherwise **true**, and the SDK records `id` with `k`, before any durable call with a seq of `k` or more records anything and before the attempt's outcome.

"The history" is what the attempt found when it started: the patches the run recorded and its highest seq, read once before the handler runs (`replay_outline`, below), or nothing for an attempt at epoch 1.

**Why the answer never changes within a run.** Only calls reserved after `ctx.patched` take seqs of `k` or more, and each of them records only after the SDK's flush, which writes a pending patch first; resolvers write only at the seq of a wait such a call registered. The engine backs this up: it refuses to record a patch while the run holds a checkpoint at `k` or later (`conflict`, below). So a recorded patch was taken while the run had nothing at `k` or after, and:

- an attempt that answered true and recorded it makes every later attempt answer true (rule 2);
- an attempt that answered true and died before the record leaves nothing at `k` or after either, so the next attempt finds the history ending before `k` and answers true again (rule 4);
- an attempt that answered false saw a checkpoint at `k` or later, and a run's history only grows (only `continue_as_new` deletes it, and that starts a new run), so every later attempt answers false (rule 3);
- a new run (epoch 1, or after `continue_as_new`) has an empty history: true.

That is E11's promise: tasks already past the point keep the old path, new ones and ones that haven't reached it take the new path, and the choice is recorded where it was made live and derived the same way on every replay.

**The guard reads what is committed.** The `conflict` guard decides on rows that may be absent: whether the run holds any checkpoint at `k` or later. Contract section 3's Snapshots rule, with the clause that `ws/snapshots` round 2 adds on absent rows and changing sets, says that locking the rows a snapshot returns doesn't protect such a decision. Locking the task row doesn't refresh a REPEATABLE READ snapshot of its checkpoints, and `put_checkpoint` changes no task tuple when `progress_ms` is unset. So a stale transaction can lock the unchanged task, miss a committed checkpoint at or after `k`, and store the patch the guard promises to refuse (Astra's probe: at REPEATABLE READ and SERIALIZABLE the stale patch and the step both commit, with no `40001`). The rule allows three protections. `patched` takes the third, a documented isolation restriction with its locking and fresh-statement protocol, and becomes the rule's second such restriction after `put_queue`'s per-key settings:

1. It refuses REPEATABLE READ and SERIALIZABLE with `25000` before it reads or writes anything, naming the level as `current_setting('transaction_isolation')` has it, as `put_queue` does. It accepts `read committed` and `read uncommitted`, which PostgreSQL runs as READ COMMITTED. SDKs run their own engine connections at READ COMMITTED (decided). `patched` is never called on the application's connection: `ctx.patched` is a durable call, refused inside a step's function, a transactional step's included.
2. After the argument checks, its first statement locks the task row (`lock_lease`, `FOR NO KEY UPDATE`). That statement waits for any transaction holding the lock, and the fence is checked against `fence_now()` read under it.
3. Later statements read the patch by name and the lowest checkpoint at `k` or later. Under READ COMMITTED each takes a new snapshot, which holds every transaction that committed before the lock was granted. A writer waited for has committed, or rolled back, by the time the wait ends, and has left the ProcArray, so its checkpoint is in that snapshot. A writer that comes later waits for `patched`'s commit, so its checkpoint follows the patch.

This holds only if every writer of a checkpoint at a seq of 0 or more takes the task row lock before it inserts and keeps it until its transaction ends. Every writer in `main` (at b919afa) does:

| Writer | Takes the task row lock by | Lock, insert |
|---|---|---|
| `put_checkpoint` | `lock_lease` | `310_checkpoints.sql:135`, `:151` |
| `sleep` | `lock_lease` | `310_checkpoints.sql:224`, `:236` |
| `transaction_checkpoint` (E08) | `lock_lease` | `700_transactions.sql:87`, `:101` |
| E06's durable calls `send`, `receive`, `spawn`, `wait_tasks` (through `store_checkpoint`, or `cancel_at_wait` for a wait already cancelled) | `lock_lease` | `510_mailboxes.sql:160`, `:226`; `520_children.sql:102`, `:209`; inserts `500_waits.sql:646`, `:688` |
| resolver: a `send` resolving a receive (`send_to`, then `resolve_wait`) | `FOR NO KEY UPDATE` of the waiting task | `510_mailboxes.sql:53`; `500_waits.sql:232` |
| resolver: a child's final transition resolving its parent's wait (`child_finished`, then `resolve_wait`) | the `UPDATE` of the parent's `wait_version` | `500_waits.sql:271`, `:232` |
| resolver: tick's wait timeouts (`tick_waits`, then `time_out_waits`) | `FOR NO KEY UPDATE ... SKIP LOCKED` of the batch | `530_wait_jobs.sql:148`, `:164`; `:68` |
| resolver: a cancellation's `{"outcome": "cancelled"}` (the `tasks_wait` trigger) | the `UPDATE` of the task's state that fires it | `500_waits.sql:335`; `:321` |

None takes it later or not at all. Deleters don't matter to the guard: within a run, history only grows. `continue_as_new` deletes under `lock_lease` and starts a new run; retention, `purge` and E17's moves touch finished tasks, which hold no lease. `patched` itself writes only negative seqs, under the same lock. The contract's draft section makes the lock-first rule binding on every future writer. The engine round's `scripts/check-sql.sh` gains a check: an `insert into ripresa.checkpoints` may appear only in the functions listed in its allow-list, each with its reason, so a new writer is reviewed against the rule.

The alternatives the rule allows, with their cost on the hot path:

- *A witness row that every checkpoint writer writes* (the task row: `put_checkpoint`'s `progress_at` update made unconditional, or a history counter). A stale REPEATABLE READ or SERIALIZABLE `patched` would then fail with `40001` on locking the task row, and the restriction could go. The cost is one more heap write on every checkpoint, which is the busiest write path after claims. A HOT update copies the whole task row, payload included up to its TOAST threshold (about 2 KB), writes a WAL record for it and leaves a dead version to prune. That roughly doubles the bytes `put_checkpoint` writes for small steps. A per-run counter row in a table of its own costs the same write plus its index probe and its own vacuum. Every step would pay it, so that a call made once per change id per run can run at any isolation level, which no SDK needs.
- *A uniqueness mechanism* (an `INSERT ... ON CONFLICT` whose conflicting row the snapshot can't see raises `40001`). The decision is over a range, every seq from `k` up, and a unique index conflicts on one key. A placeholder insert at `(task_id, k)` catches only a checkpoint at exactly `k`. Calls reserved together (`asyncio.gather` over `k` and `k + 1`) can record `k + 1` first, and a resolver writes at a wait's seq, which can be above `k` with nothing at `k`. Turning the range into one key means keeping the run's highest seq in a row of its own, and that is the witness above, with its write on every checkpoint.
- *The restriction* (chosen) costs nothing on the hot path. Its price is `25000` for a caller at REPEATABLE READ or SERIALIZABLE, which no SDK is, and the lock-first rule for writers, which every writer already follows.

`specs/PatchGuard.tla` (section 3.2) checks the protocol. It fails with a REPEATABLE READ `patched` that isn't refused (Astra's probe), with the read in the lock's own statement (whose snapshot predates the lock wait), and with a writer that inserts without the lock.

The engine round's tests for the guard, each with `progress_ms` unset, so that no task row changes:

- *READ COMMITTED.* Session B calls `put_checkpoint` at seq `k` in an open transaction. Session A's `patched(k)` waits for B's lock, and after B commits it answers `conflict` naming B's checkpoint, writing nothing. The reverse order stores the patch, and B's checkpoint follows it.
- *REPEATABLE READ and SERIALIZABLE.* A begins, takes its snapshot, and B commits a checkpoint at `k`. A's `patched(k)` raises `25000`, and neither a patch nor anything else is written. Under round 1's design the same sequence stores the patch (Astra's probe, `/tmp/rv_e11a_patch_probe.py`), so the test fails before this fix.
- *Fencing and the ordinary `conflict`,* as before.

**Storage.** A patch is a row of `ripresa.checkpoints` with kind `patch`, the change id as `name`, the value `{"seq": k}`, and a negative seq: −1 for the run's first patch, −2 for the second, and so on. `checkpoints()` returns `seq > p_after_seq`, at least −1, so it never returns a patch, and an SDK that doesn't know patches never sees one. Every rule that handles a run's history handles patches unchanged: `continue_as_new` deletes them with the checkpoints, retention and `purge` delete them in their history chunks, E17's layout moves them, and the conformance suite's history readers record them. The table's CHECK becomes `(kind = 'patch') = (seq < 0)` with `seq >= -1000`, through `ALTER TABLE` in E11's own file, as E06 added wait provenance.

**The engine's functions** (file `850_patches.sql`):

| Function | Returns |
|---|---|
| `patched(p_task_id uuid, p_epoch bigint, p_lease_token uuid, p_seq int, p_name text)` | `(status text, seq int, kind text, name text)`. Runs at READ COMMITTED: it refuses REPEATABLE READ and SERIALIZABLE with `25000` before it reads or writes anything (below, "The guard reads what is committed"). Lease-owned, fenced like `put_checkpoint` (section 3): the task row locked in one statement, the lease checked against `fence_now()` read after the lock, and the patches and checkpoints read by later statements. `p_seq` is `k`, 0–2,147,483,647; `p_name` follows the queue-name rule (`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`), and names starting `ripresa:` are the SDK's. Status, in this order: `lease_lost`; `exists` (the run already recorded `p_name`; `seq` is the `k` it was taken at, its stored value checked first: a value that isn't `{"seq": <int>}` quarantines the task with `corrupt_checkpoint`, status `quarantined`); `conflict` (the run holds a checkpoint at `p_seq` or later; `seq`, `kind` and `name` are the lowest one's, and nothing is written); `stored` (recorded at the next negative seq; counts as progress for `progress_ms`). A run already holding 1,000 patches raises `RP003` with CONSTRAINT `max_task_patches`, writing nothing. A lost reply (round 2, Astra's S3): `stored`, `exists` and `conflict` end no attempt and record no response, so a repeat gets `exists` (the patch is recorded) or `conflict` again (a run's history only grows); `RP003` is raised again. `quarantined` ends the attempt, and follows `put_checkpoint`'s protocol for a call that ended its attempt (`310_checkpoints.sql:138-145`, `:168-173`): the request's identity is the task, epoch, lease token and operation `patched`, with `ripresa.request_hash` of `[p_seq, p_name]`; `end_attempt` persists the response `quarantined` with that hash in the quarantining transaction; a repeat finds the lease gone, looks up the attempt's recorded response, and gets `quarantined` when its hash matches and `lease_lost` otherwise |
| `replay_outline(p_task_id uuid)` | `(last_seq int, patches text[])`: the run's highest seq of 0 or more (−1 when it has none) and its patches' names in the order taken. Read without a lease, like `checkpoints`; two index probes |

**SDK rules** (the contract's draft section gives them as rules 1 to 5):

- `ctx.patched(id) -> bool` is synchronous, in async and sync handlers alike: its answer comes from the outline loaded before the handler started, so it can sit in an `if`. The outline is read with the first page of checkpoints (an SDK may pipeline the two) at every attempt above epoch 1; at epoch 1, `last_seq` is −1 and there are no patches.
- The id is checked first (the name rule, the `ripresa:` prefix); an invalid one is the SDK's value-profile error. Like every durable call, `ctx.patched` is refused inside a step's function, and fails at once in an attempt that a refused call has spent (section 6 item 19 (b)).
- A taken patch's record joins the ordered flush that survived step failures use: it is written before the next durable call looks its seq up, and before any outcome (`complete`, `fail`, `continue_as_new`, a suspension). `stored` and `exists` are success; `conflict` is nondeterminism (quarantine, naming the returned seq, kind and name as recorded and `{"kind": "patch", "name": id}` as replayed); `quarantined` stops the attempt like any engine-made quarantine; `RP003` is the bound error (`task_bound`, bound `patches`); `lease_lost` as always. A refusal with an SQLSTATE spends the attempt (item 19 (b)) and is raised by the call whose lookup flushed it; no answer ends the attempt (item 19 (a)).

```python
@app.task("checkout", queue="shop")
async def checkout(ctx, order: Order) -> Receipt:
    seat = await ctx.step("reserve", reserve, order)
    if ctx.patched("charge-in-cents"):          # 2026-11: amounts in cents
        charge = await ctx.step("charge-cents", charge_cents, order)
    else:
        charge = await ctx.step("charge", charge_units, order)
    return Receipt(seat=seat, charge=charge)
```

**The cases.**

- *Does a patch take a seq only when it's recorded?* Never, recorded or not. *What does a replay do when the checkpoint at the current seq isn't a patch, or is a different patch?* A replay never meets a patch at a seq. The checkpoint at `k` matters only through rule 3: any checkpoint at `k` or later means the run passed the point, whatever its kind.

- *Two patches in a row:* independent ids, each decided by the rule; neither occupies a seq, so their order, or a later deploy adding a third between them, aligns nothing.
- *A patch around a removed operation:* `if not ctx.patched("drop-audit"): await ctx.step("audit", ...)`. An old history holds `audit` at `k`: false, and the step replays. A new run records the patch and makes no `audit` step.
- *A patch around an added operation:* `if ctx.patched("add-fraud-check"): await ctx.step("fraud", ...)`. An old history holds the next operation at `k`: false, and the run goes on as recorded.
- *Inside a step's function:* refused, before anything is recorded. A step's body runs and is recorded once and never replayed, so code inside it can change freely; a patch there would have no place in the run's order.
- *Around a spawn or a wait:* the patch decides which spawn or wait is made, and the spawn's name (the child task's name by default) and the wait's are checked as usual. A task suspended in a wait recorded at `w` before the deploy replays to the wait; a patch after it is called with `k = w + 1`, past the history: true, since the task hadn't reached the change.
- *How the SQL tells a patch from a divergence:* a patch never occupies a seq, so a `conflict` at a seq never involves one. `patched` itself answers `conflict` only when the SDK answered true while the run's history holds a checkpoint at `k` or later, which is an SDK fault or a change in the code's order of calls; either is nondeterminism.
- *A patch's call sites move between deploys* (the first call of an id moves later in the code): a task between the old and new site is decided by the new site. Moving a patch's first call is a code change like any other, which the offline replay checks.

**Retiring a patch.** Delete the `ctx.patched(id)` call and the old branch, keeping the new one. There is no `deprecate_patch` step: a recorded patch occupies no seq, so a run that took it replays the new-only code unchanged, and its record stays as history. It is safe once no live task can still replay the old path, which means no live task that passed the call site without taking the patch. Such a task was started (first claimed: `tasks.started_at`, which retries and `resume` keep and `continue_as_new` clears) before every worker ran the patched code. An operator knows it in two ways:

1. The version inventory (section 2.5) shows, for each (queue, task, version), when its oldest live task was enqueued, and whether that is proven (`oldest.exact`). Once a proven oldest is later than the end of the patched code's rollout, every patch rolled out before then can go: a task enqueued after the rollout started after it. An oldest that isn't proven (more than 1,000 ready tasks, or a running set read across calls) authorizes nothing, and the CLI says so. The signal is conservative: a task enqueued earlier but first claimed after the rollout, or a long-lived workflow whose current run began after it (`continue_as_new` keeps the task's id and enqueue time), took the patch too, and holds the signal back until it ends.
2. Exactly, for the tasks exported: `ripresa export --live` and `python -m ripresa replay` with the retiring code (section 2.4). A task that still needs the old path diverges there instead of in production.

A per-patch read for 1.1, `patch_status(queue, task, id, rolled_out_at)`, would count the live tasks started before the rollout without the patch recorded, within the reads' budget. Retired ids aren't reused: a later change takes a new id, since a run that recorded the old one would answer true.

**Alternatives.**

- *A patch checkpoint at the next seq, taken only when recorded* (Temporal's marker, in Ripresa's global numbering). A replay that finds the patch at `k` answers true and consumes `k`; anything else, or a gap with later history, answers false without consuming it; the end of the history records and answers true. It covers the cases above, but: the SDK must know whether `k` is consumed before the next call reserves a seq, synchronously; a recorded patch meeting the code's patches in another order (a patch added before an existing one) must not be consumed by the wrong id; and retiring takes two deploys, since deleting the call leaves the recorded patch at `k`, where the next operation finds it and answers `conflict`. A `deprecate_patch(id)` that consumes a recorded patch and records nothing must ship first, and removing it later needs to know that no live history holds the patch, which is a history scan. Letting non-patch calls step over patch checkpoints merges the two deploys but makes a call's seq differ from its position, and a run of consecutive patches ambiguous.
- *The SDK's flush order alone, without the engine's `conflict`:* an SDK that recorded an operation before the pending patch would make the next replay answer false in a run that took the new path, silently. The engine's check costs one probe on a rare call, and holds at READ COMMITTED (above).
- *Recording false answers too:* false is derived from the history and stable, and a record would cost a write on replays. It would add diagnostics only.
- *A table of its own for patches:* `continue_as_new`, retention, `purge`, E17's moves, the invariant catalog and conformance's readers would each have to learn it; the negative seqs reuse all of them.
- *An awaitable `patched()` that asks the engine:* its answer would arrive after a call made beside it (`asyncio.gather`) may have reserved its seq, and every first call of an id in every attempt would cost a round trip. The outline costs one read per replaying attempt, sent with the first page.
- *Version bumps only:* every change would need a deployment that keeps the old version running until its tasks drain. Patches are for small changes in place; versions (sections 2.5 and 2.6) for large ones.

**Costs.** One `replay_outline` per attempt above epoch 1, two index probes, sent with the first page of checkpoints; one `patched` call per change id per run that takes it, an index probe and an insert.

### 2.2 Step identity

**Decision: the global seq with the kind and name checked meets E11's purpose, more strictly than a sequence per name, and nothing changes in the engine or the SDKs.** The conformance suite gains Absurd's case and two more (section 2.8), and E11's scope line should say what Ripresa does (decided after round 1: the line is reworded).

- Absurd builds a step's identity as a string, the name plus an automatic occurrence suffix (`x`, `x#2`, ...), so a user's step named `x#2` takes the identity of the second `x`: `x`, `x`, `x#2` returned `[1, 2, 2]` ([evidence](../../research/astra/evidence.md), item 5). pgtask keys a step by name and occurrence, with occurrence 0 by default, so `x` three times returns `[1, 1, 1]` ([pgtask report](../../research/pgtask-report.md#absurds-other-findings-re-run)).
- Ripresa's identity is `(task, run, seq)`: a run's third durable call is seq 2 whatever it is called, and its kind and name are checked there, never used to find it. No string is built from a name, so no name can collide with another: `x`, `x`, `x#2` are seqs 0, 1 and 2 and return `[1, 2, 3]`. `flow.e2e.ts:170` shows it with `x`, `x`, a sleep, `x`.
- A sequence per name (`x`#1, `x`#2, `y`#1) would avoid suffix collisions too, but it would accept a reorder of differently named steps (`a; b` becoming `b; a` matches by name and occurrence), and E11's first Done-when line requires a reorder to be caught. The global seq catches reorders, renames and removals alike.
- Concurrent calls reserve their seq synchronously in program order (section 6 item 11), so `asyncio.gather` over steps numbers them the same way on every replay.
- Explicit keys are section 6 item 20's idempotency keys, `<task_id>:<seq>:<name>` (with `r<run>` from the second run), stable across attempts and distinct for every call. A user key that replaced the position as the identity isn't offered: two calls could then share an identity, which is the collision E11 rules out, and a reorder couldn't be detected.

### 2.3 Nondeterminism detection's diff

**Decision: the quarantine reason is exactly `{"type": "nondeterminism", "message", "seq", "replayed": {"kind", "name"}, "recorded": {"kind", "name"}}`, in every SDK.**

| Member | Meaning |
|---|---|
| `seq` | the first seq at which the run and its history disagree |
| `replayed` | what the code did there: the durable call's `kind` and `name`; `{"kind": "return"}` (no `name`) for a handler that returned while recorded checkpoints remain; `{"kind": "patch", "name": <id>}` for a patch the engine answered `conflict` |
| `recorded` | the `kind` and `name` of the checkpoint the history holds at `seq` |
| `message` | the SDK's text, at most 4,000 characters, which may name kinds, names, seqs and a failure's class, never a value |

- *A divergence within one kind and name* (E06 rule 3's child-wait checks: another mode, count, index or child; a recorded timeout for a call without one; a recorded step failure whose class the code can't rebuild; a record found holding another outcome than the run acted on, E08 rule 10): `replayed` and `recorded` are equal, and `message` says which check failed without the values compared ("the recorded child wait has another mode or other children than the call").
- *Nothing else, by section 6 item 18:* no values, payloads or results, and no other member. Python records `recorded.note` (`_run.py:342`) and `recorded.error.module` and `.type` (`_run.py:697`) today; its E11 round moves both into the message. Conformance compares `type`, `seq`, `replayed` and `recorded`, never the message.
- *A replay that ends early,* where the handler returns with recorded checkpoints left: `seq` is the lowest recorded seq at or above the run's next seq, `recorded` that checkpoint's kind and name, `replayed` `{"kind": "return"}`. The task is quarantined, not completed (decided). A handler that raises with history left isn't nondeterminism: the attempt fails and its retries replay again, since a failure may be transient. The offline replay reports it as `raised` (section 2.4).

**What an operator sees.** `ripresa tasks list --state quarantined` already shows the error's type. `ripresa tasks show` prints the error as JSON today (`cli/src/commands/tasks.ts:161`); E11's CLI round renders a nondeterminism reason from its members:

```
state:     quarantined: nondeterminism
diverged:  at seq 4 the code ran step 'charge-cents'; the history has step 'charge'
           The deployed code doesn't replay this task's history. Deploy code that does
           (ctx.patched around the change, or the old version's handler), then
           `ripresa tasks resume <id>`, or cancel it with `ripresa tasks cancel <id>`.
```

An early return reads `at seq 7 the handler returned; the history has step 'notify'`. `--json` keeps the object as stored. The version inventory counts quarantined tasks per version (section 2.5), and `task_detail` gains the run's patches (names, up to 20, with a count), since a patch is part of what a replay decides.

### 2.4 Offline replay

**Decision: the engine exports histories through an observer's read, the CLI writes them as JSON lines (`ripresa export`), and each SDK replays them with the application's own code (`python -m ripresa replay`). The CLI's `replay` is dropped from E19.**

#### Export

`export_page(p_filter jsonb, p_after jsonb default null, p_limit int default 100)` returns `setof jsonb`, one line each, the last a `{"type": "page", "next", "scanned", "bytes"}` line (file `870_export.sql`).

- **Who:** the observer role, never the administrator alone: observers already read results, checkpoints and children's rows (`task`, `checkpoints`, `wait_results`), and operators act on tasks without reading the data in them (decided after CLI review 1). It writes nothing, so it runs on a hot standby, away from the primary's workload.
- **What:** `p_filter` takes `queue`, `task`, `version`, `which` (`live`, the default: every state but the three final ones; `finished`; `all`), `task_ids` (up to 1,000), `before_id` and `no_results` (leave each task's own result out: a replay doesn't need it). Live tasks of a (queue, task) come through the version inventory's index, `tasks_ready` and the running set (section 2.5); any other selection walks ids downwards (newest first, UUIDv7), filtering row by row within the budget, as `list_tasks` does.
- **Bounds:** the reads' rules ("Operator reads (E19)"): plans that keep to indexes, at most `cli_scan_rows()` (10,000) index entries a call, and at most 32 MiB of `jsonb` text, of which a single value takes at most 1 MiB, so a call always returns at least one whole line. A task whose history doesn't fit goes on in the next call, in the same transaction (below): the cursor names the task, the part, the last seq or index written, and the transaction's token.

Each task's lines come together, in this order, and end with its `end` line; a file is the CLI's header line and the pages' lines without their `page` lines (format 1):

```
{"type":"export","format":1,"protocol":1,"exported_at":"2030-01-01T00:00:00.000000Z","source_hash":"...","snapshot":"task","filter":{"queue":"shop","task":"checkout","which":"live"}}
{"type":"task","task_id":"01929d5e-...","queue":"shop","task":"checkout","version":2,"state":"waiting","run":1,"epoch":3,"failures":0,"payload":{"order":42},"headers":{},"enqueued_at":"...","started_at":"...","finished_at":null,"result":null,"error":null,"parent_id":null,"root_id":"01929d5e-..."}
{"type":"attempt","task_id":"01929d5e-...","epoch":1,"outcome":"suspended","started_at":"...","ended_at":"...","error_type":null}
{"type":"checkpoint","task_id":"01929d5e-...","seq":-1,"kind":"patch","name":"charge-in-cents","value":{"seq":1},"epoch":1,"written_by":"holder","created_at":"..."}
{"type":"checkpoint","task_id":"01929d5e-...","seq":0,"kind":"step","name":"reserve","value":{"ok":"12A"},"epoch":1,"written_by":"holder","created_at":"..."}
{"type":"wait_result","task_id":"01929d5e-...","seq":3,"idx":0,"child_id":"01929d60-...","state":"succeeded","result":{"ok":true},"error":null}
{"type":"end","task_id":"01929d5e-...","attempts":3,"checkpoints":5,"wait_results":1}
```

Attempts come in epoch order, checkpoints in seq order (patches first, at their negative seqs), children's rows by seq and index. The replay replays a task only when its lines end with its `end` line and that line's counts match the lines it read; otherwise the task is `skipped` (a file cut short, or spliced). It refuses a format it doesn't know. `ripresa export [--queue Q] [--task T] [--version V] [--live|--finished|--all] [--ids FILE] [--limit 10000] [--no-results] [--snapshot task|whole] [--out FILE]` pages until its limit of tasks, stopping only at a task's end, writes the file, and reports tasks, lines, bytes, tasks left out and whether a page was capped on stderr.

**One snapshot per task.** Without one, ordinary READ COMMITTED pages can cross a write behind the cursor. Astra's probe exports step `base` at seq 0, then a worker takes patch `p` at `k = 1` (seq −1) and records step `compute` at seq 1, and the next page, reading seqs above 0, exports `compute` without `p`. Production answers `p` true, and the exported history answers false. So every line of a task is read under one snapshot, and a task whose history changed while it was exported never gets an `end` line:

- *Within one call,* every line comes from one statement's snapshot, at any isolation level. Most tasks fit in one call.
- *Across calls* (round 3, Astra's B3), a task goes on only in the transaction that read its first page, and only when that transaction is `REPEATABLE READ` or `SERIALIZABLE`, `READ ONLY`, and holds no xid, so that it has written nothing (round 4). Such a transaction reads every statement under its first snapshot, so no row the pages read changes for it between them, by another session or by itself. The engine enforces it:
  - A call that stops inside a task in such a transaction gives the `page` line's `next` a `txn` token: a random UUID (`gen_random_uuid()`) kept in a transaction-local setting, `set_config('ripresa.export_txn', token, true)`. The transaction's first such call makes it and later ones reuse it. In a READ COMMITTED or read-write transaction `next` gets no token. In a `REPEATABLE READ` or `SERIALIZABLE` `READ ONLY` transaction that holds an xid (`pg_current_xact_id_if_assigned()` isn't null) the call raises `25000` instead of giving one (round 4).
  - A call given a cursor inside a task raises `25000` ("export continues a task only in the transaction that began it") before it returns a line, unless the cursor has a token, the call's transaction is `REPEATABLE READ` or `SERIALIZABLE` (`current_setting('transaction_isolation')`) and read-only (`transaction_read_only`), its `ripresa.export_txn` holds that token, and it holds no xid (`pg_current_xact_id_if_assigned() is null`, round 4). So a continuation in another transaction, in the same session or another, at another level, read-write, or in a transaction that has written anything raises `25000`, and a READ COMMITTED client exports a task that fits in one call and nothing longer.
  - *Why the token names one snapshot.* A setting made with `set_config(..., true)` lasts until its transaction ends, and goes with a savepoint rolled back over it. A transaction's level can't change after its first query ("SET TRANSACTION ISOLATION LEVEL must be called before any query"), nor in a subtransaction, and the continuation checks it again anyway. A REPEATABLE READ or SERIALIZABLE transaction computes its snapshot once and returns it to every later statement (`GetTransactionSnapshot`, `snapmgr.c` 253-262 on REL_17_STABLE), with its `subxip` on a standby. Nothing that commits after it, between the boundaries or not, changes what it reads (PostgreSQL's MVCC caveats aside: `TRUNCATE` and the table-rewriting forms of `ALTER TABLE`, which no engine path runs on these tables). What a later page reads can differ only by the transaction's own writes, and the xid check rules those out.
  - *Why no xid means no write* (round 4, Astra's review of round 3). Round 3 took read-only mode as proof that the transaction writes nothing, and it isn't one. A read-only transaction can't become read-write (`25001`), nor can a subtransaction inside one, but a read-only subtransaction of a read-write transaction can be released, and `CommitSubTransaction` then restores the parent's read-write mode, while the token set inside it survives. Astra's trace takes page one in such a subtransaction, releases it, replaces the run, sets `READ ONLY` again and continues with the unchanged token, and round 3's checks accept it at both levels. The xid can't be got round that way. Every write to a table, ordinary, unlogged or temporary, takes the current transaction's xid, and a subtransaction's xid is assigned only after its parents' are, the top level's included. The top-level xid then stays assigned until the top-level transaction ends, whether that subtransaction commits or rolls back, and `pg_current_xact_id_if_assigned()` returns it. So a continuation that finds none proves that its transaction has written nothing since it began, before its first page or between its pages, under any savepoint, and its pages read one snapshot. The table below gives the sources for 15 to 18; probe P6 shows each kind of write assigning the xid on 17, and Astra's trace refused with `25000` at both levels. The check refuses more than it must, never less: a row lock, `pg_current_xact_id()` and a write to a temporary table, which a READ ONLY transaction may make, assign an xid without changing what the pages read, and a write rolled back with its subtransaction leaves its xid behind. After any of them the next continuation raises `25000`. The level and read-only checks stay as they were.
  - *On a hot standby* every transaction is read-only (`StartTransaction` sets `XactReadOnly` during recovery: `xact.c` 2052-2053 in 15, 2063-2064 in 16, 2091-2092 in 17, 2140-2141 in 18), `SERIALIZABLE` isn't available, and no transaction holds an xid (`GetNewTransactionId` raises during recovery: `varsup.c` 76 in 15 and 16, 103 in 17 and 18), so `pg_current_xact_id_if_assigned()` is null there. One REPEATABLE READ transaction keeps one snapshot, so the same protocol holds, and the CLI's transaction meets it.
  - *A copied token.* The setting can be set by any role, so a client could copy a token into another transaction on purpose. That spoils only its own export: the file is the client's output, which it can write as it likes anyway. The refusal is for clients that ignore the protocol, and it catches every one of them.
  - *Round 2's digest is dropped.* The SHA-256 of `pg_current_snapshot()` doesn't identify a snapshot. On a hot standby the running xids are in `subxip`, which it doesn't serialize (`procarray.c` 2399-2400, `xid8funcs.c` 383-397 on REL_17_STABLE): a transaction between the boundaries commits and the digest stays the same. On a primary it leaves out the exporter's own transaction and command id, so a read-write exporter sees its own writes under an unchanged digest. Astra's probe has both pages hashed `2278808952cf…`, the run replaced between them by the exporter itself, and an `end` line whose count matches a mixed history.
  - *The virtual transaction id* would name the transaction too and can't be copied, but SQL reads it only from `pg_locks`, which copies the whole lock table under all 16 lock partitions on every call. The setting costs nothing shared, and wake arming already keeps a transaction-local setting the same way (`ripresa.wake_marks`, `600_notify.sql`).
- *The CLI* reads every page in a `REPEATABLE READ READ ONLY` transaction. That transaction never holds an xid: it can't write Ripresa's tables or lock their rows (`25006`), and the CLI writes no temporary table and calls nothing that assigns one. It commits whenever a page ends at a task boundary, so a snapshot lives for the pages of at most one task that runs across calls, never for the whole export. It holds each task's lines until their `end` line and writes them then: in memory up to 64 MiB, then in a temporary file. When a continuation fails (`25000`, or `40001` for a standby's recovery conflict, or a lost connection), it rolls back, drops the task's held lines and starts the task again from its first line in a new transaction, at most three times. After that it leaves the task out, writes none of its lines, names it on stderr and counts it as `incomplete` in its summary, and exits 7 when any task was left out.
- *The engine refuses, the CLI restarts.* So a client that ignores the protocol gets an error, not an `end` line, and the replay skips the task's partial lines.

What that gives the cases Astra named, for a task read across two calls:

| Between the pages | In the CLI's transaction | A continuation in another transaction, at READ COMMITTED, read-write, or holding an xid |
|---|---|---|
| a patch is inserted (round 1's probe) | the history as of the snapshot, without the patch, and its `end` line: the replay decides `p` as production would have at that point | `25000`, no `end` line |
| `continue_as_new` replaces the run | the old run, whole | `25000` |
| the exporter replaces the run itself (round 2's probe) | impossible: a read-only transaction writes nothing (`25006`) | `25000`: a read-write first page gives no token, and a read-write continuation is refused |
| the exporter's transaction is read-write, took the first page in a read-only savepoint, releases it, replaces the run and sets `READ ONLY` again (round 3's review, Astra's trace) | impossible: the CLI's transaction is read-only from its start, so no savepoint in it can be read-write (`25001`), and it writes nothing (`25006`) | `25000`: the replacement assigned the transaction's xid, which the release and `SET TRANSACTION READ ONLY` leave assigned (probe P6, at REPEATABLE READ and SERIALIZABLE) |
| retention deletes the task | the task as of the snapshot, whole | `25000` |
| on a hot standby, a transaction between the snapshot's boundaries commits | the history as of the snapshot | `25000`, whatever `pg_current_snapshot()` says |

Round 4's xid rule in PostgreSQL's sources, the same in 15 to 18 (probe P6 ran on 17.11):

| What | 15 | 16 | 17 | 18 |
|---|---|---|---|---|
| `heapam.c`: `heap_insert`, `heap_multi_insert`, `heap_delete` and `heap_update` take `GetCurrentTransactionId()`, whatever the table's persistence | 2108, 2352, 2754, 3222 | 1889, 2160, 2584, 3054 | 2113, 2408, 2860, 3354 | 2086, 2383, 2835, 3329 |
| `heapam.c` `heap_lock_tuple`: a row lock's xmax from `GetCurrentTransactionId()` | 5113 | 4978 | 5402 | 5378 |
| `xact.c`: `GetCurrentTransactionId` assigns the current (sub)transaction's xid; `AssignTransactionId` assigns its parents' first | 441-446, 640-666 | 445-450, 644-670 | 452-457, 653-679 | 455-460, 656-682 |
| `xact.c`: `XactTopFullTransactionId` set when the top level's xid is assigned, and cleared only by the top-level transaction's commit, prepare and cleanup | 693; 2391, 2678, 2921 | 697; 2403, 2690, 2933 | 706; 2458, 2749, 2998 | 709; 2512, 2808, 3061 |
| `xid8funcs.c` `pg_current_xact_id_if_assigned`: `GetTopFullTransactionIdIfAny()`, null when there is none | 384-392 | 391-399 | 352-360 | 352-360 |
| `xact.c` `CommitSubTransaction`: the parent's read-write mode restored (Astra's trace) | 5031 | 5052 | 5163 | 5219 |
| `variable.c` `check_transaction_read_only`: read-write refused in a read-only transaction's subtransaction and after its first snapshot (`25001`) | 486-508 | 544-566 | 544-566 | 546-568 |
| `execMain.c` `ExecCheckXactReadOnly`: a read-only transaction may write temporary tables | 780 | 809 | 807 | 817 |
| `varsup.c`: no xid during recovery | 76 | 76 | 103 | 103 |

The export as a whole isn't one point in time: each task is read under its own snapshot. A selection that walks several structures (the live tasks of a key, section 2.5) across pages can therefore miss a task that moves between them between two pages, or meet it twice. The replay keeps the first complete copy of a task id, and the CLI's summary says the export isn't a point in time. `--snapshot whole` keeps one REPEATABLE READ transaction for the whole export (`"snapshot": "whole"` in the header): one point in time, no task missed or met twice.

The costs that decided between the options:

- *A snapshot per task* (the default). The snapshot holds back vacuum's horizon for the pages of one task: usually one call, at most a task's history divided by 32 MiB. On a hot standby a recovery conflict can cancel any of its queries, and the CLI restarts that one task (at most three times, then leaves it out). `max_standby_streaming_delay` (30 s by default) isn't a time each query is promised (round 4, from Astra's review of round 2): it bounds how long the standby may take to apply WAL once it has received it, so after one conflict has held replay up, the next conflicting query gets what is left of that time, possibly none, until replay has caught up (PostgreSQL's documentation of the setting, and "Handling Query Conflicts"). A snapshot per task keeps each cancellation to one task's pages.
- *One snapshot for the whole export* (`--snapshot whole`). On a primary it holds back vacuum for the export's whole run: minutes for 10,000 tasks, longer for more, with dead tuples piling up in the busiest tables (`tasks`, `checkpoints`) meanwhile. On a standby a recovery conflict can cancel it at any point, for as long as it runs. `hot_standby_feedback` removes one kind of conflict, vacuum's cleanup of rows the snapshot can still see, once the standby's feedback has reached the primary, and moves that bloat to the primary. It leaves the others (round 4): the replay of an `AccessExclusiveLock` (DDL, `LOCK`, and a vacuum truncating a table's empty end pages), a buffer pin held where replay must clean a page, a dropped tablespace or database, and a deadlock with the startup process, which `pg_stat_database_conflicts` counts apart (`confl_lock`, `confl_bufferpin`, `confl_tablespace`, `confl_deadlock`). A whole export can't restart one task without leaving its point in time, so a cancelled one stops: the tasks it wrote are whole and of the one snapshot, and the CLI counts the rest as left out and exits 7 (proposed, E19's to confirm). The CLI says so when the flag is given.
- *A validation protocol* (a history generation that each task's last page checks, restarting or marking the task). It needs a generation that every change to a task's history moves: patches, checkpoints, attempts, children's rows and the task row itself. `put_checkpoint` writes no task tuple, so that is a witness write on every checkpoint, B2's rejected hot-path cost. The alternative, a summary compared at the end (run, epoch, counts and highest and lowest seq), is complete only as long as the summary keeps up with every kind of change to every table a history spans. Rejected.

**Privacy.** The file holds payloads, step values, children's results, messages and, unless `--no-results`, results: it is production data, and the CLI says so when it writes one. Redaction can't keep a replay exact in general, because a replay hands the recorded values to the handler and the handler branches on them. So 1.0 offers `--no-results`, and E20's encryption codec (section 2.7) keeps values encrypted in the file, the replay decrypting them with the application's codec where its keys are. 1.1 may add `--redact <path>`, replacing values with placeholders of the same JSON type, valid only where the code doesn't branch on them, with the report naming the tasks redacted.

#### Replay

`python -m ripresa replay --app module:app --histories FILE [--task NAME] [--workers N] [--json] [--fail-on raised,unserved]`. It is Python's because the handlers are; the TypeScript SDK ships its own in 1.1. The CLI can't run handlers: a wrapper would need the application's Python environment and import path, which is where the SDK's command already runs. So E19's `replay` goes (decided after round 1, E19 updated), and `export` stays in the CLI.

**What "no side effects" means.** The replay runs each handler through the SDK's own replay machinery against a history read from the file: no database connection, no lease, no engine call. Every durable call is answered from the history exactly as a worker's prefetched history answers it, so the checks are the worker's own (sections 2.1 and 2.3).

- *Steps and transactional steps:* `{"ok"}` is returned and `{"error"}` raised (rebuilt as in production); the step's function and its transaction never run.
- *Sleeps:* a recorded sleep with history after it is over; one that ends the history ends the replay there (the task is asleep in production).
- *Waits and receives:* a recorded outcome is replayed, children's rows from the `wait_result` lines; a wait with no recorded outcome ends the replay (the task is waiting).
- *Spawns and sends:* the recorded handle or delivery is returned; nothing is created or sent.
- *`ctx.patched`:* decided by section 2.1's rule from the file's patches and highest seq.
- *`continue_as_new`:* ends the replay; the next run starts empty.
- *The end of the recorded history:* the first durable call with no checkpoint at its seq ends the replay. With nothing recorded after it, production would run on live from there; with checkpoints after it (a gap: a call the recorded attempt didn't finish), running past it would need the call's live result. Both are `compatible` up to that seq, and the report gives it.
- *Code outside durable calls* runs, as on every replay in production; handlers keep their effects in steps.
- Leases, deadlines, cancellation and the database clock aren't simulated: the replay checks histories, not timing.

**The report.** One status per task:

| Status | Meaning |
|---|---|
| `compatible` | the code replayed the whole recorded history: it returned at the end of a finished history, or reached the end of a live one (or a gap), whose seq the report gives |
| `diverged` | the first diverging seq, with `replayed` and `recorded` as in section 2.3 |
| `undecodable` | a payload or recorded value the application's codec can't read, naming the codec id (section 2.7) or the field, never the value |
| `raised` | the handler raised, outside a replayed step failure, before the end of its history |
| `unserved` | the application registers no handler for the task's (task, version) |
| `skipped` | the task's lines end without its `end` line, or with one whose counts don't match them |

Totals follow by status and by (task, version). The exit status is 0 when nothing diverged or was undecodable (and, with `--fail-on`, nothing raised or was unserved), 1 otherwise, and 2 for a usage error or a file it can't read. `--json` writes a line per task and a summary line. Finished tasks replay too: a corpus of recent histories shows that the new code still takes the paths the old one took, while live tasks are the ones it must replay exactly.

**Time for 10,000 histories, estimated.** The file's lines decode at about 20 µs each for lines of a few hundred bytes. Each replayed durable call costs the SDK a coroutine, a dictionary lookup and a decode through the codec, about 50 to 100 µs. A history of 20 durable calls (about 25 lines) then takes about 2.5 ms, so 10,000 take about 25 s in one process, and about 8 s with `--workers 4` (a process each, tasks dealt in turn), plus the interpreter and the application's import, a second or two. The build round's heavy test measures it (section 2.9).

### 2.5 Version inventory

**Decision: a new operator read, `version_inventory`, counts each (queue, task, version)'s live tasks by state through one new partial index, shows the oldest, the live workers that register it and its drain, and keeps to the reads' rules; `ripresa versions` prints it.** `ready_versions` stays as it is (protocol 1).

*Later, on E18's per-key gauges* (the coordinator, after E18's design round 1 and E11's round 4): E11's engine rounds build the inventory and the drain's exact count (section 2.6, step 5) as written here, with `tasks_versions`. E18's build round 7 moves both onto E18's per-key gauges once E18's design passes: the inventory then reads the gauges, keeps a bounded probe for sleeping tasks and drops `tasks_versions`, and the drain's count reads an exact-now per-key read that says when it can't answer, in which case the drain never reports `empty`.

`version_inventory(p_queue text default null, p_live_ms int default 30000, p_after jsonb default null, p_limit int default 100)` returns one `jsonb` (file `860_inventory.sql`, observer and administrator):

```
{"versions": [{"queue", "task", "version",
               "ready", "scheduled", "sleeping", "held", "waiting", "running", "quarantined",
               "capped": [fields], "oldest": {"task_id", "state", "enqueued_at", "exact"},
               "ready_since", "workers", "stranded": true | false | null,
               "drain": null | {"state", "since"}}],
 "running_seen": [{"key", "count"}],
 "next": {"key", "running_after"}, "capped", "running_exact", "workers_exact"}
```

- **States.** `scheduled` is a scheduled task that hasn't run in its current run (a delayed enqueue, `started_at` null); `sleeping` one that has (a durable sleep or a retry's backoff), which needs this version's code to go on. `quarantined` counts too: a resumed task needs its version as much as any. Finished tasks don't.
- **The index.** `tasks_versions (queue, task, handler_version, state, id) where state in ('scheduled', 'held', 'waiting', 'quarantined')`. Each key's tasks in those states are a range, counted to 1,000 each, and the range's first entry is its oldest by id (UUIDv7: enqueue order). Only the transitions into those states add an entry: a delayed enqueue, a sleep, a retry with a backoff, a wait, a hold and a quarantine, the same ones that add a `tasks_listed` entry today. A hold includes flow control's: an immediate enqueue held, or a ready task a claim parks, when its queue or key has no free slot. A non-HOT update of a task that stays in one of those states adds an entry too, as for every index of the tasks table (a parent's row written when its child finishes, say). Completions, renewals, and claims and immediate enqueues that flow control doesn't hold never touch it (engine round 1's review, B1, and its re-review's S1: the bench gate measures representative scheduled and held inserts and updates, `enqueue_delayed_buffers`, `sleep_buffers`, `enqueue_held_buffers` and `claim_park_buffers`; retries, waits and quarantines pay the same one entry, unmeasured). Splitting `scheduled` from `sleeping` reads the counted rows' `started_at` within the same budget: the two share the `scheduled` state's one range and its one cap of 1,000 (round 3, Astra's S4).
- **Ready and running.** Ready tasks come from `tasks_ready`, counted per key to 1,000 as `ready_versions` does, with the head's ready time (`ready_since`). Running tasks come from the running set (`tasks_running`, in id order), read once a page, at most an eighth of the budget (1,250 entries), from `next.running_after`.
- **Keys.** The page's keys are the union, in key order, of two skip scans (along `tasks_ready` and along `tasks_versions`, one probe per key), the keys met in the running set, and the drained keys (`version_drains`, section 2.6), so a drained key with nothing left still shows. `next` is `{"key": [queue, task, version], "running_after": id | null}`.
- **Workers and stranded work.** `workers` counts the live workers (seen within `p_live_ms`, not draining) whose registration names the queue and the task at that version. The workers are read once a page, at most a quarter of the budget (2,500 rows). A key is `stranded` when it has live tasks other than quarantined ones and it is proven that no such worker exists.
- **Bounds.** "Operator reads (E19)": plans that keep to indexes, one budget of `cli_scan_rows()` (10,000) index entries a call, each count capped at 1,000, a key the budget can't finish left to the next page (`capped` on the page). `budget.e2e.ts` and `plans.e2e.ts` gain it.

**What each field knows** (round 2, Astra's S2). Every source above is capped, and a capped read can't prove an absence or an extreme. So each field says whether it is exact, a lower bound, or unknown (`null`), and only exact facts feed a decision:

| Field | Source and cap | Exact when | Otherwise | How a reader continues |
|---|---|---|---|---|
| `ready`, `held`, `waiting`, `quarantined` | the key's range in `tasks_ready` or in `tasks_versions` (per state), counted to 1,000 | the range was read to its end: below 1,000 | a lower bound, named in the key's `capped` | none: a count at 1,000 stays a lower bound; the drain's exact check (section 2.6) doesn't use it |
| `scheduled`, `sleeping` | one range, the key's `scheduled` state in `tasks_versions`, counted to 1,000 and split by `started_at` (round 3, Astra's S4) | that range was read to its end: their sum below 1,000. Then both are exact | both lower bounds whenever the range reached 1,000, a 0 included (1,000 delayed tasks before 1,000 sleeping ones read as 1,000 and 0, though 1,000 sleep), both named in `capped` | as above: exactness comes from the source range's end, never from a split count being below 1,000 |
| `running` | the running set in id order, 1,250 entries a call | the call read the whole set (`running_exact`): exact for every key | when the set runs across calls, `null` on the key-ordered rows; each call lists the keys it met in its part of the set, with their counts, as `running_seen` | `next.running_after` continues the set's scan; the CLI pages until it is null and adds the keys met only there (a running-only key past the first 1,250 entries is found on a later call), showing their counts as lower bounds |
| `oldest` | the first entry of each `tasks_versions` state (exact by construction: the range is in id order), the lowest id among the key's ready entries, and the key's first entry in the running set's id order | `exact` when the key's ready count is exact (all its entries read) and the running set was read whole, or read from its start in this call past an id above the oldest found | `exact` false: the value is an upper bound (the oldest is at least this old). `tasks_ready` is ordered by claim rank and ready time, so its head and its first 1,000 entries don't show the oldest (Astra's probe: min id 2 in the first 1,000, 1 in fact) | none within the budget. Section 2.1's retirement inference is refused, and the CLI says to use `ripresa export --live` and the replay instead |
| `workers` | the live workers, 2,500 a call | the call read every live worker (`workers_exact`) | a lower bound | none: a worker set across calls proves no absence |
| `stranded` | the above | `true` only when the key has a live non-quarantined task (any count of 1 or more, exact or not, proves one) and `workers_exact` with 0 matching workers. `false` when a matching worker was seen, or every non-quarantined count is exact and 0 | `null`: unproven, e.g. the only matching worker beyond the 2,500 read | none |

`ripresa versions` prints a lower bound with `+` (`0+` included), an unknown as `?`, and `oldest` as `≥ <date>` when it isn't exact. It prints the stranded line only for `stranded` true, and says `unknown (more than 2,500 live workers)` for `null`.

The drain never uses these capped fields. `drain_status`'s check (section 2.6, step 5) is one statement after the barrier. It probes the key's head in `tasks_ready` and in each `tasks_versions` state (exact by construction) and reads the whole running set, up to 10 × `cli_scan_rows()` (100,000) entries: `drain_status` is an administrator's call, not a page of a read. A larger running set makes the running part unknown: `live.running` is `null` and the state stays `draining`, never `empty`, until a call can read it whole. Each running entry costs an index tuple and a heap fetch; at 10,000 running tasks that is a few milliseconds a call.
- **Cost.** One index entry on each transition into scheduled, held, waiting or quarantined (about 3 buffers). The bench gate gains `sleep_buffers` and keeps `enqueue_delayed_buffers`, and rebaselines both with the build. If E18's counters come per (queue, task, version, state) and exact for committed tasks, the counts read them, and the index serves only the oldest entry and the export's walk (decided after round 1: the index stays until E18's design shows such counters; E18's design has, and the inventory moves to its gauges, as the note at the head of this section says).

`ripresa versions [--queue Q] [--live-ms MS] [--json]` prints a row per key, `+` after a capped count, and says which keys are stranded:

```
QUEUE  TASK      VERSION  READY  SCHED  SLEEP  HELD  WAIT  RUN  QUAR  OLDEST            WORKERS  DRAIN
shop   checkout  1        1000+      0     12     0    40    0     2  2030-01-01 09:12        0  settling since 10:02
shop   checkout  2            3      0      0     0     1    2     0  2030-01-02 08:00        4  -
stranded: shop checkout version 1 has 1,054+ live tasks and no live worker registers it (all 37 live workers read)
```

`ripresa doctor`'s `versions` check moves to the inventory, so a version with only sleeping or waiting tasks is reported too.

**E11's last Done-when line.** The claims half holds today (section 1.1). The inventory half is a test that grows 10,000 ready tasks of version 1 (1,000,000 with `RIPRESA_E2E_HEAVY=1`) and one worker of version 2: `version_inventory` returns (q, job, 1) with `ready` 1,000 and `capped`, `workers` 0 and `stranded`, reading the same entries at both sizes, and `ripresa versions` prints the stranded line.

**The capped sources' tests** (round 2), each against the field table above:

- *Mixed priorities (Astra's case).* 1,001 ready tasks of a key, the oldest given a lower claim priority, so it is neither the index's head nor among its first 1,000 entries: `oldest.exact` is false, and the CLI refuses the retirement inference. With 10 ready tasks and the same skew, `oldest` is exact and is the lowest id, which isn't the head.
- *A running-only key past the first 1,250 running entries.* 1,250 running tasks of key `a`, then one of key `z`. The first call has `running_exact` false and a `next.running_after`; a later call lists `z` in `running_seen`, and `ripresa versions` shows `z` with `1+` running. `drain_status` for `z`'s key reads the whole running set (1,251 entries) and doesn't report `empty`.
- *The only matching worker beyond the worker budget.* 2,500 live workers of other keys, then the one worker that registers the key: `workers_exact` false, `workers` 0 as a lower bound, `stranded` `null`, not true. With the set inside the budget, `stranded` is false.
- *A capped range split in two (Astra's S4).* 1,000 delayed tasks of a key, then 1,000 sleeping ones with later ids (`/tmp/rv_e11b_inventory.sql`'s vector): `scheduled` 1,000 and `sleeping` 0, both lower bounds and both in `capped`, and `ripresa versions` prints `1000+` and `0+`; `stranded` stays unproven by them. With 999 delayed tasks and 0 sleeping, both counts are exact. With 600 of each, `scheduled` 600 and `sleeping` 400, both lower bounds.
- *A drain whose running part can't be read whole.* A heavy test (`RIPRESA_E2E_HEAVY=1`): 100,001 running tasks keep the state `draining` with `live.running` null. The default suite checks the same rule through the 1,251-entry case.

**Alternatives.** Counting other states through `tasks_listed (state, queue, id)` row by row within the budget: with a million scheduled tasks of version 1 in the queue, version 2's count would read 10,000 of version 1's entries and say only `capped`. Widening `tasks_listed`'s key would change `list_tasks`' order, which is protocol 1. An index over every live state, `ready` included, would add an entry to every immediate enqueue and every promotion on the hot path. Exact counters per key and state are E18's to design (above).

### 2.6 Draining

**Decision: an administrator drains a (queue, task, version); every way of creating a task of it then refuses with a new SQLSTATE, `RP004`; the drain's report says `empty` only once no transaction that could have missed the drain is left and no live task of the version remains; and the drain can be undone.** No enqueue takes a lock for it.

**The functions** (file `855_drains.sql`):

| Function | Returns |
|---|---|
| `drain_version(p_queue text, p_task text, p_version int, p_options jsonb default '{}')` | `draining` (recorded now) or `already_draining`. Administrator. Options `on_behalf_of` and `reason`, as for `cancel`. Audited (`drain_version`, details `{"queue", "task", "version"}`). Records a row of `ripresa.version_drains (queue, task, version, drained_at, actor, on_behalf_of, reason, mark xid8, horizon xid8, settled_at)`, its `mark` the drain's own xid (`pg_current_xact_id()` in the drain's transaction), and adds 1 to the queue's `drains` counter |
| `undrain_version(p_queue text, p_task text, p_version int, p_options jsonb default '{}')` | `undrained` or `not_draining`. Administrator, audited (`undrain_version`). Deletes the row and takes 1 from the counter: enqueues whose snapshot sees it are accepted again, and one whose snapshot still sees the drain is refused, the safe direction |
| `drain_status(p_queue text, p_task text, p_version int)` | one `jsonb`: `{"state": "settling" \| "draining" \| "empty" \| "not_draining", "generation", "live": {per state, exact or null}, "waiting_for": null \| {"pid", "xmin", "xid"} \| {"prepared", "xid"}, "schedules", "drained_at", "settled_at"}`, every member about the generation it names (the drain's mark as text; round 3), `40001` when the drain was undone or redone during the call (below): `settling` until the barrier below has passed, then `draining` while the exact count finds a live task (or can't finish, section 2.5), `empty` when it finds none. Administrator. It advances the drain's bookkeeping (below) and writes nothing else. Before it reads anything it refuses REPEATABLE READ and SERIALIZABLE (`25000`), as `wake_arm` does and `put_queue` does for per-key settings, since its count must read what is committed when it runs; a transaction that already holds an xid (`25000`), since the barrier's horizon must be a new one; and a hot standby (`25006`). The CLI runs it at READ COMMITTED, one call per transaction. `schedules` counts, to 100, the schedules whose definition still names the version |

**What refuses.** Every way of creating a task of a drained key raises `RP004` (`version drained: queue <q> task <t> version <v> takes no new tasks`), with nothing written:

- `enqueue`, `enqueue_many` (the whole batch), `spawn` and schedule occurrences, all through `ripresa.enqueue_checked`, after an idempotency key's reservation, so a repeat of an existing task still returns it with `created = false`, as admission's `RP001` does. The check reads the queue row's `drains` counter, which the enqueue reads already, and probes `version_drains` only when it is above 0: an enqueue on a queue without drains reads nothing more. At REPEATABLE READ and SERIALIZABLE it reads the drain signal first, on every queue (below).
- `continue_as_new` into the drained version, given or kept (`coalesce(p_options.handler_version, the task's)`), after its cancellation check. A continued run is a fresh history and needs no old code, so moving it to a new version is always safe, and a long-lived workflow that kept its version could keep a drained one alive for ever. The SDK raises its drained error in the handler (Python `VersionDrained`, stored type `version_drained`, not retryable), which may call `continue_as_new` again with another version (E06 rule 9 lets a spent attempt continue as new), or return, or raise.
- A schedule's occurrence: the schedules job treats `RP004` as the schedule's own error and quarantines the schedule, with the drain's message, instead of aborting the tick (`tick_error_kind` calls class `RP` fatal today, so `820_schedule_tick.sql` gains the case beside `RP001`). A new definition lifts the quarantine, which is what the redeployed application's `reconcile_schedules` does when it declares the new version.
- `spawn` on a replay finds its checkpoint and creates nothing, so it is never refused. A first-run spawn refused with `RP004` follows section 6 item 19 (b), like `RP003`.
- On the application's own connection, inside its transaction, SDKs map `RP004` and raise without retrying (section 6 item 17).

Claims aren't affected: workers of the drained version go on claiming its tasks until none is left. `resume` of a task of a drained version is allowed, since it creates no task: the task is live again, the drain's report goes back from `empty` to `draining` until it's gone (the barrier stays passed: a resume creates no task an enqueue could have missed), and `ripresa tasks resume` warns.

**The race between a drain and an enqueue in flight** (STATUS, "Stale snapshots"). An enqueue reads the counter and the drain table from its snapshot; a drain that commits after that snapshot is missed, and the enqueue commits a task of the drained version. Making every enqueue's read conflict with the drain would cost each one a row lock or a write, so a READ COMMITTED enqueue doesn't; instead the drain's report waits until every transaction that could have missed the drain has ended, as `CREATE INDEX CONCURRENTLY` waits for older snapshots. A drain applies to the enqueues whose snapshot sees it, the exception the rule allows for a setting documented to apply from the next call, and its report is exact at every isolation level. Probe P1 (Part 3) checked what PostgreSQL shows every role:

- *READ COMMITTED:* an engine call is one client statement, and its snapshot keeps the backend's `backend_xmin` set for the whole call, across the PL/pgSQL function's inner statements and their own snapshots. A call that missed the drain took its snapshot before the drain committed, so its `backend_xmin` is at or before the drain's xid until the call ends; the xid it assigned then stays running until its transaction ends.
- *REPEATABLE READ and SERIALIZABLE:* the transaction's snapshot keeps `backend_xmin` set until the transaction ends.
- *A prepared transaction* leaves its backend, and with it its xmin, but its xid stays running (`pg_prepared_xacts`) until `COMMIT PREPARED`.
- *An imported snapshot* (round 3, Astra's B5) moves between backends: a REPEATABLE READ or SERIALIZABLE transaction can begin with a running transaction's exported snapshot (`SET TRANSACTION SNAPSHOT`), its backend taking that snapshot's xmin. Only those two levels can import (`ImportSnapshot`, `snapmgr.c` 1442 on REL_17_STABLE). Those enqueues read the drain signal (below), which doesn't depend on any backend's xmin.

So `drain_status` runs a **barrier**, `ripresa.xact_barrier` (below, shared with E17's sealing), and then counts:

1. **Mark.** The drain's own xid, which `drain_version` records in the drain's transaction (`pg_current_xact_id()`). A snapshot that doesn't see the drain as committed has its xmin at or before that xid: the xid was either running when the snapshot was taken (so in its xip, which bounds xmin) or not below the snapshot's xmax, which bounds xmin too. Round 1's separate mark step, a later xid taken by `drain_status`, is valid as well but waits for more snapshots and costs a transaction.
2. **Snapshots.** `pg_stat_activity` finds no other backend of this database with a `backend_xmin` at or before the mark. It reads the backends one at a time, each under `ProcArrayLock` for that backend alone (`pgstat_read_current_status`: `backend_status.c` 784-850 in 15, 785-857 in 16, 766-858 in 17, 877-949 in 18), so it is no single instant's picture, which round 2 took it for (Astra's B5). Backend by backend it still shows enough for every snapshot a backend took itself. Such a snapshot, taken before the drain committed, keeps its backend's xmin at or before the mark until the call (READ COMMITTED) or the transaction (REPEATABLE READ, SERIALIZABLE) ends or prepares; a backend read before it took the snapshot takes it after the drain committed, and sees the drain. A READ COMMITTED backend's statements always take their own snapshots, so its xmin can't move back behind the read. A parallel worker restores its leader's snapshot, but the leader holds that snapshot until its statement ends. So once the step passes, every call holding a snapshot its own backend took before the drain committed has ended, and any xid it assigned is published: `GetNewTransactionId` stores each xid in its backend's PGPROC before it releases `XidGenLock` (`varsup.c`). An imported snapshot escapes: the importer's backend is read before the import, the exporter's after it ended (Astra's staged trace, and the model's `NoSignal`). The drain signal closes that path, so this step has to cover READ COMMITTED callers only.
3. **Horizon.** Then the call assigns itself a new xid, `pg_current_xact_id()`, in a transaction that held none when step 2's read passed, and records it as `horizon`. Xids are handed out in order under `XidGenLock`, so the horizon is above every xid assigned before it, including those of step 2's calls. Two things that look equivalent are not:
   - `pg_snapshot_xmax(pg_current_snapshot())`, round 1's horizon, is `latestCompletedXid + 1`. `GetSnapshotData` computes it that way and skips running xids at or above it (`procarray.c`). So it equals the xid of a producer that is still running whenever the newest assigned xids haven't completed. That is Astra's probe: a producer idle in its transaction with xid 16,980,025, a snapshot xmax of 16,980,025, and the strict "older than the horizon" test passing it by (variant `SnapshotXmax`; probe P3 reproduces it and shows the new xid waiting).
   - An xid the call's transaction already held, because it wrote or locked a row before step 2, is not a horizon either. A producer whose call ended between that xid's assignment and step 2's read has a later xid (variant `OwnXid`).
4. **Xids.** The barrier passes once no other backend of this database has a `backend_xid` older than the horizon (`pg_stat_activity`, read first), and then no prepared transaction of this database has one (`pg_prepared_xacts`, read second). Every transaction holding an xid assigned before the horizon has then ended, so any task an enqueue that missed the drain created is committed or gone. The order of the two reads follows `PREPARE`. `EndPrepare`'s `MarkAsPrepared` marks the gxact valid and adds the prepared transaction's dummy PGPROC (pid 0, the xid, no xmin) *before* `ProcArrayClearTransaction` clears the backend's xid and xmin together (`twophase.c`, `xact.c`). So a transaction that the backend read misses because it had prepared appears in the later prepared read. The only exception is one that `COMMIT PREPARED` has already finished, and `FinishPreparedTransaction` records that commit and removes the dummy PGPROC before it invalidates the gxact. Read the other way round, a `PREPARE` falling between the two reads escapes both (variant `PreparedFirst`).
5. **Count.** A later statement, whose READ COMMITTED snapshot is taken after step 4, checks for the version's live tasks exactly: the key's head in `tasks_ready` and in each state of `tasks_versions`, one probe each, and the running set read in full (section 2.5 says what happens when it can't be). `empty` when it finds none. Steps 2 to 4 pass once per drain and record `settled_at`; the count runs on every call.

**REPEATABLE READ and SERIALIZABLE enqueues read the drain signal** (round 3, Astra's B5; the coordinator's option (b)). At those levels a drain check decides on a row that may be absent from an old snapshot, the drain, so it needs a mechanism under the Snapshots rule (section 3), and the snapshot step can't be it.

- *The signal.* `ripresa.drain_signal` is a sequence (`CACHE 1`, the owner's only) and `ripresa.drain_ack` a table of one row (`v bigint`, 0 at first). `drain_version` locks `drain_ack`'s row (`FOR UPDATE`) first, records the drain, takes `nextval('ripresa.drain_signal')` and writes it to `drain_ack.v`, all in its transaction. The row lock lets one drain at a time be between its `nextval` and its commit, so `drain_ack`'s committed value is the last committed drain's.
- *The check.* Every drain check (`enqueue_checked`'s and `continue_as_new`'s) running at REPEATABLE READ or SERIALIZABLE (`current_setting('transaction_isolation')`) first makes sure the transaction has its xid (`pg_current_xact_id()`). Then it compares `coalesce(pg_sequence_last_value('ripresa.drain_signal'), 0)` with `drain_ack.v` as its snapshot reads it, and raises `40001` ("a version drain committed after this transaction's snapshot") when they differ, before it reads `version_drains` and before it writes. An application transaction at those levels retries `40001` already (section 3), and its retry, with a new snapshot, sees the drain (`RP004`) or no drain. A READ COMMITTED check reads neither, so the SDKs' own connections pay nothing.
- *Catching up.* A drain that rolls back has advanced the sequence anyway, and so does a crash, after which a sequence resumes past the values it logged ahead. Until `drain_ack` catches up, every check at those levels raises `40001`. So `tick` compares the two on each run, and when they differ it locks `drain_ack`'s row with `SKIP LOCKED` (a drain holding it is in flight, and the next tick looks again) and writes `pg_sequence_last_value` to it. Under that lock no drain is between its `nextval` and its commit, so the value it writes covers finished drains only.
- *Why it is enough.* Take a check at REPEATABLE READ or SERIALIZABLE whose snapshot misses drain D, D's signal value s, and the barrier's horizon H. If the transaction's xid is below H, step 4 waits for the transaction to end, and the count sees its task. If its xid is above H, it was assigned after H, H after D had committed, and D's commit after D's `nextval`. Each step is ordered by a lock (the sequence's buffer lock, `ProcArrayLock` at D's commit, `XidGenLock` for H and then for the xid), so the check's read of the sequence, after its xid, sees s or more. Its snapshot doesn't see D's commit, so it reads `drain_ack` as written by a drain that committed before D took its lock, below s. They differ, and the check raises `40001` with nothing written. Neither case uses the snapshot step: an imported snapshot, or one that reaches a backend in any other way, is covered. The model checks it with a snapshot step that reads only READ COMMITTED backends (`RCScan`, which holds). Read before the xid instead, the signal misses a transaction that read it before D's `nextval` and took its xid after H (`SignalBeforeXid`, which fails).
- *Costs* (round 4, Astra's S5; probes P5 and P7, and Astra's `/tmp/rv_e11c_cost.py`, log `/tmp/rv_e11c_cost.log:61-223`). What holds: the check takes no tuple lock and makes no MultiXact, writes no WAL, dirties no buffer, and holds no lock to commit that a drain waits for. What it does take, at REPEATABLE READ and SERIALIZABLE only (a READ COMMITTED check reads neither and takes nothing):
  - *Two relation locks, held until the transaction ends.* `pg_sequence_last_value` opens the sequence through `init_sequence`, which takes `RowExclusiveLock` on it under the top transaction's resource owner, once a transaction (`lock_and_open_sequence`, `sequence.c` 1098-1115 in 15, 1097-1114 in 16, 1085-1102 in 17 and 18). Reading `drain_ack` takes `AccessShareLock`, as any read does, and at SERIALIZABLE an SIRead predicate lock too, which blocks nothing. A drain takes `RowExclusiveLock` on the sequence for its `nextval`, and `RowShareLock` and `RowExclusiveLock` on `drain_ack` for its row lock and its update; `tick`'s catch-up takes the same. None of these conflicts with the check's locks: with a check's transaction open at each level, a drain locked `drain_ack`'s row `FOR UPDATE`, which conflicts with every row lock, and took `nextval`, and another producer's check and `VACUUM` went through (P7; Astra's log, lines 110-114 and 215-220). What does conflict: `ALTER SEQUENCE` (`ShareRowExclusiveLock`: `AlterSequence`, `sequence.c` 468 in 15, 467 in 16, 455 in 17 and 18) and `DROP SEQUENCE` (`AccessExclusiveLock`) on the sequence, and on `drain_ack` the statements that take `AccessExclusiveLock`: most forms of `ALTER TABLE`, `DROP TABLE`, `TRUNCATE`, `VACUUM FULL`, `CLUSTER`. Such a statement waits for every open REPEATABLE READ or SERIALIZABLE transaction that has run a drain check, and while it waits, every later check at those levels queues behind it (P7: an `ALTER SEQUENCE` waiting behind an open check made a new REPEATABLE READ check time out, while a READ COMMITTED one went through). A migration step that alters or drops either is one whose lock conflicts with `RowExclusiveLock`, so it runs under the contract's `lock_budget_ms` rule ("Upgrades and history (E17)"), as one on `tasks` does.
  - *One buffer lock, for a moment.* `read_seq_tuple` takes the content lock of the sequence's only page in exclusive mode (`sequence.c` 1217 in 15, 1216 in 16, 1198 in 17 and 18), and `pg_sequence_last_value` releases it as soon as it has read the last value (`UnlockReleaseBuffer`: 1855, 1840, 1822, 1880). The sequence is global, so every REPEATABLE READ and SERIALIZABLE enqueue, on every queue, and every drain's `nextval` take that one page's lock exclusively, one at a time. It is held across nothing, but under many concurrent producers it is a point of contention, which E16 measures (section 2.9).
  - *Buffers, as probe results, not a constant.* Warm, on 17.11: two shared hits at REPEATABLE READ and at SERIALIZABLE (the sequence's page and `drain_ack`'s), for a transaction's first check and for a second one, with no WAL and nothing dirtied (Astra's log, lines 61, 109, 166 and 214; P7); none at READ COMMITTED (Astra's `/tmp/rv_e11c_probe.log:441`; P7). The count depends on the plan and on the caches: round 3's P5 counted three, and in P7 the first check after a relcache invalidation counted 35, the entries being rebuilt from the catalogs, and the next one two again.
  - *A null for an unprivileged caller, from 18.* 15 to 17 raise when the caller lacks `SELECT` or `USAGE` on the sequence (`sequence.c` 1829-1833, 1814-1818, 1796-1800); 18 returns null instead (1863-1869), which `coalesce(..., 0)` would read as "no drain yet". The check runs as the sequence's owner, in the engine's `SECURITY DEFINER` functions, so it never meets that null, and round 1's tests run the check from a worker's role on every version.
  - The transaction's xid comes at the check instead of at its insert, so a REPEATABLE READ enqueue refused with `RP001` or `RP004` uses one up. The signal is global: a drain on any queue makes the REPEATABLE READ and SERIALIZABLE enqueues whose snapshot predates its commit retry once, and after a rolled-back drain or a crash every such enqueue retries until the next tick. Drains are rare administrative calls, so both are rare.

The options weighed, with what each costs:

- **(a) A snapshot wait that is safe under export and import, without extensions.** None exists. The server has atomic scans of every backend (`GetCurrentVirtualXIDs`, which `CREATE INDEX CONCURRENTLY` waits on, and `ComputeXidHorizons`), but SQL reaches them only through commands that can't run in a function or a transaction block, or through an extension (`pg_visibility`). `pg_current_snapshot()`'s xmin is one atomic read, but of running xids, and an importer holds none. A wait for every virtual transaction running at one moment (`pg_locks`) misses an importer that begins later from an exporter in the set: the wait ends with the exporter. Reading the backends several times, in different orders, fails to a chain of handoffs, one per read, since each import only needs its exporter still running.
- **(b), the witness row:** a row per queue that every drain writes, locked `FOR SHARE` by REPEATABLE READ and SERIALIZABLE enqueues. Sound, and one of the Snapshots rule's own mechanisms: P5's staged handoff gets `40001` from it. But each such enqueue writes a tuple lock (one WAL record, 54 bytes, and the page dirtied once after a checkpoint). A second concurrent locker makes a MultiXact (two records, 108 bytes; P5's row had members `sh` and `sh`). The lock is held until commit, so a drain's update of the row waits for every REPEATABLE READ transaction that enqueued on the queue. Meanwhile new share lockers take the row past the waiting drain: in P5 a third locker got it while the drain waited, and the drain timed out. Every queue's row must also exist from its creation.
- **(b), the signal:** chosen, for the costs above. Its argument isn't one of the Snapshots rule's three mechanisms, so the rule gains it, added by E11's engine round (decided after round 3; section 2.9).
- **(c) A narrower guarantee:** `empty` final only for producers that don't import a snapshot, the inventory reporting a task enqueued from an older imported snapshot as stranded. Not needed, since (b) is sound and cheap.

**Transaction boundaries and the call's own xid.** `drain_status` runs at READ COMMITTED, on a primary, in a transaction that holds no xid when it starts; it refuses anything else (above). The CLI calls it in autocommit. It reads the drain row without locking it, because a row lock assigns an xid and would do so before step 2. It runs the barrier, and only then writes (`horizon`, `settled_at`). So its transaction's xid is the horizon when it takes one, and it has none otherwise.
- One call can take every step (snapshots, horizon, xids, count). The common case is a drain with no old transaction left, and `empty` comes from the first call.
- When a step waits, the call records how far it got (the horizon) and reports `settling` with `waiting_for`. The next call, in a new transaction, resumes at the xid step from the recorded horizon.
- Its own backend is left out of both reads (`pid <> pg_backend_pid()`). At step 2 its xmin belongs to its own statement, and it holds no xid and inserts no task. At step 4 the only xid it can hold is the horizon itself.
- Two concurrent calls for one generation may each take a horizon. The compare-and-set below keeps the first, and either one is valid.

**Each result belongs to the generation that computed it** (round 3, Astra's B4). An undrain deletes the row and a re-drain inserts another, so the key's drain can change while a call runs. A call that read drain D1 can pass D1's barrier, which doesn't wait for a producer whose snapshot came after D1's undrain. Written onto D2 by the key and `horizon is null`, as round 2 had it, that result settled D2 for good, and a later call reported `empty` while the producer could still enqueue (Astra's probe, and the model's `NoFence`, where the producer is at READ COMMITTED: the signal doesn't cover it). So:

- *A generation is its mark.* `drain_version` records its own xid, which no other committed row can share. An xid is never reused, and a drain undone and redone in one transaction leaves one row, the only one other sessions ever see; `drain_status` refuses a transaction holding an xid, so it never runs inside one.
- *The call reads the row once,* at its start and without a lock (a lock would assign its xid before step 2): the mark m, the recorded horizon and `settled_at`. The barrier runs against m, and resumes from a horizon only when it is m's.
- *Every write is a compare-and-set on m:* `update ripresa.version_drains set horizon = $h where (queue, task, version) = ($q, $t, $v) and mark = m and horizon is null` while it waits, and `set settled_at = clock_timestamp(), horizon = coalesce(horizon, $h) ... and mark = m and settled_at is null` when it settles. When the update finds nothing, a new statement reads the key's row again. If the row with mark m already holds a horizon or `settled_at`, another call for m wrote first, and the result stands: either horizon is valid for m, and m is settled either way. If there is no row, or a row with another mark, the drain changed under the call. It discards what it computed and raises `40001` ("the drain changed during drain_status; call it again"), which rolls back what it wrote, its horizon included. It can't go on for the new generation in the same transaction, which now holds an xid.
- *Every report is fenced too.* The statement that decides the state reads the row by m: in the exact count's snapshot for `empty` and `draining`, and after the barrier for `settling`. If the row with mark m is gone, it raises `40001` in the same way. Once a compare-and-set has updated m's row, that row stays locked until the call commits, so an undrain waits for the call. The report names its generation (`generation`), so a client polling with `--wait` sees an undrain and a re-drain between two of its calls.
- *The CLI calls it again at once on `40001`,* in a new transaction, which reads the current generation (or `not_draining`).
- *Not a row lock before the horizon:* that would assign the call's xid before step 2. The compare-and-set locks the row only when it writes, when the call's xid is already the horizon.
- An undrain deletes D1's row, horizon and all, so no horizon of D1 is ever resumed for D2, and a re-drain's barrier starts from nothing.

**Not on a hot standby.** A standby assigns no xids (`GetNewTransactionId` raises "cannot assign TransactionIds during recovery"), so it can't take a horizon. Its `pg_stat_activity` shows its own sessions, not the primary's producers, and `drain_status` records its steps. So `drain_status` refuses on a standby with `25006` before anything else. `version_inventory` and `export_page` run there, and show a drain's recorded state as it has been replayed.

Until the barrier passes, the report is `settling` and names what it waits for: `pid` and its `xmin` or `xid`, or a prepared transaction's `gid` and `xid`. A plain role sees all of these, though not `xact_start` or `state`. So an operator can see an idle-in-transaction session or a forgotten prepared transaction holding a drain up. `pg_stat_activity`'s and `pg_prepared_xacts`' columns are 32-bit xids, so they are compared with the 64-bit mark and horizon through `age()`. That is safe because every running xid is within 2^31 of the current one, and `age()` measures from one point per transaction (`GetStableLatestTransactionId`). `pg_stat_clear_snapshot()` comes before each read of `pg_stat_activity` in a call. Checked against PostgreSQL 15 to 18's sources (`REL_15_STABLE` to `REL_18_STABLE`, the same order in all four):

| What | 15 | 16 | 17 | 18 |
|---|---|---|---|---|
| `varsup.c`: the new xid stored in `MyProc->xid` before `XidGenLock` is released | 190-252 | 190-252 | 217-279 | 217-279 |
| `procarray.c` `GetSnapshotData`: xmax is `latestCompletedXid + 1`; running xids at or above it skipped | 2322, 2380 | 2273, 2331 | 2249, 2307 | 2247, 2305 |
| `twophase.c`: the dummy PGPROC holds the xid, no xmin, pid 0 | 481-485 | 481-485 | 462-466 | 462-466 |
| `twophase.c` `MarkAsPrepared`: gxact valid, then `ProcArrayAdd`; called from `EndPrepare` | 556-564, 1227 | 556-564, 1225 | 537-545, 1232 | 537-545, 1232 |
| `xact.c` `PrepareTransaction`: `EndPrepare` before `ProcArrayClearTransaction` | 2577, 2598 | 2586, 2607 | 2645, 2666 | 2699, 2720 |
| `procarray.c` `ProcArrayClearTransaction`: xid and xmin cleared together | 934, 937 | 932, 935 | 930, 933 | 930, 933 |
| `twophase.c` `FinishPreparedTransaction`: commit recorded, `ProcArrayRemove`, then the gxact invalid; `pg_prepared_xact` skips invalid ones | 1557-1582, 790 | 1555-1580, 790 | 1562-1587, 771 | 1562-1587, 771 |
| `pg_stat_activity`'s `backend_xid` and `backend_xmin`: `pgstat_read_current_status` reads each backend's PGPROC | `BackendIdGetTransactionIds` (`sinvaladt.c:412`) | the same | `ProcNumberGetTransactionIds` (`procarray.c:3164`) | the same (`:3165`) |
| `varsup.c`: no xid during recovery | 76 | 76 | 103 | 103 |

**The barrier function**, one engine function that E11 and E17 both call. E17's sealing wait (design round 2, P2) has the same shape, and its resume note points here:

| Function | Returns |
|---|---|
| `ripresa.xact_barrier(p_mark xid8, p_horizon xid8 default null, p_xids boolean default true)` | `(horizon xid8, passed boolean, waiting_for jsonb)`. Internal: in schema `ripresa`, granted to no role, called by the owner's functions. It runs at READ COMMITTED (`25000` otherwise). With `p_horizon` null it takes step 2 against `p_mark`. If that waits, it returns `passed` false with the oldest such backend. With `p_xids` false, it returns `passed` true as soon as step 2 passes: E17's detach wait, which waits for snapshots alone. Otherwise it takes step 3, raising `25000` if the transaction already holds an xid (`pg_current_xact_id_if_assigned()`), and goes on to step 4. With `p_horizon` given it takes step 4 alone. It writes nothing; the caller records `horizon` in its own row in the same transaction (the call's xid is the horizon, so that write assigns no other) and decides with a later statement. Autovacuum workers are left out when `backend_type` is visible (the owner granted `pg_read_all_stats`) and waited for otherwise, conservatively (probe P2) |

The caller's contract: the mark is an xid assigned no earlier than the change's own (the change's transaction's `pg_current_xact_id()`, or a later one), and the barrier runs only once the change is committed (the caller reads it as committed first). For the drain, the change is the `version_drains` row. For E17, it is the bucket's closing, and its mark can be the closing transaction's own xid. The prototype in `/tmp/e11r2-probes/barrier.sql` is the function as specified, run by probe P3.

**What the barrier guarantees** (round 3, for E17's design round 2, which shares it). When `xact_barrier` returns `passed` for a committed change with mark m:

1. Every snapshot that a backend of the database took itself before the change committed is gone: the READ COMMITTED call that held it has ended, or the REPEATABLE READ or SERIALIZABLE transaction has ended or prepared.
2. With `p_xids` true and horizon H, every transaction holding an xid below H has ended, prepared ones included, so whatever it wrote is committed or gone.
3. Nothing is guaranteed about a snapshot imported into a backend (`SET TRANSACTION SNAPSHOT`, REPEATABLE READ and SERIALIZABLE only) after the snapshot step read that backend. A writer that missed the change and still runs holds such a snapshot, and when it writes, its xid is above H.

So a caller must close the REPEATABLE READ and SERIALIZABLE path of every writer it waits for, in one of three ways: refuse those levels (`25000`), as `patched` and `drain_status` do; or give the writers a check that fails when the change committed after the writer's snapshot, read after the writer's xid is assigned, as the drain signal is; or make the writer lock or write a row the change writes, under the Snapshots rule. E17's sealing waits for its transitions, which lock their task row first: section 3 says whether that row lock meets the change, and if it doesn't, E17 adds one of the three. Its detach wait (`p_xids` false) has guarantee 1 alone, so the readers it waits for must not hold an imported snapshot: they run at READ COMMITTED, or refuse the other levels, or check as above. A caller also fences every result it records, and every decision it reports, to the generation of the change it read (section 2.6's transaction boundaries, round 3's B4).

The model `specs/VersionDrain.tla` (Part 3) checks the barrier at both isolation levels, with `PREPARE` split as PostgreSQL does it, step 4's two reads with anything between them, step 2 reading one backend at a time in any order, and REPEATABLE READ transactions importing each other's snapshots. The horizon is the SQL's: a new xid from the counter, in a call that holds none. TLC fails each variant that drops or changes a step:

- `NoSettle`: no barrier at all.
- `XminOnly`: step 2 alone. A READ COMMITTED call that missed the drain has ended, and its transaction, still open, has no xmin.
- `XidAtMark`: E17 P2's form, every condition against the one mark. It fails two ways. A READ COMMITTED call whose check comes before its first write assigns its xid after the mark; E17's transitions lock their task first, so this one doesn't reach E17. And a REPEATABLE READ transaction that assigns its xid after the mark and then prepares is no longer in a backend and has no xid older than the mark, yet its task commits later (`XidAtMarkRR`; without `PREPARE` the same producer is safe). The second does reach E17's sealing wait.
- `SnapshotXmax`: Astra's horizon.
- `PreparedFirst`: step 4's reads the other way round.
- `OwnXid`: a horizon the call's transaction already held.
- `NoSignal` (round 3): REPEATABLE READ enqueues without the drain signal. It fails with Astra's B5 trace: the scan reads the importer, which then imports the exporter's snapshot; the exporter ends and the scan reads it; the importer's xid comes after the horizon.
- `SignalBeforeXid` (round 3): the signal read before the xid, with a snapshot step that reads READ COMMITTED backends only.
- `NoFence` (round 3): with an undrain and a second drain, the call's horizon and `settled_at` written by the key and `horizon is null`, and its report unfenced. It fails with Astra's B4 trace: the call reads D1; D1 is undone; a READ COMMITTED call's check runs while D2 is open and misses it; D1's barrier passes, its result settles D2, and `empty` comes while that call's task is uncommitted.

**Alternatives.**

- *Each enqueue takes `FOR SHARE` on a row per version:* exact at once, but a tuple lock writes the row's header and WAL at every enqueue, and concurrent producers of one version share it through MultiXacts. The busiest producer path would pay for a rare administrative action.
- *A shared advisory key per version, exclusive for the drain:* a lock-manager acquisition per enqueue, no help under REPEATABLE READ (an older snapshot still misses the row), and a drain waiting for the key queues every new enqueue of the version behind it.
- *The CREATE INDEX CONCURRENTLY wait through `pg_locks`' virtualxid rows:* reading `pg_locks` takes every lock partition; `pg_stat_activity`'s `backend_xmin` and `backend_xid` are visible to every role and enough.
- *Step 4 as one snapshot's xmin* (`pg_snapshot_xmin(pg_current_snapshot())` above the horizon, read in a later transaction than the horizon's): one atomic read of the ProcArray, with prepared transactions in it and no read order to get right. But it counts every database's transactions, it skips backends running lazy `VACUUM` or logical decoding (`GetSnapshotData`'s `PROC_IN_VACUUM | PROC_IN_LOGICAL_DECODING`), and it can't name what it waits for. The two catalog reads, filtered by database, name the backend or the prepared transaction an operator has to deal with.
- *No settle:* the report says `empty` while an enqueue that missed the drain is still open; it commits after the old workers are gone, and its task strands (`NoSettle`).
- *A per-version flag that producers must refresh (polling):* still stale under REPEATABLE READ, and a cost per enqueue.

**SQLSTATE.** `RP004`, beside `RP001` (queue full) and `RP003` (task bound): an expected state, not invalid input, so not `22023`; and Ripresa's own, so SDKs map it as they map the others. A new SQLSTATE on `enqueue` is something 1.x may not add (the contract's "Never" list), so `RP004` lands before 1.0, or behind a protocol version after it.

### 2.7 Codec changes

**Decision: the encoding is recorded per value, in the value: a stored value an SDK encodes is either plain JSON, in the SDK's documented mapping, or a codec envelope `{"$codec": "<name>/<version>", "data": <JSON>}` at its top level.** That covers payloads, results, step and transaction values (inside the engine's `{"ok"}` envelope), messages and continued payloads alike. A plain value whose top level is an object with a `$codec` member is written as `{"$codec": "plain/1", "data": <value>}`, so it is never mistaken for an envelope. Error objects stay plain: diagnostics read their `type` and `message`.

- **The codec id** has a grammar of its own (round 1 borrowed the queue-name rule, which has no `/`, so `plain/1` failed it: Astra's S1). It is `<name>/<version>`. `name` is 1 to 63 characters of lowercase letters, digits, `.`, `_` and `-`, starting with a letter or digit. `version` is a decimal integer from 1 to 999,999,999 without a leading zero. As a pattern that is `^[a-z0-9][a-z0-9._-]{0,62}/[1-9][0-9]{0,8}$`, at most 73 bytes. An id is compared byte for byte, so `Plain/1` is malformed rather than another spelling of `plain/1`.
- **`plain/1` is required** in every SDK, reader and writer. Its `data` is the value itself, unwrapped once: the reader returns `data` and doesn't look inside it for another envelope, even when `data` is itself an object with a `$codec` member. A writer escapes exactly the plain values whose top level is an object with a `$codec` member, whatever that member holds, and writes every other plain value bare. A reader accepts an escaped value either way.
- **Reading a top-level object with a `$codec` member**, in this order:
  1. *malformed envelope*: not exactly the two members `$codec` and `data`;
  2. *malformed codec id*: `$codec` isn't a string matching the grammar;
  3. `plain/1`: `data`, unwrapped once;
  4. an id the SDK has a codec for: `data` decoded by it;
  5. otherwise *unknown codec*.

  The engine stores `jsonb`, whose objects have no duplicate keys, so a reader never meets one.
- **Meeting an encoding it can't read** (malformed or unknown): a payload or recorded value quarantines the task as `undecodable_checkpoint`, one task at a time. The reason says which of the three it was, and where (the payload, or the seq). It names an unknown codec's id. It names a malformed one only by its kind and length in bytes, since a malformed id may hold anything. It never names the data. A result a producer reads raises the SDK's codec error, and the offline replay reports `undecodable` the same way.
- **Cross-language vectors**, a file of stored values with what a reader makes of each, and plain values with what a writer stores (`conformance/vectors/codec-envelopes.json`). E11's Python round adds it, and the Python SDK and TypeScript's 1.1 round both run it:

  | Stored value | Reader's outcome |
  |---|---|
  | `{"a": 1}`, `"$codec"`, `[{"$codec": "zz/9", "data": 1}]` | plain, as stored (only a top-level object can be an envelope) |
  | `{"$codec": "plain/1", "data": {"a": 1}}` | plain `{"a": 1}` |
  | `{"$codec": "plain/1", "data": {"$codec": "zz/9", "data": "x"}}` | plain `{"$codec": "zz/9", "data": "x"}`: an escaped object that looks like an envelope, unwrapped once |
  | `{"$codec": "plain/1", "data": {"$codec": "plain/1", "data": 1}}` | plain `{"$codec": "plain/1", "data": 1}` |
  | `{"$codec": "plain/1", "data": null}` | plain `null` |
  | `{"$codec": "zz/9", "data": "s3cr3t"}` | unknown codec `zz/9` |
  | `{"$codec": "Plain/1", ...}`, `"plain"`, `"plain/01"`, `"plain/0"`, `"a/1/2"`, `"a/1000000000"`, a name of 64 characters, `"pl ain/1"`, `7`, `null` as the id (each with `"data": 1`) | malformed codec id |
  | `{"$codec": "plain/1"}`, `{"$codec": "plain/1", "data": 1, "x": 2}`, `{"$codec": "zz/9", "data": 1, "key": "k1"}` | malformed envelope (E20's key id belongs inside `data`) |

  | Plain value | Writer stores |
  |---|---|
  | `{"$codec": "anything"}` | `{"$codec": "plain/1", "data": {"$codec": "anything"}}` |
  | `{"$codec": "plain/1", "data": 1}` (the application's own object) | `{"$codec": "plain/1", "data": {"$codec": "plain/1", "data": 1}}` |
  | `{"a": {"$codec": "x"}}`, `[1]`, `"s"`, `null` | as given |
- **What 1.0 needs:** the reader's rule and the writer's escaping in the Python SDK, although its only codec writes plain JSON, so that a 1.0 worker detects a value a later codec wrote instead of handing its envelope to the handler as a plain dict. The codec hook (E20's encryption, whose envelope carries its key id inside `data`, and compression) comes with E20.
- **Changing a codec safely:** deploy readers that know the old and the new codec to every worker, then switch writers. Values keep the codec they were written with, so one task can hold both, and an old decoder stays until no live task and no retained history holds its values (the inventory's oldest live task and the queues' retention bound that).
- **The plain mapping** is Python's `_codec.py` (JSON types, tuples as arrays, pydantic models, dataclasses, enums by value, datetimes, dates and UUIDs as ISO strings, sets refused), decoded by the handler's declared types. It is part of the SDK's semver interface: a 1.x SDK reads what any 1.x SDK wrote. A change of the user's own types (a renamed pydantic field) is a code change, made with a patch or a version; a value the new type refuses is undecodable, never misread.
- The engine stores and checks the JSON (the value profile) and never looks inside an envelope; the SDK checks the stored form, envelope included, against the profile's size and depth. The envelope and `plain/1`'s escaping go into the contract, so TypeScript (1.1) reads a Python task's spawn payload or message by the same rule; a custom codec must exist in both SDKs for values that cross languages.

**Alternatives.** An `encoding` column per checkpoint: every function taking a value (`put_checkpoint`, `transaction_checkpoint`, `complete`, `enqueue`, `spawn`, `send`, `continue_as_new`) would need a new argument, and the engine couldn't check what an id means. A codec recorded per task at enqueue: a task's later values can be written by another deployment's codec (a mixed fleet during a rollout, a long workflow across a change), which a task-wide id can't express, and it would need a claim column. A codec change only as a version bump: fine for planned changes, but nothing would detect one made in place, which is what E11 asks. A member in the step envelope (`{"ok": v, "codec": id}`): changes the engine's envelope check and covers steps only.

### 2.8 Conformance

The scenario format gains what E11 needs (E14 owns the format; this is the proposal):

- **The `patch` instruction:** `{"op": "patch", "id": "<change id>", "new": [instructions], "old": [instructions], "on_attempts": [...]}`: the runner maps it to `if ctx.patched(id): <new> else: <old>`. `on_attempts` marks a deploy between attempts, as it does for steps: a patch that exists only on attempts `[2]` is code deployed after attempt 1.
- **Drains:** script commands `{"do": "drain", "queue", "task", "version"}` and `{"do": "undrain", ...}`, `{"do": "await_drain", ..., "state"}`; `"rejected": "version_drained"` on `enqueue`, `spawn` and `continue_as_new`.
- **Expectations:** a checkpoint may name a patch (`{"seq": -1, "kind": "patch", "name": "p"}`); a nondeterminism error is compared on `seq`, `replayed` and `recorded`.

| Scenario | What it shows |
|---|---|
| `patch/new-task-takes-patch` | a first run records patch `p` (seq −1, `{"seq": 1}`) and takes the new branch |
| `patch/old-history-keeps-old-path` | attempt 1, before the patch, records `a` and `b` and fails; attempt 2's code has `p` around `b`: false, `b` replays from its record (effect once), no patch recorded |
| `patch/not-yet-reached-takes-new` | attempt 1 sleeps before the patch's site; the code deployed meanwhile answers true after the sleep, and records `p` with `k` past the history |
| `patch/decision-replays` | attempt 1 records `p` and fails; attempt 2 answers true from the record, with no second row |
| `patch/memoized` | `p` called twice in one run: one record, the same answer |
| `patch/two-patches` | `p1` and `p2` around two steps, replayed from histories with neither, `p1` only, and both |
| `patch/removed-operation` | `if not patched("drop-audit")` around a step: an old history replays it, a new run skips it |
| `patch/retired` | attempt 1 records `p` and fails; attempt 2's code has only the new branch and completes |
| `replay/suffix-names-distinct` | steps `x`, `x`, `x#2` across a replay return `[1, 2, 3]` at seqs 0, 1, 2 (Absurd's case) |
| `replay/reordered-steps-quarantine` | `a; b` becomes `b; a`: quarantined at seq 0, replayed `b`, recorded `a` |
| `replay/removed-step-quarantines` | `a; b; c` becomes `a; c`: quarantined at seq 1, replayed `c`, recorded `b` |
| `replay/renamed-step-quarantines`, `replay/unreplayed-checkpoint-quarantines` | today's scenarios, expecting the exact diff (`seq`, `replayed`, `recorded`, `{"kind": "return"}`) |
| `drain/enqueue-refused` | a drained (q, job, 1) refuses an enqueue of version 1, accepts version 2, and returns an existing task for a repeated key |
| `drain/spawn-refused` | a spawn of a drained key is `version_drained`; the handler catches it, and the attempt takes no further seq |
| `drain/continue-as-new-refused` | continuing into the drained version is refused; continuing into version 2 succeeds |
| `drain/undrain` | after `undrain`, the enqueue is accepted |
| `codec/unknown-codec-quarantines` | a stored step value `{"ok": {"$codec": "zz/9", "data": "s3cr3t"}}` quarantines as `undecodable_checkpoint` naming `zz/9`, never the data |
| `codec/codec-member-round-trips` | a payload and a step value whose top level has a `$codec` member (`{"$object": ...}`) come back exactly |
| `codec/malformed-id-quarantines` | a stored step value `{"ok": {"$codec": "Plain/1", "data": 1}}` quarantines as `undecodable_checkpoint`, naming a malformed id by its length, not its text |
| `codec/escaped-envelope-unwrapped-once` | a payload stored as `{"$codec": "plain/1", "data": {"$codec": "zz/9", "data": "x"}}` reaches the handler as the object `{"$codec": "zz/9", "data": "x"}` |

Each is `pending` (`waits_for`: E11's Python round) until built. Broken runners to catch: a `patched` that takes a seq (`patch/old-history-keeps-old-path` misaligns), one that records its patch after the next operation (the engine answers `conflict`), one that always answers true (old histories take the new branch), one that retries `RP004`, and one that hands an envelope to the handler as a plain object. The drain's settle and schedules' quarantine are engine behaviour, tested in `e2e/tests/versioning/` rather than through runners.

### 2.9 The build plan

The rounds come in order, and each merges after Astra's review. All of it is for 1.0 except where the table says 1.1.

**The engine's refusals and SQLSTATEs** (round 2). Each refusal comes before the call reads or writes anything, and names the level as `current_setting('transaction_isolation')` has it:

| Call | Refuses | SQLSTATE | Why |
|---|---|---|---|
| `patched` | REPEATABLE READ, SERIALIZABLE | `25000` | the guard's isolation restriction (section 2.1) |
| `drain_status` | REPEATABLE READ, SERIALIZABLE | `25000` | its count reads what is committed (section 2.6) |
| `drain_status` | a transaction that already holds an xid | `25000` | the horizon must be a new xid |
| `drain_status` | a hot standby (`pg_is_in_recovery()`) | `25006` | no xids, and not the primary's sessions |
| `xact_barrier` | REPEATABLE READ, SERIALIZABLE; a horizon in a transaction holding an xid | `25000` | as `drain_status`, for every caller, E17's included |
| `export_page` | a cursor inside a task continued without its token, in another transaction, at READ COMMITTED, read-write, or in a transaction holding an xid; a token due in a REPEATABLE READ or SERIALIZABLE READ ONLY transaction holding an xid | `25000` | one snapshot per task (section 2.4, round 3's B3 and round 4's) |
| `enqueue`, `enqueue_many`, `spawn`, a schedule's occurrence, `continue_as_new` | a drained `(queue, task, version)` | `RP004` | section 2.6 |
| `patched` | a run's 1,001st patch | `RP003` | the bound |
| `enqueue`, `enqueue_many`, `spawn`, `continue_as_new`, at REPEATABLE READ or SERIALIZABLE | a drain committed after the transaction's snapshot: the drain signal differs from `drain_ack` (also after a rolled-back drain, until `tick` catches up) | `40001` | the drain signal (section 2.6, round 3's B5) |
| `drain_status` | the drain undone or redone during the call | `40001` | every result fenced to its generation (section 2.6, round 3's B4) |

The two `40001` rows ask for a retry rather than refuse a level: the drain check raises it after its own two reads and before it writes, and `drain_status` after writes that roll back with it.

The rounds:

| Round | Owner | Files | Tests |
|---|---|---|---|
| **1. Engine** | E11's engine round | `sql/ripresa/850_patches.sql`: `patched` with its refusal, its lock and its later reads, and the lost-reply protocol of its quarantine; `replay_outline`; the CHECK by `ALTER TABLE`; `patch`'s schema in `check_checkpoint_value`, carrying E06's and E08's branches as `500_waits.sql:548` does. `855_drains.sql`: `ripresa.xact_barrier`, the barrier E17's sealing calls too; `version_drains`; the queues' `drains` counter by `ALTER TABLE`; `drain_version`, which records its own xid as the mark; `undrain_version`; `drain_status` with its refusals, its exact count and round 3's generation fence (the row read once, compare-and-sets on the mark, `40001`, `generation` in the report), its row's read and its compare-and-sets as internal functions it calls, so a test can run them in Astra's order; the drain check, with round 3's drain signal at REPEATABLE READ and SERIALIZABLE (`ripresa.drain_signal`, `ripresa.drain_ack`, `drain_version`'s `nextval` under `drain_ack`'s row lock, and `ripresa.catch_up_drain_signal()` for `tick`). `860_inventory.sql`: `tasks_versions`; `version_inventory` with section 2.5's field table, `scheduled` and `sleeping` exact only when their one range was read to its end (round 3's S4). `870_export.sql`: `export_page` with round 3's continuation token (`ripresa.export_txn`), its level and read-only checks, and round 4's xid check (`pg_current_xact_id_if_assigned() is null`) where it gives a token and where it continues. Also the contract section out of draft, with `RP004` in section 1 and the reads in "Operator reads (E19)", and the allow-list `scripts/check-sql.allow`: `age`, `xid(xid8)`, `pg_current_xact_id`, `pg_current_xact_id_if_assigned`, `pg_backend_pid`, `pg_is_in_recovery`, `pg_stat_clear_snapshot`, `pg_prepared_xacts`, `pg_sequence_last_value`, `nextval` (`set_config`, `current_setting` and `gen_random_uuid` are on it already) | `e2e/tests/versioning/`. **Patches:** `patched`'s statuses; fencing; the ordinary `conflict`; the guard at READ COMMITTED (a writer's lock waited for, then `conflict`), and REPEATABLE READ and SERIALIZABLE refused (`25000`), each with `progress_ms` unset and failing on round 1's design; the corrupt-patch quarantine with a dropped reply, its repeat answered `quarantined` and a repeat with other arguments `lease_lost`; the bound; `replay_outline`; patches deleted by `continue_as_new` and retention. **Drains:** every path refusing `RP004`, a repeated key allowed; `undrain`; audit rows. **The barrier**, with real sessions: READ COMMITTED (an enqueue idle in its transaction) and REPEATABLE READ (a snapshot held), each keeping the drain `settling` until it commits, its task then counted; Astra's exact case, an idle producer whose xid is at or above the snapshot's xmax when the horizon is taken (probe P3's sequence); `drain_status`'s refusals (`25000` for REPEATABLE READ, SERIALIZABLE and a transaction holding an xid); `xact_barrier` with `p_xids` false; a prepared producer, where `max_prepared_transactions` is above 0, skipped visibly elsewhere (decided). Also an enqueue on a queue without drains reading no more buffers (bench gate). **Round 3, each failing on round 2's design.** *B5:* Astra's staged handoff with real sessions: an exporter at REPEATABLE READ exports its snapshot before the drain, an importer takes it once the drain has committed, the exporter ends, and the importer's `enqueue` raises `40001`; so do `enqueue_many`, `spawn` and `continue_as_new` from such a snapshot, and SERIALIZABLE. A snapshot that sees the drain gets `RP004`. After a drain whose transaction rolled back, a REPEATABLE READ enqueue raises `40001` and a READ COMMITTED one is accepted until `tick` catches up; then both are accepted. These enqueues run as a worker's role, not the owner, and the first of them meets the install's first drain (`drain_ack` at 0 in its snapshot), so a check that met 18's null for an unprivileged caller would fail them (round 4). *B4:* Astra's generation interleaving through `drain_status`'s internal steps, as the owner, with no test hook in production code (decided after round 3): the row read for D1, an undrain, a READ COMMITTED call in flight in the gap (a cursor holding its statement's snapshot, as in P3), a re-drain, D1's barrier passing. The compare-and-set on D1's mark finds D2's row, the call raises `40001` and records nothing, D2 stays `settling` until the producer ends, and the count then sees its task. Round 2's `horizon is null` update settles D2 in the same steps and reports `empty` with the task to come. `drain_status` itself names its `generation`, and a call after the re-drain reports D2's. *S4:* section 2.5's split vector. **Inventory:** counts, caps and plans; budget at two sizes; section 2.5's capped-source tests; 1M ready tasks of an old version (heavy) and 10k. **Export:** the format; paging inside a task; budget; roles; a read-only transaction. Round 3's continuation (P4's cases): continued in the REPEATABLE READ READ ONLY and the SERIALIZABLE READ ONLY transaction that began the task, a writer's replacement of the run between the pages unseen; refused (`25000`) in the session's next transaction, in another session's, after a savepoint rolled back over the first page, at READ COMMITTED, and with no token. Astra's own-write case is refused too, failing on round 2's digest: a REPEATABLE READ read-write first page, the run replaced by the exporter itself, `SET TRANSACTION READ ONLY`, then the continuation. **Round 4, failing on round 3's checks** (P6's cases): Astra's savepoint case at REPEATABLE READ and at SERIALIZABLE, a read-write transaction taking the first page in a read-only savepoint, `RELEASE SAVEPOINT`, the run replaced by the exporter, `SET TRANSACTION READ ONLY` and the continuation with the unchanged token, refused (`25000`), as is the same case with the replacement rolled back in a subtransaction; a first page in a read-only savepoint after a write, kept or rolled back, refused instead of given a token; and a READ ONLY transaction that wrote a temporary table, refused at its first page and, written between the pages, at its continuation. **On a hot standby**, gated behind `RIPRESA_E2E_STANDBY_URL` (decided after round 3: one version of the CI matrix runs a standby, and the test skips visibly elsewhere): a task's first page in a REPEATABLE READ transaction on the standby while the primary holds an older xid open, a later xid committed and replayed between the pages; the second page in the same transaction returns the history as of the snapshot, and the old token in a new transaction is refused |
| | Hot path (E04), by agreement | a one-line call in `110_enqueue.sql` (`enqueue_checked`) | in round 1's tests |
| | Waits (E06), by agreement | a one-line call in `520_children.sql` (`continue_as_new`) | in round 1's tests |
| | Schedules (E10), by agreement | the `RP004` case in `820_schedule_tick.sql` | the schedule quarantined |
| | Notifications and security (E20) | rows in `960_roles.sql` and `e2e/tests/security/access.e2e.ts`; `scripts/check-sql.sh` gains the checkpoint-writer check (an `insert into ripresa.checkpoints` only in the functions on its list, each with its reason: section 2.1's writers and `patched`) | `scripts/check-sql.sh` fails on an unlisted writer |
| | Specification (E02) | the invariant catalog: patch rows at negative seqs, names unique per task, at most 1,000 | the catalog's own checks |
| | Section 3 of the contract, by E11's engine round (decided after rounds 2 and 3; `ws/snapshots` has merged) | `patched` added to section 3's list of isolation restrictions, beside `put_queue`'s per-key settings. Round 3: the Snapshots rule gains a fourth mechanism, a signal outside MVCC read after the transaction's xid is assigned and compared with what the snapshot sees (the drain check's), with section 2.6's argument | none (contract text) |
| | `tick`'s jobs (E05), by agreement (decided after round 3) | round 3: a call of `ripresa.catch_up_drain_signal()` on each run, which compares the sequence with `drain_ack` and locks `drain_ack` with `SKIP LOCKED` only when they differ | in round 1's B5 tests |
| | The harness (`ws/workbench`) and CI | round 3: a streaming hot standby for one server of the version matrix, its URL in `RIPRESA_E2E_STANDBY_URL` (decided after round 3; the test skips visibly where it is unset) | round 1's standby export test |
| | Performance (E16) | `scripts/bench-gate.sh`'s `sleep_buffers`. Round 4: the drain signal's page under contention, enqueues per second from 32 concurrent REPEATABLE READ producers with the check and without it (the engine before round 1, as the baseline), on :55442 under the bench lock | the bench gate; the measurement reported before round 1 merges |
| **2. Python SDK** | E11's Python round (E12's SDK) | `ctx.patched` on both contexts; the outline read with the first page; the flush; the engine's answers; several versions of a task name in one `App` (a handle enqueues its version, a name the highest registered); `VersionDrained` for `RP004`; the exact nondeterminism reason; the codec envelope's reader (section 2.7's order) and escaping; `conformance/vectors/codec-envelopes.json`, with Conformance's agreement; `python -m ripresa replay` and its report, with the `end` line's counts checked; the conformance runner's `patch` and drain commands | `e2e/tests/sdk-python/versioning.e2e.ts`: each case of section 2.1 against real histories, the deploy simulated between attempts. `replay-offline.e2e.ts`: each status of the report, with no engine connection, a task whose counts don't match `skipped`. The codec vectors and unknown ids. Two versions served by one worker |
| **3. CLI** | `ws/cli` (E19) | `ripresa versions` (the inventory with section 2.5's `+`, `?` and `≥`; `drain`, `undrain`, `status [--wait]`); `ripresa export` with section 2.4's transaction protocol and `--snapshot`; `tasks show`'s rendering of nondeterminism and patches; `doctor`'s `versions` on the inventory; `tasks resume`'s warning for a drained version; the exit status for an export that left a task out (7 proposed, E19's to confirm) | `e2e/tests/cli/versions.e2e.ts`, `export.e2e.ts`. **For a task read across two calls** (33 values of 1 MiB): a patch inserted between its pages, `continue_as_new` between them, and retention deleting the task between them. In each case the CLI writes the history as of its snapshot with an `end` line, and a client continuing at READ COMMITTED, or in another transaction, is refused with no `end` line. `versions status` calls `drain_status` again on `40001`, and `--wait` says when the generation changes between two calls (round 3). The CLI's restart after a terminated backend mid-task. **E11's CI job:** a workload records histories, `ripresa export` writes them and `python -m ripresa replay` passes a compatible change and flags a diverging one, 10,000 with `RIPRESA_E2E_HEAVY=1` and 200 by default |
| **4. Conformance** | Conformance (E14) | the scenarios and broken runners of section 2.8 for the SQL reference runner and the Python runner, coverage rows | the conformance suite |
| **E17** | `ws/e17-design` | P2's sealing calls `xact_barrier` with the closing transaction's own xid as its mark, and its detach wait calls it with `p_xids` false (its resume note points here). After round 3, section 2.6's "What the barrier guarantees": no imported snapshot is covered, so E17 closes each of its writers' REPEATABLE READ and SERIALIZABLE path (a refusal, a check like the drain signal, or a row its change writes), keeps its detach wait's readers off imported snapshots, and fences what it records to its bucket's generation | E17's own model and tests |
| **1.1** | TypeScript (E13), E19, E20 | TypeScript's `patched`, codec rule and vectors, `VersionDrained` and replay, from the contract; `patch_status`; `--redact`; moving a drained version's never-claimed tasks to another version (`retarget_version`, for payloads the new version accepts); the web UI's versions page; the codec hook, if E20 lands it then | as each lands |

Rounds 1 and 2 can overlap once round 1's contract section is agreed, since the SDK works from the contract; round 3 needs both; round 4 needs round 2. The version-matrix servers get `max_prepared_transactions` above 0 before round 1 (the coordinator, decided).

### 2.10 Round 2: the review's findings

GPT-6 Astra's review of round 1 (`.empryo/rv_e11_design_astra1.md`) and where each finding went:

| Finding | Resolution |
|---|---|
| B1, the drain's horizon | a real allocation barrier, `ripresa.xact_barrier` (section 2.6), shared with E17: a new xid as the horizon, taken after the snapshot step by a transaction that held none; backends' xids read before prepared transactions'; `drain_status` at READ COMMITTED on a primary, holding no xid when it starts; VersionDrain with the SQL's horizon and the variants `SnapshotXmax`, `PreparedFirst` and `OwnXid`; probe P3 |
| B2, `patched`'s guard and a stale snapshot | the Snapshots rule's restriction (section 2.1): `patched` refuses REPEATABLE READ and SERIALIZABLE (`25000`), locks the task row in one statement and reads in later ones at READ COMMITTED; every writer of a checkpoint at seq ≥ 0 locks the task row first (all eight in `main` checked, none doesn't); the witness row and a uniqueness mechanism weighed with their hot-path cost; `specs/PatchGuard.tla`; tests at READ COMMITTED, REPEATABLE READ and SERIALIZABLE with `progress_ms` unset |
| B3, a coherent export per task | one snapshot per task (section 2.4): a cursor inside a task carries its snapshot's SHA-256 and a continuation under another snapshot is refused (`25000`); the CLI reads pages in REPEATABLE READ READ ONLY transactions committed at task boundaries, holds a task's lines until its `end` line and restarts a task whose continuation fails; the `end` line's counts checked by the replay; `--snapshot whole` for one point in time; the validation protocol weighed and rejected; tests for a patch between pages, `continue_as_new` and retention |
| S1, the codec id's grammar | its own grammar and bound (section 2.7: `^[a-z0-9][a-z0-9._-]{0,62}/[1-9][0-9]{0,8}$`, 73 bytes), `plain/1` required and unwrapped once, the reader's order (malformed envelope, malformed id, `plain/1`, known, unknown), cross-language vectors for an escaped envelope look-alike, malformed ids and an unknown id |
| S2, what the inventory knows | a field table (section 2.5): each count exact below 1,000 or a lower bound; `running` exact only from a whole read, else continued by `next.running_after` with `running_seen`; `oldest.exact` and the retirement inference refused without it; `workers` exact only from a whole read, `stranded` true only when proven, else `null`; the drain's own exact check, never `empty` on an unread running set; tests for mixed priorities, a running-only key past 1,250 entries and the only matching worker past the budget |
| S3, `patched`'s quarantine and a lost reply | "ends no attempt" qualified to `stored`, `exists` and `conflict` (section 2.1); the corrupt-patch quarantine records its response as `put_checkpoint`'s does: identity (task, epoch, token, `patched`, the hash of `[p_seq, p_name]`), the response persisted by `end_attempt`, a repeat answered `quarantined` or `lease_lost`; tested with a dropped reply |
| The build plan | section 2.9: the refusals and their SQLSTATEs in one table, `xact_barrier` in round 1 and in E17's row, every file outside E11's range with its owner, the checkpoint-writer check, the new tests |

### 2.11 Rounds 3 and 4: the reviews' findings

GPT-6 Astra's review of round 2 (`.empryo/rv_e11_design_astra2.md`) and where each finding went:

| Finding | Resolution |
|---|---|
| B3, `pg_current_snapshot()` isn't a snapshot's identity | a task read across export calls goes on only in the REPEATABLE READ or SERIALIZABLE READ ONLY transaction that read its first page, named by a token in a transaction-local setting; any other continuation raises `25000` (section 2.4). The digest is dropped: a standby keeps its running xids in `subxip`, and a primary leaves out the exporter's own writes. The CLI's per-task protocol and `--snapshot whole` already meet it. Probe P4; tests for a standby commit between the boundaries, the exporter's own write, and a run replaced between pages |
| B4, barrier results and drain generations | `drain_status` reads the drain's row once and works for that generation, its mark: compare-and-sets on the mark for the horizon and `settled_at`, every report decided by a statement that reads the row by the mark, `40001` with nothing kept when the drain changed, `generation` in the report, no row lock before the horizon (section 2.6). VersionDrain's `Redrain` (an undrain and a second drain) holds, and `NoFence` fails with Astra's trace |
| B5, an imported snapshot moving behind the activity scan | option (b): REPEATABLE READ and SERIALIZABLE drain checks read a drain signal, a sequence each drain advances under `drain_ack`'s row lock, read after the transaction's xid is assigned and compared with `drain_ack` as the snapshot sees it (`40001` when they differ; `tick` catches up after a rolled-back drain). READ COMMITTED enqueues pay nothing; the check writes no WAL and takes no tuple lock, and its relation locks don't make a drain wait (round 4's S5 states what it takes). The snapshot step reads one backend at a time and covers READ COMMITTED callers. (a) can't be done from SQL without an extension; the witness row costs a tuple lock, MultiXacts and drains waiting behind enqueues; (c) isn't needed. What the barrier guarantees and what E17 adds (section 2.6). Probe P5; VersionDrain with the per-backend scan and imports: `Import` and `RCScan` hold, `NoSignal` and `SignalBeforeXid` fail |
| S4, split counts of one capped range | a count is exact only when its source range was read to its end; `scheduled` and `sleeping` split the `scheduled` state's one range, so both are lower bounds, a 0 included, whenever it reached 1,000 (section 2.5); Astra's vector of 1,000 delayed then 1,000 sleeping tasks |
| The build plan | section 2.9: the two `40001` rows, the token, the signal, the fence and the split rule in round 1's files and tests, the CLI's retry and generation, `tick`'s catch-up (E05), the Snapshots rule's fourth mechanism (E11's engine round, decided), a standby for CI (decided), E17's row |

GPT-6 Astra's review of round 3 (`.empryo/rv_e11_design_astra3.md`), which found B4, B5 and S4 resolved, and where round 4 took the rest:

| Finding | Resolution |
|---|---|
| B3, a released read-only savepoint | the call that gives a token and every continuation also require `pg_current_xact_id_if_assigned() is null`, `25000` otherwise, and the level and read-only checks stay (section 2.4). Releasing a read-only savepoint makes its read-write parent read-write again with the token kept, but every table write assigns the top-level xid, in a subtransaction too, and it stays assigned until the transaction ends. A row lock, `pg_current_xact_id()` or a temporary table's write only makes the check refuse more. The CLI's transaction never holds an xid, and a standby assigns none. Sources for 15 to 18 in section 2.4's table; probe P6, which reruns Astra's trace (`25000` at both levels); the regression in round 1's tests (section 2.9) |
| S5, the signal check's locks | section 2.6's costs, stated exactly: no tuple lock, MultiXact or lock to commit that a drain waits for; `RowExclusiveLock` on the sequence and `AccessShareLock` on `drain_ack` held to commit, which only a migration altering or dropping them conflicts with (it runs under `lock_budget_ms`); the exclusive buffer lock on the sequence's one global page, briefly, at every REPEATABLE READ and SERIALIZABLE enqueue; two warm hits as probe results, none at READ COMMITTED; 18's null for an unprivileged caller, which the owner's functions never meet. Probe P7; E16 measures the page under 32 REPEATABLE READ producers (section 2.9) |
| Follow-ups | round 3's five questions, decided, are no longer called open: the standby in CI, the Snapshots rule's fourth mechanism (added by E11's engine round), `tick`'s catch-up, B4's test through the internal steps and `drain_status`'s `40001`; round 1's decided questions likewise. Section 2.4's standby costs: `max_standby_streaming_delay` bounds replay's lag rather than promising each query 30 s, and `hot_standby_feedback` removes vacuum's cleanup conflicts only, so a whole export on a standby stops when cancelled (proposed to E19). Section 2.9's regression list gains B3's savepoint case at both levels |

## Part 3: models and probes

Round 4 changes no model: B3's fix is in the export, which neither model covers, and S5 states costs. Astra's rerun of round 3's 34 checks matched every expected outcome (`/tmp/rv_e11c_tlc.log`).

### 3.1 `specs/VersionDrain.tla`

The drain race (section 2.6) is the interleaving that is easy to get wrong: E17's own sealing wait got one case of it wrong, and round 1's horizon another (Astra's B1). The model's actors:

- producers, each one transaction making one enqueue call under READ COMMITTED or REPEATABLE READ, which may prepare;
- the administrator's drain, whose own xid is the mark;
- `drain_status`'s barrier and count.

Round 2 makes the model compute what the SQL computes:

- the horizon is a new xid from the counter, which is `GetNewTransactionId`, taken by a call that holds none;
- a snapshot's xmax is `latestCompletedXid + 1`, and its xmin the oldest running xid below it, as `GetSnapshotData` computes them;
- `PREPARE` is two steps in PostgreSQL's order: the prepared transaction added, then the backend's xid and xmin cleared;
- step 4 reads the backends' xids and the prepared transactions in two steps, with anything between them.

Round 3 replaces the atomic snapshot step (Astra's B5):

- step 2 reads one producer's backend at a time, in any order (any slot order), each read atomic, as `ProcNumberGetTransactionIds` is; a backend found holding an xmin at or before the mark ends the call, and the next call reads them all again;
- a REPEATABLE READ producer may begin by importing the snapshot of another that is still running, taking its xmin, and a REPEATABLE READ producer may end after reading only, as an exporter does;
- a REPEATABLE READ producer assigns its xid and then reads the drain signal, compared with `drain_ack` as its snapshot sees it; the drain advances the signal between its first write and its commit, and writes `drain_ack` at its commit;
- generations (B4): an undrain deletes the row in a transaction of its own, and a second drain makes a new row (`Redrain`). `drain_status` is a sequence of calls, each reading the row once (its mark, horizon and settled), running the barrier against that mark, and writing and reporting by a compare-and-set on it. A call can end whenever it has to wait, recording its horizon. `EmptyIsFinal` holds for the current drain, once it has reported `empty`.

Its invariant, `EmptyIsFinal`: once the report says `empty`, the drained version has no live task and no uncommitted one that could become live later. A second invariant of the correct configurations, `HorizonAboveMissed`, says the horizon recorded for the current drain is above the xid of every producer that missed it. Round 3's runs: TLC 2.19 on the host JDK 21 (`PATH=/opt/homebrew/opt/openjdk@21/bin:$PATH RIPRESA_TLC_LOCAL=1 RIPRESA_TLC_WORKERS=2`), one check at a time (`scripts/check-tla.sh --module VersionDrain`, all 26 as expected, 7 min 17 s on a loaded machine; log `/tmp/e11r3-probes/tlc_versiondrain.log`):

| Config | Expected | Result | States |
|---|---|---|---|
| `VersionDrain` (one READ COMMITTED and one REPEATABLE READ producer, both may prepare) | pass | ok | 9,647 |
| witnesses `NeverEmpty`, `NeverRefused`, `NeverMissedThenEmpty`, `NeverMissedRR`, `NeverMissedPrepared`, `NeverXmaxCase` | reached | reached | 82 to 4,530 |
| `VersionDrainPair` (two READ COMMITTED, one REPEATABLE READ) | pass | ok | 378,865 |
| `VersionDrainImport` (two REPEATABLE READ producers, each may import the other's snapshot and prepare; round 3) | pass | ok | 33,851 |
| witnesses `NeverImported`, `NeverImportedRefused` (the signal refuses an importer that missed the drain) | reached | reached | 18, 623 |
| `VersionDrainRCScan` (the snapshot step reading READ COMMITTED backends only; round 3) | pass | ok | 11,529 |
| `VersionDrainRedrain` (a drain, its undrain and a second drain; round 3) | pass | ok | 217,792 |
| witnesses `NeverFenced` (a call whose generation went discards its result), `NeverRedrainedEmpty` | reached | reached | 1,870, 11,450 |
| `VersionDrainNoSettle` | `EmptyIsFinal` | caught | 589 |
| `VersionDrainXminOnly` | `EmptyIsFinal` | caught | 1,623 |
| `VersionDrainXidAtMark` | `EmptyIsFinal` | caught (a READ COMMITTED call whose check precedes its first write) | 1,694 |
| `VersionDrainXidAtMarkRR` (one REPEATABLE READ producer, which may prepare) | `EmptyIsFinal` | caught | 212 |
| `VersionDrainXidAtMarkRRNoPrepare` (the same, never preparing) | pass | ok | 197 |
| `VersionDrainSnapshotXmax` (Astra's horizon, `latestCompletedXid + 1`) | `EmptyIsFinal` | caught: a READ COMMITTED producer idle with an xid equal to the horizon, `empty` while its task is uncommitted | 2,577 |
| `VersionDrainPreparedFirst` (one READ COMMITTED producer, which may prepare) | `EmptyIsFinal` | caught: the prepared read finds nothing, the producer prepares, the backend read finds nothing | 267 |
| `VersionDrainOwnXid` (one READ COMMITTED producer, never preparing) | `EmptyIsFinal` | caught: the call holds an xid before step 2 passes, the producer's is later | 885 |
| `VersionDrainNoSignal` (two REPEATABLE READ producers, no signal; round 3) | `EmptyIsFinal` | caught, Astra's B5 trace: `rr1` takes its snapshot before the drain commits (mark 1), the scan reads `rr2`, `rr2` imports `rr1`'s snapshot, `rr1` ends, the scan reads `rr1`, horizon 2, `rr2` takes xid 3 and inserts, `empty` | 7,886 |
| `VersionDrainSignalBeforeXid` (one REPEATABLE READ producer; round 3) | `EmptyIsFinal` | caught: the producer reads the signal before the drain's `nextval`, the drain commits, the horizon is taken, the producer's xid comes after it | 323 |
| `VersionDrainNoFence` (one READ COMMITTED producer, a second drain; round 3) | `EmptyIsFinal` | caught, Astra's B4 trace: the call reads drain 1 (mark 1); undrain; drain 2 begins; the producer's check misses it; drain 2 commits (mark 3); drain 1's barrier passes and its result settles drain 2; `empty` for mark 3 while the producer's task is uncommitted | 2,516 |

The witnesses show what the correct protocol meets:

- `NeverMissedThenEmpty`: a producer that missed the drain, which it waits for, counting its task before it reports `empty`;
- `NeverMissedPrepared`: one that prepared;
- `NeverXmaxCase`: Astra's exact case, a producer that missed the drain sitting open with an xid at or above the snapshot's xmax when the horizon is taken.

`EmptyIsFinal` speaks of the current drain once it has reported `empty`: an undrain ends that generation, and `Redrain` checks a second drain after it (round 3). A `resume`, which the protocol allows on purpose, is still left out. Also not modelled: bounded counts (section 2.5 makes the drain's count exact or not `empty`), and several statements per producer transaction. The patch rule's consistency argument (section 2.1) is sequential, one attempt at a time. The one interleaving inside an attempt, a call reserved after `ctx.patched` recording before the pending patch, is what the engine's `conflict` turns into a quarantine, and the conformance suite's broken runner checks it.

### 3.2 `specs/PatchGuard.tla`

The `conflict` guard of `patched` (section 2.1, "The guard reads what is committed"). The model's actors:

- checkpoint writers at seqs of `k` or more, each locking the task row, inserting and committing;
- one `patched` call at `k`: the refusal, the lock's statement and its wait, the read, and the insert and commit.

Snapshots are sets of committed writers: a REPEATABLE READ snapshot is taken when the transaction begins, a READ COMMITTED one at each statement. The invariant, `GuardHolds`: a committed patch has no checkpoint at `k` or later committed before it. Run as for VersionDrain, unchanged in round 3 (`scripts/check-tla.sh --module PatchGuard`, all 8 as expected, 1 min 35 s; log `/tmp/e11r3-probes/tlc_patchguard.log`):

| Config | Expected | Result | States |
|---|---|---|---|
| `PatchGuard` (READ COMMITTED, two writers) | pass | ok | 92 |
| witnesses `NeverStored`, `NeverConflict`, `NeverWaitedConflict` (it waited for a writer's lock, and its later statement saw the checkpoint) | reached | reached | 54 to 67 |
| `PatchGuardRR` (REPEATABLE READ, refused with `25000`) | pass | ok | 8 |
| `PatchGuardNoRefusal` (REPEATABLE READ, not refused: Astra's probe) | `GuardHolds` | caught: snapshot, writer commits, lock, stale read, patch stored | 33 |
| `PatchGuardSameStatement` (READ COMMITTED, the read in the lock's statement) | `GuardHolds` | caught: the statement's snapshot, then the wait for the writer's lock | 33 |
| `PatchGuardWriterNoLock` (a writer without the task row lock) | `GuardHolds` | caught: the writer's uncommitted insert unseen, then committed before the patch | 31 |

### 3.3 Probes

On the test server (127.0.0.1:55440, PostgreSQL 17.11), in scratch databases and roles named `e11_*`, each dropped at the end. The scripts and their logs are in `/tmp/e11-probes/`.

- **P1, what a plain role sees of other sessions** (`p1_activity.sh`): a non-superuser owner reads another login role's `backend_xmin` and `backend_xid` in `pg_stat_activity`; `xact_start` and `state` read as hidden (null). Under READ COMMITTED, a session running one statement that calls a `VOLATILE` PL/pgSQL function keeps its xmin while an inner statement sleeps before the function's insert, and after it (`xmin=16704341 xid=null`, then `xmin=16704341 xid=16704341`); idle in its transaction after a write, it has an xid and no xmin (`xmin=null xid=16704380`). Under REPEATABLE READ, idle after its first statement with no write, it keeps its xmin (`xmin=16704406 xid=null`). Section 2.6's mark and horizon rest on these.
- **P2, background processes** (`p2_backend_type.sh`): `backend_type` is hidden from a plain role for every session but its own, so `drain_status` can't tell an autovacuum worker from a client. Without `pg_read_all_stats` it waits for a vacuum that began before the mark too, conservatively, and names its pid; with the owner granted `pg_read_all_stats` it leaves autovacuum workers out. E17 P2's "autovacuum workers aside" needs the same grant.
- **P3, the barrier against Astra's case** (round 2, `/tmp/e11r2-probes/b1_barrier.py` with the prototype `barrier.sql`, log beside it; database `e11r2_barrier`, dropped). A READ COMMITTED producer holds a snapshot from before the drain (a cursor stands for the enqueue call's statement). The drain commits with mark 17,736,154. The producer inserts with xid 17,736,155, lets the snapshot go and sits idle in its transaction (`backend_xmin` null, `backend_xid` 17,736,155).
  - Round 1's horizon, `pg_snapshot_xmax(pg_current_snapshot())`, reads 17,736,155: the producer's own xid.
  - `xact_barrier` passes step 2, takes 17,736,156 as its horizon and waits for `{"pid", "xid": "17736155"}`. A count meanwhile finds 0 tasks.
  - After the producer's `COMMIT`, a new call's horizon passes step 4, and the count finds the task.
  - In a transaction that had inserted first, the barrier refuses to take a horizon (`25000`); under REPEATABLE READ it refuses at once (`25000`).
- **P4, the export's continuation token** (round 3, `/tmp/e11r3-probes/p4_export_token.py`, log beside it; database `e11r3_export`, dropped). The two calls as specified, as `SECURITY DEFINER` functions with a `SET search_path` clause, like the engine's:
  - In one REPEATABLE READ READ ONLY transaction, the first page makes a token, `set_config(..., true)` keeps it past the function's own `SET` clause, and a second page reuses it. The continuation is accepted and doesn't see a writer's replacement of the run between the pages (`new-zero`, `compute`). SERIALIZABLE READ ONLY is accepted too.
  - Refused with `25000`: the token in the session's next transaction, in another session's transaction, and after a savepoint rolled back over the first page. Also refused: Astra's own-write case, where a REPEATABLE READ read-write first page gets no token and the exporter replaces the run, then `SET TRANSACTION READ ONLY` (accepted mid-transaction) and continues. And a READ COMMITTED first page gets no token.
  - `SET TRANSACTION READ WRITE` after a read-only transaction's first query raises `25001`.
  - Not probed: a hot standby. The standby case rests on the source cited in section 2.4, and on the token, which doesn't read the snapshot at all.
- **P5, a REPEATABLE READ enqueue against the import handoff** (round 3, `/tmp/e11r3-probes/p5_rr_enqueue.py`, log beside it; database `e11r3_rr`, dropped). Astra's staging, run twice. The exporter reads the drains and exports its snapshot without an xid, and the drain commits (mark 18,683,766, then 18,683,772). The importer's backend reads `none`, it imports, and the exporter commits. The exporter's backend reads `none`, the horizon is 18,683,768 (18,683,773), no xid is older, and the count is 0. The importer sees no drain. Then:
  - with the witness row, its `FOR SHARE` raises `40001`;
  - with the signal, the check after its xid (18,683,774, above the horizon) compares sequence 2 with `drain_ack` 1 as its snapshot reads it (the first run's drain had taken 1), and fails, so the enqueue would raise `40001`. The count stays 0.
  - A snapshot that sees the drain passes both checks and reads the drain (`RP004`).
  - Costs, `EXPLAIN (ANALYZE, WAL, BUFFERS)`: the witness's `FOR SHARE` writes 1 WAL record of 54 bytes and dirtied the page once after a checkpoint; a second concurrent locker writes 2 records (108 bytes) and leaves a MultiXact with members `sh` and `sh`. A drain's update of the witness waited behind the share lockers, a third locker took the row while it waited, and the drain gave up at its 3 s `lock_timeout` (`55P03`). The signal's check writes nothing and dirties nothing, and a drain's update of `drain_ack` didn't wait for an open check.
  - A drain that took `nextval` and rolled back left the sequence at 3 and `drain_ack` at 2: checks failed until the catch-up (`drain_ack` locked, set to `pg_sequence_last_value`), then passed.
- **P6, the export's xid check** (round 4, `/tmp/e11r4-probes/p6_export_xid.py`, log beside it; database `e11r4_export`, dropped). P4's two calls with round 4's check added; 56 checks, all as expected:
  - Every table write assigns the top-level xid: an insert into an ordinary, an unlogged and a temporary table, each at the top level, in a released subtransaction and in one rolled back (the row gone, the xid still assigned), and an update and a delete rolled back with their subtransaction. A READ ONLY transaction may insert into a temporary table, which assigns it, and gets `25006` for the other two. A row lock (`FOR SHARE` in a read-write transaction, or on a temporary table in a read-only one) and `pg_current_xact_id()` assign one; `set_config`, `gen_random_uuid()` and savepoints don't.
  - Astra's trace, at REPEATABLE READ and at SERIALIZABLE: the token survives the release, `transaction_read_only` reads `off`, the exporter replaces the run and sets `READ ONLY`, and the continuation raises `25000`. So does the same trace with the write in a subtransaction rolled back and nothing changed. A first page taken in a read-only subtransaction after a write, kept or rolled back, raises `25000` instead of giving a token.
  - The CLI's protocol at both levels: accepted, the old run read while a writer replaced it, and no xid at any point. Round 3's cases are unchanged: accepted after a savepoint with no write in it; refused in the next transaction, in another session, after a savepoint rolled back over the first page, at READ COMMITTED and in round 2's own-write case; `25001` for read-write after a query.
  - Refusing more: an insert into a temporary table, a row lock on it, or `pg_current_xact_id()` between the pages makes the continuation raise `25000`, and a READ ONLY transaction that wrote a temporary table before its first page gets `25000` instead of a token.
  - Not probed: a hot standby, where no transaction holds an xid (section 2.4's sources).
- **P7, what the signal's check takes** (round 4, Astra's S5; `/tmp/e11r4-probes/p7_signal_cost.py`, log beside it; database `e11r4_signal`, dropped). The check as section 2.6 has it, as a PL/pgSQL function, primed before each measured transaction; 31 checks, all as expected:
  - `EXPLAIN (ANALYZE, WAL, BUFFERS)`: at READ COMMITTED no buffer, no lock; at REPEATABLE READ and SERIALIZABLE two shared hits for the first check in a transaction and two for a second, no WAL and nothing dirtied at every level. The first check after a relcache invalidation (`VACUUM` of `drain_ack` and an `ALTER SEQUENCE` in another session) took 35 hits, and the next one two.
  - Held after the check: nothing at READ COMMITTED; `RowExclusiveLock` on the sequence and `AccessShareLock` on `drain_ack` at REPEATABLE READ, and an `SIReadLock` on `drain_ack` as well at SERIALIZABLE.
  - Meanwhile, under a 500 ms `lock_timeout`, at each level: a drain locked `drain_ack`'s row `FOR UPDATE`, updated it and took `nextval`; another producer's check and `VACUUM drain_ack` went through. `ALTER SEQUENCE`, `DROP SEQUENCE`, `ALTER TABLE drain_ack ADD COLUMN` and `DROP TABLE drain_ack`, each rolled back, went through at READ COMMITTED and timed out (`55P03`) at REPEATABLE READ and SERIALIZABLE.
  - The lock queue: with an `ALTER SEQUENCE` waiting behind an open REPEATABLE READ check, a new REPEATABLE READ check timed out (`55P03`) and a READ COMMITTED one went through; the `ALTER` went through once the first transaction ended.
- **Not probed:** prepared transactions (`max_prepared_transactions` is 0 on the test server, which no agent may reconfigure). Round 2 read the handoff's order in PostgreSQL 15 to 18's sources instead (section 2.6's table), and the model has it. Round 3 reasons from the same source: a prepared producer keeps its xid in `pg_prepared_xacts`, so the drain signal's argument (its xid below the horizon, waited for; or above it, refused) and the generation fence don't change with `PREPARE`, and the model's `Import` and `RCScan` configurations let producers prepare. The build round's test needs a server with `max_prepared_transactions` above 0, such as CI's (decided). Also not probed: a hot standby, where `pg_current_xact_id()` raises (`varsup.c`, cited above).
