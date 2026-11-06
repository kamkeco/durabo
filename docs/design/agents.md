# Durable AI agents (E22): design

**Draft, design round 1 (2026-11-06), for GPT-6 Astra's review: nothing here is built.** Epic:
[E22](../../epics/E22-durable-ai-agents.md). Decisions: [ADR 0013](../../adr/0013-durable-agents.md).
Contract: section "Durable AI agents (E22)" of [core-contract](core-contract.md), a draft. Models:
[`specs/AgentBudget.tla`](../../specs/AgentBudget.tla) and [`specs/StreamCursor.tla`](../../specs/StreamCursor.tla).
Probes and their logs: `/tmp/e22/` (listed in Part 3). It builds beside E11's
[versioning](versioning.md) (step identity, `patched`), E18's [observability](observability.md)
(counts, spans, names) and E17's [upgrades-and-history](upgrades-and-history.md) (the history
layout, L2, on `ws/e17-design` at ab7406f).

## Summary

- **The resume problem is replay, not storage.** Today a task whose run holds 500 step checkpoints
  of 20 KB resumes in 248 ms on the durable server (p50): 88 ms loading 9.8 MB of history and
  162 ms replaying 500 steps in the SDK (Part 1.5). Reading 10 MB can't take under 10 ms on any
  hardware this project targets (the raw read alone is 76 ms), and no model takes 10 MB of
  context. So the design never makes a resume read the whole conversation: the conversation lives
  in a **message log** that `continue_as_new` keeps, a turn is a run, and a resumed turn reads its
  own few checkpoints plus the window of the log it recorded reading. Measured on the prototype:
  0.4 ms with no window, 2.0 ms with the last 10 messages, 6.6 ms with the last 40 (800 KB), 0.6 ms
  from a worker that has the log cached (Part 3.1).
- **Model and tool calls are steps** (`ctx.model_call`, `ctx.tool_call`) whose name is their
  identity and whose request hash is checked on replay: a different request at the same `seq` is
  nondeterminism, never a silent cache miss. Usage is recorded in the step's checkpoint and in
  telemetry under OpenTelemetry's GenAI names.
- **Streams** are rows appended under the task's row lock, so positions are dense and committed in
  order: a reader's cursor never skips or repeats a chunk, at every isolation level
  (`specs/StreamCursor.tla`, with the broken variant a sequence would be). Notifications are opt-in
  per stream watch, like E07's result notifications.
- **Budgets** are rows reserved with `FOR NO KEY UPDATE` in id order and settled under the lease;
  an attempt that ends with a reservation unsettled is charged the whole reservation, so a crash,
  a lost lease or an unknown outcome never undercounts (`specs/AgentBudget.tla`). One shared
  budget sustained about 1,600 calls a second at 32 sessions, and never overspent (Part 3.3).
- **Approvals** are E06 receives on a reserved topic with an audited `decide` function and
  `ripresa tasks approve|reject` in the CLI.
- **Step names already accept any text** (1 to 255 bytes of UTF-8 without NUL, engine and SDK);
  what changes is a deterministic shortening helper for frameworks' longer names and conformance
  vectors.
- **Pydantic AI** gets `RipresaDurability`, a `CallableOperationBackend` on Ripresa steps, for
  `pydantic-ai-slim` 2.66 and later 2.x (the durable-exec base it builds on exists from 2.66 on in
  the version read here).
- **The build** is five engine rounds, two SDK rounds, one CLI round and conformance; 1.0 needs
  the log, budgets, step usage and the Pydantic AI integration only if E22 stays in 1.0 (Part 2.10).

## Part 1: what exists

Read at `main` b28b9ca (engine, CLI) and `ws/python-r5` 2d85ea5 (Python SDK, rounds 10 to 14).

### 1.1 Checkpoints and their limits

- **The table.** `ripresa.checkpoints (task_id, seq, kind, name, value jsonb, epoch, created_at)`,
  keyed `(task_id, seq)` (`sql/ripresa/050_tables.sql:146-156`); kinds `step`, `sleep`, `wait`,
  `spawn`, `send`, `receive`, `patch`, `transaction`. Nothing updates a row once written: the first
  write wins (`310_checkpoints.sql:151-153`, `on conflict (task_id, seq) do nothing`), and only
  `continue_as_new` (`520_children.sql:365`), retention (`430_tick_retention.sql:96-98`) and
  `purge` delete them. So **a checkpoint at `(task, run, seq)` is immutable**, which a cache can use.
- **The value bound.** Every value is one JSON value of the profile: valid `jsonb`, at most 1 MiB
  as `jsonb` text, 64 levels, numbers within ±(2⁵³−1) (`core-contract.md:142`;
  `010_value_profile.sql:40-50`). A step's value is the envelope `{"ok"}` or `{"error"}`
  (`310_checkpoints.sql:39-54`). There is no per-task bound on checkpoints but the `seq` range.
- **Identity.** `put_checkpoint` compares the stored kind and name at `seq` and answers `exists`
  or `conflict` (`310_checkpoints.sql:178`); E11 keeps that: one global `seq` per run, kind and
  name compared, no value compared (`versioning.md`, 2.1; contract "Changing workflow code (E11)").
- **Names.** Step, wait, topic and transaction names are any UTF-8 text without NUL, 1 to 255 bytes
  (`core-contract.md:146`, `010_value_profile.sql:112-120`); queue, task and patch names follow
  `^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$` (`010_value_profile.sql:100-108`).
- **E22 reuses** the table, its first-write-wins rule and its kind-and-name identity for model and
  tool calls. **It lacks** a place for data that outlives a run (`continue_as_new` deletes every
  checkpoint), a way to read part of a history, and any record of what a step cost.

### 1.2 How a resumed attempt reads its history

- **The engine.** `checkpoints(task, after_seq, limit)` returns the run's rows with `seq >
  after_seq` in `seq` order, at most 1,000 a page, without a lease (`310_checkpoints.sql:12-30`).
  Contract section 6 item 10 (`core-contract.md:258`): load before running the handler, in pages;
  an attempt at epoch 1 may skip it.
- **The Python SDK.** The worker loads the first page before the handler (`_worker.py:995`,
  `run.load(0)`), 500 rows by default (`_worker.py:171`, `checkpoint_page`, 1 to 1,000), then
  further pages as replay passes the last loaded `seq` (`_run.py:304-317`, `lookup` at
  `_run.py:427-447`), and skips the load at epoch 1 (`_run.py:180-185`). Every value is decoded
  by psycopg's `jsonb` loader into Python objects as the page arrives, and each replayed step goes
  through the full durable-call path (reserve a `seq`, register, flush, look up, decode the codec)
  without an engine call (`_run.py:319-345`, `_context.py:1044-1102`).
- **E22 reuses** the paging and the epoch-1 skip. **It lacks** a resume whose cost doesn't grow
  with the run: Part 1.5 measures what it costs today.

### 1.3 Waits, mailboxes and notifications

- **E06.** One wait per task (`500_waits.sql:58-80`), resolved once with `value`, `timeout` or
  `cancelled`, written as the wait's checkpoint in the transaction that resolves it
  (`core-contract.md:672-680`). Mailboxes keep unreceived messages per task and topic in send
  order, `position` from `tasks.mailbox_seq` under the task's row lock (`500_waits.sql:87-96`,
  `core-contract.md:684`); `send` has a producer form and a lease-owned form
  (`510_mailboxes.sql:89`, `:124`), `receive` takes a timeout (`510_mailboxes.sql:200`). A task
  holds at most `max_task_messages` unconsumed messages (10,000 by default, `RP003`;
  `core-contract.md:700`). `continue_as_new` keeps the task's id, mailbox and parent and deletes
  the run's checkpoints (`core-contract.md:704`, `520_children.sql:313-370`).
- **E07.** Notifications are hints with empty payloads on lowercase channels; result notifications
  are opt-in per task through a flag the finishing update already reads, because NOTIFY
  serializes every notifying commit in the cluster (`core-contract.md:438`, `:488`;
  `600_notify.sql:217` `result_channel`, `:375` `notify_finished`; `610_notify_api.sql:58`
  `watch_result`, `:107` `configure_notifications` with per-queue switches). Above half a full
  notification queue nothing is sent (`600_notify.sql:60`). Waiting for a result is subscribe,
  watch, read (`core-contract.md:468-475`).
- **E22 reuses** the receive with a recorded timeout for approvals unchanged, the mailbox's
  position-under-the-row-lock rule for the log and streams, and E07's opt-in watch, switches and
  queue limit for stream notifications. **It lacks** a stream and an audited approval.

### 1.4 Transactional steps and flow control

- **E08.** `transaction_checkpoint` commits a step's own SQL with its checkpoint, fenced, inside
  the caller's transaction (`700_transactions.sql:63`). E22 reuses the pattern: a call's
  settlement commits with its checkpoint in one transaction of the SDK's.
- **E09.** Concurrency limits are rows, a slot either a token (`flow_free`) or a holder owned by
  `(task_id, epoch)` (`flow_slots`), taken `SKIP LOCKED` in the claim (`755_flow_claim.sql:73`) and
  freed by a trigger in whatever transaction ends the attempt (`750_flow.sql:248`
  `flow_free_task`, `:270` `flow_task_updated`): tokens + holders − owed = `max_running` at every
  commit (`core-contract.md:838`). The admission count (`flow_counts`, `750_flow.sql:88-93`) is
  sharded rows added to without waiting, and overshoots by what concurrent producers enqueue,
  accepted because "admission is backpressure, not a bound another guarantee relies on"
  (`core-contract.md:853`). `flow_status` reads it (`770_flow_status.sql:10`).
- **E22 reuses** E09's holder-owned-by-the-attempt rule and its free-with-the-attempt trigger for
  budget reservations, and its lock order and isolation story. **It can't reuse** the counters as
  numbers: slots come back when an attempt ends and budgets don't, and the admission count's
  overshoot is exactly what a budget must not do (Part 2.4).

### 1.5 Today's resume, measured

`/tmp/e22/resume_today.py`, on the durable server (:55442, PostgreSQL 17, under the bench lock,
load average 10 to 12). Eleven tasks, each with 500 step checkpoints `{"ok": {"role", "content"}}`
of 20,000 characters, written by an attempt that then failed (what a crash after the 500th step
leaves, but for the lease's expiry), resumed one after another by one Python worker (ws/python-r5
2d85ea5, concurrency 1). Times from the testing observer's `after_claim` (the claim returned,
before the history is read) to the handler's first line (load), and from there to the end of the
500 replayed steps (replay); the first resume of the process is left out (cold plans).

| Content | History as JSON / stored | Load p50 | Replay p50 | Total p50 (min) |
|---|---|---|---|---|
| words and numbers (pglz ~2.7×) | 10.0 MB / 3.8 MB | 88 ms | 162 ms | 248 ms (209 ms) |
| `"y" × 20000` (Absurd's probe) | 10.0 MB / 0.15 MB | 51 ms | 119 ms | 173 ms (150 ms) |

The engine's side, from `EXPLAIN (ANALYZE, BUFFERS, SERIALIZE)` of `checkpoints(task, -1, 500)`:
1,513 buffers and 9.8 MB sent, 55 ms in the server; over psycopg the same page takes 76 ms
(p50, Part 3.1). So against the Done-when's 10 ms of Ripresa overhead and Absurd's 59 ms (its
load alone, `research/opus/bench/e11_payloads.py:23-32`): Ripresa's load is Absurd's, and its SDK
adds 0.24 to 0.32 ms per replayed step on top, 59% to 69% of the total. Neither part comes near
10 ms, and the load can't: Part 2.2 says how the design avoids it.

### 1.6 The Python SDK's names, steps and testing kit

- **Names.** `check_name` holds queue and task names to the engine's pattern
  (`_profile.py:43`, `:51-55`); `check_text` holds step, wait, sleep, topic, spawn, send and
  receive names to 1 to 255 bytes of UTF-8 without NUL or a lone surrogate (`_profile.py:58-74`;
  `_context.py:223`, `:705`, `:834`, `:851`, `:877`, `:960`). Names starting `ripresa:` are the
  SDK's (`_context.py:80-84`: `ripresa:race`, `ripresa:started`).
- **Durable calls.** `ctx.step` (`_context.py:442-500`, async; `:1044-1102`, sync) with retries,
  timeouts and a reconcile function; `ctx.transaction` (`:577-645`); `ctx.sleep` (`:696-716`);
  `ctx.race` (`:725-771`); `ctx.spawn`, `ctx.send`, `ctx.receive`, `ctx.wait_tasks` (`:811-963`);
  `ctx.continue_as_new` (`:965-974`), which never returns; `ctx.idempotency_key`
  (`:174-194`).
- **The testing kit.** Today the testing observer only (`testing.py:1-47`): an awaited callback
  at ten points of each attempt (`after_claim`, `after_checkpoint`, `before_complete`, ...) that
  can hold the attempt. Virtual time, an in-process worker and named fault points come with Python
  round 15 (`epics/STATUS.md:500`, `:507`).
- **E22 reuses** steps, waits and `continue_as_new` as they are, and the observer for its
  measurements and tests. **It lacks** an agent API, usage accounting, the log and streams, and the
  fault points its budget test needs (round 15's).

### 1.7 The CLI

The CLI (TypeScript, E19; `docs/cli.md` on `ws/cli`) acts on tasks with `tasks cancel`, `tasks
resume` and `tasks rerun`, each with `--reason` and `--on-behalf-of`, through audited engine
functions (`git show ws/cli:docs/cli.md`, lines 366-405). It has no command that sends a message
(`cli/src/commands/` on `main`: doctor, migrate, overview, schedules, tasks), and the producer's
`send` isn't audited (`core-contract.md:543`). **Approve and reject** build on the `tasks`
commands' pattern (an audited engine call, a reason, an actor), with a new engine function.
