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

## Part 2: the design

Files: the engine's new functions go in `sql/ripresa/320`–`349` (the contract's range for
lease-owned transitions and checkpoints, `core-contract.md:18`; Part 4, Q1), the SDK's in
`sdk/python/src/ripresa/agents/`, the integration in a package of its own (2.7).

### 2.1 Model and tool calls as steps

**Decision: a model call and a tool call are steps of kind `step`, named by the caller, whose value
records the request's hash, the usage and the response; a replay whose request hashes differently
is nondeterminism.** In Python:

```python
reply = await ctx.model_call("draft", request, lambda: client.responses.create(**request))
rows = await ctx.tool_call("search", {"q": q}, lambda: search(q))
```

- **Identity.** E11's identity is unchanged: one global `seq` per run, the engine comparing kind
  and name (`versioning.md`, 2.1). The request hash is a third check, made by the SDK on replay,
  inside one kind and name. A step whose recorded hash isn't the request's is a divergence within
  one kind and name, which E11 already defines (`core-contract.md`, "Nondeterminism's reason":
  equal `replayed` and `recorded`, the message saying `request changed`), so the task is
  quarantined as `nondeterminism`. Not a cache miss: the `seq` holds the first write for good
  (`310_checkpoints.sql:151-153`), and every call after it in the history was made from the old
  response, so calling the model again would answer a question the rest of the history never asked.
  Not a new step: inserting one moves every later `seq`. An intended change (a new prompt, another
  model) goes through `ctx.patched` (E11), so tasks already past that point replay what they
  recorded and new ones take the new branch.
- **The hash** is SHA-256 over the request's canonical JSON, written `"sha256:<64 hex>"`. The
  request is the SDK's JSON form of what decides the answer: the provider and model id, the
  messages as sent (system and instructions included), the tools (names, descriptions, JSON
  schemas), the output schema and the parameters (temperature, `max_tokens`, tool choice, seed, and
  any other the caller passes). It excludes transport: credentials, headers, timeouts, retry
  settings, idempotency and request ids. Canonical means RFC 8785 (JCS): object keys sorted by
  UTF-16 code units, no whitespace, numbers in ECMAScript's shortest form, strings with the
  minimal escapes, so a TypeScript SDK in 1.1 hashes the same request the same way. For a tool call
  the request is `{"tool": name, "arguments": args}`. A request that isn't JSON in the value
  profile is the SDK's value-profile error before the call takes a `seq`.
- **No value leaks** (E18's rule, `observability.md` 2.6): the hash is derived from values (a short
  prompt's hash can be guessed), so it lives in the checkpoint only, never in a step's name, a
  span, a metric, a log record or an error message. A step's name is a code identifier the caller
  chooses (`draft`, `search`); the Pydantic AI integration uses Pydantic AI's journal names (2.7).
- **The value**, inside the step envelope: `{"ok": {"call": "model" | "tool", "request":
  "sha256:...", "usage": {...}, "tries": n, "result": <response>}}`. A response the handler
  survives as an error is the envelope's `{"error"}` as for any step, with `usage` in the error
  object's members (`core-contract.md:221` allows other members). Replay returns `result` and
  checks `request`; the rest is for readers.
- **Usage fields**, named after OpenTelemetry's GenAI conventions without their prefix:
  `input_tokens`, `output_tokens`, `cache_read_tokens`, `cache_write_tokens`,
  `reasoning_tokens` (each a JSON integer, absent when the provider doesn't say), `cost` (an
  integer in micro-units of `currency`, an ISO 4217 code, when the SDK knows the price: from the
  caller, or `genai-prices` in the Pydantic AI integration), `model` (the response's model id) and
  `provider`. Tool calls record `{"tool_calls": 1}`.
- **Retries.** A step's retries (`max_attempts` on the step, `_context.py:442-500`) are tries of
  one call: each try the provider answers is billed, so each counts. `usage` sums the attempt's
  tries and `tries` counts them; the budget is settled try by try (2.4); telemetry counts every try
  (2.8). A try made by an earlier attempt that left no checkpoint (a crash) appears only in the
  budget, which charged its reservation in full, and in that attempt's telemetry. A replay counts
  nothing: no provider was called.

Alternatives: a cache keyed by the hash alone, across tasks (the request repeats, the answer is
reused), was rejected: two runs sending the same request are entitled to different answers
(sampling), and sharing them crosses tenants; an opt-in cache is an application step around the
call. A kind of its own (`call`) was rejected for 1.0: `put_checkpoint` writes only `step`
(`310_checkpoints.sql:128-131`), and a new kind would add an engine schema for a value only the
SDK reads; the name and the SDK's value shape are enough, and telemetry gets the kind from the SDK.

### 2.2 The message log

**Decision: a task's messages live in an append-only log, `ripresa.log_entries`, which
`continue_as_new` keeps; a turn is a run; appends are lease-owned durable operations whose
checkpoint holds positions, not values; a turn reads the log through a step that records the range
it read, which replay reads again from a worker-local cache or the table.**

| Column | |
|---|---|
| `task_id uuid`, `log text`, `position bigint` | the key: a task has named logs (1 to 255 bytes, the step-name profile), each with positions 0, 1, 2, ... with no gap |
| `run int`, `seq int` | the run and the append's `seq` that wrote it |
| `value jsonb` | one entry: a JSON value of the profile (1 MiB) |
| `created_at timestamptz` | the append's fence time |

- **Appending.** `log_append(p_task_id, p_epoch, p_lease_token, p_seq int, p_log text, p_entries
  jsonb)` → `(status, first_position bigint, count int)`: `stored`, `exists` (a replay or a repeat:
  the stored positions), `conflict`, `quarantined` (a corrupt checkpoint at `seq`) or
  `lease_lost`; `RP003` (CONSTRAINT `max_log_entries`) when the log would pass its bound. Kind `log`,
  checkpoint `{"from": p, "count": n}` (an engine kind with this schema, checked on replay as E06's
  kinds are). Fenced like `put_checkpoint`: `lock_lease`, then, in a later statement, the next
  position as the log's greatest plus one, the inserts `ON CONFLICT DO NOTHING` and the checkpoint,
  in one transaction. Under READ COMMITTED that statement sees every append committed before the
  lock was granted; every append of a task holds its row lock until it commits, so positions are
  dense and commit in position order; a REPEATABLE READ or SERIALIZABLE snapshot older than an
  append conflicts on the position and raises `40001` (contract section 3's "uniqueness or
  conflict mechanism"). `StreamCursor.tla` checks this protocol for streams, which use it
  unchanged (2.3): `SameStatement`, the position read in the lock's own statement, loses an
  append. A stale attempt never appends: its fence fails.
- **Reading.** `log_entries(p_task_id, p_log, p_after bigint default -1, p_limit int default 100)`
  and `log_tail(p_task_id, p_log, p_limit int default 100)` (the last `p_limit`, in position order),
  `p_limit` 1 to 1,000, read without a lease like `checkpoints`, by keyset on the primary key;
  `log_head(p_task_id, p_log)` → the next position (one index probe). A reader at any isolation
  level sees a prefix of every log (the positions commit in order), so a keyset cursor neither
  skips nor repeats.
- **The turn's read is recorded.** `await log.window(last=40)` (or `log.read(after=p)`) reads the
  entries and records the range as an SDK step, `ripresa:log_read`, `{"ok": {"log", "from",
  "to"}}`. A replay reads that same range again: entries never change once committed, so it gets
  the same values, wherever it reads them from. That is what makes a turn's reads deterministic
  while later turns append.
- **Incremental loading.** Entries are immutable and positions never reused once committed (a
  rolled-back append leaves no row, and the next takes its positions before anyone could have
  read them), so the worker keeps a cache of entries it has read or appended (after `stored` or
  `exists`, never from a call without an answer): by task, log and position, 64 MiB by default,
  least recently used first out. A turn's read asks the engine only for the positions it lacks: a
  task whose next turn lands on the same worker reads only the entries after the ones it had.
- **What a resumed attempt reads.** Its run's checkpoints, which are a turn's few small rows (a
  model call's checkpoint holds its response, a log append's only positions), and each recorded
  range it doesn't have cached. Not the conversation. Measured on the prototype
  (`/tmp/e22/proto_log.py`, Part 3.1): **0.39 ms** (p50) for a turn that read no window, **2.0 ms**
  with the last 10 messages, **6.6 ms** with the last 40 (800 KB), **0.64 ms** from a warm cache,
  against **76 ms** to read the 500 messages, the same as reading today's 500 checkpoints. The
  Done-when's agent (500 messages of 20 KB) resumes in under 10 ms with a window of up to 40
  messages: the window is the conversation the model can take (40 × 20 KB is about 200,000
  tokens); 500 × 20 KB is about 2.5 million, more than any model's context, so an agent that
  "needs all of it" doesn't exist. Pydantic AI says as much: its own `ConversationStore.load`
  takes `limit` "for a run that only needs the recent turns" (`pydantic_ai/conversation_store.py:
  174-189`, 2.66.0).
- **A turn is a run.** A conversational agent ends each turn with `continue_as_new` (the SDK's
  `ctx.next_turn(payload)` does it), and waits for the next message at the start of the next run.
  So no run's history grows with the conversation, and a resume never replays earlier turns.
  `continue_as_new` keeps the logs as it keeps the mailbox (`core-contract.md:704`); `resume` keeps
  them; retention deletes them with the task. A long autonomous run (one `agent.run` with hundreds
  of tool calls) is the case a turn doesn't cover: its run holds every model response, and a
  resume replays them all. The SDK's replay fast path (Part 2.10, round P1) brings the 162 ms of
  per-step replay down, but the 76 ms of reading stay; the integration's `continue_every` option
  (2.7) cuts such a run into segments at model-request boundaries. Part 4, Q2.
- **Bounds.** At most 100 entries and 8 MiB (E17's batch) per append; at most `max_log_entries`
  entries per log (a queue setting like `max_task_messages`, default 100,000, 1 to 10,000,000)
  and 16 logs per task (a first append to a new log counts the task's logs in
  `ripresa.logs (task_id, log)`, inserted once per log, so later appends only probe the log's
  greatest position).
- **Replay.** A `log` checkpoint at the append's `seq` answers from the prefetch: `{"from",
  "count"}`, nothing appended again, the entries' values in the worker's cache when it wrote them.
- **E17's layout.** The log is history. In 0.1's layout retention deletes it in its bounded chunks
  before the task, with checkpoints, attempts, messages and wait results
  (`430_tick_retention.sql:78-135` gets a fifth table, and its "nothing names it" probe a fifth
  line). In L2 it moves with its task at the final transition (inside the 1 MiB and 500 rows) and
  in job 72's 8 MiB batches after (`upgrades-and-history.md` at ab7406f, B's recommendation and
  P3); reads under a lease (the agent's own) stay
  on the live tables; observers' reads read both places, live first. Sizing: the Done-when's log
  is 10.0 MB of JSON and 3.8 MB stored (pglz), so L2's doubled WAL makes it about 7.6 MB written
  over the task's life. E17's revisit trigger (histories averaging over 100 MiB a task) is far:
  an agent task averaging 100 MiB stored would hold some 13,000 messages of 20 KB.

Alternatives, rejected: messages as step checkpoints (today; Absurd's pattern: every resume
reloads them, 248 ms measured, and `continue_as_new` deletes them); the conversation carried in
`continue_as_new`'s payload (1 MiB, and reloaded whole); one row per conversation holding an
array appended with `||` (every append rewrites and re-TOASTs the whole value: O(n) WAL per
message); a log shared by several tasks, as Pydantic AI's `ConversationStore` keeps conversations
across runs (two writers would need their own fencing; a conversation that spans tasks is one
long-lived task taking a turn per run, and a `ConversationStore` backed by the log is a 1.x
adapter); positions from a sequence (commit order isn't position order, so readers skip:
`StreamCursorSequence`).
