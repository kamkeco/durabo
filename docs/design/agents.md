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

### 2.3 Streams

**Decision: one stream per task, `ripresa.stream_chunks`, appended by the lease holder under the
task's row lock with the log's position rule, read from a cursor, kept as a ring of the newest
chunks, and announced by NOTIFY only while a reader watches it.**

| Column | |
|---|---|
| `task_id uuid`, `position bigint` | the key; positions 0, 1, 2, ... with no gap, continuing across runs |
| `epoch bigint`, `seq int` | the attempt and the durable call (a model call's step) the chunk belongs to |
| `value jsonb` | the chunk, a JSON value of at most 64 KiB (`{"type": "text_delta", "text": ...}`, `{"type": "progress", ...}`: the SDK's shapes) |
| `created_at timestamptz` | the append's fence time |

- **Appending.** `stream_append(p_task_id, p_epoch, p_lease_token, p_seq int, p_chunks jsonb)` →
  `(status, first_position, last_position)`: `stored` or `lease_lost`. Lease-owned and fenced like
  every such call, but not a numbered durable operation: it takes no `seq` of its own (`p_seq` is
  the call it belongs to), writes no checkpoint and isn't replayed, so it may be called from inside
  a step's function, where the model's output arrives. Positions as the log's: the greatest plus
  one, in a statement after `lock_lease`, inserted `ON CONFLICT DO NOTHING`, committed under the
  row lock. Several calls of one attempt may stream at once (a `gather` of model calls, each on
  its own connection): their appends take the row lock one at a time.
- **The cursor.** `stream_read(p_task_id, p_after bigint default -1, p_limit int default 100)` →
  `setof (position, epoch, seq, value, created_at, first_position)`, `p_limit` 1 to 1,000, in
  position order, read without a lease. **A reader never skips a chunk whose transaction commits
  after a later one, nor sees one twice**, because there is no such chunk: an append computes its
  position after taking the task row lock, which the previous append held until it had committed
  and become visible (PostgreSQL releases a transaction's locks after its commit is visible), so
  position order is commit order, and every snapshot, at any isolation level, holds a prefix
  `0..k` of the positions still stored. A reader that keeps its last position and asks for
  `position > cursor` after any reconnect gets `k+1` next. A REPEATABLE READ or SERIALIZABLE
  appender whose snapshot predates an append conflicts on the position and raises `40001`, retried
  as any (contract section 3). The ring makes the one exception explicit: `first_position` is the
  oldest chunk still stored, and a reader whose cursor fell behind it reports the gap
  `cursor+1 .. first_position−1` instead of skipping it silently. `specs/StreamCursor.tla` checks
  `NoSkip`, `NoDuplicate`, `GapsOnlyTrimmed` and `NoLoss` with three appenders of two appends each,
  a ring of 2 and pages of 2, at READ COMMITTED (469,609 states) and REPEATABLE READ (386,065);
  `Sequence` (positions from a sequence) breaks `NoSkip`, and `SameStatement` (the position read in
  the lock's own statement) breaks `NoLoss`. The prototype shows the sequence's skip on
  PostgreSQL itself: a reader that read positions 0 and 2 while 1's transaction was open never
  sees 1 (Part 3.2), and four appenders against two readers, one reconnecting about every 20
  pages and one reading three pages per REPEATABLE READ transaction, delivered 8,000 of 8,000 chunks
  in order to each.
- **A retried attempt** streams the same call again. Chunks carry `epoch`, so the SDK's reader
  (`app.stream(task_id, after=cursor)`, an async iterator) yields a `restart` event when a call's
  chunks come from a later epoch than those it yielded before, and a UI drops the partial output it
  showed for that call. A replayed step streams nothing: nothing was called.
- **Notifications** follow E07's rules: hints with an empty payload on `ripresa_stream_<task as 32
  hex digits>` (`stream_channel(p_task_id)` names it), opt-in because NOTIFY serializes notifying
  commits in the cluster (`core-contract.md:488`). `watch_stream(p_task_id, p_ms int)` (1,000 to
  600,000) records a watch in `ripresa.stream_watches (task_id, until)` after locking the task row
  `FOR SHARE`, which waits for an append in flight: an append that committed before the watch is in
  the reader's next read, and any later append, whose lock waits for the watch's commit, reads the
  watch in its later statement and notifies. So a reader subscribes (`LISTEN`), watches, reads,
  then waits for a notification or its poll, as for results (`core-contract.md:468-475`), and renews
  the watch every `p_ms / 2`. An append notifies while `until` is ahead of its fence time: one
  index probe when nobody watches, which is the common case. The SDK batches a stream's chunks for
  at most 50 ms (`stream_interval`) before appending, so a watched stream makes at most about 20
  notifying commits a second. `configure_notifications` gains a third switch, `streams` (default
  on), and the queue limit suppresses stream notifications above half full, as for the others.
- **Backpressure.** None on the writer: readers pull, and a slow or absent reader costs the stream's
  storage and nothing else. **Bounds:** a chunk at most 64 KiB, an append at most 1,000 chunks and
  1 MiB; the ring keeps the newest `stream_keep` chunks (a queue setting, default 10,000, 1 to
  1,000,000), deleting older ones in the append's own transaction (one range delete by key; 28
  buffers and 6 WAL records per append with the ring full, against 22 to 46 and 5 when not:
  Part 3.2). **Retention:** the stream is history like the log (2.2's E17 paragraph applies); it
  survives `continue_as_new` and `resume`.
- **Who reads.** `stream_read`, `stream_channel` and `watch_stream` are producer, observer and
  worker functions (a UI's backend is a producer, a dashboard an observer, a parent agent a
  worker); an administrator alone doesn't read values (contract "Operator reads (E19)", Who sees
  what). Outside Python, plain SQL: `LISTEN` on the channel `select channel from
  ripresa_v1.stream_channel($1)` returns, `select ripresa_v1.watch_stream($1, 60000)`, then
  `select position, value from ripresa_v1.stream_read($1, $2, 100)` with the last position seen,
  again on every notification and every few seconds. A server-sent-events gateway is twenty lines
  of any language; `docs/agents.md` (E21) carries one.

Alternatives, rejected: positions from a sequence, or `clock_timestamp()` cursors (commit order
isn't position order: readers skip, `StreamCursorSequence`); NOTIFY carrying the chunk (8,000-byte
payload limit, and a payload is a value in the notification queue every database shares); a
notification on every append (every streaming agent would take NOTIFY's cluster-wide lock 20 times
a second whether or not anyone reads); logical replication or `pg_logical_emit_message` (a
replication slot per reader, and a slot not read holds WAL back: the opposite of no
backpressure); streams in the message log (a log entry is durable conversation, a chunk is a
transient rendering of one: their bounds, retention and replay differ).

### 2.4 Budgets

**Decision: a budget is a row (`limit`, `spent`, `reserved`) for one unit and one scope;
`budget_reserve` locks every budget a call is under, in id order, and adds the call's reservation
to each only if all of them have room, writing a hold owned by the attempt; `budget_settle`, fenced,
moves the hold to `spent` at the usage the provider reported, in the transaction that writes the
call's checkpoint; whatever ends an attempt charges its unsettled holds in full.**

| `ripresa.budgets` | |
|---|---|
| `id bigint`, `scope text`, `owner uuid`, `key text` | `scope` `task` (`owner` the task), `tree` (`owner` the root: the task and every descendant) or `key` (`key`, 1 to 255 bytes, shared by any tasks that name it) |
| `unit text` | `tokens`, `cost` (integer micro-units of `currency`), `model_calls`, `tool_calls` |
| `budget_limit`, `spent`, `reserved` (`bigint`, 0 to 2⁵³−1) | `spent + reserved <= budget_limit` at every commit |
| `overrun bigint` | usage settled beyond reservations, reported (below) |

`ripresa.budget_holds (task_id, seq, budget_id, epoch, amount)`, keyed `(task_id, seq,
budget_id)`.

- **Scope and creation.** Task and tree budgets come with the task: the enqueue and spawn option
  `budgets` (`[{"scope": "task" | "tree", "unit", "limit"}]`) inserts them in the enqueue's
  transaction, so they exist before any call. Key budgets are made and changed by
  `put_budget(p_key, p_unit, p_options)` (`limit`, `currency`, `on_behalf_of`, `reason`;
  administrator and producer; audited when an administrator changes a limit). A reservation is
  charged to every budget the call is under: the task's own of the units it reserves, its root's
  tree budgets, and the key budgets the call names (`ctx.model_call(..., budgets=["team:42"])`, or
  the worker's default list).
- **Reserving.** `budget_reserve(p_task_id, p_epoch, p_lease_token, p_seq int, p_amounts jsonb,
  p_keys text[] default '{}')` → `(status, unit, key)`: `reserved`, `exhausted` (with the first
  budget, in id order, that lacks room: nothing is reserved anywhere), `exists` (a hold for this
  `seq` and epoch already exists with the same amounts: a repeat after a lost reply), or
  `lease_lost`. `p_amounts` is `{"<unit>": n}`. In one transaction: `lock_lease`; the budgets,
  locked `FOR NO KEY UPDATE` in id order (so two reservations can't deadlock); all checked; all
  updated; the holds inserted; the task's `budget_held` flag set (a HOT update of a column no index
  holds). The SDK reserves before the call: tool and model calls 1 each; tokens the request's input
  tokens (counted by the provider's tokenizer where the SDK has one, else bytes / 2, an upper
  bound for every tokenizer in use) plus `max_tokens`, which a call under a token budget must set;
  cost from those and the price table.
- **Settling.** `budget_settle(p_task_id, p_epoch, p_lease_token, p_seq int, p_usage jsonb)` →
  `settled` or `lease_lost`: deletes the call's holds and adds what it used to `spent` (a unit the
  usage doesn't name is charged its whole reservation). The SDK sends it with the call's
  `put_checkpoint` in one transaction of its own (`BEGIN`, `put_checkpoint`, `budget_settle`,
  `COMMIT`), so a recorded call is always a settled one. A try that failed is settled at the usage
  the provider reported for it, or in full when it reported none, before the next try reserves.
- **When the attempt ends first.** A trigger on `ripresa.tasks`, `WHEN` the row leaves `running`
  with `budget_held` set (so other tasks pay nothing, as E09's `flow_held` does,
  `750_flow.sql:270`), charges every hold of the ending epoch in full and clears the flag, in the
  transaction that ends the attempt, whoever ends it: a crash reaped by `tick`, a lost lease, a
  cancellation, a deadline, a completion or failure with a call still unsettled. The provider may
  have billed the call; charging the reservation, its upper bound, means a crash, a lost lease or a
  call whose outcome is unknown (no answer to the settle: contract section 6 item 19 (a)) never
  undercounts. A stale attempt's settle fails its fence (`lease_lost`); the hold it would have
  settled was charged already. Releasing the hold instead would let every crash spend for free.
- **Overruns.** A provider that bills more than the reservation (an input count the estimate
  missed, a call without `max_tokens` under a cost budget) makes `spent` exceed what was reserved.
  Settle records the truth: `spent` grows by the usage, the excess goes to `overrun`, and a budget
  whose `spent + reserved` has passed its limit answers `exhausted` to every reservation until its
  limit is raised. So the guarantee is exact for what the SDK can bound in advance (call counts,
  tokens with `max_tokens` and a conservative input count) and reported where it can't.
- **The proof.** `specs/AgentBudget.tla`: three calls of reservation 2 under a limit of 4, each made
  by an attempt that may end at any step (and may still make its call after, as a stale attempt
  does), the provider billing whatever the attempt then does; READ COMMITTED (169,220 states) and
  REPEATABLE READ with the locking read's `40001` and a retry (308,743). Invariants: `NoOverspend`
  (`spent + reserved <= limit`), `ReservedMatchesHolds`, `SpentAccounted` (every hold settled or
  charged once, `spent` exactly their sum), `NoUndercount` (every billed call held, settled or
  charged); `HoldsResolve` (liveness). Broken variants, each caught: `NoLock` (the room read by an
  unlocked statement, then `reserved = reserved + n`) and `RRStale` (REPEATABLE READ deciding from
  the snapshot without the locking read) and `Overrun` → `NoOverspend`; `ReleaseOnEnd` →
  `NoUndercount`; `SettleUnfenced` → `SpentAccounted`.
- **Isolation.** At READ COMMITTED the locking read returns each budget's latest version. At
  REPEATABLE READ and SERIALIZABLE a budget changed since the snapshot raises `40001` on the lock
  (contract section 3, a row that exists, locked `FOR NO KEY UPDATE`). The set of budgets is a
  decision on rows that may be absent: a key budget created after the reservation's snapshot isn't
  charged by it, documented like a setting that applies from the next call (the exception
  `retention_ms` and the E06 bounds already take, `core-contract.md:367`, `:700`); task and tree
  budgets exist before the task's first claim. Under contention REPEATABLE READ mostly retries: at
  8 sessions on one budget, 1,986 reservations against 10,053 `40001`s in 5 s (Part 3.3). SDKs run
  their engine calls at READ COMMITTED (`core-contract.md:128`).
- **Cost on the hot path** (prototype, Part 3.3): `budget_reserve` 26 buffers, 6 WAL records, 433
  bytes; `budget_settle` 7 buffers, 2 records, 108 bytes; nothing for a call under no budget but
  one probe of `budgets` per scope named. One shared budget, every session reserving and settling
  calls back to back: 391 calls a second from 1 session, 1,557 from 8, 1,672 from 32, where the
  budget's row lock saturates (at 32, samples waited on `Lock:tuple` 4,340 and
  `Lock:transactionid` 3,535 times against 378 on the CPU). A model call takes seconds, so one
  shared budget at that rate serves thousands of agents calling every few seconds; a budget that
  needs more is a sharded one (its limit split across rows, each reservation trying one `SKIP
  LOCKED`, refusing only when all refuse), a 1.x addition the measurement doesn't call for. In
  every run the sampler never saw `spent + reserved` above the limit, and the runs with a limit
  that ran out ended 80 below it (one reservation of 100 that didn't fit).
- **What flow control lends.** E09's holder-owned-by-the-attempt rule, its free-with-the-attempt
  trigger and its flag, its lock order and its isolation story (`750_flow.sql:248-298`,
  `core-contract.md:838-845`). Not its counters: a slot comes back when an attempt ends and a
  budget doesn't, and the admission count's overshoot (`core-contract.md:853`, "backpressure, not a
  bound") is what a budget exists to prevent.
- **The handler's view.** `exhausted` raises the SDK's `BudgetExhausted` (stored type
  `budget_exhausted`, not retryable) before the call runs; a handler that catches it has the
  failure recorded as the step's `{"error"}`, so a replay takes the same branch even if the budget
  was raised since. `budget_status(p_key)` and the budgets of a task in `task_detail` show `limit`,
  `spent`, `reserved` and `overrun` to observers and administrators (numbers, not payloads).
- **The E15 test** (2.9): sixteen tasks making twenty calls each against one key budget that runs
  out, on the fake provider (which counts what it bills), with the testing kit's fault points of
  Python round 15: a crash after `budget_reserve`, a crash after the provider answered and before
  the settle, a lease lost in mid-call (the observer holds the attempt past its lease), and a
  connection dropped under `COMMIT` of the settle (no answer). A sampler reads the budget every
  10 ms. It asserts that `spent + reserved` never passed the limit; at the end, that `spent` is at
  least what the provider billed and exceeds it by at most the reservations charged in full; that
  no hold is left once every task is final; and that no call answered `exhausted` reached the
  provider.

Alternatives, rejected: a counter on the queue's E09 rows (wrong semantics, above); a check
followed by an unconditional update (`NoLock`, measured as overspending under contention by the
model); reserving with `UPDATE ... WHERE spent + reserved + n <= limit` alone (right for one budget,
but a call under a task, a tree and a key budget needs all or nothing, and a multi-row conditional
update can't say which budget refused); releasing a crashed call's hold (`ReleaseOnEnd`); budgets
held in the SDK's memory (Pydantic AI's `UsageLimits` is per run and per process: it can't stop
two workers, or a run that resumed elsewhere).
