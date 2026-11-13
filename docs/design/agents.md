# Durable AI agents (E22): design

**Draft, design round 3 (2026-11-07), after GPT-6 Astra's reviews of round 1
(`.empryo/rv_e22_design_astra1.md`: B1 to B3, S1, S2 and the build requirements, each marked
"round 2" where it changed the design) and of round 2 (`.empryo/rv_e22_design_astra2.md`: B2,
S2 and S3, marked "round 3"): nothing here is built.** Epic:
[E22](../../epics/E22-durable-ai-agents.md). Decisions: [ADR 0013](../../adr/0013-durable-agents.md).
Contract: section "Durable AI agents (E22)" of [core-contract](core-contract.md), a draft. Models:
[`specs/AgentBudget.tla`](../../specs/AgentBudget.tla) and [`specs/StreamCursor.tla`](../../specs/StreamCursor.tla).
Probes and their logs: `/tmp/e22/` (listed in Part 3). It builds beside E11's
[versioning](versioning.md) (step identity, `patched`), E18's [observability](observability.md)
(counts, spans, names) and E17's [upgrades-and-history](upgrades-and-history.md) (the history
layout, L2, on `ws/e17-design` at ab7406f).

## Summary

- **The resume problem is what a resume reads.** Today a task whose run holds 500 step checkpoints
  of 20 KB resumes in 248 ms on the durable server (p50): 88 ms loading 9.8 MB of history and
  162 ms replaying 500 steps in the SDK (Part 1.5). Reading 10 MB takes 76 ms over psycopg on this
  machine, far from 10 ms, and no model takes 10 MB of context. So the design never makes a resume read the whole conversation: the conversation lives
  in a **message log** that `continue_as_new` keeps, a turn is a run, and a resumed turn reads its
  own few checkpoints plus the window of the log it recorded reading. Measured on the prototype:
  0.4 ms with no window, 2.0 ms with the last 10 messages, 6.6 ms with the last 40 (800 KB), 0.6 ms
  from a worker that has the log cached (Part 3.1). Those are the reads only: the handler's
  replay, the request hashing and the next call aren't in them, so P1's replay fast path and a
  benchmark from the claim's answer to the next new call are release gates (2.2).
- **Model and tool calls are steps** (`ctx.model_call`, `ctx.tool_call`) whose name is their
  identity and whose request hash is checked on replay: a different request at the same `seq` is
  nondeterminism, never a silent cache miss. Usage is recorded in the step's checkpoint and in
  telemetry under OpenTelemetry's GenAI names.
- **Streams** are rows appended under the task's row lock, their positions taken from a per-task
  head row that no trim removes, so positions are dense and committed in order: a reader's cursor
  never skips or repeats a chunk, at every isolation level (`specs/StreamCursor.tla`, with the
  broken variants round 1's retained-rows rule and a sequence would be). Notifications are opt-in
  per stream watch, like E07's result notifications.
- **Budgets** are rows reserved with `FOR NO KEY UPDATE` in id order and settled under the lease;
  an attempt that ends with reservations unsettled is charged all of them in full, so a crash,
  a lost lease or an unknown outcome never undercounts (`specs/AgentBudget.tla`). A token or cost
  reservation is a proven upper bound of the input plus `max_tokens`, or the call is refused;
  every tool call, the Pydantic AI integration's included, reserves against `tool_calls`. One shared
  budget sustained about 1,600 calls a second at 32 sessions, and never overspent (Part 3.3).
- **Approvals** are E06 receives on a reserved topic with an audited `decide` function and
  `ripresa tasks approve|reject` in the CLI.
- **Step names already accept any text** (1 to 255 bytes of UTF-8 without NUL, engine and SDK);
  what changes is a deterministic shortening helper for frameworks' longer names and conformance
  vectors.
- **Pydantic AI** gets `RipresaDurability` in a package of its own, a `CallableOperationBackend` on
  Ripresa steps, for `pydantic-ai-slim` 2.66 and later 2.x (the public engine-builder surface it
  uses exists, with today's signature, from 2.36.0).
- **The build** is three engine rounds, two Python rounds, one CLI round, conformance and the bench
  gate (2.10). If E22 moves to 1.1, only `send`'s refusal of `ripresa:` topics must ship in 1.0;
  everything else is additive.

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
  profile is the SDK's value-profile error before the call takes a `seq`. An integration hashes a
  typed, versioned projection of what its framework sends, never the framework's own cache key
  (2.7). **Vectors** (`conformance/vectors/request-hash.json`): non-ASCII text, key orders
  (including keys outside the BMP, which UTF-16 order puts before U+E000 to U+FFFF), `-0` (written
  `0`), `1.0` (`1`), `0.1`, `1e-7`, `5e-324`, nested arrays; and refused before the `seq`, each with
  the value-profile error: a lone surrogate in a key and in a string, `NaN` and the infinities, an
  integer beyond ±(2⁵³−1), and `1e21` (a number beyond the profile's integers, refused, not
  written `1e+21`). **Numbers** (round 3, S2): a double is written as ECMAScript's
  `Number::toString` writes it (RFC 8785 section 3.2.2.3: the shortest digits that round-trip,
  plain from 1e-6 to below 1e21, exponent form outside), never by a fixed-precision format: round
  2's prototype wrote `format(v, 'f')`, six decimals, so `1.234567e-5` and `1.2e-5` both became
  `0.000012` (Astra). The vectors gain RFC 8785's Appendix B doubles within the profile
  (`9.999999999999997e-7`, `0.000001`, `333333333.3333332`, `333333333.33333325`,
  `333333333.3333333`, `333333333.3333334`, `333333333.33333343`, `-0.0000033333333333333333`,
  `1424953923781206.2`, `5e-324`, `-5e-324`), `0.00001234567` beside `0.000012`, and `0.30000000000000004`;
  the beyond-profile ones (`1e+23`, `1.7976931348623157e+308`, `9007199254740992`) are refusals.
  Round 3's prototype (`/tmp/e22r3/proto_pydantic.py`) derives the form from Python's shortest
  `repr` and matches node's `String(x)` on all 24 Appendix B doubles and 100,000 random finite
  ones, 0 mismatches (`probe_s2.log`; round 2's formatter: 330 mismatches within the profile), and
  gives `{"a":0,"b":1,"c":0.1,"d":1e-7,"e":5e-324,"f":0.00001234567,"g":0.000012,...}`.
- **No value leaks** (E18's rule, `observability.md` 2.6): the hash is derived from values (a short
  prompt's hash can be guessed), so it lives in the checkpoint only, never in a step's name, a
  span, a metric, a log record or an error message. A step's name is a code identifier the caller
  chooses (`draft`, `search`); the Pydantic AI integration uses Pydantic AI's journal names (2.7).
- **The value**, inside the step envelope: `{"ok": {"call": "model" | "tool", "request":
  "sha256:...", "request_v": 1, "usage": {...}, "tries": n, "result": <response>}}` (`request_v`
  the projection's version, 2.7; absent for a request the caller passed itself). A response the handler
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
  **`exists` fills the cache from what committed, never from the retry's input** (Astra): a
  repeat after a lost answer gets `exists` at the original positions even when its entries differ
  (`probe_r2.py`: the repeat of `{"v": "original"}` with `{"v": "changed"}` answers `exists, 0, 1`;
  the table holds `original`). So on `exists` the worker fills the cache from entries it already
  has for those positions (an earlier `stored` of the same append in this process) or reads them
  (`log_entries(task, log, from − 1, count)`), and never caches the values it sent. Test: an
  append whose answer is lost (the connection dropped under `COMMIT`), retried with different
  entries by a fault point: the next turn's read returns the committed ones.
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
  174-189`, 2.66.0). **What those numbers don't show** (Astra): the prototype measures two reads
  over psycopg and the JSON decoding of three checkpoints and the window; it doesn't run the
  resumed handler, replay its steps, hash its requests or reach the next model call. They support
  the layout (what a resume reads), not yet the Done-when. **Release gates:** P1's replay fast
  path, and `bench/agents.py` timing the claim's answer to the next new call's start on the
  durable server (p50 under 10 ms with a window of 40); E22 doesn't ship its resume claim until
  both pass.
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
  and 16 logs per task. **The count's witness** (round 2): the directory `ripresa.logs (task_id,
  log)` holds a row per log, and `ripresa.log_counts (task_id primary key, logs int)` one per
  task. A first append to a log inserts its directory row `ON CONFLICT DO NOTHING RETURNING`, and,
  when that inserted one, runs `INSERT INTO log_counts ... ON CONFLICT (task_id) DO UPDATE SET
  logs = logs + 1 WHERE log_counts.logs < 16 RETURNING logs`, raising `RP003` (`max_task_logs`)
  when nothing returns. The task row lock alone doesn't refresh a REPEATABLE READ snapshot of the
  set of log names (Astra), so the count can't be a `count(*)` over the directory: a stale
  snapshot would miss a log created since and admit a seventeenth. Here it can't: a log created
  since its snapshot makes its directory insert conflict with a row it can't see, and a count
  updated since makes its update conflict; both raise `40001` at REPEATABLE READ and SERIALIZABLE,
  and READ COMMITTED's update acts on the latest version. Later appends to a known log only probe
  the log's greatest position (the log is never trimmed, so its own rows fence its positions, as
  Astra confirmed). Tests: the seventeenth log refused at each level; two stale REPEATABLE READ
  sessions each creating a sixteenth log (one `40001`, its retry refused).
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
- **What E17's round 3 carries** (`ws/e17-design`; Astra's requirement). E22's task-owned
  history is five tables: `log_entries`, `logs` (the directory), `log_counts`, `stream_chunks` and
  `stream_heads`. Each moves with its task through the final transition, the pending history,
  keep-moves, `resume` (back to the live tables, with the head and count rows, so positions
  continue) and `purge`, and retention deletes them, all inside E17's row and byte batch budgets
  (a 10 MB conversation, or a 100,000-entry log, is several batches: the test moves, reads and
  resumes one across batches and runs the orphan checks after) and in its relation-lock sizing:
  five tables and their primary keys add ten relation locks to a move's transaction, which
  matters most on PostgreSQL 15 to 17's 16 fast-path slots. Not history, with their own cleanup:
  `stream_watches` (no foreign key to tasks, which would block E17's move of a finished task's
  rows; deleted by `tick`'s bounded `stream_watches` job once `until` has passed, and nothing at
  the final transition: a finished task can't append, so a lingering watch notifies nothing and
  is gone within ten minutes and a tick) and `budget_holds` (none left at the final transition: the
  attempt's end charged them). Budgets: a task's own are deleted with it; a tree budget with its
  root, after the root's descendants (E17 orders the tree); **a key budget never leaves with a
  task**: it is shared, and only an administrator removes it.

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
task's row lock, its positions allocated from a per-task head row that no trim removes, read from
a cursor, kept as a ring of the newest chunks, and announced by NOTIFY only while a reader watches
it.** (Round 2: round 1 took the next position from the retained rows, which a ring trim breaks;
B1 of Astra's review.)

| Column | |
|---|---|
| `task_id uuid`, `position bigint` | the key; positions 0, 1, 2, ... with no gap, continuing across runs |
| `epoch bigint`, `run int`, `seq int`, `try int` | the attempt, the run, the durable call (a model call's step) and the try of that call the chunk belongs to (below: "A retried call") |
| `value jsonb` | the chunk, a JSON value of at most 64 KiB (`{"type": "text_delta", "text": ...}`, `{"type": "progress", ...}`: the SDK's shapes) |
| `created_at timestamptz` | the append's fence time |

- **The head.** `ripresa.stream_heads (task_id uuid primary key, next_position bigint)`, a table of
  its own with `fillfactor = 50`: one row per task that ever streamed, created by its first append
  and never trimmed, holding the next position. Not a column of `ripresa.tasks`: every append
  would then write a new version of the task row, the hottest row of the engine (claims, renewals,
  E07's and E09's triggers all read it), and at REPEATABLE READ a renewal would make every
  concurrent append retry. Its own row is small, its `next_position` in no index, so the update is
  HOT. It is history: it moves and is purged with the stream (2.2's E17 paragraph, 6 below).
- **Appending.** `stream_append(p_task_id, p_epoch, p_lease_token, p_seq int, p_try int,
  p_chunks jsonb)` → `(status, first_position, last_position)`: `stored` or `lease_lost`.
  Lease-owned and fenced like every such call, but not a numbered durable operation: it takes no
  `seq` of its own (`p_seq` is the call it belongs to), writes no checkpoint and isn't replayed, so
  it may be called from inside a step's function, where the model's output arrives. In one
  transaction: `lock_lease`; then, in a later statement, `INSERT INTO stream_heads ... ON CONFLICT
  (task_id) DO UPDATE SET next_position = next_position + n RETURNING next_position - n`, the
  first of its positions; the chunks inserted at those positions with a plain `INSERT` (no `ON
  CONFLICT`: the head never goes back, so a conflict is a bug and fails loudly); the ring's
  trim; the watch probe; commit. **Why the head:** at READ COMMITTED the update acts on the head's
  latest version, so positions are dense and commit in position order (the task row lock already
  orders the appends). At REPEATABLE READ and SERIALIZABLE an appender whose snapshot predates
  another append finds the head updated since and raises `40001` (contract section 3: a row that
  exists, updated), **whether or not the ring has deleted that append's chunks**; round 1 relied
  on the conflicting chunk's primary key, which the trim removes, and Astra's probe showed a
  stale appender storing position 1 again after positions 1 to 4 had committed and 1 had been
  trimmed (`stored, 1, 1`; the chunk never read). The same probe against the head
  (`/tmp/e22r2/probe_r2.py`, saved in `.empryo/artifacts/e22/`): READ COMMITTED appends position
  5; REPEATABLE READ and SERIALIZABLE raise `40001`, and the retry appends 5; a reader after
  cursor 4 gets 5 at every level. **Cost** (`EXPLAIN (ANALYZE, BUFFERS, WAL)`, third run, one
  200-byte chunk, :55440): 22 buffers, 6 WAL records, 648 bytes against round 1's 17, 5, 571
  with the ring not full; 31, 7, 702 against 27, 6, 625 with it full (keep 500): one more WAL
  record, about 77 bytes and 4 or 5 buffers an append. A transaction of its own, short: the SDK
  never holds it open around the provider call (it would hold the task row lock, which renewals
  and cancellation need). Several calls of one attempt may stream at once (a `gather` of model
  calls, each on its own connection): their appends take the row lock one at a time.
- **The cursor.** `stream_read(p_task_id, p_after bigint default -1, p_limit int default 100)` →
  `setof (position bigint, run int, seq int, epoch bigint, try int, value jsonb, created_at
  timestamptz, first_position bigint)` (round 3, S3: each chunk's stream identity, below; round 2
  stored it and returned only `epoch` and `seq`), `p_limit` 1 to 1,000, in
  position order, read without a lease, the page and `first_position` from one statement's
  snapshot. **A reader never skips a chunk whose transaction commits after a later one, nor sees
  one twice**, because there is no such chunk: an append takes its positions from the head after
  taking the task row lock, which the previous append held until it had committed and become
  visible (PostgreSQL releases a transaction's locks after its commit is visible), so position
  order is commit order, and every snapshot, at any isolation level, holds a prefix `0..k` of the
  positions still stored. A reader that keeps its last position and asks for `position > cursor`
  after any reconnect gets `k+1` next. A REPEATABLE READ or SERIALIZABLE appender whose snapshot
  predates an append raises `40001` on the head and is retried as any (contract section 3). The
  ring makes the one exception explicit: `first_position` is the oldest chunk still stored, and a
  reader whose cursor fell behind it reports the gap `cursor+1 .. first_position−1` instead of
  skipping it silently. `specs/StreamCursor.tla` models what the SQL keeps, the head and the
  retained rows (one chunk per position), not every position ever written, and states its
  invariants over chunks, so a position reused for a second chunk is caught: `NoSkip`,
  `NoDuplicate`, `GapsOnlyTrimmed`, `NoLoss`, `HeadAhead` and `RingDense`, with three appenders of
  two appends each, a ring of 2 and pages of 2, at READ COMMITTED (658,513 states) and REPEATABLE
  READ (398,758), reaching a retry whose snapshot's rows the ring had trimmed
  (`NeverRetriedAfterWrap`). `Retained` (round 1: the greatest retained position plus one) breaks
  `NoSkip` at REPEATABLE READ with the ring-wrap trace, `Sequence` (positions from a sequence)
  breaks `NoSkip`, and `SameStatement` (the head read in the lock's own statement) breaks
  `NoLoss`. **Regression tests** (`tests/agents/streams.e2e.ts`): Astra's sequence at each of
  READ COMMITTED, REPEATABLE READ and SERIALIZABLE (keep 2; position 0; a second session begins
  and reads; positions 1 to 4 commit, trimming 0 and 1; the stale session appends): READ COMMITTED
  stores 5, the others raise `40001` and their retry stores 5, and `stream_read(task, 4, 100)`
  returns position 5 every time; the head after `continue_as_new`, `resume` and a full ring
  (positions continue, never restart). The prototype shows the sequence's skip on
  PostgreSQL itself: a reader that read positions 0 and 2 while 1's transaction was open never
  sees 1 (Part 3.2), and four appenders against two readers, one reconnecting about every 20
  pages and one reading three pages per REPEATABLE READ transaction, delivered 8,000 of 8,000 chunks
  in order to each.
- **A retried call** streams again. `epoch` alone tells attempts apart, not two tries of one
  step in one attempt (a step's own retries), and `seq` restarts in every run, so `(epoch, seq)`
  repeats after `continue_as_new` (Astra). A chunk therefore carries its **stream identity**
  `(run, seq, epoch, try)`: the call is `(run, seq)`, and `(epoch, try)` orders its tries (a later
  epoch, or the same epoch and a greater `try`, is a later try; the SDK numbers a step's tries
  from 1 within an attempt). `stream_read` returns all four with each chunk (round 3, S3: round 2's
  `(position, epoch, seq, ...)` couldn't tell two tries of one attempt apart, nor a new run's call
  from a retry: Astra). The SDK's reader (`app.stream(task_id, after=cursor)`, an async iterator)
  yields events `StreamChunk(position, run, seq, epoch, try, value, created_at)`, so a consumer
  sees which call and try a chunk belongs to, and a `StreamRestart(position, run, seq, epoch,
  try)` event before the first chunk of a call's later try than those it yielded before; a UI drops
  the partial output it showed for that call; chunks of an earlier
  try that arrive after a later one's (they can't: positions are commit order) would be dropped.
  The reconnect cursor is the reader's own (a position), kept apart from what a renderer drew.
  A replayed step streams nothing: nothing was called. The prototype (`/tmp/e22r3/proto_r3.sql`,
  `probe_s3.py` on :55440, scratch database dropped): one task streams seq 0 try 1 (`a1`, `a2`),
  try 2 in the same attempt (`b1`), the next attempt after a `release` (`c1`, then seq 1 `c2`),
  and after `continue_as_new` run 2's seq 0 (`d1`); `stream_read` returns rows `(0, 1, 0, 1, 1)`,
  `(1, 1, 0, 1, 1)`, `(2, 1, 0, 1, 2)`, `(3, 1, 0, 2, 1)`, `(4, 1, 1, 2, 1)`, `(5, 2, 0, 3, 1)`
  as `(position, run, seq, epoch, try)`, and the rule yields `a1 a2 restart b1 restart c1 c2 d1`;
  the same rule on round 2's `(epoch, seq)` yields `a1 a2 b1 restart c1 c2 restart d1`, gluing the
  retry to the failed try's text and dropping `c1` for another call. **Tests**
  (`tests/agents/streams.e2e.ts` on the SQL, `tests/sdk-python/streams.e2e.ts` on the iterator,
  and conformance's stream vectors): `stream_read`'s columns and each row's identity in these
  three cases; a step whose first try streams and fails, its second streams and succeeds in the
  same attempt (same `run`, `seq` and `epoch`, `try` 1 then 2: one `restart`, the second try's text
  only); a crash in mid-stream and the next attempt's (a later `epoch`, `try` 1: one `restart`); a
  `continue_as_new` whose next run's call has the same `seq` (a later `run`: no `restart`, another
  call).
- **Notifications** follow E07's rules: hints with an empty payload on `ripresa_stream_<task as 32
  hex digits>` (`stream_channel(p_task_id)` names it), opt-in because NOTIFY serializes notifying
  commits in the cluster (`core-contract.md:488`). `watch_stream(p_task_id, p_ms int)` (1,000 to
  600,000) records a watch in `ripresa.stream_watches (task_id, until)` (one row per task, upserted
  with the greater `until`; a hint, deleted as 2.2's E17 paragraph says) after locking the task row
  `FOR SHARE`, which waits for an append in flight: an append that committed before the watch is in
  the reader's next read, and any later append, whose lock waits for the watch's commit, reads the
  watch in its later statement and notifies, at READ COMMITTED, the level the SDK appends at. An
  appender at REPEATABLE READ whose snapshot predates the watch doesn't see it (the task row lock
  refreshes no snapshot), so no notification is promised from statement order there: the reader's
  poll is what bounds its delay, as for every hint (Astra). So a reader subscribes (`LISTEN`), watches, reads,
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
  administrator and producer; audited when an administrator changes a limit). **A limit change
  keeps `spent`, `reserved` and the holds**: `put_budget` on an existing budget is one `UPDATE ...
  SET budget_limit` under that row's lock (one row, so no order to keep; a change of a task's or
  tree's limit, a 1.x addition, would lock its rows in id order like a reservation), never a
  delete and insert. A limit lowered below `spent + reserved` is the administrator's: every
  reservation answers `exhausted` until settlements or a raise make room; it isn't an overspend.
  Probe (`probe_r2.py`): `(limit, spent, reserved)` `(1000, 25, 40)` → limit 50 → `(50, 25, 40)`,
  the next reservation `exhausted`. A reservation is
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
  holds). The SDK reserves before each try of the call: `model_calls` and `tool_calls` 1 each;
  `tokens` and `cost` from a **proven upper bound** of the input (next item) plus `max_tokens`,
  which a call under a token or cost budget must set (Q3, decided).
- **The input bound (round 2, B2).** Round 1's fallback, UTF-8 bytes / 2, isn't a bound:
  `'qz' * 1000` is 2,000 bytes and 2,000 `cl100k_base` tokens (Astra). Under a `tokens` or `cost`
  budget a model call reserves `B_in + max_tokens` tokens, `B_in` an upper bound of the input
  tokens the provider bills that the SDK can show from evidence, or **the call is refused before it
  takes a `seq`** with `BudgetUnbounded` (stored type `budget_unbounded`, not retryable), whose
  message names the reason (`no input-token count for provider 'groq'`, `the Gemini API's count
  omits system instructions and tools`, `no price for model 'x'`; never a value). The decision is
  made synchronously from the provider adapter and the request's shape, before the `seq`; the
  count itself, an I/O call where the family needs one, runs inside the try after the `seq` and
  before `budget_reserve`, and a failed count fails the try like a transport error (retried, no
  reservation made). A replay counts nothing. Calls under `model_calls` and `tool_calls` budgets
  alone need no bound. Overruns are still recorded (below).

  **The rule (round 3, decided): a request is proven only when its count covers every input the
  provider bills for it.** Round 2 admitted Gemini requests naming explicit cached content: Pydantic
  AI 2.66 sends `cached_content` with the generation and drops it from the count on both Google
  families (`google.py:1241,1299` against `:877-904`), so the count of a short prompt bounds none of
  the cache's tokens, which Google bills as input (Astra's `rv_e22B_google.py`: generation
  `cached_content=cachedContents/reviewer-fixture`, count `None`, reservation 5 + 10 = 15). So for
  each family it admits the design lists what the provider bills as input and where the count
  covers it (the second table), and a request that uses anything outside that list is refused,
  under a token or cost budget, with `budget_unbounded`, unless the application vouches with
  `input_tokens_at_most=` (decided at round 2: vouched, not proven, its overrun the application's
  and recorded like any). The **preflight** that decides it is synchronous over the typed request
  (the settings, `ModelRequestParameters`, the message parts): nothing is built or downloaded before
  the `seq`. Per provider family, as Pydantic AI 2.66 exposes them (`Model.count_tokens`,
  `models/__init__.py:1323-1331`, which raises `NotImplementedError` where a family has none):

  | Family (Pydantic AI model) | `B_in` | Evidence | Refused when |
  |---|---|---|---|
  | OpenAI Responses (`OpenAIResponsesModel`, served by OpenAI) | OpenAI's input-token count of the same request: `POST /responses/input_tokens`, through `count_tokens`, which builds its parameters with the request's own `_build_responses_request_params` (instructions, input items with images and files, tools, tool choice, reasoning, text format) | `openai` 3.46.0 `resources/responses/input_tokens.py:48-161`; `pydantic_ai/models/openai.py:3914-3969` | the profile has no counting (`openai_supports_input_token_counting` false: the ChatGPT and Codex profiles, `profiles/openai_chatgpt.py:33`, `profiles/openai_codex.py:27`); any provider but OpenAI behind the model (an OpenAI-compatible endpoint's count, if it has one, is not OpenAI's); a server-side tool; a `conversation`; server-side compaction; a media URL; `extra_body` (second table) |
  | OpenAI Chat Completions (`OpenAIChatModel`) | none in 1.0 | no counting endpoint (`count_tokens` isn't implemented for it). Its text alone has a proven bound: OpenAI's models map to byte-level BPE encodings in `tiktoken` 0.14 (`gpt-4o`, `gpt-4.1`, `o3`, `gpt-5` → `o200k_base`), every one of whose 256 single bytes is a token, and BPE only merges, so tokens ≤ UTF-8 bytes (`/tmp/e22r2/probe_tokens.py`: at most 1.0 token a byte on all seven encodings, reached by `'qz' * 1000` and by combining marks). Its framing per message and its rendering of tools and images aren't documented as bounds (OpenAI's cookbook calls its tool count an estimate) | always (Q8) |
  | Google Gemini on Vertex AI (`GoogleModel`, Google Cloud) | Vertex's `countTokens` over the contents with the system instruction, tools and generation config (response schema and thinking included) forwarded | `pydantic_ai/models/google.py:857-921`, `:880-904` | explicit cached content (`google_cached_content`); media (images, documents, audio, video: Vertex counts them by an estimate); a server-side tool (second table) |
  | Google Gemini API (`GoogleModel`) | the Gemini API's `countTokens` over the contents | the same, `:877-881`: the count sends only the contents (that endpoint takes neither system instruction nor tools, nor here the response schema) | as on Vertex, and a system instruction (instructions or a prompted output template included), a tool, or a native response schema |
  | Anthropic (`AnthropicModel`, direct, on Bedrock or on Vertex) and Bedrock Converse (`BedrockConverseModel`, whose `CountTokens` serves Claude models) | none in 1.0 | a count exists (`models/anthropic/__init__.py:1357-1373`, `:2067-2233`; `bedrock.py:1304-1346`), but Pydantic AI drops the server tools the endpoint rejects, "which undercounts the prompt by their definitions", and can't send `mcp_servers` (`:2074-2083`); Anthropic's token-counting guide, which that comment cites, says "The token count is an estimate ... the actual number of input tokens used when creating a message might differ by a small amount" (re-read at round 3, docs.claude.com `token-counting`) | always (Q8) |
  | Groq, Mistral, Cohere, Hugging Face, xAI, OpenRouter and other OpenAI-compatible endpoints, Ollama, ... | none | no `count_tokens` | always |
  | `FunctionModel`, `TestModel` and the SDK's fake provider (tests) | the fake's own rule, stated by the test (it bills, say, the UTF-8 bytes of the projected request), exact by construction | — | never |

  **What each admitted family bills as input, and its count** (round 3; `openai.py` and `google.py`
  are Pydantic AI 2.66's adapters; provider pages fetched 2026-11-07, saved in `/tmp/e22r3/`):

  | Billed as input | OpenAI Responses | Gemini on Vertex AI | Gemini API |
  |---|---|---|---|
  | Messages: user text, assistant text, tool calls and their results, and what the provider handed back to be resent (OpenAI's encrypted reasoning items, Gemini's thought signatures) | counted: `input` (`openai.py:3952`) | counted: `contents` (`google.py:910`) | counted: `contents` |
  | System instructions (Pydantic AI's instructions and system prompts, a prompted-output template) | counted: `instructions` (`:3953`) | counted: `system_instruction` (`:887`) | not counted (`:877-881` sends none; Google's tokens guide: "System instructions are counted as part of the input tokens"): **refused** |
  | Tool definitions and tool choice | counted: `tools`, `tool_choice`, `parallel_tool_calls` (`:3954-3956`) | counted: `tools` (`:888`). `tool_config`, not forwarded, isn't content: a decoding constraint over the declared tools (Google's function-calling guide: `any` "constrained to always predict a function call"), billed nowhere | not counted: **refused** |
  | The structured-output schema | counted: `text` (`:3960`) | counted: `response_json_schema` in `generation_config` (`:902`) | not counted: **refused** |
  | Images, documents, audio, video | counted as bytes (a data URI) or an uploaded file's id, immutable (OpenAI's counting guide: the endpoint handles images and files and "returns the exact count the model will receive"); a URL **refused**: OpenAI fetches it at the count and again at the call, which may differ, and Pydantic AI's `force_download` downloads it once per builder (`:5990-5992`) | **refused**: "Token counts for multimodal inputs (images, video, audio) are an estimation based on the chosen media_resolution ... may not match the final consumed tokens" (Vertex's countTokens page) | **refused**, as on Vertex (the same models) |
  | Cached input | OpenAI's prompt caching is automatic over the counted input and bills it at or below `p_in` | implicit caching: cached tokens are part of the counted prompt, billed at a discount; **explicit cached content** (`google_cached_content`): "For both implicit and explicit caching, you're billed for the input tokens used" (Vertex's context-cache overview), sent with the generation, dropped from the count (`:1299` against `:877-904`): **refused** | as on Vertex: explicit cached content **refused** |
  | Earlier turns held by the provider | `previous_response_id`: counted (`:3957`), a stored response doesn't change; `conversation`: counted (`:3958`) but mutable (the Conversations API adds and deletes items, `openai/resources/conversations/items.py:50,228`), so the count may not be what the call bills: **refused** | none (Pydantic AI sends the history) | none |
  | Reasoning and thinking | the `reasoning` setting counted (`:3959`); earlier reasoning items are input items, counted; this call's reasoning is output, inside `max_output_tokens` | thoughts are output: `max_output_tokens` "sets the maximum number of tokens a response can generate, including thought tokens" (Gemini's thinking guide); `thinking_config` counted (`:899`) | as on Vertex (`thinking_config` not sent to the count; it governs output only) |
  | Server-side tools: web and file search, code execution, URL context, MCP, computer use | **refused**: they add input during the call that no count sees (OpenAI's pricing: web search's "search content tokens are billed as a fixed block of 8,000 input tokens per call" on its mini models) | **refused** (Gemini's pricing: code execution's results "billed ... as Input tokens when used by the model", URL context "Charged as input tokens"; usage's `tool_use_input_tokens`) | **refused** |
  | Server-side compaction (`openai_context_management`) | not counted (`:3950-3965` omits `context_management`), and a compaction pass runs inference within the call (OpenAI's compaction guide): **refused** | — | — |
  | `extra_body` | arbitrary fields: **refused** | — | — |

  Not input, so outside the bound: sampling settings, output bounds, safety settings, labels, logprobs,
  `store`, `include`, moderation, cache routing keys; a service tier sets `p_in` (below), not `B_in`.
  **The audit** (`/tmp/e22r3/preflight.py`, its output in `preflight.log`)
  runs the adapters' real generation and count builders with the count mocked, on both Google
  families and seven shapes (text; Astra's cached request; system prompt, tool and tool result;
  native schema; an image; web search; code execution), and classifies every field the generation
  sets: an admitted shape has no billed field missing from its count or different there, and every
  field Pydantic AI sets is classified. For Responses it lists every `responses.create` field the
  count omits (`_ResponsesCreateParams`, `openai.py:900-926`: `context_management`, `include`,
  `max_output_tokens`, `moderation`, three cache routing fields, `service_tier`, `store`,
  `temperature`, `top_logprobs`, `top_p`, `user`) and classifies each. Result: 0 admitted shapes
  with an uncounted billed or unclassified field; Astra's request refused on both families
  (`explicit cached content (google_cached_content) is billed as input and isn't in Vertex AI's
  count`). The audit is a CI test of the package: a field a later Pydantic AI sets is unclassified
  and fails the latest-Pydantic-AI job, so no new input passes unexamined.

  **Count accuracy.** OpenAI's guide calls its count exact. Google's tokens guide says the count
  "Returns the total number of tokens in the input", but Vertex's page calls countTokens results
  estimates (and says billed usage is known only after execution), which coverage alone can't
  settle. So the admitted shapes of both families are **gated on P2's calibration**: one live call
  per admitted shape (text; system prompt, tool and tool result; response schema; on Responses also
  a previous response and image bytes) comparing the count with the billed prompt tokens
  (`usage_metadata.prompt_token_count`, `usage.input_tokens`); a shape whose bill exceeds its count
  moves to refused, and until the calibration has run every shape is refused. The calls are paid:
  the coordinator's (Part 4, Q10).

  **Cost** reserves `B_in × p_in + max_tokens × p_out` in micro-units, `p_in` the greatest price
  per input token the request can be billed at (cache writes cost more than plain input on
  Anthropic; a long-context tier applies from the tier `B_in` reaches) and `p_out` the output
  price; reasoning tokens are output and inside `max_tokens` (`max_output_tokens` on OpenAI's
  reasoning models); a model whose provider bills thinking outside `max_tokens` must bound it
  (`thinking_budget`) and adds it. Prices from `genai-prices` (Pydantic AI's integration) or the
  caller's table; no price, refused. **The model's precondition:** `AgentBudget.tla`'s `Proven(c)`:
  only a call with a proven bound is admitted (`RefuseUnbounded` refuses the others before they
  begin), and the provider bills such a call at most its reservation; `WithinReservation` and
  `UnboundedNeverCalled` hold, and the `Estimate` variant (round 1's bytes / 2: an unproven call
  admitted on an estimate it may exceed) breaks `NoOverspend`. **Tests** (all offline,
  `tests/sdk-python/budgets.e2e.ts` and `pydantic-ai.e2e.ts`, against a fake OpenAI and a fake
  Gemini HTTP server the test runs, answering the count and the call): tokenizer-hostile text
  (`'qz' * 1000`, random code points, emoji ZWJ runs, combining marks, whitespace runs,
  `<|endoftext|>` as text) counted by the fake with `o200k_base`, a budget of `count + max_tokens
  − 1` answering `exhausted` before the provider is called and `count + max_tokens` admitting it;
  a missing bound (an OpenAI-compatible provider, `OpenAIChatModel`, `AnthropicModel`, the Gemini
  API with a system prompt, a tool or a native schema, an unpriced model under a cost budget, no
  `max_tokens`) refused with `budget_unbounded` before any `seq`: no checkpoint at that `seq`, no
  request at the fake, the reason in the message; each refused row of the second table, on each
  family it names (round 3): `google_cached_content` on the Gemini API and on Vertex (Astra's
  shape), an image on either Google family, a web search and a code execution tool on all three,
  and on Responses a `conversation`, `openai_context_management`, an image URL and `extra_body`;
  each again with `input_tokens_at_most=` (admitted, reserving the vouched bound plus
  `max_tokens`); admitted shapes whose count request the fake checks field by field: Vertex with a
  system prompt, a tool and a response schema (the count carries all three), a Responses request
  with image bytes and with a `previous_response_id` (the count carries them, the reservation is
  its count plus `max_tokens`); `OpenAIChatModel` with an image: refused; a count answering 500 (the
  try fails and is retried, no hold left); a fake billing the count plus one (the overrun
  recorded, the budget `exhausted` once over).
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
  cancellation, a deadline, a completion or failure with a call still unsettled. **Every hold,
  summed** (round 2, S1): an attempt may hold several (a `gather` of calls, a call under a task, a
  tree and a key budget), several on one budget; round 1's prototype `UPDATE budgets ... FROM held`
  updated each budget once however many holds joined it (Astra: `(spent, reserved)` `(0, 80)` →
  `(40, 40)` with no hold left). So the charge locks the budgets of the attempt's holds `FOR NO
  KEY UPDATE` in id order, deletes the holds, and updates each budget once by the **sum** of its
  holds (`GROUP BY budget_id`); `budget_settle` locks a call's budgets in id order the same way.
  Probe (`probe_r2.py`, three calls holding 40 + 5, 40 and 30 + 7 on two budgets): round 1's charge
  leaves `(40, 70)` and `(5, 7)` with no holds; round 2's `(110, 0)` and `(12, 0)`. **Tests**
  (`tests/agents/budgets.e2e.ts`), each with an attempt holding three holds on two budgets, two on
  one: completion, failure, a release (`sleep`), a suspension on a `receive` and on `wait_tasks`,
  quarantine, cancellation, `continue_as_new`, and `tick`'s reaping of an expired lease; each
  asserts `spent` grew by the sum, `reserved` came back to what other attempts hold, no hold of the
  epoch remains, and the flag is clear. The provider may
  have billed the call; charging the reservation, its upper bound, means a crash, a lost lease or a
  call whose outcome is unknown (no answer to the settle: contract section 6 item 19 (a)) never
  undercounts. A stale attempt's settle fails its fence (`lease_lost`); the hold it would have
  settled was charged already. Releasing the hold instead would let every crash spend for free.
- **Overruns.** A provider that bills more than the reservation (a count that turned out low)
  makes `spent` exceed what was reserved.
  Settle records the truth: `spent` grows by the usage, the excess goes to `overrun`, and a budget
  whose `spent + reserved` has passed its limit answers `exhausted` to every reservation until its
  limit is raised. So the guarantee is exact for what the SDK admits, every call it admits having a
  proven bound (call counts; tokens and cost from a count and `max_tokens`), and reported where the
  provider's count proves wrong.
- **The proof.** `specs/AgentBudget.tla`: four calls of reservation 2 under a limit of 4, made by
  three attempts, one of which makes two calls (so its end charges two holds at once), one call
  with no proven bound; each attempt may end at any step (and its calls may still be made after,
  as a stale attempt's are), the provider billing whatever the attempt then does; the limit
  lowered to 2 once, at any point. READ COMMITTED (764,672 states) and REPEATABLE READ with the
  locking read's `40001` and a retry (1,539,880). Invariants: `NoOverspend` (no reservation or
  settlement takes `spent + reserved` past the limit), `ReservedMatchesHolds`, `SpentAccounted`
  (every hold settled or charged once, `spent` exactly their sum), `NoUndercount` (every billed
  call held, settled or charged), `WithinReservation`, `UnboundedNeverCalled`; `HoldsResolve`
  (liveness); witnesses for an exhaustion, a charge, a stale settle, an end charging two holds, an
  unbounded call refused and a limit lowered below `spent + reserved`. Broken variants, each
  caught: `NoLock` (the room read by an unlocked statement, then `reserved = reserved + n`),
  `RRStale` (REPEATABLE READ deciding from the snapshot without the locking read) and `Estimate`
  (B2) → `NoOverspend`; `ReleaseOnEnd` → `NoUndercount`; `SettleUnfenced` → `SpentAccounted`;
  `ChargeOnce` (S1) and `LimitResets` (a limit change rewriting the row) →
  `ReservedMatchesHolds`.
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
followed by an unconditional update (`NoLock`: the model finds the overspend); reserving with `UPDATE ... WHERE spent + reserved + n <= limit` alone (right for one budget,
but a call under a task, a tree and a key budget needs all or nothing, and a multi-row conditional
update can't say which budget refused); releasing a crashed call's hold (`ReleaseOnEnd`); budgets
held in the SDK's memory (Pydantic AI's `UsageLimits` is per run and per process: it can't stop
two workers, or a run that resumed elsewhere).

### 2.5 Human approval

**Decision: an approval is an E06 `receive` on the reserved topic `ripresa:approval:<name>` with a
recorded timeout; only a new audited engine function, `decide`, sends to such a topic; the CLI
gets `ripresa tasks approve` and `ripresa tasks reject`.**

- **The handler.** `decision = await ctx.approval("refund", timeout=timedelta(days=2))` returns
  `Approval(outcome, by, on_behalf_of, reason, data, decided_at)`, `outcome` being `approved`,
  `rejected` or `timeout`; `ctx.require_approval(...)` raises `ApprovalRejected` or
  `ApprovalTimedOut` instead (stored types `approval_rejected`, `approval_timed_out`, not
  retryable). The wait is a receive like any (E06 SDK rules 1 to 11): it takes a `seq`, suspends
  the task without a lease, and resolves once, with the message or `{"outcome": "timeout"}` at its
  deadline, written by `tick`'s `waits` job and replayed as recorded, so a decision that arrives
  after the timeout never changes a replay (the bug Absurd's #96 and #138 had,
  `research/opus-report.md:11`). A late decision isn't queued at all (round 2, below), so it can't
  answer a later wait of the same name.
- **The message** `decide` writes is `{"decision": "approve" | "reject", "by": <session_user>,
  "on_behalf_of": <text or null>, "reason": <text or null>, "data": <JSON or null, at most 64 KiB>,
  "decided_at": <the fence time>}`. `by` is the authenticated role, as the audit's `actor` is
  (`core-contract.md:543`), so a handler can trust who decided, which a producer's `send` can't
  tell it.
- **The function.** `decide(p_task_id uuid, p_name text, p_decision text, p_options jsonb default
  '{}')` → `status`: `delivered`, `not_waiting`, `finished` or `not_found`. **It delivers only to
  a task waiting now on `ripresa:approval:<name>`** (round 2): it locks the task row and, when the
  task's one wait is a receive of that topic, delivers exactly as `send` delivers to a waiting
  receiver (`510_mailboxes.sql:89`: the wait resolved and its checkpoint written in this
  transaction), so E06's lock protocol and `WaitMailbox.tla` cover it; otherwise it delivers
  nothing and answers `not_waiting`: before the wait began, after its timeout, after a first
  decision resolved it, or for another name. Round 1 queued such a decision, and a queued one
  would have answered the next wait of the same name, in a later turn, at once. A decision always
  answers the wait that is open when it commits; the CLI says `task <id> isn't waiting for
  approval <name>`. Options `on_behalf_of` (1 to 255 bytes), `reason` (1 to 1,000), `data`. A
  delivered decision writes an audit row (action `approve` or `reject`, the task, the name, the
  reason; never `data`) in the same transaction. **Tests** (`tests/waits/approvals.e2e.ts`): a
  duplicate decide (the second `not_waiting`, one message received, one audit row); a late
  decide after the timeout (`not_waiting`; the replay still `timeout`); one name reused across
  turns (turn 1 approved; turn 2's wait of the same name stays waiting after turn 1's decision
  and a late repeat of it, and resolves only with its own); a decide racing `tick`'s timeout (one
  wins under the task row lock, the other sees no wait); a decide before the wait (`not_waiting`). Roles: administrator (an operator at the CLI) and producer (an
  application's approval endpoint). `send`, both forms, refuses a topic starting `ripresa:` with
  `22023`, so no other path can forge an approval.
- **The CLI.** `ripresa tasks approve <task-id> --name <name> [--reason <text>] [--on-behalf-of
  <who>] [--data <json>]`, and `tasks reject` with the same flags; output and exit status as `tasks
  cancel` (`docs/cli.md` on `ws/cli`, lines 366-382). `tasks show` and `explain` (E18) already show
  a waiting task's topic (`waiting.message`), which names the approval. A list of pending approvals
  is `tasks list --state waiting` filtered by topic prefix, a 1.1 addition with the UI.
- **Pydantic AI's approvals** are deferred tools (`requires_approval=True`, which end a run with
  `DeferredToolRequests.approvals`, `pydantic_ai/_deferred.py:30-60`): the integration's
  `run_with_approvals` waits for one `ctx.approval` per call, named by the tool call's id, and
  continues the run with the `DeferredToolResults` they give (2.7).

Alternatives, rejected: an approval as a producer `send` (unaudited, and the sender's identity is
whatever the payload says); a table of approvals beside the mailbox (a second wait primitive,
against E06's one); a timeout measured by the SDK (not recorded, so a replay after a late decision
takes the other branch).

### 2.6 Step names that accept any text

**Decision: nothing changes in the name profile, engine or SDK: step, wait, topic, transaction, log
and stream-call names are already any UTF-8 text without NUL, 1 to 255 bytes. E22 adds a
deterministic way to fit a longer name, and conformance vectors that hold every SDK to it.**

- **What is already true.** The engine checks length only (`010_value_profile.sql:110-120`: "the
  database is UTF8, so only the length needs checking"), and the Python SDK checks UTF-8 without
  NUL or a lone surrogate and the length (`_profile.py:58-74`), for steps, sleeps, waits, topics,
  spawns, sends and receives (`_context.py:223`, `:705`, `:834`, `:851`, `:877`, `:960`). Spaces,
  slashes, quotes, `%`, `:`, `#`, emoji, CJK, right-to-left text and combining marks all pass
  today. pgtask's failure (#6, a character set on step names, `research/pgtask-report.md:173`)
  can't happen; Absurd's `x#2` suffixing (`research/pgtask-report.md:160`) can't either, since
  Ripresa names don't carry the occurrence: the `seq` does.
- **What stays bounded.** 255 bytes (a name is in every checkpoint row and compared on every
  replay), no NUL (PostgreSQL's `text` can't hold it), valid UTF-8 (the database's encoding), and
  the `ripresa:` prefix, the SDK's own. Names are compared byte for byte, never normalized: the
  same code makes the same bytes, and normalizing would change identities already recorded.
  Queue, task, schedule and patch names keep their pattern (`010_value_profile.sql:100-108`):
  they're routing keys and identifiers in channels and keys, and frameworks don't choose them.
- **Fitting a longer name.** A framework's generated names can pass 255 bytes (Pydantic AI's
  `{agent}__mcp_server__{toolset}.call_tool:{tool}`, `durable_exec/_operation_names.py:64-92`,
  with a long agent name or MCP server id). `ripresa.fit_name(text)` returns the text unchanged
  when it fits, else its first bytes cut at a character boundary to leave room, then `~` and the
  first 26 characters of the unpadded base32 SHA-256 of the whole text (130 bits; round 1 said 22,
  which is 110 bits, not the 128 it claimed): deterministic,
  stable across SDKs, collision-free in practice, and recognisable in a trace. The integration
  passes every name through it; `ctx.step` itself never shortens (a silent change of an
  identity would surprise), and refuses a name over 255 bytes with the value-profile error, as
  today.
- **Conformance vectors** (`conformance/vectors/names.json`, normative like the codec vectors): a
  name of each class above accepted and replayed; 255 bytes ending in a 4-byte character accepted,
  256 refused; NUL refused; a lone surrogate refused by the SDK (Python, and TypeScript's
  `String`); leading and trailing spaces kept; NFC and NFD forms of one word are two names; and
  `fit_name`'s outputs for a set of long names.

### 2.7 The Pydantic AI integration

**Decision: a package of its own, `ripresa-pydantic-ai` (module `ripresa_pydantic_ai`), with
`RipresaDurability`, a `BaseDurabilityCapability` whose backend is a `CallableOperationBackend`
on Ripresa steps, for `pydantic-ai-slim` 2.66 and later 2.x.** Read from `pydantic-ai-slim`
2.66.0 (installed with uv in `/tmp/e22/venv`), its durable-execution base and its Temporal, DBOS
and Prefect integrations.

**The interface** (`pydantic_ai/durable_exec/AGENTS.md:12-48`, `_operation_backend.py`,
`_base.py:302-400`, `_spec.py`). An engine subclasses `BaseDurabilityCapability`, declares a
`DurabilityEngineSpec`, says whether the code runs `in_durable_context`, and returns a
`DurableOperationBackend`. A `CallableOperationBackend` implements one method, `execute(*,
operation_id, name, body, cache_key, config)`: run `body` as one named durable unit, with
`cache_key` "opaque hash inputs for engines that identify cached work by hash"
(`_operation_backend.py:177-196`); the base owns naming (`JournalOperationNamer`: names are
"persisted compatibility data" that "must essentially never change", `_operation_names.py:46-55`),
result encoding, configuration and cache identity (the model request's is the model id, messages,
settings, request parameters and run context, `_base.py:219-227`). Temporal registers activities
ahead (`RegisteredOperationBackend`); DBOS runs steps in the workflow's process and wraps MCP and
dynamic toolsets only, its users decorating function tools with `@DBOS.step`
(`dbos/_durability.py:65-83`); Prefect runs tasks. Ripresa's steps take an async callback at the
call, in the handler's process: the callable tier, like DBOS's execution model.

**How Ripresa implements it.**

| Spec field | Value | Why |
|---|---|---|
| `engine_name`, `durable_unit_noun`, `durable_container_noun` | `Ripresa`, `step`, `task` | |
| `codec` | `JSON_CODEC`, with `serialization_failure` mapping to `ripresa.NonRetryable` | Ripresa stores JSON; a value that can't be encoded never will be |
| `wrapped_toolset_kinds` | `function`, `mcp`, `dynamic` | there is no decorator for a function tool to be a step, so every tool call is one |
| `toolset_lifecycles` | `function`: `enter-always`, `mcp`: `enter-in-durable-unit`, `dynamic`: `enter-never` | units run in the task's own process, as DBOS's do: one MCP session per run |
| `sequential_tools_in_durable_context` | false | a durable call takes its `seq` synchronously when its coroutine first runs (contract section 6 item 11), so parallel tool calls started in one order take their `seq`s in that order |
| `journal_discovery` | true | discovery is I/O |
| `cancellation_error_types` | Ripresa's control flow (`LeaseLost`, `Cancelled`, `Suspended`, ...) | so a run Ripresa stops attaches its state like a cancelled one |
| `tool_call_result_upgrade_lenient` | false | a new engine (`_spec.py:65-73`) |

- **The backend sees typed parameters** (round 2). `execute(*, operation_id, name, body,
  cache_key, config)` gets no parameters, and `cache_key` is a tuple holding a `RunContext`,
  `ModelRequestParameters` and messages with fresh timestamps, which neither serializes
  (`JSON_CODEC.dump` raises `PydanticSerializationError` on a function inside it) nor stays the same
  between two identical runs (Astra's `rv_e22a_pydantic.py`). So Ripresa's backend subclasses
  `JournalCallableOperationBackend` and overrides its public `bind(operation)`: it returns a
  `BoundDurableOperation` (the public protocol: `operation`, `__call__(params, *, config)`) that
  sets a context variable to the typed `params` (`ModelRequestParams`, `ToolsetCallToolParams`,
  `DynamicToolsetCallToolParams`, ...) and awaits the base's bound operation, whose `dispatch`
  awaits `execute` directly in the same task (`_operation_backend.py:134-161`), where `execute` reads
  it. The base keeps naming, configuration and result encoding. A test pins this against the
  floor and the latest Pydantic AI.
- **What `execute` dispatches** (round 2, B3), by `operation_id`, with a default branch since the
  union grows in minor releases (`_operation.py:217-231`):

  | `operation_id` | Ripresa call | Budgets | Request hash |
  |---|---|---|---|
  | `ModelRequestId` | `ctx.model_call(fit_name(name), projection, body)` | `model_calls` 1; `tokens`, `cost` from 2.4's input bound and `max_tokens` | the model projection (next item) |
  | `ModelCompactMessagesId` (a compaction, which calls a model) | `ctx.model_call` | as a model request; its input bound is the family's count of the compaction request, else refused under a token or cost budget | `{"v": 1, "call": "compact", "model", "messages", "instructions"}`, projected as below |
  | `ToolsetCallToolId` (`function`, `mcp`, `dynamic`): every tool call the model asked for | `ctx.tool_call(fit_name(name), projection, body)` | `tool_calls` 1 on the task's, the root's tree and the named key budgets, per try | `{"v": 1, "call": "tool", "toolset": [kind, id], "tool": params.name, "arguments": params.tool_args}` |
  | `ToolsetGetToolsId`, `ToolsetGetInstructionsId` (discovery), `ToolsetValidateToolArgumentsId`, `ModelCancelSuspendedResponseId`, `CapabilityOperationId` (capability hooks and the workspace) | `ctx.step(fit_name(name), body)` | none | none |
  | `EventStreamHandlerId` | no step: the event is appended to the stream (below) | none | none |
  | anything else | `ctx.step`, and a warning once per process | none | none |

  So a `tool_calls` budget of 0 stops a tool before its body runs: `tool_call` reserves first, and
  `exhausted` raises `BudgetExhausted` into Pydantic AI's tool dispatch, recorded as the step's
  `{"error"}` so a replay takes the same branch. The prototype (`/tmp/e22r2/proto_pydantic.py`,
  FunctionModel, no network) routes one run as `model`, `tool`, `model`; with a tool budget of 0
  the tool's body runs 0 times and the run ends `BudgetExhausted`; with 1 it runs once. The CI's
  latest-Pydantic-AI job fails on a variant of `DurableOperationId` the table doesn't name, so a new
  one is classified before a release supports it. **Tests** (`tests/sdk-python/pydantic-ai.e2e.ts`,
  the real integration, `FunctionModel`, a counter table the tools write): task, tree and key
  `tool_calls` budgets of 0 (no tool body runs; the task fails `budget_exhausted`, or the handler
  catching it records the error) and exhausted mid-run (limit 2, the model asking for three tool
  calls: two bodies run, the third refused; two parallel calls in one response under a limit of
  1: exactly one runs, the one with the lower `seq`); a tree budget shared by two child agents and
  a key budget by two tasks; a tool that fails once and succeeds (`spent` 2: every try counts);
  a crash after a tool's checkpoint and its replay (no new reservation, the body ran once,
  `spent` unchanged); a crash between the reservation and the checkpoint (charged in full by the
  attempt's end, the retry reserving again); a replay whose tool arguments changed
  (`nondeterminism`, `request changed`); an MCP and a dynamic toolset's tool under the same
  budgets; and a discovery step that reserves nothing.
- **The model projection** (round 2, S2): the request hash covers a typed, versioned projection of
  what the provider receives, never `cache_key`. `{"v": 1, "call": "model", "provider":
  model.system, "model": [operation_id.model_name, params.model_id], "messages": [...],
  "settings": {...}, "tools": [...], "output": {...}, "native_tools": [...]}`, built from
  `ModelRequestParams` by an allow-list: request messages as `{"kind": "request", "instructions",
  "parts"}`, parts by `part_kind` (`system-prompt`: `content`; `user-prompt`: `content`, text kept,
  media as `{"kind", "media_type", "sha256"}` of their bytes or `{"kind", "url"}`; `tool-return` and
  `retry-prompt`: `tool_name`, `tool_call_id`, `content`); response messages as `{"kind":
  "response", "parts"}` (`text`: `content`; `tool-call`: `tool_name`, `tool_call_id`, `args`;
  `thinking`: `content`, `signature`; other kinds the provider is sent back by their documented
  wire fields); settings, the `ModelSettings` the request carries minus transport (`timeout`,
  `extra_headers`); and **every field of `ModelRequestParameters`, `ToolDefinition` and
  `OutputObjectDefinition` that can reach the provider** (round 3, S2: round 2 kept the output as
  its mode, tools and text flag and lost `output_object`, the native schema Google's builder sends
  as `response_json_schema`, `google.py:1254-1256,1303`, so requests differing only in that schema
  hashed alike; Astra's `rv_e22B_projection.py`). `"tools"`: the function tools; `"output"`:
  `{"mode", "object": {"json_schema", "name", "description", "strict"}, "tools", "allow_text",
  "allow_image", "template"}` (`template` the prompted-output template); `"native_tools"`: each by
  kind and its whole configuration; `"params"`: the rest that decides what is sent (tool and
  instruction visibility, revealed and introduced tool names, deferred capabilities, instruction
  parts, `thinking`, `cache`). A tool definition is hashed with every field but four local ones
  (`sequential`, `metadata`, `timeout`, `toolset_id`: execution and provenance, sent by no
  adapter); `ModelRequestParameters`' three `_telemetry_mcp_url_*` fields are local (excluded from
  its serialization too). **Every field of the three classes is classified, hashed or local**, and
  a field neither list names (a later Pydantic AI's) is refused before the `seq` (`NonRetryable`,
  `unclassified request field ModelRequestParameters.x`) when set to anything but its default, and
  left out when default, so an upgrade that adds an unused field doesn't change a recorded hash;
  the latest-Pydantic-AI CI job fails on an unclassified field, as on an unnamed
  `DurableOperationId`. **Checked against the builders** (`/tmp/e22r3/probe_s2.py`): the real
  request builders of the Gemini API, Vertex AI, OpenAI Responses and Chat Completions, driven up
  to the client call with five shapes (function and output tools, a native schema, a prompted
  template, web search, text) and every field read recorded: all 19, 18 and 4 fields classified,
  every field a builder reads hashed, and the local fields read only by `prepare_request` and
  telemetry (`models/__init__.py:1582-1601`, `_instrumentation.py:582`). Six hashed fields are read
  by none of these four builders (`deferred_capability_ids`, `instruction_visibility`,
  `revealed_tool_names`; a tool's `capability_id`, `kind`, `outer_typed_dict_key`): they decide
  visibility before the builder or matter to other adapters, and hashing more can only quarantine
  a changed request, never miss one. Never: a `RunContext` (deps, usage, retries), timestamps, run and
  conversation ids, usage, `provider_details`, `provider_response_id`, metadata, credentials or
  the client. A part kind the projection doesn't know is refused before the `seq` (a
  `NonRetryable` naming the kind), and a value outside the JSON profile is the value-profile
  error. The version is hashed and recorded (`"request_v": 1` in the call's value, 2.1; nothing
  shipped round 2's, so round 3's projection is still version 1): a later
  projection is version 2, and the SDK keeps every version it shipped, replaying a call with the
  version it recorded. The prototype, against 2.66.0: two identical runs of a prompt and tool loop
  give equal hashes for all three hashed units (two model requests, one tool call), although every
  part's timestamp differs; a changed model name, temperature or tool description changes both
  model requests' hashes; a changed tool argument changes the tool call's and the next model
  request's; round 3's, the same, and Astra's projection probe rerun on it gives the `string` and
  `integer` schemas different hashes (`sha256:f690dfdc...` and `sha256:f061afdb...`; her script's
  closing `assert hashes[0] == hashes[1]`, the bug, now fails), and a changed schema, output
  name, description or `strict` gives five distinct hashes of five. **Tests**
  (`tests/sdk-python/pydantic-ai.e2e.ts`): an identical prompt and tool loop replayed after a crash
  with equal hashes (no quarantine), across a worker restart; and each of a changed model,
  setting, tool definition, tool argument, native output schema (a field's type), output name,
  description and `strict`, prompted template and native tool configuration quarantining the
  replay with `nondeterminism`; a `ModelRequestParameters` subclass with an extra field set
  refused before the `seq` (`unclassified request field`) and with it at its default hashing as
  without it; the builder-read check as a CI test; plus a conformance vector set for the
  projection of a fixed message history, native schema included.
- **Usage** from the `ModelResponse` (`usage`, `model_name`, `provider_name`, and the cost
  `genai-prices` gives), settled with the response in the checkpoint's transaction (2.4).
- `in_durable_context` is true inside a Ripresa handler and false inside a step's function or
  outside a task, where the capability is transparent and the agent runs normally, as DBOS's is.
- `get_default_run_id` returns `<task_id>:r<run>:<seq>`, the next durable call's `seq`
  (deterministic on replay, like contract section 6 item 20's keys), and
  `get_default_conversation_id` `conversation_id_from_run_id` of it, as the other engines do;
  `get_run_start_time` records the database time as a step, so a run's `timeout=` counts from its
  first start.
- **Streaming.** The capability's event stream handler runs inside the model-request step, where
  Pydantic AI delivers model events live (`dbos/_durability.py:120-125` says the same of DBOS), and
  appends them to the task's stream (2.3), batched every 50 ms; tool events, which Pydantic AI
  routes through an event-handler unit, are appended without a checkpoint of their own and dropped
  while the run is replaying (the run's next `seq` is still inside its recorded history), so a
  replay neither repeats them in the stream nor writes a checkpoint per event.
- **Approvals**: `run_with_approvals(ctx, agent, prompt, *, timeout)` runs the agent; while the
  output is `DeferredToolRequests` with approvals, it waits for one `ctx.approval` per call (named
  `tool:<tool_call_id>`) and runs again with the `DeferredToolResults` they give, `ToolDenied` for a
  rejection or a timeout.
- **The message log**: `run_turn(ctx, agent, prompt, *, log="conversation", window=40)` reads the
  window (2.2), runs the agent with it as `message_history`, appends `result.new_messages()` and
  calls `ctx.next_turn(...)`. `continue_every=N` ends a long autonomous run after N model requests
  by appending the run's messages and continuing as new, resuming with `agent.run(message_history=
  window)`; whether Pydantic AI resumes a tool loop exactly from such a history is the build's
  first check (Part 4, Q2).
- **Versions.** The engine-builder surface (`BaseDurabilityCapability`, `DurabilityEngineSpec`,
  `CallableOperationBackend` with today's `execute` signature) is public from 2.36.0 (2026-08-29)
  to 2.66.0 (2026-11-04), read from each wheel; `ConversationStore` from 2.65.0. Pydantic AI ships a
  minor every few days, so the package supports the release current at its build and later 2.x
  (`pydantic-ai-slim>=2.66,<3` today), its CI testing the floor and the latest weekly, and raises
  the floor only in its own minor. Persisted names are Pydantic AI's journal names, pinned by a
  test like Pydantic AI's own `test_durable_exec_compat.py`.
- **Publishing** the package (PyPI, and the PR listing it in Pydantic AI's durable-execution docs)
  waits for Duy. The epic's TypeScript integration (the Vercel AI SDK or the OpenAI Agents SDK)
  moves to 1.1 with E13 (STATUS, 2026-10-31).

### 2.8 Names and versioning

**Decision: E22 adds SDK metrics, span attributes and stored error types in E18's scheme
(`observability.md` 2.8); it adds no engine metric in 1.0; the GenAI attributes follow a pinned
semantic-conventions release, as the messaging ones do.**

- **SDK metrics** (OpenTelemetry, emitted only with the `otel` extra, `observability.md` 2.6):

  | Metric | Instrument, unit | Attributes |
  |---|---|---|
  | `ripresa.agent.call.duration` | histogram, `s` | `ripresa.call.kind` (`model`, `tool`), `ripresa.call.outcome` (`ok`, `error`, `exhausted`), `ripresa.task.name`, `gen_ai.request.model` (model calls) |
  | `ripresa.agent.tokens` | counter, `{token}` | `gen_ai.token.type` (`input`, `output`, `cache_read`, `cache_write`, `reasoning`), `gen_ai.request.model`, `ripresa.task.name` |
  | `ripresa.agent.cost` | counter, `1` (micro-units) | `ripresa.cost.currency`, `gen_ai.request.model`, `ripresa.task.name` |
  | `ripresa.budget.reservations` | counter, `{reservation}` | `ripresa.budget.outcome` (`reserved`, `exhausted`), `ripresa.budget.unit`, `ripresa.budget.scope` (`task`, `tree`, `key`) |
  | `ripresa.stream.chunks`, `ripresa.log.entries` | counters, `{chunk}`, `{entry}` | `ripresa.task.name` |

  Every try counts (2.1); replays count nothing. Ripresa doesn't emit GenAI's own
  `gen_ai.client.token.usage`: Pydantic AI's instrumentation emits it for the same calls, and two
  emitters of one metric would double the totals. Budget keys, log names and tool names stay out of
  metric attributes (unbounded or many); model ids are the application's configured set.
- **Spans.** A model or tool call is E18's `step {name}` span with `ripresa.step.kind` `model` or
  `tool` (two new values of a closed vocabulary: a minor change), plus `gen_ai.operation.name`
  (`chat`, `execute_tool`), `gen_ai.provider.name`, `gen_ai.request.model`,
  `gen_ai.response.model`, `gen_ai.usage.input_tokens`, `gen_ai.usage.output_tokens`,
  `gen_ai.tool.name`, `ripresa.call.tries` and `ripresa.budget.outcome`. A log append is `log
  {log}` (INTERNAL; `ripresa.step.seq`, `ripresa.step.replayed`, `ripresa.log.count`); a log read is
  the step `ripresa:log_read`'s span with `ripresa.log.name`; an approval is E06's `receive {name}`
  with `ripresa.wait.topic` and `ripresa.approval.outcome` (`approved`, `rejected`, `timeout`).
  Stream appends get no span (twenty a second would drown a trace); they're counted. No request
  hash, prompt, response, chunk or decision `data` in any span (2.1).
- **Stored error types** (contract section 6 item 17's list): `budget_exhausted`,
  `approval_rejected`, `approval_timed_out`; `nondeterminism` for a changed request, with E11's
  reason shape. **`RP003` constraints:** `max_log_entries`, `max_task_logs`. **Audit actions:**
  `approve`, `reject`, `put_budget`.
- **Versioning** (E01's policy, `docs/versioning.md`, with E18's five additions): every name above
  is an addition, so a minor release may make it; once released, renaming or removing one is
  major. The `gen_ai.*` attributes follow the pinned release like `messaging.*`: moving to one that
  renames them emits both names until the next major. The checkpoint value shapes of 2.1 (`call`,
  `request`, `usage`, `tries`, `result`) and 2.2 (`ripresa:log_read`'s `{"log", "from", "to"}`) are
  protocol: a 1.x SDK reads every shape a 1.x SDK wrote. New engine functions and the `log` kind are
  protocol 1 additions; a 1.0 SDK never meets a `log` checkpoint, since only code that appends to a
  log writes one.

### 2.9 Tests and conformance

Each Done-when line has its test; all are e2e (rules: no unit tests), the timing ones gated behind
`RIPRESA_E2E_HEAVY=1` with a default-suite version that asserts reads, not time.

| Done-when | Test |
|---|---|
| 500 messages of 20 KB resume with under 10 ms of overhead | `e2e/tests/agents/resume.e2e.ts`: a Python agent whose log holds 500 messages of 20 KB, killed after its turn's model call; the resumed attempt's engine reads are only its run's checkpoints and its recorded window (counted from `pg_stat_statements` in the test's database, as `claims/envelope.e2e.ts` counts buffers: at most 200 buffers with a window of 40). Heavy: `bench/agents.py` times claim-to-next-call on the durable server, p50 under 10 ms with a window of 40, and reports today's layout beside it |
| A crash mid-conversation repeats no finished model call | `e2e/tests/sdk-python/agents.e2e.ts`: a fake provider that counts its calls in a table; the worker exits (status 70, through the testing observer at `after_checkpoint`) after the 3rd of 5 model calls of a turn, and after the 2nd turn's append; restarted, the provider's count equals the distinct calls, and the transcript equals an uninterrupted run's |
| A stream reader resumes from its cursor, no gaps or duplicates | `e2e/tests/agents/streams.e2e.ts`: a Python handler streaming 5,000 chunks from four concurrent calls; two readers in the test, over SQL, reconnecting at random, one at REPEATABLE READ; contiguous positions, every chunk once; the ring's gap reported with `first_position`; the watch: one notification per notifying transaction, none without a watch |
| Concurrent calls never overspend | `e2e/tests/agents/budgets.e2e.ts` (engine: 32 connections reserving against one budget, a sampler; attempt ends charge in full; a stale settle refused; `40001` at REPEATABLE READ) and `e2e/tests/sdk-python/budgets.e2e.ts`, 2.4's E15 test with round 15's fault points |
| Tested examples: tools, approvals, streaming | `e2e/tests/sdk-python/pydantic-ai.e2e.ts` runs `examples/tools.py`, `approvals.py` and `streaming.py` of `ripresa-pydantic-ai` with Pydantic AI's `FunctionModel` (no network): every tool called once across a crash; an approval approved, rejected (`decide` from the test and from `ripresa tasks reject`) and timed out (the clock fixture's `fake_now`); the stream read by a reader to the end |

Round 2 strengthens these with the reproductions of Astra's findings, each failing on round 1's
design: B1's ring wrap at three isolation levels (2.3), B2's hostile-text, missing-bound and image
tests (2.4), B3's tool budgets through the real integration (2.7), S1's attempt ends with
several holds (2.4), S2's equal and changed hashes (2.7), and the duplicate, late and reused
approvals (2.5); every one is listed with its section. Crash-after-checkpoint shows no
**checkpointed** call is repeated; a crash between the provider's answer and the checkpoint can
bill twice, which the budget charges and the docs state (Astra).

Besides: `log_append`'s fencing, `exists` on a repeat, `RP003` at both bounds, `continue_as_new` and
`resume` keeping logs and streams, retention deleting them (and `purge`); `decide`'s audit row and
`already_decided`, `send` refusing `ripresa:` topics in both forms; the access matrix
(`e2e/tests/security/access.e2e.ts`) and the canary workload (no value of a log, stream, request or
decision in any notification, error, audit row or log line); `check-sql.sh` on the new files;
`specs/AgentBudget.tla` and `specs/StreamCursor.tla` in `check-tla.sh`.

**Conformance** (what every SDK must do the same way; Python in 1.0, TypeScript's runner in 1.1):
scenarios `agents/model-call-replay` (a recorded call replays without the provider; a changed
request quarantines with E11's reason), `agents/log-append-replay`, `agents/log-read-range` (a turn
replays the range it recorded although the log grew), `agents/stream-epoch-restart`,
`agents/budget-crash-charged`, `agents/budget-unbounded-refused`, `agents/approval-timeout-recorded`
(a decision after the timeout doesn't change the replay); vectors
`conformance/vectors/request-hash.json` (2.1's list: JCS and SHA-256 over requests with non-ASCII
text, key orders, `-0`, `1.0`, floats, supplementary characters, nested arrays, and the refusals
of lone surrogates, non-finite numbers, integers beyond the profile and `1e21`) and
`conformance/vectors/names.json` (2.6).

**`bench/gate.py`** adds `log_append_buffers`, `log_window_buffers` (40 entries),
`stream_append_buffers` (unwatched, and with the ring full), `budget_reserve_buffers`,
`budget_settle_buffers` and `agent_resume_buffers`, gated like the others; `agent_resume_ms` and
`budget_shared_calls_per_s` are reported, not gated, as timings on the shared machine are.

### 2.10 The build plan

| Round | Files | Tests | Owner | 1.0? |
|---|---|---|---|---|
| **Engine A**: the log, names | `320_logs.sql` (tables, `log_counts` and the count's witness, `log_append`, `log_entries`, `log_tail`, `log_head`, the `log` kind's schema in `check_checkpoint_value`), `310_checkpoints.sql` (the kind), `430_tick_retention.sql` and `435_purge.sql` (the log tables; or E17's layout when it lands first, 2.2's list), `520_children.sql` (nothing: `continue_as_new` already keeps what it doesn't delete; a test proves it), `960_roles.sql`, `access.e2e.ts`, `conformance/vectors/names.json`, contract | `tests/agents/log*.e2e.ts`, the resume read count | engine builder (`ws/e22-engine`) | yes, if E22 stays |
| **Engine B**: streams, approvals | `330_streams.sql` (`stream_heads`, `stream_append` from the head, `stream_read`, `stream_channel`, `watch_stream` and the watches' cleanup, the ring, the chunk's `run` and `try`), `610_notify_api.sql` (the `streams` switch, E07's file), `510_mailboxes.sql` (`decide`, delivering only to an open wait; `send`'s topic refusal, E06's file), `960_roles.sql`, contract | `tests/agents/streams.e2e.ts` (B1's ring wrap at three levels), `tests/waits/approvals.e2e.ts` (duplicate, late, reused names), notify counts | engine builder | `send`'s refusal yes in any case (Part 4, Q4); the rest with E22 |
| **Engine C**: budgets | `340_budgets.sql` (tables, `put_budget` keeping spent and reserved, `budget_reserve`, `budget_settle` and the attempt-end charge both locking in id order and summing by budget, `budget_status`, the attempt-end trigger), `110_enqueue.sql` and `520_children.sql` (the `budgets` option), `932_reads_task_detail.sql` (a task's budgets), `960_roles.sql`, `specs/AgentBudget.tla` checked against the SQL | `tests/agents/budgets.e2e.ts` | engine builder | yes, if E22 stays |
| **Python P1**: the agent API | `sdk/python/src/ripresa/agents/` (`model_call`, `tool_call` with the request hash, `request_v` and usage, JCS, the log with its cache filled on `exists` from committed entries, `next_turn`, `approval`, the stream writer (short transactions of its own, never around the provider call; the chunk's `try`) and reader (`restart` by try), budgets with the input-bound adapters per family and `BudgetUnbounded`), the replay fast path in `_run.py` (a replayed step without the full durable-call path: 162 ms for 500 today; a release gate), `fit_name` (26 characters), OpenTelemetry names (with E18's SDK round) | `tests/sdk-python/agents.e2e.ts`, `budgets.e2e.ts` (after round 15's fault points), conformance scenarios | Python builder, after rounds 14 and 15 | yes, if E22 stays |
| **Python P2**: Pydantic AI | the `ripresa-pydantic-ai` package (`RipresaDurability`, the backend with its `bind` override and 2.7's dispatch table, the model projection v1, the input bound through `count_tokens`, `run_turn`, `run_with_approvals`, examples), its CI on the floor and latest Pydantic AI, failing on an unclassified operation id | `tests/sdk-python/pydantic-ai.e2e.ts` | Python builder | yes, if E22 stays; publishing waits for Duy |
| **CLI**: approve, reject, follow | `tasks approve`, `tasks reject`, `tasks stream <id> [--from <position>]` (follows a stream, printing chunks as JSON lines), `tasks show` with budgets | `tests/cli/agents.e2e.ts` | CLI builder (`ws/cli`) | approve and reject yes, if E22 stays; `tasks stream` could be 1.1 |
| **Conformance and bench** | 2.9's scenarios and vectors; `bench/agents.py` (claim answer to the next new call, through the real SDK: the resume's release gate), the gate's new metrics | the runner on Python | conformance builder | with the rounds above |

Order: Engine A, then B and C (both touch `960_roles.sql` and the contract: one after the other),
P1 after A and C (it needs round 15's testing kit for the budget test), P2 after P1, the CLI after
B. The ranges `320`–`349` are the coordinator's to assign (Part 4, Q1).

**If E22 moves to 1.1,** nothing in 1.0 makes a 1.x promise E22 would break, but for one change:
`send` refusing topics that start `ripresa:`. Made after 1.0, it would break an application that
sends to such a topic, so it ships in 1.0 either way, in Engine B's first commit or alone (a
dozen lines in `510_mailboxes.sql`, with its tests). Everything else is additive: new tables,
functions, a checkpoint kind, queue settings, an enqueue option, SDK methods, metrics and span
attributes, all minor under E01's policy. Step names already accept any text, so the epic's names
line is met in 1.0 whatever happens (2.6), and the names vectors can land with conformance.

## Part 3: measurements and model runs

All on the Mac (8 cores, 16 GB) shared with other agents, PostgreSQL 17.11. Timings on the durable
server (:55442: `fsync` and `synchronous_commit` on, `wal_sync_method = open_datasync`, 512 MB
shared buffers) under the bench lock held by a dedicated session to `postgres`
(`/tmp/e22/benchlock.py`), load average 8 to 21; probes first on :55440. Each probe installs the
engine from `main` b28b9ca into a scratch database `e22_*`, adds the prototypes of
`/tmp/e22/proto.sql` (not engine code: the log, the stream and budgets as 2.2 to 2.4 describe them),
and drops the database at the end. Timings are indicative; buffers, WAL and wait events are what to
compare.

### 3.1 The resume (`resume_today.py`, `proto_log.py`)

- **Today, through the SDK** (Part 1.5): 11 tasks of 500 step checkpoints of 20,000 characters,
  resumed by a ws/python-r5 worker. Words: load 88 ms, replay 162 ms, total 248 ms (p50 of 10);
  `"y" × 20000`: 51, 119 and 173 ms. Logs `today_text.log`, `today_same.log`.
- **The log, over psycopg** (`proto_log_55442.log`), 30 rounds of each case in random order after
  a warm-up, the tasks built through `log_append` and `continue_as_new` and a turn of three
  checkpoints (the recorded range, a 20 KB model response, a 2 KB tool result) ended by a failure:

  | Case | p50 | p90 | Server: buffers, bytes sent |
  |---|---|---|---|
  | the run's 3 checkpoints, no window | 0.39 ms | 1.46 ms | 7, 22 kB |
  | and the last 10 messages | 2.0 ms | 3.8 ms | |
  | and the last 40 (800 kB) | 6.6 ms | 8.0 ms | 123, 784 kB (the window's read) |
  | and all 500 | 75 ms | 114 ms | 1,507, 9.8 MB |
  | warm cache: the entries after 499 | 0.64 ms | 1.64 ms | 2, 0 |
  | today's layout: 500 checkpoints, two pages | 76 ms | 89 ms | 1,513, 9.8 MB |

  The log's 500 entries hold 10.0 MB of JSON and 3.8 MB stored. One append of a 20 KB message
  wrote 15 WAL records and 8,579 bytes, against 13 and 8,259 for a 20 KB step checkpoint
  (`EXPLAIN (ANALYZE, WAL)`).

### 3.2 Streams (`proto_stream.py`, `proto_stream_55442.log`)

- Four writer threads of one attempt appending 8,000 chunks in transactions of 1 to 5, two
  readers following from their cursors in pages of 50, one at READ COMMITTED reconnecting 26 times,
  one reading three pages per REPEATABLE READ transaction: each received positions 0 to 7,999 in
  order, once (0.4 s).
- Positions from a sequence instead, on PostgreSQL: a reader that read positions 0 and 2 while the
  transaction holding 1 was open moved its cursor to 2, and the next read after 1 committed
  returned nothing: 1 was skipped.
- One append of one 200-byte chunk (`EXPLAIN (ANALYZE, BUFFERS, WAL)`, third run): 46 buffers
  (unwatched, the first appends of the table) and 23 (watched), 5 WAL records, 579 bytes; with the
  ring full (keep 500), 28 buffers, 6 records, 633 bytes, and 500 rows left after 303 appends. Per
  autocommit append from one session: 0.14 ms unwatched, 0.17 ms watched, 0.61 ms with the ring
  full; the watched run delivered 303 notifications for 303 appends.

### 3.3 Budgets (`proto_budget.py`, `budget_shared.log`, `budget_task.log`, `budget_rr.log`)

N sessions, each holding a task's lease, reserving 100 and settling 60 back to back on one shared
budget for 5 s after a 0.5 s warm-up, autocommit; a sampler read the row every 10 ms and the wait
events of the database's active sessions.

| Sessions | Calls/s | Waits sampled (top) | Over the limit, ever |
|---|---|---|---|
| 1 | 391 | CPU 42, `IO:WalWrite` 26 | 0 |
| 8 | 1,557 | `Lock:transactionid` 524, `Lock:tuple` 324, CPU 209 | 0 |
| 32 | 1,672 | `Lock:tuple` 4,340, `Lock:transactionid` 3,535, CPU 378 | 0 |
| 8, task budget too (two rows a call) | 1,609 | as 8 | 0 |
| 32, task budget too | 1,409 | as 32 | 0 |
| 8, REPEATABLE READ | 348 (10,053 `40001`) | `Lock:tuple` 379 | 0 |
| 32, REPEATABLE READ | 242 (18,955 `40001`) | `Lock:tuple` 3,226 | 0 |

With a limit of 50,000 that ran out in each run, every configuration admitted exactly 832
reservations (`spent` 49,920, 80 under the limit) and refused the rest. `budget_reserve`: 26
buffers, 6 WAL records, 433 bytes; `budget_settle`: 7, 2, 108.

### 3.4 Model runs (`scripts/check-tla.sh --module AgentBudget`, `--module StreamCursor`)

TLC 2.19 on the host JDK 21, 2 workers, one check at a time:

| Config | Result | Distinct states | Seconds |
|---|---|---|---|
| `AgentBudget` (READ COMMITTED) | pass; reaches `NeverRefused`, `NeverCharged`, `NeverStaleSettle`, `NeverMultiCharge`, `NeverUnbounded`, `NeverOverLimit` | 764,672 | 59 |
| `AgentBudgetRR` | pass; reaches `NeverRetried` | 1,539,880 | 85 |
| `AgentBudgetNoLock`, `RRStale`, `Estimate` | `NoOverspend` caught | 2,863, 550, 2,948 | 6 each |
| `AgentBudgetReleaseOnEnd` | `NoUndercount` caught | 126 | 6 |
| `AgentBudgetSettleUnfenced` | `SpentAccounted` caught | 564 | 6 |
| `AgentBudgetChargeOnce`, `LimitResets` | `ReservedMatchesHolds` caught | 642, 59 | 6 each |
| `StreamCursor` (READ COMMITTED) | pass; reaches `NeverGap`, `NeverReadBehindLock` | 658,513 | 45 |
| `StreamCursorRR` | pass; reaches `NeverRetried`, `NeverRetriedAfterWrap` | 398,758 | 30 |
| `StreamCursorRetained` (REPEATABLE READ) | `NoSkip` caught | 59,637 | 7 |
| `StreamCursorSequence` | `NoSkip` caught | 2,969 | 6 |
| `StreamCursorSameStatement` | `NoLoss` caught | 698 | 6 |

Round 2's runs (round 1's were 169,220 and 308,743 budget states, 469,609 and 386,065 stream
states). The models' limits: one budget and one unit (the multi-budget lock order is a deadlock
argument, not modelled; the charge's sum by budget is, as several holds of one attempt on the one
budget); the provider's billing as a choice of 0 to the reservation for a proven call (`Estimate`
past it); one limit change; the transitions that end an attempt collapsed into `EndAttempt` (each
is an SQL test, 2.4); one stream, one reader (readers don't interact), the ring trimming the
chunks before the head less `Keep` at each commit; SERIALIZABLE appenders as REPEATABLE READ
(the probe shows the same behaviour at both).

### 3.5 Round 2's probes (`/tmp/e22r2/`, saved in `.empryo/artifacts/e22/`)

On :55440 in the scratch database `e22r2_probe`, dropped at the end, the engine of this branch
(main at ec5ccac5) plus `proto_r2.sql`; PostgreSQL 15, 16 and 18 by reasoning from the source,
not run: the head's `40001` is the update-conflict rule of REPEATABLE READ (a row updated since
the snapshot), unchanged since 9.1, and `INSERT ... ON CONFLICT DO UPDATE` raises it through
the same visibility check on 15 to 18 (`ExecOnConflictUpdate`, `nodeModifyTable.c`, as Astra's
reading of the three branches found for `DO NOTHING`). `probe_r2.log`: B1's ring wrap with
round 1's function (READ COMMITTED 5; REPEATABLE READ and SERIALIZABLE `stored, 1, 1`, live 1,
3, 4, nothing after cursor 4) and with the head (5; `40001` then 5; `40001` then 5; position 5
read after cursor 4 every time); S1's charge; the limit change; `exists` and the committed
value; the append's cost. `probe_tokens.log`: B2's tokens against bytes. `proto_pydantic.log`:
B3's dispatch and S2's projection. Astra's probes rerun (`rv_e22a_rerun.log`, databases renamed
`e22r2_astra*`): `rv_e22a_probe.py` against round 1's `proto.sql` still shows B1 at REPEATABLE
READ and SERIALIZABLE (`stored, 1, 1`, nothing after cursor 4) and S1 (`(0, 80)` \u2192 `(40, 40)`,
no hold), and `exists` keeping `original`; the same script against `proto_r2.sql` gives `40001`
to the stale appender at REPEATABLE READ and SERIALIZABLE, position 5 at READ COMMITTED, and
`(80, 0)`. `rv_e22a_pydantic.py` still fails to encode `cache_key` (`PydanticSerializationError`):
round 2 no longer encodes it (2.7).

### 3.6 Round 3's probes (`/tmp/e22r3/`)

Offline, pydantic-ai-slim 2.66.0 and google-genai 3.0.0 (Astra's `/tmp/rv_e22b_deps`), every
provider call mocked; provider pages fetched on 2026-11-07 and kept beside the probes as text.
`preflight.log` (B2, 2.4): Astra's cached request refused on both Google families; per family and
shape, the generation fields against the count's, 0 admitted shapes with a billed field the count
misses or an unclassified field. `probe_s2.log` (S2, 2.1 and 2.7): JCS numbers equal node's
`String(x)` on 100,030 doubles; the four builders' field reads all hashed. `proto_pydantic.log`:
round 2's dispatch and hash checks unchanged, five native output object variants, five hashes.
`probe_s3.log` (S3, 2.3): on :55440, scratch database `e22r3_probe`, dropped. **Astra's three
probes rerun:** `rv_e22B_google.py` (`rv_google_r3.log`) still shows the adapter's count without
`cached_content` on both families (the adapter is unchanged; the design no longer admits that
request); `rv_e22B_projection.py` against round 3's prototype (`rv_projection_r3.log`) prints
different hashes for the `string` and `integer` schemas and fails its closing equality assert;
`rv_e22B_probe.py` in its three modes against this branch's engine (`rv_sql_r3.log`, databases
renamed `e22r3_astra_*`, dropped) gives her results: round 1's append `stored, 1, 1` at
REPEATABLE READ and SERIALIZABLE, round 2's `40001` then 5; the charge `(40, 70)`, `(5, 7)` against
`(110, 0)`, `(12, 0)`; the limit change `(50, 25, 40)` and `exhausted`; `exists` keeping
`original`; the head's append 22 and 31 buffers, 6 and 7 WAL records, 648 and 702 bytes.

## Part 4: open questions for the coordinator

Questions 1 to 7 are round 1's, decided (`epics/STATUS.md`, "E22's design, its seven
questions"); kept for reference. Round 2 adds 8 and 9, round 3 adds 10.

1. **The engine's files.** E22 has no range (`core-contract.md:13-27`). Recommended: `320`–`349`
   (engine core's 300 range, beside checkpoints and sleep, whose kind of lease-owned durable call
   these are), with Engine B's edits to `510_mailboxes.sql` (E06) and `610_notify_api.sql` (E07)
   agreed as edits outside the range.
2. **What the Done-when's 10 ms covers.** Recommended: the resume of a turn whose recorded window
   is at most 40 messages of 20 KB, claim answer to the next new call, p50 on the durable server,
   as 2.2 argues (no model takes the whole 10 MB). An agent that reads the whole log pays its 76 ms
   as data, as Absurd's does. A long autonomous run in one `agent.run` is outside the line: P1's
   replay fast path and P2's `continue_every` address it, and P2 checks first that Pydantic AI
   resumes a tool loop from a message history exactly; if it doesn't, `continue_every` is dropped
   and the limit documented. (Round 2: the 6.6 ms is reads only; P1's fast path and the
   claim-to-next-call benchmark are release gates, 2.2.)
3. **Overruns.** Recommended: a token or cost budget requires `max_tokens` on every call under it
   (the SDK refuses the call otherwise, before any `seq`), and overruns are still recorded and
   reported (2.4). (Round 2: and a proven input bound, or refusal, B2.)
4. **E22 in 1.0 or 1.1.** If 1.0 must come sooner, recommended: move E22 to 1.1 but ship in 1.0
   `send`'s refusal of `ripresa:` topics (the one change that can't be made later without breaking
   someone) and the names vectors. Otherwise the order of 2.10.
5. **Who may decide.** Recommended: producer and administrator, `decide` audited for both, the
   handler seeing `by` (the session's user). Several approvers (a quorum) and an approver list
   checked by the engine are 1.1, with the UI.
6. **Stream notifications.** Recommended: opt-in per watch, a `streams` switch beside `wake` and
   `results`, and the SDK's 50 ms batching; no engine-side rate limit.
7. **The package.** `ripresa-pydantic-ai`, versioned with Ripresa, supporting the Pydantic AI
   release current at its build and later 2.x. Publishing it and proposing it for Pydantic AI's
   list of integrations wait for Duy.
8. **Families without a proven input bound** (new, B2). Under the decided rule, 1.0 refuses
   token and cost budgets on Anthropic (direct, Bedrock, Vertex), Bedrock Converse, OpenAI's Chat
   Completions, the Gemini API with a system prompt or tools, and every other provider: only
   OpenAI's Responses API and Gemini on Vertex AI have one (2.4's table; round 3 narrows both to
   the shapes whose count covers every billed input, and Q10 gates them). Call-count budgets work
   everywhere. Options: (a) as written; (b) also accept a count the provider documents as an
   estimate (Anthropic), the overrun recorded; (c) let the application vouch for a bound
   (`input_tokens_at_most=` on the agent, recorded in the call's value, its overruns reported as the
   application's). Recommended: (a) for 1.0 with (c) as the documented way out, and (b) revisited
   once P2 has compared Anthropic's count with its billed usage on real traffic (paid: Duy's
   decision).
9. **`decide` only while a wait is open** (new, from the reused-name test). Round 1 queued a
   decision for a task not yet waiting, which a later turn's wait of the same name would have
   received at once. Recommended, and written in 2.5: `decide` delivers only to an open wait of
   that name and answers `not_waiting` otherwise; an approval UI decides on what `tasks show`
   says is waiting. The alternative, a per-wait topic (`ripresa:approval:<name>#<run>.<seq>`),
   lets an early decision queue, at the cost of a topic the approver must learn from the task.
10. **The input-count calibration** (new, round 3, B2). Coverage is shown from the adapters and
   the providers' pages (2.4's second table), but Vertex calls countTokens results estimates and
   no page promises the count bounds the bill. Recommended: P2 makes one live call per admitted
   shape on each family (about a dozen calls, cents in all), comparing the count with the billed
   prompt tokens, and a shape whose bill exceeds its count moves to refused; until it has run, no
   shape is admitted under a token or cost budget (call-count budgets and `input_tokens_at_most=`
   still work). The calls are paid: Duy's decision. The alternative, admitting on the documented
   coverage alone, relies on the overrun record for a count that proves low.
