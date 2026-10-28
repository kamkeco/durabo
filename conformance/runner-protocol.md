# The runner protocol, version 1

How the conformance suite drives a runner: a process that maps scenarios onto one SDK's public API. The suite starts the runner, sends it commands on **stdin** and reads its events on **stdout**. Anything the runner writes to **stderr** is a log, kept for failure messages. The SQL reference runner (`e2e/tests/conformance/runners/sql/runner.ts`, with its side of the protocol in `runners/protocol.ts`) implements everything below.

## Framing

- One message per line: a JSON object, UTF-8, ending with `\n`. A reader splits lines at `\n` only.
- Writers escape U+2028 and U+2029 inside strings (`\u2028`, `\u2029`). JSON allows them raw, but several line readers (Node's `readline` among them) end a line there; the codec scenarios contain both.
- On stdout, only lines that parse as a JSON object with an `event` member are events. Print logs to stderr.
- When stdin closes, the suite is gone: exit.

## Commands (suite → runner)

| Command | Fields | Answer |
|---|---|---|
| `start` | `protocol` (1), `database_url`, `worker`, `handlers` | `ready`, or `fatal` and exit |
| `enqueue` | `id`, `queue`, `task`, `payload`, `options` | `enqueued` or `rejected`, with the same `id` |
| `cancel` | `id`, `task_id` | `cancel_result` with the same `id` |
| `continue` | `id` of a kill point | nothing: the runner goes on from that kill point |
| `stop` | `id` | `stopped` with the same `id`, then exit with code 0 |

**`start`** comes once, first. Connect to `database_url` (PostgreSQL; it reaches the test database through the suite's proxies, so use it as given, with no TLS), register the handlers and start a worker with these options:

| `worker` field | Meaning |
|---|---|
| `queues` | queues to claim from |
| `concurrency` | handlers running at once |
| `lease_ms` | the lease the worker asks for |
| `poll_ms` | how long to wait after a claim found nothing; keep it short |
| `shutdown_grace_ms` | on `stop`, how long running handlers get before their tasks are released |

`handlers` maps each task name to its instruction list (scenario-format.md, "Handlers"). Answer `{"event": "ready", "runner": "<name>", "protocol": 1, "supports": ["step", "sleep", ...]}` once the worker is polling. `supports` lists the instruction kinds the runner maps; the suite fails a scenario that uses one the runner doesn't.

**`enqueue`** goes through the SDK's producer API. `payload` and `options` are in the tagged value encoding (scenario-format.md, "Values"); option names are the contract's (`delay_ms`, `run_at`, `priority`, `max_attempts`, `retry`, `idempotency_key`, `headers`, `deadlines`), each mapped to the SDK's own way of saying it. Answer `{"event": "enqueued", "id", "task_id", "created"}`, or `{"event": "rejected", "id", "error": "value_profile", "message"}` when the SDK or the engine refused the value (SQLSTATE class 22, or the SDK's own value-profile error).

**`cancel`** goes through the SDK's producer API: `{"event": "cancel_result", "id", "status"}` with the engine's status.

**`stop`** is a graceful shutdown (contract section 6, step 8): stop claiming, give running handlers `shutdown_grace_ms`, release what is still running, close the connections, answer `{"event": "stopped", "id"}` and exit 0.

## Events (runner → suite)

| Event | Fields | When |
|---|---|---|
| `ready` | `runner`, `protocol`, `supports` | after `start` |
| `kill_point` | `id`, `point`, `task_id`, `attempt`, `op`, `name` | at every kill point; then wait for `continue` |
| `effect` | `task_id`, `attempt`, `op`, `name` | a step's body ran: the stand-in for an external side effect |
| `op_rejected` | `task_id`, `attempt`, `op`, `error`, `message` | an instruction marked `rejected` was refused, as it should be |
| `op_accepted` | `task_id`, `attempt`, `op` | an instruction marked `rejected` was accepted: a conformance failure |
| `handler_done` | `task_id`, `attempt`, `outcome` | a handler run ended |
| `enqueued`, `rejected`, `cancel_result`, `stopped` | `id`, ... | answers to commands |
| `fatal` | `message` | the runner can't go on |

`attempt` is the claim's epoch. `op` is the instruction's index in its handler's list (from 0), not the durable sequence number. `handler_done`'s `outcome` is one of `completed`, `failed`, `suspended`, `lease_lost`, `cancelled`, `released`, `quarantined` and `aborted` (the runner itself failed).

## Sequence numbers and refused operations

The SDK numbers durable operations itself, in program order, and **validates an operation's arguments before the operation takes its number**: durations, absolute times, names, anything the value profile bounds, checked exactly as the engine would check them. An operation refused for its arguments takes no number, so the next operation gets the number it would have had, and a replay meets every operation at the same number. The runner reports the refusal as `op_rejected` when the instruction says `rejected`; otherwise the handler sees the SDK's `value_profile` error.

An engine refusal (SQLSTATE class 22, or `22P02` and the other input codes of contract section 1) of an operation that already took its number leaves a gap no replay can reproduce. That is a bug in the SDK's validation, not a value-profile error to recover from: the SQL runner aborts the handler (`aborted`). A value the operation produces rather than takes, such as a step's result, can't be checked before numbering; the profile refusing it fails the task as non-retryable with `value_profile` (normalization.md, rule 3).

Durations are integer milliseconds on the wire. NaN, the infinities, negatives and fractions are refused; an absent option, or JSON `null`, means no deadline. A scenario's `*_ms` goes to the SDK's millisecond API, which must refuse a fraction; an SDK API in other units rounds up to whole milliseconds instead.

## Kill points

A runner reports each kill point it passes and **blocks that handler until the suite answers `continue` with the kill point's `id`**. Other work (renewals, claims, other handlers) goes on meanwhile. The suite answers at once unless a scenario waits for that point; then it holds the runner there, kills it, pauses it, cuts its network or moves the clock, and only then continues it (if it's still alive). That is how a kill lands exactly between, say, a step's effect and its checkpoint.

| Point | Where | `op`, `name` |
|---|---|---|
| `after_claim` | the claim returned the task; nothing loaded yet | none |
| `before_step` | a step's body is about to run (not on replay) | the step |
| `after_effect` | the body ran and its `effect` was reported; no checkpoint yet | the step |
| `after_checkpoint` | the step's checkpoint is stored (or a caught failure's, before the next operation) | the step |
| `before_sleep`, `after_sleep` | around the `sleep` call | the sleep |
| `before_complete`, `after_complete` | around `complete` | the `complete` instruction, or the list's length |
| `before_fail`, `after_fail` | around `fail` | the failing instruction, when there is one |

Rules: report `effect` before `after_effect`, so an effect is never lost with a killed process; report nothing for replayed operations, including a replayed sleep that calls `sleep` again because its wake time hasn't come; after a kill point, check whether the handler was stopped meanwhile (a lost lease, a cancellation) before doing anything else. `after_*` points that follow a call ending the lease (`after_sleep`, `after_complete`, `after_fail`) are reported once that call returned.

## Versioning

`start.protocol` is the protocol version, now 1. A runner that gets another version answers `fatal`. New commands, events and fields may be added within version 1; runners ignore what they don't know.
