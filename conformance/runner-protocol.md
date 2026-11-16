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
| `start` | `protocol` (1), `database_url`, `worker`, `handlers`, `duration_unit` | `ready`, or `fatal` and exit |
| `enqueue` | `id`, `queue`, `task`, `payload`, `options`, `transaction` | `enqueued` or `rejected`, with the same `id` |
| `cancel` | `id`, `task_id` | `cancel_result` with the same `id` |
| `send` | `id`, `target`, `topic`, `payload` | `sent` or `rejected`, with the same `id` |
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
| `wake_ups` | E07 (T26), present only when true: run the SDK's listener for wake-up notifications (contract, "Notifications (E07)", the listener) on a session of its own through the same `database_url`, with `poll_ms` the safety poll; absent, poll only. A runner whose SDK has no listener doesn't ship the `wake_ups` API (`runners.json`) and never gets such a scenario; nor does any runner in a run behind a transaction pooler, where a listener's session can't be kept (core contract, "Poll-only mode"), so `database_url` never goes through a pooler when `wake_ups` is true (only through the suite's own proxies) |

`handlers` maps each task name to its instruction list (scenario-format.md, "Handlers"); a name ending `@<version>` (`job@2`) is that handler version of the task (E11), registered beside version 1, and a task claimed at that version runs it. `duration_unit` (`ms` or `s`) is the unit of the SDK duration API the scenario is written for (scenario-format.md, "Durations"): an SDK runner plays only scenarios of the unit its `runners.json` entry declares, and may ignore the field; the reference runner, which has no SDK, emulates it (a fraction of a millisecond refused under `ms`, rounded up to whole milliseconds under `s`). Answer `{"event": "ready", "runner": "<name>", "protocol": 1, "supports": ["step", "sleep", ...]}` once the worker is polling. `supports` lists the instruction kinds the runner maps, and the APIs beyond the core its SDK ships (a scenario's `needs`, such as `agents`; the same as its `runners.json` `ships`); the suite fails a scenario that uses an instruction or needs an API the runner doesn't report. A scenario needing an API the runner's `runners.json` entry doesn't ship is never sent to it (outside its suite, scenario-format.md, `needs`).

**`enqueue`** goes through the SDK's producer API. `payload` and `options` are in the tagged value encoding (scenario-format.md, "Values"); option names are the contract's (`delay_ms`, `run_at`, `priority`, `max_attempts`, `retry`, `idempotency_key`, `headers`, `deadlines`), each mapped to the SDK's own way of saying it. Answer `{"event": "enqueued", "id", "task_id", "created"}`, or `{"event": "rejected", "id", "error": "value_profile", "message"}` when the SDK or the engine refused the value (SQLSTATE class 22, or the SDK's own value-profile error), or `{"event": "rejected", "id", "error": "version_drained", "message"}` when the engine refused it for a drained `(queue, task, version)` (E11, RP004, the SDK's drained error, never retried). `options.handler_version` enqueues that version, through the SDK's API for it (Python: that version's task handle).

With **`transaction`** (`commit` or `rollback`), the runner plays an application that owns a transaction: it opens one on a connection of its own, hands it to the SDK's producer API (Python: the caller's connection; TypeScript: the caller's client), makes the call, then commits or rolls back itself, and answers with the task id the call returned. The SDK neither commits nor retries inside a caller's transaction (contract section 6, item 17).

**`cancel`** goes through the SDK's producer API: `{"event": "cancel_result", "id", "status"}` with the engine's status.

**`send`** (E06) goes through the SDK's producer send: `target` is `{"task_id"}` or `{"queue", "idempotency_key"}`, `payload` is tagged. Answer `{"event": "sent", "id", "task_id", "delivery"}` with the delivery the engine answered (`delivered`, `queued`, `finished`, `not_found`), or `{"event": "rejected", "id", "error": "task_bound", "bound": "messages", "message"}` when the target is at its bound (RP003; the contract's SDK rules 8 and 12).

**`stop`** is a graceful shutdown (contract section 6, step 8): stop claiming, give running handlers `shutdown_grace_ms`, release what is still running, close the connections, answer `{"event": "stopped", "id"}` and exit 0.

## Events (runner → suite)

| Event | Fields | When |
|---|---|---|
| `ready` | `runner`, `protocol`, `supports` | after `start` |
| `kill_point` | `id`, `point`, `task_id`, `attempt`, `op`, `name` | at every kill point; then wait for `continue` |
| `effect` | `task_id`, `attempt`, `op`, `name` | a step's body ran: the stand-in for an external side effect |
| `op_rejected` | `task_id`, `attempt`, `op`, `error`, `message`, `bound` | an instruction marked `rejected` was refused, as it should be; `bound` (`children` or `messages`) for `task_bound`; `version_drained` for a spawn or continue_as_new of a drained version (E11) |
| `op_accepted` | `task_id`, `attempt`, `op` | an instruction marked `rejected` was accepted: a conformance failure |
| `caught` | `task_id`, `attempt`, `op`, `name`, `error` | a `caught` step's failure reached the handler's catch, live or replayed: `error` is what the application received, `{"type", "message", "retryable", "original_type"}`, in the scenario's terms (the class's error type, the SDK's shared type for its own errors such as `step_timeout`, `StepError` with the original's type for a failure the SDK couldn't rebuild), and whether the SDK retries the task for it (review B4) |
| `handler_done` | `task_id`, `attempt`, `outcome` | an attempt ended: the runner sends nothing more for it |
| `log` | `level`, `message`, `fields` | the SDK logged a record: its level, its message as formatted, and every structured field it carries (TypeScript: the logger's `fields`; Python: the `LogRecord`'s `args`, its extra attributes and its exception), as JSON |
| `enqueued`, `rejected`, `cancel_result`, `stopped` | `id`, ... | answers to commands |
| `fatal` | `message` | the runner can't go on |

An SDK runner reports **every record its SDK logs** as a `log` event, at every level, from the logger the SDK writes to, before anything formats it away (review B1): the suite's log audit reads them all (normalization.md, "The safety audit"). A field JSON can't hold goes as text: a big integer as its digits, an error as its type, message and stack. Its own lines go to stderr as before.

`attempt` is the claim's epoch. `op` is the instruction's index in its handler's list (from 0), not the durable sequence number. `handler_done`'s `outcome` is one of `completed`, `failed`, `suspended` (a sleep or an E06 wait), `lease_lost`, `cancelled`, `released`, `quarantined`, `continued` (`continue_as_new`) and `aborted` (the runner itself failed).

Report `handler_done` exactly once for **every attempt a claim hands the runner**, a task given back without running included (`released`), and only once every call of the attempt has been answered or abandoned (the observer's `attempt_ended`). The suite relies on it: when a script is over, it waits until each live runner has reported `handler_done` for every attempt it started, then stops the runner and waits for it to exit, and only then reads the record (review N1; scenario-format.md, "Script"). An attempt with no `handler_done` fails the scenario, and so does a call the runner sends for an attempt after the answer that ended it, or after it reported the attempt's `handler_done` (renewals excepted; review 3 N2: the suite keeps a runner up 1.5 s past its last `handler_done`, but a call made after the runner exits is never seen, so report `handler_done` only when nothing more can be sent).

## Connections

A runner reaches the test database only through `database_url`, which leads through the suite's recording proxy (normalization.md, "Traces"). Any client library works: simple or extended protocol, pipelined or not, named or unnamed statements and portals, text or binary formats, connection pools. The proxy keeps every connection on the suite's virtual clock by sending `set ripresa.fake_now` between transactions, only on a connection that is idle (no transaction, no open extended-protocol cycle, nothing unanswered), and swallows the reply. A script's clock step returns once every connection is on the new time: each idle connection has confirmed it, and each busy one takes it the moment it is idle, before anything it sends next (review F3); a statement the server is still running when the clock moves is waited for first (up to 3 s), so nothing running on the old time sees what the script does next. It refuses what it can't record faithfully, and the scenario then fails with `the runner sent traffic the recording proxy can't record`:

- `COPY`, either way: `COPY ... FROM STDIN` is failed on the runner's behalf (its client sees SQLSTATE `57014`, and nothing is written); `COPY ... TO STDOUT`, which may already have run, closes the connection.
- the `FunctionCall` message (the fast-path interface);
- a binary-format value of a type the proxy doesn't decode exactly, or whose type the client never named (a binary parameter of a statement parsed with type 0 and never described);
- two-phase commit (`PREPARE TRANSACTION`).

## Sequence numbers and refused operations

The SDK numbers durable operations itself, in program order, and **validates an operation's arguments before the operation takes its number**: durations, absolute times, names, anything the value profile bounds, checked exactly as the engine would check them. An operation refused for its arguments takes no number, so the next operation gets the number it would have had, and a replay meets every operation at the same number. The runner reports the refusal as `op_rejected` when the instruction says `rejected`; otherwise the handler sees the SDK's `value_profile` error.

An engine refusal with an SQLSTATE of a durable call that took its number, on a session that goes on (`RP003` at a per-task bound, E06's SDK rule 8), follows contract section 6, item 19 (b): the error reaches the handler, and the attempt takes no further number. Every later durable call of the attempt, of any kind, fails at once with the SDK's error, running nothing; a `step` marked `caught` catches that failure and goes on. The handler can still return or raise, and `continue_as_new`, which takes no number, is still made (`waits/no-seq-after-refused-spawn`). The bound an `RP003` reports is the one its CONSTRAINT field names, never one guessed from the call's kind or the message; none named, none reported.

Every idempotency key a runner's SDK hands out for a durable call follows item 20: `<task_id>:<seq>:<name>` in the task's first run, `<task_id>:r<run>:<seq>:<name>` from its second, `run` being the claim's (`on_runs` in scenario-format.md tells runs apart). No instruction asks for a key yet, so the SQL reference runner hands out none.

An engine refusal (SQLSTATE class 22, or `22P02` and the other input codes of contract section 1) of an operation that already took its number leaves a gap no replay can reproduce. That is a bug in the SDK's validation, not a value-profile error to recover from: the SQL runner aborts the handler (`aborted`). A value the operation produces rather than takes, such as a step's result, can't be checked before numbering; the profile refusing it fails the task as non-retryable with `value_profile` (normalization.md, rule 3).

Instants handed to an SDK's typed API (a sleep's `until`, the enqueue option `run_at`) have at most millisecond precision; timestamps inside JSON values (`$timestamp`) carry microseconds, and the SDK's value type must keep all six digits. Durations are integer milliseconds on the wire. NaN, the infinities, negatives and fractions are refused; an absent option, or JSON `null`, means no deadline. A scenario's `*_ms` goes to the SDK's millisecond API, which must refuse a fraction; an SDK API in other units rounds up to whole milliseconds instead.

## Kill points

A runner reports each kill point it passes and **blocks that handler until the suite answers `continue` with the kill point's `id`**. Other work (renewals, claims, other handlers) goes on meanwhile. The suite answers at once unless a scenario waits for that point; then it holds the runner there, kills it, pauses it, cuts its network or moves the clock, and only then continues it (if it's still alive). That is how a kill lands exactly between, say, a step's effect and its checkpoint.

A hold at a point the SDK testing observer reports before the attempt's last call (`after_claim`, `after_checkpoint`, `before_sleep`, `before_complete`, `before_fail`) also ends without `continue` once the attempt's signal aborts: its lease lost, its cancellation reaching the worker, the worker stopping ("The SDK testing observer" below). Every runner does so, the reference runner and the stand-ins included (round 10, item 2): the handler goes on with its stop handling at once, and a `continue` for that hold later changes nothing. A scenario therefore can't rely on a hold outliving a cancellation or a lost lease the worker has heard of; it holds the call that would tell the worker instead (`hold_call` on `renew`). The step body's own points (`before_step`, `after_effect`) are the application's code and hold until `continue`, as do `keep_going` and the `after_` points of the calls that end an attempt (`after_sleep`, `after_complete`, `after_fail`), which leave the SDK nothing to stop.

| Point | Where | `op`, `name` |
|---|---|---|
| `after_claim` | the claim returned the task; nothing loaded yet | none |
| `before_step` | a step's body is about to run (not on replay) | the step (in a `group`: the group's `op` and the step's `name`) |
| `after_effect` | the body ran and its `effect` was reported; no checkpoint yet | the step |
| `after_checkpoint` | the step's checkpoint is stored (or a caught failure's, before the next operation); a transactional step's (E08) once its transaction has committed: after the `COMMIT` was answered, or, when it got no answer, once the probe found it committed, never inside the open transaction | the step |
| `before_sleep`, `after_sleep` | around the `sleep` call | the sleep |
| `before_complete`, `after_complete` | around `complete` | the `complete` instruction, or the list's length |
| `before_fail`, `after_fail` | around `fail` | the failing instruction, when there is one |
| `keep_going` | a `keep_going` handler reached its instruction: it holds here, ignoring every stop, until the suite continues it (review B3). The handler's own code reports it, like `before_step` | the instruction |

Rules: report `effect` before `after_effect`, so an effect is never lost with a killed process; report nothing for replayed operations, including a replayed sleep that calls `sleep` again because its wake time hasn't come; after a kill point, check whether the handler was stopped meanwhile (a lost lease, a cancellation) before doing anything else. `after_*` points that follow a call ending the lease (`after_sleep`, `after_complete`, `after_fail`) are reported once that call returned.

## Stuck handlers, late claims, cancelled calls and escaped work

Four rules of contract section 6 have scenarios of their own (round 10), each through an instruction field a runner maps onto the SDK's API (scenario-format.md, `step`) or a script action:

- **A stuck handler** (`stuck`, item 8): the runner's step body never returns and ignores every abort, so once the SDK has aborted the attempt (its lease lost, its cancellation) it must end the process with status 70 at the local lease deadline; the script waits for that exit (`await_exit`). The SQL reference runner, which runs no user code and otherwise stops a handler as soon as it is aborted, exits with 70 at the local lease deadline while such a body runs in an aborted attempt.
- **A late claim reply** (item 5): a claim whose reply arrives with less than half the lease left, measured on the runner's own clock from when the claim was sent, is dropped without running the task and without releasing it; its lease runs out and `tick` recovers the task. The attempt's `handler_done` says `lease_lost`. A script makes the reply late with `hold_call` on `claim`, `wait_real_time` past half the lease, and `release_call`. An SDK whose client-side call timeout is shorter than half the lease (TypeScript's: contract section 6, item 2 allows a third) gives up on such a claim and claims again, and can't be made to see a late reply this way: the scenario is pending for it.
- **The handler's own cancellation** (`handler_timeout_ms`, item 19(c)): the runner cancels the durable call from the handler's own code (Python: `asyncio.timeout` around it) and catches the cancellation; every later durable call of the attempt must then fail at once, without running and without a sequence number. The reference runner does the same with a timer of its own. An SDK whose handlers can't cancel a durable call has the scenario pending.
- **Escaped work** (`"awaited": false`, item 8): the runner starts the step without awaiting it, waits until the body has started (its `effect`), and goes on; the SDK must abort the body when the handler settles, and wait for it to settle before it writes the outcome. The runner keeps the step's promise or task from failing unobserved. With `hangs`, the escaped body reports `after_effect` once aborted, and settles only when the suite continues it, whatever further aborts come meanwhile (Python's SDK cancels its task again every 100 ms; the runner's hold is untracked, `ripresa.untracked()`, so only the body sees them): a script holds it there to see that nothing ends the attempt while it runs.

## The SDK testing observer

A runner for an SDK reports kill points from an optional observer the SDK offers its users for testing (coordinator's decision on review F7). The step body is the runner's own code, so `before_step`, `effect` and `after_effect` come from inside it; every other point comes from the observer. Wrapping the handler can't stand in for it: an SDK flushes caught failures, checks unread history, completes and fails after the handler returned, out of a wrapper's sight.

```
boundary(point, info, signal) -> awaitable
```

- **Optional, free when absent.** Set on the worker (Python and TypeScript alike, in their own idiom). With no observer, the SDK awaits nothing and allocates nothing for it.
- **Awaited where it is called,** on the attempt's own path only: renewal, claiming, `tick` and other handlers never wait for it. A slow observer delays its own attempt and nothing else, so it can let the lease expire, which is the point of a kill-point hold.
- **`signal` aborts** when the attempt's lease is lost (a renewal said `lost`, a call answered `lease_lost`, or the local deadline passed), when the task's cancellation reaches the worker, and when the worker stops. The observer then returns or raises at once, and the SDK carries on with its stop handling (acknowledge, release, or nothing after a lost lease), never with the operation that came next.
- **`info`** carries `task_id`, `epoch`, and where they apply `seq`, `kind`, `name`, `replayed` (true for a replayed operation that still calls the engine, such as a sleep before its wake time) and `outcome`. Never a payload, a value, a result, an error's content or a lease token.
- **Errors from the observer** are the test's, not the task's: the SDK logs them and treats the attempt as if the signal had aborted it.

The points, in the order an attempt passes them; each says what has committed when it is reached:

| Point | When | Committed |
|---|---|---|
| `worker_ready` | once per worker, after `register_worker`, before the first claim; `info` has no task | the registration |
| `after_claim` | the claim returned the task, before its checkpoints are read | the claim: a new epoch and lease |
| `after_checkpoint` | each `put_checkpoint` answered `stored` or `exists`: a step's value, or a caught failure flushed before the next operation or completion; a transactional step's `transaction_checkpoint` once its transaction's `COMMIT` is answered (or a probe after a lost answer finds it committed: once), a caught failure's standalone one when it answers | that checkpoint |
| `before_sleep`, `after_sleep` | around the `sleep` call; `after_sleep` once it answered, with `outcome` (`suspended`, `cancelled`, `quarantined`, `elapsed`) | after: the sleep's checkpoint and the task's new state |
| `before_complete`, `after_complete` | before: the handler returned, caught failures are flushed, unread history is checked, the result is encoded; after: `complete` answered | after: the task's result |
| `before_fail`, `after_fail` | the same around `fail`, the error already sanitized and encoded | after: the failure and its retry decision |
| `attempt_ended` | last, once per attempt, whatever ended it, with `outcome` (`completed`, `failed`, `suspended`, `lease_lost`, `cancelled`, `released`, `quarantined`, `aborted`) | every call of the attempt has been answered or abandoned; the SDK sends nothing more for it |

A runner maps these onto the kill points above, `attempt_ended` onto `handler_done`, and reports nothing for points with `replayed: true`.

Neither SDK offers the observer yet (the coordinator's decision has the SDKs implement it). Until the TypeScript SDK does, its runner stands in for it from outside the SDK (`e2e/workers/typescript/conformance-observer.ts`): it wraps the `query` method of the SDK's own node-postgres `Client`, in the runner's process, so it sees each `ripresa_v1` call the SDK makes on its main thread with its arguments and its answer. It holds a call before it is sent for the `before_*` points and its answer before the SDK reads it for the `after_*` ones; `after_claim` is held before the first call of the attempt or its handler's start, whichever comes first, so the claim's other tasks and the renewals go on; `attempt_ended` is the answer that ended the attempt, or the SDK's log line when it gave the attempt up without a call (a lost lease it noticed itself, a claim dropped unrun). Its holds before the attempt's last call end as the observer's do, with the SDK's own AbortSignal for the attempt (its run's, read when the attempt loads its history); a held call then goes out at once, since the stand-in can't take back a call the SDK has made, which an SDK with the observer wouldn't make. The Python runner's stand-in for an SDK without `boundary()` (`e2e/workers/python/conformance_observer.py`) ends them with the SDK's lease for the attempt. The stand-in goes when the SDK has the observer.

## Versioning

`start.protocol` is the protocol version, now 1. A runner that gets another version answers `fatal`. New commands, events and fields may be added within version 1; runners ignore what they don't know.
