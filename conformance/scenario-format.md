# The scenario format, version 1

A scenario is a JSON file, `scenarios/<area>/<name>.json`, checked against [`schema/scenario.schema.json`](schema/scenario.schema.json). It says what to enqueue, what each handler does, what the suite does meanwhile (faults included) and what must come out. Runners never see the file: the suite sends them the handlers and the commands (runner-protocol.md).

```json
{
  "$schema": "../../schema/scenario.schema.json",
  "format": 1,
  "id": "recovery/kill-after-effect",
  "title": "killed after a step's effect, before its checkpoint: the effect happens again, the checkpoint once",
  "guarantees": ["recovery", "T9", "T11", "T21"],
  "queues": { "q": { "default_retry": { "kind": "fixed", "delay_ms": 1000 } } },
  "handlers": { "job": [
    { "op": "step", "name": "reserve", "returns": { "seat": "12A" } },
    { "op": "step", "name": "charge", "returns": 4200 },
    { "op": "complete", "result": { "booked": true } } ] },
  "tasks": { "t1": { "queue": "q", "task": "job", "payload": { "order": 42 } } },
  "script": [
    { "do": "start", "runner": "A" },
    { "do": "enqueue", "task": "t1" },
    { "do": "await_kill_point", "runner": "A", "task": "t1", "point": "after_effect", "op": 1, "attempt": 1 },
    { "do": "kill", "runner": "A" },
    { "do": "advance_clock", "ms": 30001 }, { "do": "tick" },
    { "do": "advance_clock", "ms": 600000 }, { "do": "tick" },
    { "do": "start", "runner": "B" },
    { "do": "await_state", "task": "t1", "state": "succeeded" } ],
  "expect": { "t1": { "state": "succeeded", "attempts": ["lost", "succeeded"], "effects": { "reserve": 1, "charge": 2 } } },
  "compare": { "ignore": { "failures": "the recovery budget (STATUS, revised OI-14)" } }
}
```

## Top level

| Field | Meaning |
|---|---|
| `format` | 1 |
| `id` | the file's path under `scenarios/` without `.json`; also names the golden |
| `title`, `description` | what the scenario shows, in a sentence |
| `guarantees` | traceability rows (`T1`…`T28`, the numbers of `docs/spec/traceability.md`) and topics (`codec`, `timeouts`, `retries`, `cancellation`, `shutdown`, `recovery`, `clock`) it exercises; `coverage.md` must agree |
| `error_types` | every error type the handlers raise. A runner maps each to a native error class whose serialized type is that name (a Python exception class, a JavaScript `Error` with that `name`) |
| `pending` | `{"waits_for", "reason"}`: the behaviour is decided but not built yet. The scenario is checked, listed, never run, and has no golden |
| `requires` | features beyond the core instructions (reserved for later slices) |
| `clock` | the virtual database clock at the start, default `2030-01-01T00:00:00.000Z` |
| `queues` | queues the suite creates first, with `put_queue` options; `max_task_messages` and `max_task_children`, E06's per-task bounds, the suite sets on the queue's row itself until `put_queue` takes them |
| `worker` | worker options (runner-protocol.md, `start`); default: the tasks' queues, concurrency 1, lease 30 s, poll 20 ms, no shutdown grace |
| `handlers` | instruction lists by task name |
| `tasks` | tasks by alias (`t1`, `t-nan`): `queue`, `task`, `payload`, `options` (the contract's enqueue options). A child a handler spawns is `<parent alias>/<spawn name>` (`t1/c1`, `t1/child/grandchild`), which the script and `expect` can name like any task |
| `script` | what the suite does, in order |
| `expect` | hand-written expectations by alias, checked on every run as well as the golden |
| `compare.ignore` | history fields left out of the golden (`failures`, `transitions`, `attempts`, `trace`), each with the reason, usually a pending decision |

## Values

Payloads, results, step values and options use a **tagged encoding**, so a scenario can say what plain JSON can't:

| Written | Means |
|---|---|
| plain JSON | itself. Plain numbers must be exact as doubles, so every language reads them alike |
| `{"$int": "9007199254740993"}` | an integer with exactly these digits (the SDK's big integer type) |
| `{"$float": "NaN"}`, `"Infinity"`, `"-Infinity"`, `"1e400"`, `"9007199254740991.5"` | a floating-point value, written in decimal or as a special value |
| `{"$timestamp": "2030-01-01T02:00:00.123456+02:00"}` | the SDK's timezone-aware timestamp type for values, written with Z or an offset and up to six fractional digits: timestamps inside JSON values carry microseconds (coordinator's decision), so the SDK's value type must hold them exactly. Codecs write it as `ripresa.iso()` does: UTC, six fractional digits, Z (`"2030-01-01T00:00:00.123456Z"`); it reads back as that string |
| `{"$absent": true}` | as an object member: no such member (JavaScript `undefined`, a missing dict key) |
| `{"$object": {...}}` | an object taken literally, for keys that start with `$` |
| `{"$repeat": {"text": "ab", "times": 3}}` | the string `"ababab"`: a long string written short. The suite expands it when it loads the scenario, so a runner gets the plain string and never sees the tag; goldens summarize strings longer than 4,096 characters (normalization.md) |

A runner turns each into its language's native value and hands that to the SDK, which encodes it as it would for a user. Values the value profile excludes must come back as `rejected`.

## The leak marker

The SDK's own diagnostics (`nondeterminism`, `undecodable_checkpoint`, `value_profile`, `step_timeout`, `unknown_task`) carry operation metadata, never a value (normalization.md, the safety audit). A diagnostic's text can't be told from a quoted value when the value is a number or a short string like `"done"`, so a scenario makes every value a diagnostic could quote recognizable instead: **a scenario whose `expect` names one of those diagnostics (a task's `error`, or a checkpointed step error) seeds the marker `s3cr3t` into every value its handlers return, each step's `returns` and each `complete`'s `result`, and into every value it writes with `corrupt` (a `delete_wait_result` writes none).** A value the profile refuses carries it beside what makes it refused (`{"n": {"$int": "-9007199254740992"}, "note": "s3cr3t-fetch"}`), and a long string through `$repeat`'s text. No scenario puts the marker in an operation's name or an error's message, which a diagnostic may carry or repeat. The audit then fails any diagnostic that holds the marker, whether the value came through a checkpoint the runner wrote, a stored row it read, or a value the profile refused; `coverage.e2e.ts` checks the rule.

The SDK's logs are held to the same rule in every scenario (review B1; normalization.md, "The safety audit"): no record may hold the marker, or a value the scenario hands the SDK that can be told from metadata (a string of 12 characters or more, an object or array), or any scalar of those values by its name and value (round 8's B1: `{payload_order: 42}` or `order=42` for a payload's `"order": 42`). A number or a short string alone can't be told from metadata (an attempt, a sequence number, a delay), so a general scenario's scalars are found by name and value, and the scenarios that exist for this rule hand the SDK sentinels only, found by their values alone: `codec/values-stay-out-of-logs`, `transactions/values-stay-out-of-logs` and `waits/values-stay-out-of-logs` seed the marker into every string and the marker's digits, `424242`, into every number an SDK handles (no `true`, `false` or `null`): the payload, step values, a caught failure's checkpoint, a transactional step's writes and return (live, through the probe that finds a lost COMMIT committed, and on replay), results, messages sent and received, a child's payload and result, a new run's payload, and every duration a handler hands a durable call (a sleep's and a new run's delay, a receive's and a wait's timeout), whose digits hold the marker's in milliseconds and in seconds, the unit of Python's API (round 10's B1). Each item a sentinel duration schedules has a decoy task due before it while it is scheduled, so the time until `tick`'s next item, which an SDK may log (TypeScript's idle line does), is never a sentinel. `coverage.e2e.ts` checks the sentinels, and that the three scenarios together hand one through every channel of the format, each field that carries a value to the SDK (`CHANNELS` there; a field that carries one but is no channel, such as the enqueue options or a step's local timeout, says why in `NOT_CHANNELS`), to every runner that plays a scenario using the channel. A handler error's message may be logged (contract section 6, item 18), so error messages carry a seed of their own, `err0r-s33d`, never the marker.

## Handlers

A handler is a list of instructions run in order; a runner maps each onto the SDK's API. Running off the end completes with `null`.

| `op` | Fields | What the handler does |
|---|---|---|
| `step` | `name`, `returns`, `raises`, `timeout_ms`, `hangs`, `caught`, `key`, `stuck`, `handler_timeout_ms`, `awaited`, `on_attempts` | a durable step: its body reports an `effect`, then returns `returns`, or raises `raises.error` (`retryable`, default true) on the attempts in `raises.on_attempts` (all when absent). With `hangs` (true, or a list of attempts) the body never returns by itself: it ends when the step is aborted. `timeout_ms` is the step's local timeout, on the worker's own clock, mapped to the SDK's step timeout: a body still running then is aborted and the step fails with the SDK's `step_timeout`, retryable like any failure. With `caught`, the handler catches the error and goes on: `true`, or what the catch must receive, `{"type", "message", "retryable", "original_type"}` (review B4): the language-neutral type (the scenario's error type, the SDK's shared type such as `step_timeout`, or `StepError`), the message where the scenario chose it, whether the SDK would retry the task for it, and a `StepError`'s original type; the runner reports what each catch received, live and on every replay (runner-protocol.md, `caught`), and the suite compares it with the declaration and keeps it in the history's `caught` list. With `raises.rebuildable: false` the body raises the error from a class the SDK can't rebuild on replay (Python: one it can't import; TypeScript: one not registered with `registerError`): it reaches the handler as the SDK's `StepError`, with the original's type and message, on the first run and on replays alike (STATUS, "Step failures replay exactly"). With `on_attempts`, the step exists only on those attempts: a nondeterministic handler, for replay scenarios. Round 10's three, each for a rule of contract section 6: with `stuck` (true, or a list of attempts) the body never returns and ignores its abort, so once the SDK has aborted it (a lost lease, a cancellation) it still runs at the local lease deadline, and the SDK must end the process with status 70 (item 8; the reference runner exits so too, for this body only); with `handler_timeout_ms` the handler cancels the call itself once it has run that long on the worker's own clock (Python: `asyncio.timeout` around `ctx.step`), catches the cancellation and goes on, and the attempt then takes no further sequence number, so its next durable call fails at once without running (item 19(c); pending for an SDK whose handler can't cancel a durable call); with `"awaited": false` the handler starts the step without awaiting it (escaped work), goes on once the body has started, and the SDK must abort the body when the handler settles and wait for it before it writes the outcome (items 8 and 9: abandoned work), the step recording nothing; with `hangs` too, the body reports `after_effect` once aborted and settles only when the suite continues it (runner-protocol.md, "Escaped work") |
| `group` | `steps`: two or more `step` instructions (`name`, `returns`, `raises`, `timeout_ms`, `hangs`) | run the steps at once, as `Promise.all` or `asyncio.gather` over durable steps. Each takes its sequence number when the group calls it, in list order, before any of them runs (contract section 6, item 11); the bodies may finish in any order, and a script holds them at kill points to choose one. The group waits for every step; then, if any raised, the handler raises the first failing step's error in list order. Kill points and effects of a member carry the group's `op` and the member's `name` |
| `sleep` | `name`, `delay_ms` or `until`, `rejected` | a durable sleep. With `"rejected": "value_profile"` the SDK must refuse the duration or time; the handler catches that and goes on, and the refused operation takes no sequence number |
| `complete` | `result`, or `echo`: `"payload"` or `"steps"` | return `result`; or the payload as the handler received it; or an object of every step's value by name, as returned live or replayed |
| `fail` | `error`, `retryable`, `on_attempts` | raise `error` outside any step, on those attempts (all when absent; otherwise go on) |
| `block` | `on_attempts` | wait until the worker stops the handler: a cancellation, a lost lease, shutdown |
| `keep_going` | `name` (default `late`), `then`, `child`, `ends` (`complete`, the default, or `fail`), `result`, `error`, `on_attempts` | an adversarial handler (review B3): it ignores cancellation, the abort signal and every error the SDK raises, holds at the `keep_going` kill point until the suite continues it, then makes each durable call `then` lists (`step`, `sleep`, `spawn`, `send`, `receive`, `wait`, `continue_as_new`; a `send` and a `wait` go to the spawn named `child`), catching and ignoring whatever comes back, and returns `result` or raises `error`. Scenarios continue it more than 1 s after the SDK was told its lease is lost (`await_told`), so the SDK alone must refuse every call: no step body runs, no seq is taken, no outcome is reported, and no lease-owned call reaches the wire. The runner checks nothing on the SDK's behalf here: no abort check in the step body, no lease check before a call. `block` is for scenarios about cooperative stopping |
| `spawn` | `name` (default the task's name), `task`, `payload`, `options` (enqueue's, plus `queue`), `rejected`, `bound`, `on_attempts` | a child workflow (E06): its value is the child's handle, `{"task_id", "created"}`; later instructions name the child by the spawn's name |
| `send` | `name` (default the topic), `to` (`"parent"`, `{"child": "<spawn name>"}` or `{"queue", "idempotency_key"}`), `topic`, `payload`, `rejected`, `bound`, `on_attempts` | a workflow's durable send: its value is `{"task_id", "delivery"}` |
| `receive` | `name` (default the topic), `topic`, `timeout_ms`, `on_attempts` | wait for a message: its value is the outcome, `{"outcome": "value", "value": <payload>}` or `{"outcome": "timeout"}`; a wait that suspends ends the attempt, and the next one replays it |
| `wait` | `name` (default `wait`), `children` (spawn names), `mode` (`all`, the default, or `first`), `timeout_ms`, `cancel_on_timeout`, `on_attempts` | a child wait: its value is `{"outcome": "value", "children": [...]}` (`all`, in the order given) or `{"outcome": "value", "index": i, "child": {...}}` (`first`), each child `{"state": "succeeded", "result"}` or `{"state", "error"}` with the error's `type` and `message`; or `{"outcome": "timeout"}` |
| `continue_as_new` | `payload`, `delay_ms`, `on_attempts` | end the run and start a fresh history with the new payload (the attempt's handler_done is `continued`) |
| `transaction` | `name`, `writes`, `returns`, `raises`, `hangs`, `caught`, `on_attempts` | E08's transactional step (contract, "Transactional steps (E08)"), mapped to the SDK's (`ctx.transaction` in Python): its function, the step's own SQL, writes `writes` as a row of `conformance.ledger` (`task_id`, `name`, `epoch`, `value`) on the step's connection, then returns `returns`, or raises `raises.error`, or with `hangs` waits until the step is aborted; the row and the step's checkpoint commit together or not at all. Kill points as a step's: `before_step`, `effect`, `after_effect` from the function, `after_checkpoint` once committed. The history lists the committed rows (`ledger`) |
| `patch` | reserved | E11 defines it |

E06's instructions follow the contract's "SDK rules" of "Waits, mailboxes and child workflows (E06)" (`spawn`, `send`, `receive` and a child wait each take the next sequence number; `continue_as_new` takes none). With `"rejected": "task_bound"` and `bound` (`children` or `messages`), a `spawn` or `send` must meet RP003, the SDK's bound error: the runner reports it as `op_rejected` with the bound, the handler catches it and goes on, and, as the call took its sequence number and left no record (rule 9), takes no further one. A value `echo: "steps"` returns includes these instructions' values by name.

Attempts are claim numbers, that is epochs. Runs are the claim's `run`: 1, then one more after each `continue_as_new`, kept by retries, lost leases and `resume` (contract section 6, item 20). Every instruction that takes `on_attempts` also takes `on_runs`, the runs in which it exists (a handler that continues as new in its first run only says `"on_runs": [1]`, whatever attempt that run reaches); with both, it exists where both say so. The SDK assigns durable sequence numbers itself; scenarios never name them. An operation refused for its arguments takes no number (runner-protocol.md, "Sequence numbers and refused operations").

Durations (`delay_ms`, and the `*_ms` options and deadlines) are milliseconds, mapped onto the SDK's duration API: integers from 0 to 100 years. NaN, the infinities and negatives are refused, and an absent option means no deadline. A fraction of a millisecond depends on the unit the API takes (the coordinator's decision, round 9), which each runner declares in `runners.json` as `duration_unit`: a millisecond API (`ms`, TypeScript's) refuses it; a seconds API (`s`, Python's) rounds it up to whole milliseconds on the wire. A scenario where a fraction decides the outcome says which API it is for with `"duration_unit": "ms"` or `"s"`, and only the runners declaring that unit play it (it isn't pending for the others: it doesn't apply to their API), with the reference runner, which emulates both, told the unit in its `start` command: `timeouts/fractional-milliseconds` and `timeouts/fractional-milliseconds-rounded-up` are the pair. Every other scenario uses whole milliseconds.

Typed API arguments are milliseconds too (coordinator's decision): an instant a scenario hands to an SDK's typed API, a sleep's `until` or the enqueue option `run_at`, has at most three fractional digits, so the SDK's own timestamp type (a JavaScript `Date`, a Python `datetime`) holds it exactly; the loader refuses a valid instant with more. Only timestamps inside JSON values carry microseconds.

## Script

| `do` | Fields | What the suite does |
|---|---|---|
| `start` | `runner` (`A`, `B`…), `worker` | start a runner process behind its own fault proxy, wait for `ready` |
| `stop` | `runner` | graceful shutdown; waits for the process to exit |
| `kill`, `pause`, `resume` | `runner` | SIGKILL, SIGSTOP, SIGCONT to the runner's process group |
| `network` | `runner`, `mode`: `pass`, `blackhole`, `reset` | switch the runner's fault proxy |
| `lose_reply` | `runner`, `call` | the next such call from the runner runs and commits, but its reply never arrives: the connection dies instead. `"call": "COMMIT"` loses a transactional step's own `COMMIT` (E08, rule 5) |
| `hold_call` | `runner`, `call`, `wait`, `every`, `timeout_ms` | the recording proxy holds the runner's next such call, unsent, with everything after it on that connection; waits until the call arrives, unless `wait` is false. A deterministic gate on calls a runner makes on its own schedule, such as `renew`. With `every`, the first such call on each of the runner's other connections is held too, until `release_call`: a call that hangs keeps hanging when an SDK gives up on its connection and sends it again on a new one |
| `release_call` | `runner`, `call`, `timeout_ms` | send the held calls on, and disarm the holds; with `call`, only those of that function, the others staying held (round 10: a renewal released while the `acknowledge_cancel` it provokes stays held), and wait until the calls sent on have been answered, so the next clock step can't come while one still runs on the old time |
| `await_exit` | `runner`, `code`, `timeout_ms` | wait until the runner's process exits by itself, with exit status `code` (round 10: 70, a stuck handler at its local lease deadline); the runner is gone, and the script's end neither waits for its `handler_done` nor stops it |
| `wait_real_time` | `ms` | wait `ms` milliseconds on the suite's own clock while the database clock stands still, for what a runner measures on its own clock (round 10: a claim reply held past half the lease, between `hold_call` and `release_call`) |
| `await_told` | `runner`, `task`, `attempt`, `after_ms` | wait until the runner was told the attempt's lease is lost (a renewal it sent answered `lost` for that lease, or a call of the attempt answered `lease_lost`, as the recording proxy saw the answer pass), then `after_ms` more on the suite's clock: with 1,200 ms, past TS-4's 1 s grace, from when no call of the attempt may reach the wire at all |
| `lock_task`, `unlock_task` | `task`, `checkpoint` | take the task's row lock in a transaction of the suite's own and write the checkpoint (raw JSON value), as another writer of that seq; `unlock_task` commits. For first-write-wins races |
| `corrupt` | `task`, `payload` or `checkpoint` (`seq`, `kind`, `name`, `value`), or `delete_wait_result` (`seq`, `idx`) | write a value the engine would refuse straight into the task's stored row (raw JSON text), dropping any CHECK constraint that would stop it, in the test's own database only: a malformed stored row for a runner to meet. `delete_wait_result` deletes a resolved child wait's recorded row instead, leaving a set of rows its record doesn't fit (E06's SDK rule 7); it stores no value |
| `enqueue` | `task`, `via` (a runner, default the first; or `suite`), `rollback` (with `suite`), `transaction` (with a runner: `commit` or `rollback`), `expect` | enqueue a task. With `transaction`, the runner makes the call inside a transaction its caller owns, then commits or rolls it back. `expect`: `{"rejected": "value_profile"}`, or `{"created": false, "same_as": "t1"}` |
| `cancel` | `task`, `via`, `expect` (the status) | cancel a task |
| `send` | `task` (or `target`: `{"queue", "idempotency_key"}`), `topic`, `message` (tagged), `via`, `expect` | the producer's send (E06): `expect` is `{"delivery": "queued"}` (the default), another delivery (`delivered`, `finished`, `not_found`), or `{"rejected": "task_bound", "bound": "messages"}` |
| `resume_task` | `task` | an administrator's `resume` |
| `await_kill_point` | `runner`, `point`, `task`, `op`, `name`, `attempt`, `timeout_ms` | wait until the runner reports that kill point, and hold it there (`name` tells a group's steps apart) |
| `continue` | `runner` | let the held kill points go on |
| `await_state` | `task`, `state`, `timeout_ms` | poll until the task is in that state |
| `await_handler` | `runner`, `task`, `attempt`, `outcome`, `timeout_ms` | wait for a `handler_done` event |
| `await_call` | `runner`, `call`, `blocked`, `timeout_ms` | wait for the runner's next such call on the wire to be answered; with `blocked`, until it waits on a lock |
| `advance_clock`, `set_clock` | `ms`, `at` | move the database clock for the suite and every runner connection; returns once every idle runner connection has confirmed the new time (a busy one takes it as soon as it is idle) |
| `tick` | | call `tick` on the suite's session, again until no job reports `more`, none was skipped and nothing is due at the script's time: a job whose lock another session holds (a runner's own tick, or the last tick of a runner just killed) is skipped, and a row another session holds is passed over, so a single call could leave due work undone while the clock never moves again by itself |

Kill points a script waits for are armed from the start, so a runner that gets there before the script does is held anyway. Every wait has a deadline (30 s by default) and a failed step ends the script; the history is still read, so the failure shows what happened.

A script that ends with a task in a terminal state hasn't seen everything its attempt sends: a runner can still be on its way out of the attempt, about to send a second `complete` or a write after its terminal answer (review N1). So when the last step has passed, the suite lets go of everything it held (paused runners are resumed, held calls sent on, held kill points continued, a `lock_task` lock rolled back) and waits, as long as an await, until every live runner has reported `handler_done` for each attempt it started (each task a claim answered it with, and each attempt its events name), and then sent nothing but its polling (claims, renewals and ticks) for 1.5 s, longer than review 3's `complete` sent 1,000 ms after `handler_done` (N2). Then it stops each one gracefully (`stop`, then exit code 0) and only then reads the record, so late calls reach the safety audit, which fails a call for an attempt sent more than 100 ms after the suite read that attempt's `handler_done` (`complete sent for t1@1 1003 ms after the runner reported handler_done for it`). A runner that never reports `handler_done` for an attempt fails the scenario with `runner A never reported handler_done for t1 attempt 1`, and one that doesn't stop cleanly with `didn't stop gracefully at the script's end`. A scenario therefore ends with nothing left for its live runners to claim.

## Time

The database clock is virtual: `ripresa.fake_now`, set on the suite's session and, by the recording proxy, on every runner connection whenever it is idle (no transaction, no open extended-protocol cycle, nothing in flight); a clock step waits until every idle connection has confirmed it, and until every statement the server was still running has finished; one still running 3 s into the step fails it, naming the statement, since it runs on the old time (review 3 N3). Time moves only when the script moves it, so leases never expire, sleeps never end and retries never fall due by themselves: a scenario is deterministic however slow the machine. Real-time behaviour (renewal every `lease_ms / 3`, the local lease deadline) still runs on the runner's own clock; scenarios keep leases long enough that it never decides an outcome, except where a scenario is about it: `cancel/running-acknowledged` waits for a renewal to deliver the cancellation, `fencing/stale-renewal` holds a renewal until its lease is gone, and `fencing/renewal-hangs` waits for the local lease deadline.

## Expectations

`expect` checks, for each alias: `state`, `result`, `payload`, `failures`, `epoch` (exact, in the tagged encoding); `error` (the fields given); `attempts` (the outcomes in order); `checkpoints` (the same count, each matching the fields given); `effects` (how many times each step's body ran); `ledger` (E08: the rows the task's transactional steps committed, the same count, each matching the fields given). Every catch a runner reports for a step whose `caught` declares what it receives is checked against that declaration, in every task, on every attempt. The suite also checks the state predicates (T22, the specification's S1 to S6) on every task: finish time exactly when terminal; no pending cancellation on a `scheduled`, `ready`, `held` or `waiting` task; a lease token, a worker, a lease row and a running attempt at the current epoch exactly when running; an error on every failed or quarantined task; a result only when succeeded; attempts numbered 1..epoch. And it logs every change of an attempt's outcome: each attempt is created `running` and changes once, to how it ended, never again (T12; one transaction's changes count as one).
