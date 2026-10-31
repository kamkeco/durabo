# The conformance suite

Behaviour defined once, and every SDK held to it (epic E14). A **scenario** describes a workflow as data: what to enqueue, what the handlers do, which faults to inject, and what must come out. A **runner** maps scenarios onto one SDK's public API. The suite plays every scenario against every runner, reads what the database recorded (the **history**) and what the runner said to the database on the wire (the **trace**), normalizes both, and compares them with the scenario's **golden**, which every runner shares. Two SDKs pass only by behaving the same, call for call.

| Path | What |
|---|---|
| `scenarios/<area>/<name>.json` | the scenarios ([scenario-format.md](scenario-format.md), [schema](schema/scenario.schema.json)) |
| `goldens/<area>/<name>.json` | each scenario's normalized history and trace |
| `runners.json` | the runners the suite knows |
| [runner-protocol.md](runner-protocol.md) | how the suite drives a runner: JSON lines over stdio |
| [normalization.md](normalization.md) | what histories and traces keep, and why |
| [coverage.md](coverage.md) | which scenarios exercise which guarantee, and what is pending |
| `../e2e/tests/conformance/` | the suite itself (`harness/`), the SQL reference runner (`runners/sql/`), the broken runners (`runners/broken.ts`) and the tests |

## Running it

```sh
scripts/e2e.sh tests/conformance                                    # every scenario, every runner, and the suite's own checks
scripts/e2e.sh --grep "conformance sql: recovery/kill-after-effect" # one scenario on one runner
RIPRESA_CONFORMANCE_UPDATE=1 scripts/e2e.sh tests/conformance       # rewrite the goldens, from the reference runner only
```

Goldens are written only with `RIPRESA_CONFORMANCE_UPDATE=1`, only from the reference runner, and only for runs that met the scenario's hand-written `expect`. A golden puts one transition, attempt, checkpoint, effect or call on each line, so a review reads the diff line by line; a failing comparison prints the same diff.

## Writing a runner for an SDK

A runner is a program that speaks [the runner protocol](runner-protocol.md) and uses **only the SDK's public API**: whatever a user can't do, the runner can't either. The SQL reference runner, `e2e/tests/conformance/runners/sql/runner.ts`, shows the whole job without an SDK in the way: it calls the `ripresa_v1` functions directly, following the contract's SDK steps (`docs/design/core-contract.md`, section 6), and its comments cite the step each part implements. Read it next to this list.

1. **Read commands, write events.** `runners/protocol.ts` is the runner side of the protocol for TypeScript: line framing (U+2028 and U+2029 escaped), `emit()`, and `killPoint()`, which reports a kill point and resolves when the suite answers `continue`. A runner in another language reimplements these few lines.
2. **On `start`, build a worker from the SDK.** Register one handler per entry of `handlers`, give the worker the options (queues, concurrency, lease, poll interval, shutdown grace), point it at `database_url`, and answer `ready` with the instruction kinds you map. The SQL runner's `start()` checks the protocol, registers the worker and starts its claim, tick and renewal loops (steps 1 to 4).
3. **Map each instruction onto the SDK's API.** The handler you register walks the instruction list (`runTask()` in the SQL runner):
   - `step` → the SDK's durable step. The step's body is the only "user code": it emits `effect` and then returns the value or raises the error. Raise errors as instances of a native class named after the error's `type` (the scenario lists them in `error_types`), retryable or not as the SDK lets users say. With `caught`, catch it around the step call, as a user would.
   - `sleep` → the SDK's durable sleep, with a duration or an absolute time. With `rejected`, expect the SDK to refuse it and report `op_rejected`. `delay_ms` and every other `*_ms` go to the SDK's API in milliseconds, which refuses what the wire refuses.
   - `complete` → return the value from the handler (`echo` returns the payload as received, or the steps' values).
   - `fail` → raise from the handler, outside any step. `block` → wait on whatever the SDK gives handlers to learn they must stop.
   - E06: `spawn`, `send`, `receive` and `wait` → the SDK's child workflows, durable send, receive and child wait, and `continue_as_new` → its continue-as-new, following the contract's "SDK rules" (section "Waits, mailboxes and child workflows (E06)"). Keep each spawn's child handle by the spawn's name, for later sends and waits; present a child wait's children as scenario-format.md says; with `"rejected": "task_bound"`, catch the SDK's bound error and report `op_rejected` with its `bound`.
   - Values come in the tagged encoding: turn `{"$int"}`, `{"$float"}`, `{"$timestamp"}` and `{"$absent"}` into the language's own big integers, floats, timestamps and missing members before the SDK sees them, so the SDK's codec is what gets tested.
4. **Report kill points from the SDK's testing observer** (runner-protocol.md, "The SDK testing observer"): `after_claim`, `after_checkpoint`, around sleep, complete and fail, and the attempt's end. Only `before_step`, `effect` and `after_effect` come from the step body, which is the runner's own code. Don't wrap the handler to guess the rest: the SDK flushes caught failures, checks unread history, completes and fails after the handler returns, where no wrapper sees it. Report nothing for replayed operations.
5. **Map `enqueue`, `cancel`, `send` and `stop`** onto the SDK's client API and its graceful shutdown, and answer them. A value-profile error, from the SDK or from the engine, answers `rejected`; so does a send at the target's bound (`task_bound`).
6. **Add the runner to `runners.json`**: `name`, `command` (run from the repository root; `node` means the suite's Node), `requires` (a path that must exist, such as the SDK's directory), `sdk` (the SDK's package file, for its version), `reference: false`. The suite then plays every scenario against it and compares with the same goldens. A scenario the SDK fails is either the runner's bug, which you fix, or the SDK's, which you report and list under the runner's `known`, by scenario id, with the discrepancy's id and a problem line the run shows (`{"codec/size-bound": {"id": "TS-2", "problem": "t-step-over: error.type is ..."}}`): the test then passes while the scenario fails that way, and fails once it passes, so the entry goes with the fix. A scenario the SDK has no API for yet goes under `pending`, with the reason, and isn't run. `tests/conformance/coverage.e2e.ts` checks both lists name scenarios that run, and that they are empty once the SDK's version reaches 1.0.

One SDK rule the SQL runner leaves out, by the coordinator's decision: the **stuck-handler exit** (STATUS, SDK lease safety), where a worker process exits if an aborted handler is still running at its local lease deadline, so no user code runs after another worker can take over. The SQL runner runs no user code: its "step bodies" only report an effect, and the waits at kill points are the suite's, so every handler stops as soon as it is aborted. An SDK runner keeps the exit on, as users get it; scenarios never rely on a handler that ignores its abort.

What the suite checks about a runner, beyond the goldens: it can't fake a trace (the recording proxy decodes the wire protocol), it can't skip a fault (kill points are answered only when the suite says so, and the suite kills the process itself), it can't outrun the audit (the suite reads the record only once every attempt a runner started has reported `handler_done` and the runner has stopped), and it can't see the clock move (the proxy sets `ripresa.fake_now` on its connections). `tests/conformance/broken-runners.e2e.ts` proves the suite catches a runner that writes checkpoints without its lease token, reruns a step after its checkpoint, reorders steps, calls every error retryable, doesn't release its tasks on shutdown, or replays a stored sleep as over before its wake time.

### What a conforming SDK must get right

These come straight out of the scenarios, and each one has broken an SDK somewhere:

- **Sequence numbers are program order over durable operations that happened.** Validation comes before numbering: the SDK checks an operation's arguments (durations, times, names) against the value profile, exactly as the engine would, before the operation takes its number, so an operation refused for its arguments takes none and the next one gets the number it would have had (`timeouts/sleep-durations`). An engine refusal after numbering leaves a gap that a replay can't reproduce: it is a bug in the SDK, and the SQL runner aborts the handler on it rather than go on. A step's own result isn't an argument: it is known only after the step took its number, and one the profile refuses fails the task (below).
- **Durations are integer milliseconds on the wire.** NaN, the infinities, negatives and fractions are refused; an absent option (or JSON `null`) means no deadline; zero is allowed and has passed at once. An SDK API in other units (seconds, `timedelta`) rounds up to whole milliseconds, so a runner maps `*_ms` onto the SDK's millisecond API, which must refuse a fraction rather than round it (`timeouts/*`).
- **A time condition holds at or past its time** (`now >= t`): a lease is live while `now < lease_expires_at`, a deadline has passed once `now >= deadline`, a task is due once `run_at <= now`, and a replayed sleep is over once `wake_at <=` the claim's time, or, called again, once the engine answers `elapsed` at its wake time (`fencing/lease-ends-at-expiry`, `timeouts/at-their-time`).
- **Timestamps inside values carry microseconds; typed arguments, milliseconds.** A timestamp in a payload, step value or result is written in `ripresa.iso()`'s form with all six fractional digits (`codec/timestamp-values`); an instant passed to a typed API (`until`, `run_at`) has at most three.
- **Replays don't run code.** A step with a checkpoint returns the stored value (or re-raises the stored error) without running its body; a replay that meets another kind or name at a sequence number, or a handler that returns with recorded operations left over, is nondeterminism: quarantine the task, with a diagnostic that names operations and never carries checkpoint values (`replay/*`). `conflict` from any durable-operation call means the same.
- **A replayed sleep is over only at its stored wake time** (T11). The SDK compares the stored `wake_at` with the claim's database time: the claim's `now` column (from an engine without it, `lease_expires_at` less the lease the claim asked for). At or before that time, the sleep is over and the replay goes on without calling `sleep`; otherwise it calls `sleep` again with the same arguments, and the engine suspends the task until the stored time (`sleep/resumed-before-wake-time`). An `elapsed` answer (the stored time came after the claim, by the time `sleep` was called again) means the sleep is over and the lease is kept: the handler goes on in the same attempt (`sleep/wake-time-passes-during-replay`; exactly at the wake time, and a millisecond before, in `timeouts/at-their-time`). Never take a stored sleep as over just because the task was claimed: an administrator's `resume` makes a sleeping task ready early.
- **A caught step failure is checkpointed before the next durable operation or completion**, as `{"error": {...}}`; an uncaught one isn't, so the retry runs the step again (`retries/caught-step-failure`, `retries/uncaught-step-failure-reruns`).
- **Codecs are exact**: every number, integer or fraction, within ±(2⁵³ − 1) whatever the language's number type, and anything beyond refused; no Unicode normalization; `null` distinct from absent; NaN and the infinities refused (`codec/*`). Numbers are compared by value: the engine doesn't promise to keep `1.0` and `1` apart, so an SDK may write either, and nothing may depend on which.
- **Timestamps inside values have one form**, the one `ripresa.iso()` writes: UTC, six fractional digits, Z (`2026-10-28T14:51:19.760000Z`), whatever offset the timezone-aware value had. They read back as strings; nothing turns them back into timestamps (`codec/timestamp-values`).
- **Errors the SDK makes itself share one vocabulary:** `nondeterminism`, `undecodable_checkpoint`, `value_profile`, `step_timeout` and `unknown_task` (normalization.md, rule 3). For the input-decoding SQLSTATEs (`22P02`, `22P05`, `22021`, `22003`, `22007`, `22008`), whose PostgreSQL message quotes the value, the SDK's message is the SQLSTATE and a fixed description of its own (contract section 6, item 18).
- **A step whose function returned keeps its checkpoint** when an outcome, a cancellation or a shutdown aborts the attempt's other work, as long as the lease is held (contract section 6, item 9; `replay/completed-step-kept`). A result, step value or error the value profile refuses fails the task as non-retryable with `value_profile`, whether the SDK refused it or the engine answered SQLSTATE class 22 (`codec/results-out-of-profile`).
- **A lost lease stops everything.** After `lease_lost`, or a renewal that says `lost`, the handler writes nothing more (`fencing/*`).
- **A call whose connection failed is sent again, unchanged.** It may have committed before the reply was lost: a lease-owned call that ended the attempt then gets its recorded answer again (OI-15), `wake_at` and `retry_at` included, and a repeated `put_checkpoint` gets `exists` with the stored value. Treat the repeat's answer as the call's own; giving up on the lost reply instead leaves the handler not knowing what happened (`fencing/lost-reply-replayed`).
- **Cancellation ends the task on every exit but `complete`**, and shutdown releases running tasks without using an attempt (`cancel/*`, `shutdown/*`).

## Adding a scenario

1. Write `scenarios/<area>/<name>.json` (copy a close one). Use only the instructions runners already map; a new instruction kind is a protocol change every runner must follow.
2. Declare what it exercises in `guarantees`, and list every error type it raises in `error_types`.
3. Write `expect` by hand from the specification, not from a run: it is what keeps a golden honest.
4. If the engine doesn't implement the behaviour yet, add `pending` with the decision it waits for, and stop here.
5. Generate its golden with `RIPRESA_CONFORMANCE_UPDATE=1 scripts/e2e.sh --grep "<id>"`, read it line by line, and commit both.
6. Add the scenario to `coverage.md` under each guarantee it declares (`tests/conformance/coverage.e2e.ts` fails until the two agree).

No runner code changes: the suite sends the runner the handlers and the commands.
