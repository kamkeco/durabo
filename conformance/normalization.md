# Histories, golden traces and how they are normalized

A run of a scenario produces, for each task, a **history** (what the database recorded) and a **trace** (the `ripresa_v1` calls the runner made, as seen on the wire). Both are normalized so that two runs that behaved the same compare equal, whatever the runner, its language or the timing; the result is compared with the scenario's golden, `goldens/<scenario id>.json`. The code is in `e2e/tests/conformance/harness/` (`history.ts`, `trace.ts`, `wire.ts`); keep it and this file in step.

## Histories

Read from the database after the script, once every runner process is dead:

| Field | Source | Normalized |
|---|---|---|
| `state`, `epoch`, `failures`, `cancel_requested` (when true), `payload`, `result`, `error` | `ripresa.tasks` | `error` as below; `losses` joins when the engine adds it |
| `transitions` | a trigger the suite installs on `ripresa.tasks` (schema `conformance`), logging each state change in its own transaction | `enqueued ready`, `ready → running (attempt 2)`, `running → scheduled`, `cancel requested while running` |
| `attempts` | `ripresa.attempts` by epoch | `{"attempt", "outcome", "error"}` |
| `checkpoints` | `ripresa.checkpoints` by `seq` | `{"seq", "kind", "name", "value", "attempt", "written_by"}`: `attempt` is the epoch that wrote it (a resolver's row carries the registering attempt's), and `written_by` is there only as `"resolver"`: an outcome written after the registering attempt ended, by a send, a child's final transition, `tick` or `cancel` (E06, T2) |
| `wait_results` (E06, when any) | `ripresa.wait_results` by `seq`, `idx` | `{"seq", "idx", "child", "state", "result", "error"}`: what each resolved child wait recorded, the child by its alias |
| `mailbox` (E06, when any) | `ripresa.messages` by position | `{"topic", "payload"}`: the messages no receive has taken |
| `effects` | the runners' `effect` events | `{"step", "op", "attempt"}`, sorted by attempt then op |

A child a handler spawned (E06) is a task of the history too, aliased `<parent alias>/<spawn name>` from its parent's spawn checkpoint, grandchildren `<parent>/<child>/<name>`, and listed after the script's tasks. Any string in a value (a payload, a result, a checkpoint's value) that is a task's id becomes its alias, so a spawn's `{"task_id", "created"}` reads `{"task_id": "t1/c1", "created": true}`.

The transitions come from the suite's own trigger, not from the engine: the engine keeps no history of state changes yet. The coordinator decided that goldens may rely on that trigger until E18 provides an engine-side history; then `transitions` will be read from it, and goldens regenerated only if it records something the trigger didn't. The changes one transaction makes to a task are one transition, from its state before the transaction to its state after: no one can see a state a transaction passes through, and engines differ in how many updates they make (since the hot path, `cancel` on a scheduled task sets the request, then the state, in one transaction).

A task whose row doesn't exist is `{"state": "absent"}`; one the script never enqueued (because the enqueue was refused) is `{"state": "never enqueued"}`; one that an idempotent enqueue resolved to another alias's task is `{"same_task_as": "t1"}`. No ids, no wall-clock times: `created_at`, `finished_at` and the like are left out, and only times inside values (a sleep's `wake_at`) remain, which come from the virtual clock and are the same on every run.

## Values

1. **Numbers compare by value.** `1.0`, `1`, `1e0` and `1.00` are the same number and are written in their shortest exact decimal form (`1`, `0.0000001`, `100`). Exactness is kept: parsing never goes through a double. The engine doesn't promise to keep `1.0` and `1` apart (`jsonb` keeps the scale today, but nothing may rely on it), so an SDK may write either and a golden can't tell them apart.
2. **Objects compare without key order:** golden lines sort keys by code point, except the first level of a trace entry, kept in a fixed order (`call`, `lease`, `args`, `result`) for reading.
3. **Errors compare on their language-neutral fields:** `type`, `message`, `retryable`, and the engine's own `deadline`, `job` and `sqlstate`. SDKs add their own fields (module, arguments, a traceback) and rebuild them their own way on replay; those are dropped. `message` is kept only where every SDK must produce the same text: the error types the scenario declares in `error_types` (it chose the message) and the engine's (`lease_expired`, `deadline_exceeded`, `maintenance_error`, `recovery_budget_exhausted`, `corrupt_checkpoint`). The errors an SDK makes itself keep only their type, because each SDK words its diagnostics its own way; their types are one snake_case vocabulary that every SDK shares (STATUS), and scenarios may not declare them:

   | Type | When |
   |---|---|
   | `nondeterminism` | the replay diverged: another kind or name at a sequence number (or `conflict` from a durable call), history left unread when the handler returned, or a recorded failure the current code can no longer rebuild. Quarantines the task |
   | `undecodable_checkpoint` | a stored checkpoint or payload the SDK can't decode exactly, such as a number beyond ±(2^53 − 1) (`codec/malformed-stored-values`). Quarantines that task, never the rest of its claimed batch |
   | `value_profile` | a result, step value or error the value profile refuses. Fails the task as non-retryable |
   | `step_timeout` | a step ran past its own local timeout (`timeouts/step-timeout`). Retryable like any failure |
   | `unknown_task` | the worker claimed a task it has no handler for. Quarantines the task |

   The same applies to errors inside step checkpoints (`{"error": {...}}`), to `fail`'s and `quarantine`'s arguments and to attempts.
4. **Strings are exact.** Goldens escape what a reviewer couldn't see or tell apart (controls, format characters such as a BOM, U+2028 and U+2029, combining marks, unassigned code points), so `"cafe\u0301"` and `"café"` read differently.
5. **Long strings are summarized.** A string longer than 4,096 characters, in a history or a trace, is written `"<long text: N characters, sha256 H>"` (N code points, H the SHA-256 of its UTF-8 bytes, in hex), so a value at the profile's 1 MiB bound (`codec/size-bound`) is still exact in the golden without filling it. A scenario's expectations are summarized the same way before they compare.

## Traces

Every runner reaches the database through the suite's **recording proxy**, which decodes the PostgreSQL frontend protocol (`Query`; `Parse`, `Bind`, `Describe`, `Execute`, `Close`, `Flush`, `Sync`, named statements and portals included) and the replies (`ParameterDescription`, `RowDescription`, `DataRow`, `CommandComplete`, `PortalSuspended`, `EmptyQueryResponse`, `ErrorResponse`, `ReadyForQuery`). The trace is built from what crossed the wire, never from what a runner reports. The proxy records what the server did, not what the client asked (review F4):

- A simple `Query` holding several statements is recorded as one statement each, with its own answer; the statements after one that failed were never run.
- In the extended protocol, the statement whose `Parse`, `Bind` or `Execute` failed carries the error, and every `Execute` after it up to the `Sync` was discarded by the server, so it is left out (rule 9), however a client pipelines them.
- An `Execute` with a row limit and the `Execute`s that continue the same portal are one call, with one result.
- Binary parameters and result columns are decoded to the text PostgreSQL itself would send (integers, `oid`, `float4`, `float8`, `numeric`, `bool`, `bytea`, text types, `json`, `jsonb`, `uuid`, `date`, `time`, `timestamp`, `timestamptz`, and arrays of these), by the types `Parse`, `ParameterDescription` and `RowDescription` give. A binary value of another type, or of a type never named, fails the scenario: the proxy won't guess.
- Transactions are followed: a call that ran in a transaction that then rolled back (an error later in an implicit transaction, `ROLLBACK`, `ROLLBACK TO` a savepoint taken before it, a `COMMIT` that failed, a session that ended inside a block) is marked rolled back (rule 11).
- What it can't record faithfully, it refuses, and the scenario fails saying so (runner-protocol.md, "Connections"): `COPY` in either direction, the `FunctionCall` message, two-phase commit.

Each `ripresa_v1.<function>(...)` in a statement becomes a call: its arguments are matched to the function's parameters from the catalog, whether the runner wrote them positionally, by name (`p_seq => $4`), as `$n` parameters with casts, or as literals. Rules:

1. **Per task.** A call belongs to the task in its `p_task_id`; `enqueue` to the task it returned; the producer's `send` (E06) to its target's task, or the task it returned; `claim` to each task it returned (one entry per task).
2. **Two lists.** `producer_calls` (`enqueue`, `enqueue_many`, `cancel`, `resume`, `put_queue` and the producer's `send`: the client API, driven by the script) and `worker_calls` (everything else, a workflow's durable `send` included). The two run concurrently for one task, so their interleaving is timing; each list keeps its own order.
3. **Session and timing calls are left out:** `hello`, `protocol_range`, `register_worker`, `heartbeat_worker`, `tick`, `renew` and `task` (polling), and every statement that isn't a `ripresa_v1` call (`SET`, `BEGIN`, `LISTEN`, health checks). A `claim` that returned nothing is polling, and is left out too.
4. **Reads are collapsed.** Consecutive `checkpoints` reads of a task are one entry `{"call": "checkpoints"}`, without arguments: page sizes and prefetching vary. So are consecutive `wait_results` reads of one child wait (E06): `{"call": "wait_results", "args": {"seq"}}`.
5. **Leases are named.** `p_task_id`, `p_epoch` and `p_lease_token` become `"lease": "t1@2"` when the token is the one the claim of epoch 2 returned for t1, and `"t1@2 with a token no claim returned"` otherwise. Other UUIDs become their task's alias, or `<uuid>`, in arrays (a child wait's children) and inside JSON arguments too (a send's target, a result).
6. **Arguments that vary by worker are left out:** `p_worker_id`, `p_limit`, `p_lease_ms`, `p_capabilities`, `p_after_seq`. An argument passed as SQL `NULL` means its default and is left out, except JSON arguments, where the contract stores SQL `NULL` as JSON `null`. Option objects (`p_options`, `p_info`) treat absent, `NULL` and `{}` alike, and drop members whose value is `null` (they count as absent), in their `deadlines` too: a deadline that is `null` is no deadline (contract section 2), and an SDK whose language says absent with no value at all (TypeScript's `undefined`) can't send one. They also drop members equal to the engine's default, which an SDK may send or leave out (coordinator's decision on review 5's S1): a child wait's `cancel_on_timeout: true` (E06 SDK rule 6), `handler_version: 1` in `enqueue`'s and `spawn`'s options, and a spawn's `queue` when it is the caller's, the queue its claim named (rule 4). So a runner that sends these defaults and one that leaves them out produce the same trace. `continue_as_new`'s `handler_version` is kept whatever its value: absent, it keeps the run's version, which isn't always 1. The `run_at` member of `enqueue`'s and `spawn`'s options is an instant and compares as one, written as `ripresa.iso()` writes it (UTC, six fractional digits, `Z`), like a `timestamptz` argument: an SDK hands the engine its own timestamp type's text (`2029-12-31T23:59:59.000Z` from a JavaScript `Date`), the SQL reference runner the scenario's (`2029-12-31T23:59:59Z`).
7. **A stale holder's refused call is left out.** A lease-owned call answered `lease_lost` that carried the right token for its epoch is a worker that hadn't yet noticed it lost its lease; whether it makes one more call first is timing, and the fence made the call harmless. The history shows nothing changed. A call with a token no claim returned is always kept: that is a bug.
8. **Answers.** A call's `result` is its `status` column (with `retry_at` or `wake_at` when set, and for `put_checkpoint` the stored value unless it was `stored`), or its only column, or `created`/`exists` for `enqueue`, or `{"error": "<SQLSTATE>"}`.
9. **A call without an answer is left out:** its connection was cut before the server replied, so it may never have run, and so is one the server discarded after an earlier error in its `Query` or pipeline. A call the server answered whose reply the client never saw (the `lose_reply` fault) is kept: it ran.
10. **Refused input is left out:** a call answered with SQLSTATE class 22 (invalid input) is dropped, because an SDK may refuse the same value before sending it. The runner's `rejected` answer and the unchanged history carry the check.
11. **A rolled-back call is kept and marked** `"rolled_back": true`: the runner made it and was answered, but its transaction undid it. An `enqueue` in a transaction its caller rolls back (`enqueue/caller-transaction-rolled-back`) is the one place a conformant runner produces one. The safety audit doesn't count a rolled-back answer as ending an attempt.

## The safety audit

Equality hides timing, so a separate audit reads the raw wire record of every run (`auditCalls` in `harness/trace.ts`; review F6 and F8), and any finding fails the scenario:

- Every lease tuple a runner sent, renewals included, is one a claim returned for that task and epoch.
- It sends no SQL but `ripresa_v1` calls and session statements (`SET`, `SHOW`, transaction control, `LISTEN`, `DISCARD`, `select 1`).
- Once it has been told an attempt ended, it sends nothing more for that attempt: told by a lease-owned call answered `lease_lost` or a terminal status (`complete` `ok`, `fail`, `release`, `acknowledge_cancel`, `quarantine`, a suspending `sleep`), or by a renewal answering `lost` for that lease. A call already in flight when the answer came, and the repeat of a call whose reply was lost, are allowed; a rolled-back answer ends nothing.
- An error's own `retryable`, when it has one, agrees with the fail call's `p_retryable`.
- The SDK's own diagnostics (`nondeterminism`, `undecodable_checkpoint`, `value_profile`, `step_timeout`, `unknown_task`), in a call's error or reason or in a caught step error it checkpoints, name operations (`seq`, kind, name) and never carry a value. They may have fields of the SDK's own beyond `type`, `message` and `retryable` (its class, a stack trace, both operations a nondeterminism compares: the coordinator's decisions "Step failures replay exactly" and "SDK logs"), which the audit reads like the rest: it fails a diagnostic that quotes a string a step returned (inside its `ok` value) holding the seeded marker `s3cr3t`, or of 12 characters or more and not the name of one of the task's operations, and one that holds the marker anywhere outside an operation's name. Every value a diagnostic could quote carries the marker (scenario-format.md, "The leak marker"), so the audit also finds a stored value the runner only read and a value the profile refused, which no checkpoint shows it. The text of a checkpointed error is the handler's or the SDK's own, so a diagnostic may repeat it (review 2's nit).

Renewals themselves are left out of traces (rule 3), because how many a runner sends is timing. Their effect is tested where it is deterministic: the recording proxy can hold a runner's next call (`hold_call`, scenario-format.md), so `fencing/stale-renewal` sends a renewal only once its lease has been reaped, and `fencing/renewal-hangs` never answers one.

## Not handled yet

- `ROLLBACK TO` is matched to its savepoint by name as written in the statement; a savepoint created any other way (inside a function) isn't seen.
- A connection cut after a statement's `CommandComplete` but before its implicit transaction's `ReadyForQuery` leaves the statement counted as run: the proxy can't tell whether it committed.
