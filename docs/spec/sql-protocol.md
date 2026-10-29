# The `ripresa_v1` SQL protocol, version 1 (reference)

Status: reviewed, epic E02. A reference for SDK authors, derived from the core contract as revised on `ws/engine-core` (commit 93add9e, with the review fixes of d2ddee5 named where they change behaviour) and checked against the function signatures in that commit's `sql/ripresa/`. The contract is normative: if the two disagree, the contract wins and this page has a bug. Points the contract leaves open are marked **Open** and listed at the end. Transitions are named as in [state-machine.md](state-machine.md) (T01–T22).

## 1. Conventions

- **Schemas.** The API is the schema `ripresa_v1`: `SECURITY DEFINER` functions with `search_path = pg_catalog, ripresa, pg_temp`. Tables live in `ripresa` and are not part of the protocol. `PUBLIC` has no privilege on either schema; until E20 adds roles, only the installing role can call the API (others get `42501`).
- **One call, one transaction.** Each function is atomic. Called inside a client's transaction, its effects commit or roll back with that transaction; an `enqueue` in a rolled-back transaction never existed.
- **Results are rows** with named columns; read columns by name. Statuses are lower-case `text`.
- **Expected outcomes are statuses, not errors**: `lease_lost`, `exists`, `conflict`, `not_found` and the like. Exceptions mean invalid input or the environment (§2).
- **Types.** IDs and lease tokens are `uuid`; `epoch` is `bigint`; durations are `*_ms` integers (`bigint` where they can exceed 2³¹); times are `timestamptz`; JSON is `jsonb`; options that may grow are `jsonb` objects validated strictly (an unknown key raises `22023`; a key whose value is JSON `null` counts as absent; a SQL `NULL` options object counts as `{}`).
- **Time.** Every time the engine checks, computes or records comes from `ripresa.fence_now()`, the database time sampled after the task's row lock is taken; `ripresa.now()`, the statement's start, only selects work and appears in reports (ADR 0003, state-machine §5). Callers send times only as user-requested absolutes (`run_at`, `wake_at`), as ISO 8601 with an offset or `Z` inside JSON.
- **Lease-owned functions** take `(p_task_id uuid, p_epoch bigint, p_lease_token uuid)` and are fenced: under the task row lock they act only if the task is `running` at that epoch and token with an unexpired lease, and otherwise return `lease_lost` and change nothing (state-machine §5).

## 2. Errors

| SQLSTATE | Raised by | Meaning | Caller's response |
|---|---|---|---|
| `22023` | every function, before locking or writing anything | an argument or option is invalid or outside the value profile; message `<field>: <problem>`, e.g. `options.priority: must be an integer from -32768 to 32767`, `items[3].payload: …` | a bug in the caller; don't retry unchanged |
| `RP001` | admission (E09) | queue full | back off, or fail the producer's request |
| `RP002` | `hello` (OI-17, built on `ws/notify-security`) | protocol mismatch: the caller speaks a protocol this schema doesn't | upgrade the SDK or the schema; an SDK that never calls `hello` gets no check |
| `42501` | PostgreSQL | the role may not call the API (E20) | configuration |
| `08xxx`, `57P01`, socket errors | the connection | the outcome of the call is unknown if `COMMIT` may have been sent | retry reads and `put_checkpoint`; for other lease-owned calls see [OI-15](open-issues.md#oi-15--ambiguous-replies) |
| `57014` | PostgreSQL | the caller's `statement_timeout` fired; the call rolled back | retry |
| `40001`, `40P01` | PostgreSQL | not expected from single calls (rows are locked in `task_id` order, `claim` and `tick` never wait); possible inside a caller's larger transaction | retry the transaction |

## 3. Value profile

What the engine accepts, every conforming SDK can process (design rule 2, invariant I8).

| Value | Rule |
|---|---|
| JSON (payload, result, checkpoint value, message), and the JSON rules every JSON value obeys | valid `jsonb`; nesting depth ≤ 64 containers; every number finite with \|*n*\| ≤ 2⁵³−1, integers and fractions alike (`1e20` and `9007199254740992.0` are rejected); ≤ 1 MiB as `jsonb` renders it (`octet_length(value::text)`). SQL `NULL` is stored as JSON `null`. A double decodes every such number to one that encodes back inside the profile, so an SDK's round trip stays in it |
| error | a JSON object with at least `type` and `message` strings, under the JSON rules; ≤ 64 KiB as rendered |
| headers | a JSON object whose every value is a string (an array is not a string); ≤ 16 KiB as rendered |
| queue and task names | `^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$` |
| step and wait names | UTF-8 without NUL, 1–255 bytes |
| idempotency key | UTF-8 without NUL, 1–512 bytes |
| timestamps | finite, `1970-01-01T00:00:00Z` to `9999-12-31T00:00:00Z` inclusive; computed times, lease expiries included, are clamped to the upper bound, and `CHECK` constraints keep every stored time of tasks, leases and attempts in this range (`ws/engine-core` d2ddee5) |
| durations (`*_ms`) | integers 0 to 3,153,600,000,000 (100 years) |
| lease (`p_lease_ms`, `default_lease_ms`) | 1,000 to 3,600,000 |
| `max_attempts` | 1 to 1,000 |
| `priority` | −32,768 to 32,767, higher first |
| `handler_version` | 1 to 2,147,483,647 |
| retry policy | `{"kind": "none"}`, `{"kind": "fixed", "delay_ms"}`, or `{"kind": "exponential", "base_ms", "factor" (1–10, default 2), "max_ms" (default 7 days), "jitter" (0–1, default 0)}`; delays ≤ 7 days; stored normalized |
| batches | ≤ 1,000 items in `enqueue_many`, leases in `renew`, capabilities in `claim` and `register_worker`, and tasks per `claim` |

Retry delay after the *n*-th failure: `fixed` waits `delay_ms`; `exponential` waits `min(max_ms, base_ms × factorⁿ⁻¹)` less a random fraction of up to `jitter` of it; `none` never retries. A zero delay makes the task `ready` at once; a retry due at or after the total deadline fails the task instead.

## 4. Producers

| Function | Returns | Statuses and notes |
|---|---|---|
| `hello(p_protocol int, p_client jsonb default '{}')` | `(min int, max int, source_hash text, test_install boolean)` | OI-17: the first call an SDK makes on every connection. Stateless (nothing kept in the session, so poolers don't matter). `RP002` when `p_protocol` is outside the range; `22023` when it is `NULL` or `p_client` is invalid |
| `protocol_range()` | `(min int, max int)` | `(1, 1)` |
| `put_queue(p_name text, p_options jsonb default '{}')` | `(name, paused, retention_ms bigint, default_max_attempts int, default_retry jsonb, default_lease_ms int, created_at, updated_at)` | creates the queue or changes only the options given. Options (default): `paused` (false), `retention_ms` (604,800,000), `default_max_attempts` (5), `default_retry` (exponential: 1,000 ms base, factor 2, max 300,000 ms, jitter 0.1), `default_lease_ms` (30,000) |
| `enqueue(p_queue text, p_task text, p_payload jsonb, p_options jsonb default '{}')` | `(task_id uuid, created boolean)` | T01. Options: `run_at` or `delay_ms` (not both; default now), `priority` (0), `max_attempts` and `retry` (the queue's), `handler_version` (1), `idempotency_key`, `headers`, `deadlines` (`start_ms`, `run_ms`, `total_ms`, `progress_ms`). Creates the queue on first use. With a live reservation for `(queue, idempotency_key)`, returns the original id with `created = false` and writes nothing |
| `enqueue_many(p_items jsonb)` | `setof (idx int, task_id uuid, created boolean)` | items `[{"queue", "task", "payload", "options"?}]`, ≤ 1,000, results in request order from `idx` 0; all or nothing; a key repeated within the batch returns the first item's task |
| `cancel(p_task_id uuid)` | `text` | T14/T15: `cancelled` (was `scheduled`, `ready`, `held`, `waiting` or `quarantined`), `cancel_requested` (was `running`), `already_finished`, `not_found`. Audited |
| `task(p_task_id uuid)` | `(task_id, queue, task, state, result, error, epoch, failures, max_attempts, run_at, enqueued_at, finished_at, cancel_requested)` | no row if unknown or deleted by retention, even if an idempotent enqueue still returns its id |

Idempotency: a key's reservation lives while the task exists and for the queue's `retention_ms` after retention deletes it (T22); resuming a task reserves its key again. A producer that retries an enqueue after an ambiguous failure must use a key, or risk a duplicate.

## 5. Workers

| Function | Returns | Statuses and notes |
|---|---|---|
| `register_worker(p_worker_id uuid, p_info jsonb)` | `void` | info, all optional: `queues`, `capabilities` (`[{"task", "version"}]`), `sdk`, `host` (1–255 bytes), `pid` (≥ 0). Replaces earlier info and clears `draining` |
| `heartbeat_worker(p_worker_id uuid, p_draining boolean default false)` | `void` | an unknown worker is registered with empty info |
| `claim(p_worker_id uuid, p_queue text, p_capabilities jsonb, p_limit int, p_lease_ms int)` | `setof (task_id uuid, epoch bigint, lease_token uuid, lease_expires_at timestamptz, queue text, task text, handler_version int, payload jsonb, headers jsonb, failures int, max_attempts int, enqueued_at timestamptz, parent_id uuid, root_id uuid, deadline_at timestamptz)` | T03, in claim order (`priority` desc, `run_at`, `task_id`). Only `(task, handler_version)` pairs in `p_capabilities`; an empty array, a paused or unknown queue claims nothing; `p_limit` 1–1,000; `p_lease_ms` `NULL` means the queue's default. Skips rows other transactions hold, never waits, never returns a task past its start or total deadline. `deadline_at` is the earlier of the run and total deadlines |
| `renew(p_worker_id uuid, p_leases jsonb, p_lease_ms int)` | `setof (task_id uuid, status text, lease_expires_at timestamptz)` | T04, in `task_id` order. Leases `[{"task_id", "epoch", "lease_token"}]`, each task once, ≤ 1,000; `p_lease_ms` required. `ok`; `cancel_requested` (renewed, but stop and acknowledge); `lost` (not renewed; abort the handler). `p_worker_id` is required but isn't part of the fence: the token is |
| `complete(p_task_id, p_epoch, p_lease_token, p_result jsonb)` | `text` | T05: `ok` (even when cancellation was requested), `lease_lost` |
| `fail(p_task_id, p_epoch, p_lease_token, p_error jsonb, p_retryable boolean default true)` | `(status text, retry_at timestamptz)` | T06/T07: `retry_scheduled` with `retry_at`, `failed`, `cancelled` (cancellation had been requested), `lease_lost` |
| `release(p_task_id, p_epoch, p_lease_token)` | `text` | T08: `ok` (the task keeps its `run_at` and its place), `cancelled`, `lease_lost`. No failure counted |
| `acknowledge_cancel(p_task_id, p_epoch, p_lease_token)` | `text` | T16: `cancelled` (requested or not), `lease_lost` |
| `quarantine(p_task_id, p_epoch, p_lease_token, p_reason jsonb)` | `text` | T12: `quarantined`, `lease_lost`; `p_reason` is an error object, stored as the task's `error` |
| `tick(p_worker_id uuid default null, p_max_ms int default 100)` | `(next_due_at timestamptz, report jsonb)` | T02, T13, T17, T18, T22. Jobs `promote`, `running` (expired leases; run, progress and total deadlines), `deadlines` (start and total deadlines of tasks not running), `retention`, each in batches of 100 for up to about `p_max_ms` (1–60,000), each under its own advisory lock so concurrent callers never run the same job. `next_due_at` is never before now, `NULL` when nothing is pending. `report` is an object with one key per job and `now`; its inner format is **Open** (contract §7) |

Engine-written errors: `{"type": "lease_expired", "message"}`, `{"type": "deadline_exceeded", "deadline": "start" | "run" | "progress" | "total", "message"}`, `{"type": "maintenance_error", "job", "sqlstate", "message"}`, `{"type": "corrupt_checkpoint", "message", "seq", "kind", "name"}` (a stored checkpoint the engine must read, such as a sleep's `wake_at`, fails its schema: the task is quarantined, T09).

## 6. Durable operations

Each durable operation of a run has a sequence number `seq` (0, 1, 2, …) assigned by the SDK in program order; its checkpoint stores `kind` and `name` beside the value, so a replay reaching `seq` with another kind or name has diverged. Kinds: `step`, `sleep`, `wait`, `spawn`, `send`, `receive`, `patch`, `transaction`.

| Function | Returns | Statuses and notes |
|---|---|---|
| `checkpoints(p_task_id uuid, p_after_seq int default -1, p_limit int default 1000)` | `setof (seq int, kind text, name text, value jsonb, created_at timestamptz)` | in `seq` order, `seq > p_after_seq`, `p_limit` 1–1,000. No lease needed, so workers prefetch in pages |
| `put_checkpoint(p_task_id, p_epoch, p_lease_token, p_seq int, p_kind text, p_name text, p_value jsonb)` | `(status text, value jsonb)` | fenced. `p_kind` must be `step` (every other kind is written only by its own function, which validates its schema), and `p_value` is the step's envelope: `{"ok": value}`, or `{"error": error}` for a failure the handler caught, which a replay raises again; the envelope counts toward the profile's depth and size. `stored`; `exists` with the stored value (same kind and name: first write wins); `conflict` with the stored value (another kind or name: nondeterminism, quarantine the task); `lease_lost`. `p_seq` 0–2,147,483,647. A repeat after a lost reply returns `exists` |
| `sleep(p_task_id, p_epoch, p_lease_token, p_seq int, p_name text, p_wake_at timestamptz default null, p_delay_ms bigint default null)` | `(status text, wake_at timestamptz)` | T09. Exactly one of `p_wake_at`, `p_delay_ms` (measured from `ripresa.fence_now()`, read after the row lock). `suspended` (checkpoint `{"wake_at"}` of kind `sleep` written, task `scheduled` at `wake_at` or `ready` if past, lease released); `cancelled`; `conflict` (`p_seq` holds another kind or name; nothing changes, the lease is kept); `quarantined` (`p_seq` holds this sleep but its stored value is corrupt: `corrupt_checkpoint`); `lease_lost`. When `p_seq` already holds this sleep, the stored `wake_at` wins |

E06, E08 and E11 add `spawn`, `send`, `receive`, `wait_tasks`, `continue_as_new`, `transaction_*` and `patched` under these kinds. Their signatures are **Open** here (E06's are on `ws/waits`, contract §9); [state-machine](state-machine.md) T10 and T11a–T11d, invariant I3 and the models in [`specs/`](../../specs/) fix the locking rules they must follow, including writing the waiting task's row before reading what the wait depends on.

## 7. Administration

| Function | Returns | Statuses and notes |
|---|---|---|
| `resume(p_task_id uuid, p_options jsonb default '{}')` | `text` | T19: `resumed`, `not_resumable` (not `quarantined`, `failed` or `cancelled`), `not_found`. The task becomes `ready` now with its checkpoints, `failures = 0`, no result, no start or total deadline and no cancellation request. Options: `on_behalf_of` (1–255 bytes), `reason` (1–1,000 bytes). Audited |

`cancel` and `resume` write `ripresa.audit`: time, calling role (`session_user`), `on_behalf_of`, action, task and details.

## 8. Guarantees a caller may rely on

- A lease-owned function that returned a status other than `lease_lost` either made its writes atomically, under the fence, in the caller's transaction (I1, I2), or (OI-15, built in the engine core) is a repeat of a call that ended the attempt: its response record matched the task, epoch, token and operation, its arguments are equal as `jsonb` to that call's, and the reply repeats the original response exactly as a read-only acknowledgement, writing nothing and conferring no authority. Such a response means "your call took effect", never "you hold the lease".
- `lease_lost` and `lost` mean nothing was written by this call.
- A lease whose expiry has passed by `fence_now()`, sampled under the row lock, is never extended again and nothing is written under it (I1(2), (4)): every call that finds it expired gets `lease_lost` (`lost` from `renew`), whether its statement began before or after the expiry, on a monotonic database clock. The only other answer after the expiry is the acknowledgement above: an exact repeat of a call that ended the attempt before the expiry gets that call's recorded answer, and a repeat with other arguments gets `lease_lost`.
- A stored checkpoint never changes, so every replay of a `seq` sees the same value (I2, I3).
- Nothing runs before its `run_at` or a sleep's `wake_at` by the database clock (I4); only failed attempts and lost leases use up `max_attempts` (I5).
- External side effects are at least once ([failure model](failure-model.md)).

## 9. Open points

| Point | Where |
|---|---|
| The inner format of `tick`'s report (a job whose advisory lock is taken reports `{"skipped": true}`, OI-9) | contract §7, E05, E18 |
| Signatures and statuses of the E06, E08, E09 and E11 functions (E06's are on `ws/waits`, contract §9) | E06, E08, E09, E11 |
| The recovery budget (`losses`, `max_losses`, `reset_epoch`): decided, a planned follow-up | OI-14 |
