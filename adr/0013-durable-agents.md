# ADR 0013 · Durable agents: a message log a turn reads a window of, streams by position under the row lock, budgets charged in full when an attempt ends

**Status:** SQL implemented for 1.0, SDK design proposed for 1.1 · **Date:** 2026-11-07 ·
**Epic:** E22 · **Design:** [agents](../.ael/agents.k) · **Contract:** "Durable AI agents
(E22)" · **Models:** `specs/AgentBudget.tla`, `specs/StreamCursor.tla`

## Context

A conversation with 500 messages of 20 KB holds about 10 MB of history. A resumed turn may
need only the last 40 messages. Storing each message as a step would force the worker to replay
all 500 steps. Durabo 1.0 supplies SQL operations for logs, streams, budgets and approvals.
The 1.1 design adds SDK wrappers for model and tool calls and framework integrations.

## Decision

- **The 1.1 SDK records model and tool calls as steps.** Each step stores the SHA-256 of the
  request's RFC 8785 canonical JSON, the usage and the response. E11's identity (seq, kind, name)
  stays the same. If a replay yields a different request hash, the SDK reports nondeterminism.
  An integration hashes a typed, versioned projection of what the provider receives. Framework
  cache keys can include runtime objects and fresh timestamps that change between attempts.
- **A task's conversation is an append-only log** (`durabo.log_entries`, keyed by task, log name
  and a dense position), which `continue_as_new` keeps. Appends are lease-owned durable operations
  of kind `log` whose checkpoint holds positions, not values. A turn is a run; it reads the window
  it needs through a step that records the range, which a replay reads again from a worker-local
  cache of immutable entries or the table. A resumed turn reads its few checkpoints and its window:
  6.6 ms with the last 40 messages of 20 KB on the prototype, 0.4 ms with none: reads only, so the
  SDK's replay fast path and a claim-to-next-call benchmark belong to the 1.1 SDK work.
- **Positions are taken under the task row lock, in a statement after it**, by the log and by
  streams alike, so they are dense and commit in position order: a reader's keyset cursor never
  skips or repeats, at every isolation level, and a stale REPEATABLE READ appender conflicts
  (`40001`). A log, never trimmed, takes the greatest position plus one; a stream takes its
  positions from a per-task head row no trim removes, which every append locks and updates, since
  its ring deletes the rows a stale appender would otherwise conflict on (round 1's flaw, found by
  Astra). A stream is a ring of the newest chunks whose readers see its head and report a gap;
  its notifications are opt-in per watch, like E07's result notifications.
- **Budget reservations lock rows in id order and settle under the lease.** When an attempt
  ends, even after a crash or lost lease, SQL charges outstanding reservations in full, summed
  by budget. SQL enforces declared amounts and records reported overruns. It cannot measure
  provider usage independently.
  For token or cost budgets the 1.1 SDK design requires `max_tokens` and a proven upper bound
  covering every billable input, including cached content, media, tools and server-held context.
  The application may vouch for a bound. Without one, the SDK refuses the call with
  `budget_unbounded` before allocating a sequence number. Every tool call an integration
  dispatches is a budgeted, hashed tool call.
- **Approvals are E06 receives** on reserved `durabo:` topics, fed only by an audited `decide`,
  which delivers only to an open wait; `send` refuses those topics.
- **Names stay as they are**: step names already accept any UTF-8 text without NUL up to 255 bytes;
  a deterministic `fit_name` shortens longer framework names.
- **Pydantic AI** gets a package of its own on the public durable-execution base, a callable
  backend on Durabo steps.

## Consequences

- An agent is written as turns: `continue_as_new` between them, a window read per turn. A long
  autonomous run in one framework call still replays its whole run; the SDK's replay path gets
  faster, and the integration may cut such runs into segments.
- The engine gains five task-owned history tables (log entries, the log directory and count,
  stream chunks, the stream head) that retention, purge and E17's moves handle like checkpoints,
  stream watches and budget holds with their own cleanup, and a budgets table with an attempt-end
  trigger in the style of flow control's.
- The [1.0 SQL tests](../e2e/tests/agents/budgets.e2e.ts) use synthetic usage to exercise
  reservations and settlement. The 1.1 integration tests will use a fake provider. Neither
  release requires a provider account, paid model calls or live calibration.
- A shared budget serializes its reservations on one row: about 1,600 calls a second on the shared
  development machine, enough for thousands of agents; sharding is a later option.
- In 1.0, `send` refuses `durabo:` topics so callers cannot bypass the audited approval path.

## Alternatives rejected

Messages as checkpoints (reloaded on every resume, deleted by `continue_as_new`); the conversation
in the continued payload or in one growing row; positions from a sequence (readers skip, shown on
PostgreSQL and by the model); stream positions from the retained rows (a trim lets a stale
appender reuse one); an input estimate of bytes / 2 (not a bound); notifying every stream append; budgets on flow control's slot or
admission counters (slots come back, admission overshoots); releasing a crashed call's reservation
(undercounts); an approval as an unaudited `send`; a character-set or length change for step names
(nothing needs it).
