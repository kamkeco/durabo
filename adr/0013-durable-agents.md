# ADR 0013 · Durable agents: a message log a turn reads a window of, streams by position under the row lock, budgets charged in full when an attempt ends

**Status:** proposed (E22): the design passed GPT-6 Astra's focused review of round 3 on 2026-11-07, and is accepted once its build rounds merge · **Date:** 2026-11-07 ·
**Epic:** E22 · **Design:** [agents](../docs/design/agents.md) · **Contract:** "Durable AI agents
(E22)" (draft) · **Models:** `specs/AgentBudget.tla`, `specs/StreamCursor.tla`

## Context

E22 makes Ripresa a backend for durable AI agents: cached model and tool calls, long conversations
that resume cheaply, streamed output, budgets and approvals, and a Pydantic AI integration. Absurd's
agent pattern keeps one step per message and reloads all of them on every resume (59 ms for 500
messages of 20 KB); pgtask's step-name rules broke its Pydantic AI integration mid-task. Ripresa
today resumes the same history in 248 ms: 88 ms to load 9.8 MB of checkpoints and 162 ms for the
Python SDK to replay 500 steps. No design reads 10 MB in under 10 ms, and no model takes 10 MB of
context, so the question is what a resume should read, not how fast it reads everything.

## Decision

- **Model and tool calls are steps** whose value records the request's SHA-256 over its RFC 8785
  canonical JSON, the usage and the response. E11's identity (seq, kind, name) is unchanged; a
  replay whose request hashes differently is nondeterminism, never a cache miss or a new step. An
  integration hashes a typed, versioned projection of what the provider receives, never its
  framework's cache key (which holds runtime objects and fresh timestamps).
- **A task's conversation is an append-only log** (`ripresa.log_entries`, keyed by task, log name
  and a dense position), which `continue_as_new` keeps. Appends are lease-owned durable operations
  of kind `log` whose checkpoint holds positions, not values. A turn is a run; it reads the window
  it needs through a step that records the range, which a replay reads again from a worker-local
  cache of immutable entries or the table. A resumed turn reads its few checkpoints and its window:
  6.6 ms with the last 40 messages of 20 KB on the prototype, 0.4 ms with none: reads only, so the
  SDK's replay fast path and a claim-to-next-call benchmark are release gates.
- **Positions are taken under the task row lock, in a statement after it**, by the log and by
  streams alike, so they are dense and commit in position order: a reader's keyset cursor never
  skips or repeats, at every isolation level, and a stale REPEATABLE READ appender conflicts
  (`40001`). A log, never trimmed, takes the greatest position plus one; a stream takes its
  positions from a per-task head row no trim removes, which every append locks and updates, since
  its ring deletes the rows a stale appender would otherwise conflict on (round 1's flaw, found by
  Astra). A stream is a ring of the newest chunks whose readers see its head and report a gap;
  its notifications are opt-in per watch, like E07's result notifications.
- **Budgets are rows reserved under row locks in id order and settled under the lease**; whatever
  ends an attempt charges all its unsettled reservations in full, summed by budget, so a crash, a
  lost lease or an unknown outcome never undercounts. A token or cost reservation is a proven
  upper bound of the input (the provider's count of the same request where it has one) plus
  `max_tokens`; a bound is proven only when the count covers every input the provider bills for
  the request (explicit cached content, server-side tools, media a count only estimates, mutable
  server state are outside every 1.0 count), and a call with no proven bound is refused under such
  a budget unless the application vouches for one. Overruns past a
  reservation are recorded and reported. Every tool call an integration dispatches is a budgeted,
  hashed tool call.
- **Approvals are E06 receives** on reserved `ripresa:` topics, fed only by an audited `decide`,
  which delivers only to an open wait; `send` refuses those topics.
- **Names stay as they are**: step names already accept any UTF-8 text without NUL up to 255 bytes;
  a deterministic `fit_name` shortens longer framework names.
- **Pydantic AI** gets a package of its own on the public durable-execution base, a callable
  backend on Ripresa steps.

## Consequences

- An agent is written as turns: `continue_as_new` between them, a window read per turn. A long
  autonomous run in one framework call still replays its whole run; the SDK's replay path gets
  faster, and the integration may cut such runs into segments.
- The engine gains five task-owned history tables (log entries, the log directory and count,
  stream chunks, the stream head) that retention, purge and E17's moves handle like checkpoints,
  stream watches and budget holds with their own cleanup, and a budgets table with an attempt-end
  trigger in the style of flow control's.
- Token and cost budgets work in 1.0 only on providers with a proven input bound (OpenAI's
  Responses API, Gemini on Vertex AI, and the Gemini API for plain text), for the request shapes
  whose count covers every billed input, once a live calibration per shape has passed;
  call-count budgets work everywhere.
- A shared budget serializes its reservations on one row: about 1,600 calls a second on the shared
  development machine, enough for thousands of agents; sharding is a later option.
- `send` refusing `ripresa:` topics is the one change that must ship in 1.0 even if E22 moves to
  1.1; everything else is additive.

## Alternatives rejected

Messages as checkpoints (reloaded on every resume, deleted by `continue_as_new`); the conversation
in the continued payload or in one growing row; positions from a sequence (readers skip, shown on
PostgreSQL and by the model); stream positions from the retained rows (a trim lets a stale
appender reuse one); an input estimate of bytes / 2 (not a bound); notifying every stream append; budgets on flow control's slot or
admission counters (slots come back, admission overshoots); releasing a crashed call's reservation
(undercounts); an approval as an unaudited `send`; a character-set or length change for step names
(nothing needs it).
