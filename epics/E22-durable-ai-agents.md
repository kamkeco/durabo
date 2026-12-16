# E22 · Durable AI agents

**Size:** M · **Wave:** 3 · **Depends on:** [E06](E06-durable-waits-and-child-workflows.md), [E09](E09-flow-control.md), [E12](E12-python-sdk.md)

The SQL engine ships in 1.0. Agent SDK wrappers, framework integrations and CLI approval and streaming commands follow in 1.1.

## Goal

A first-rate backend for durable AI agents: cached model and tool calls, long conversations that resume cheaply, streamed output, budgets and approvals, with integrations for the main agent frameworks.

## Why

- A resumed turn may need only a small window of a long conversation. Replaying the entire log on every call wastes time and bandwidth.
- Repeating a completed model or tool call can spend money twice. Reservations, recorded outcomes and stable step identities must survive a crash, including when multiple agents share a budget.

## Scope

- **Model and tool calls as steps,** cached by a hash of the request, with token and cost accounting recorded on the step and in telemetry.
- **An append-only message log** per task, loaded incrementally, so resuming a long conversation doesn't reload all of it.
- **Streams:** chunks appended to a task's stream with a notification, read from a cursor that survives reconnects, with retention. They serve model output and progress reporting.
- **Budgets** for tokens, money and tool calls, reserved atomically in SQL before a call and settled after it, with [E09](E09-flow-control.md)'s holder rules (an attempt owns its holds, and whatever ends it settles them) on budget rows of their own: E09's counters give a slot back when an attempt ends and overshoot by design, which a budget exists to prevent ([budget accounting](../.ael/agents.k)).
- **Offline validation.** Exercise reservations, settlement and lost replies with synthetic usage in the [SQL budget tests](../e2e/tests/agents/budgets.e2e.ts). No paid model call, calibration or provider account is required. The 1.1 SDK design requires a proven bound on billable inputs for token or cost budgets and refuses unbounded requests. Use a fake provider for integration tests.
- **Human approval** as a message wait with a recorded timeout ([E06](E06-durable-waits-and-child-workflows.md)), with approve and reject actions in the CLI, and in the UI with 1.1.
- **Integrations:**
  - a Pydantic AI durable-execution backend for Python;
  - one agent framework for TypeScript, the Vercel AI SDK or the OpenAI Agents SDK, in 1.1 with E13;
  - step names that accept any text, so frameworks never hit a character-set error.

  Publishing the integration packages is public, so it waits for Duy.

## Done when

- [ ] (1.1) An agent whose conversation holds 500 messages of 20 KB resumes a turn whose recorded window is its last 40 messages with under 10 ms of Durabo overhead, from the claim's answer to the next new call, p50 on the durable server. The [message log](../.ael/agents.k) supports a bounded read. A caller that requests the full history also pays for that read.
- [ ] (1.1) A crash in the middle of a conversation resumes without repeating any finished model call, checked with a fake provider that counts calls.
- [x] A stream reader that disconnects resumes from its cursor with no gaps or duplicates (engine 1.0; SDK wrapper in 1.1).
- [x] Concurrent reservations stay within the declared budget ([E15](E15-fault-injection-workbench.md)). SQL records any actual usage reported above the reservation.
- [ ] (1.1) Each integration ships with tested examples covering tools, approvals and streaming.
