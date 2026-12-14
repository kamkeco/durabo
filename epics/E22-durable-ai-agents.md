# E22 · Durable AI agents

**Size:** M · **Wave:** 3 · **Depends on:** [E06](E06-durable-waits-and-child-workflows.md), [E09](E09-flow-control.md), [E12](E12-python-sdk.md)

## Goal

A first-rate backend for durable AI agents: cached model and tool calls, long conversations that resume cheaply, streamed output, budgets and approvals, with integrations for the main agent frameworks.

## Why

- Teams increasingly adopt durable execution for agents. Pydantic AI already integrates Absurd, pgtask, DBOS, Temporal, Prefect and Restate, so being missing from that list costs adoption, although an integration alone sets nothing apart ([HANDOFF](../HANDOFF.md)).
- Absurd's agent pattern reloads every message on each resume (59 ms for 500 messages of 20 KB), and has no streaming or budgets ([Opus report](../research/opus-report.md), P1-7).
- pgtask's step-name rules broke its Pydantic AI integration in the middle of tasks (pgtask #6).

## Scope

- **Model and tool calls as steps,** cached by a hash of the request, with token and cost accounting recorded on the step and in telemetry.
- **An append-only message log** per task, loaded incrementally, so resuming a long conversation doesn't reload all of it.
- **Streams:** chunks appended to a task's stream with a notification, read from a cursor that survives reconnects, with retention. They serve model output and progress reporting.
- **Budgets** for tokens, money and tool calls, reserved atomically in SQL before a call and settled after it, with [E09](E09-flow-control.md)'s holder rules (an attempt owns its holds, and whatever ends it settles them) on budget rows of their own: E09's counters give a slot back when an attempt ends and overshoot by design, which a budget exists to prevent ([budget accounting](../.ael/agents.k)).
- **Human approval** as a message wait with a recorded timeout ([E06](E06-durable-waits-and-child-workflows.md)), with approve and reject actions in the CLI, and in the UI with 1.1.
- **Integrations:**
  - a Pydantic AI durable-execution backend for Python;
  - one agent framework for TypeScript, the Vercel AI SDK or the OpenAI Agents SDK, in 1.1 with E13;
  - step names that accept any text, so frameworks never hit a character-set error.

  Publishing the integration packages is public, so it waits for Duy.

## Done when

- [ ] (1.1) An agent whose conversation holds 500 messages of 20 KB resumes a turn whose recorded window is its last 40 messages with under 10 ms of Durabo overhead, from the claim's answer to the next new call, p50 on the durable server. Absurd's agent pattern reloads all 500 messages on every resume (59 ms); no model takes all 10 MB as context, so an agent that reads its whole log pays that read as data ([message logs](../.ael/agents.k)).
- [ ] (1.1) A crash in the middle of a conversation resumes without repeating any finished model call, checked with a fake provider that counts calls.
- [x] A stream reader that disconnects resumes from its cursor with no gaps or duplicates (engine 1.0; SDK wrapper in 1.1).
- [x] Concurrent calls never overspend a budget ([E15](E15-fault-injection-workbench.md)).
- [ ] (1.1) Each integration ships with tested examples covering tools, approvals and streaming.
