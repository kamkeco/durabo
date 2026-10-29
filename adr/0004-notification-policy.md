# ADR 0004 · Notifications are hints, never state

**Status:** accepted at the E02 review (2026-10-28), with its corrections · **Date:** 2026-10-28 · **Epic:** E02 (policy), E07 (implementation)

## Context

With polling only, Absurd took 135 ms on average from spawn to start (255 ms p95); a `LISTEN`/`NOTIFY` prototype took 4 ms. But PostgreSQL notifications can be lost: on failover, or when the listening connection dies silently. They are delivered only at commit, need a session connection (not a transaction-mode pooler), and serialise committing transactions that send them. And a full notification queue (8 GB by default, filled by a listener that stops consuming) is not a lost hint: `NOTIFY` then fails at commit, which **aborts the transaction that sent it**. pgtask relies on a 30 s reconciliation poll behind its listener, so a dead listener cost 26 s on average.

## Decision

Push wake-ups (E07) are hints:

- a notification carries no state that a worker acts on without reading the database (at most a queue name), and is sent in the same transaction as the change it announces, so it can't arrive before the change is visible;
- every waiting worker also wakes at `next_due_at` from `tick` or after a poll interval, whichever is sooner;
- no guarantee depends on a notification arriving, arriving once, or arriving at all;
- a notification that can't be queued fails the transaction that sent it, visibly: the change it announced rolls back with it, and the caller retries as after any failed transaction. E07 stops notifying while the queue is more than half full (`pg_notification_queue_usage()`), which makes this rare but can't rule it out, since the queue can fill between that check and the commit, all the more behind a long caller transaction. If measurements show that isn't enough, E07 decouples notifications from the API transaction (a separate notifier that reads committed changes) rather than let a hint fail real work.

**Result notifications are opt-in per task** (decided after the review's measurements, built on `ws/notify-security`): `NOTIFY` serializes every notifying commit in the cluster, so a completion notifies only a task that asked, through the enqueue option `notify_result` or later through `watch_result(task_id)`. The order that makes it race-free: the client commits its `LISTEN`, then calls `watch_result`, which marks the task under the row lock its completion takes, then reads the task with a fresh snapshot. A completion that committed before the mark is visible to that read; one after it notifies. The result is always read from the database. Wake-up notifications stay as they are until the durable-server measurement says otherwise.

**Accepted for round 3, not built:** wake-ups by idle arming. Producers notify a shard only while one of its workers is armed (idle and listening), so a busy system sends no wake-ups and an idle one is woken at once. It needs no lost wake-up at any isolation level, producers that never block on workers and workers that never wait on producers, a TLA+ model with a broken variant per requirement before its SQL, and a durable-server measurement. Until it lands, wake-ups ship as above, with the per-queue switch.

## Consequences

- Wake-up latency is low when notifications work, and bounded by the poll interval when they don't.
- Lost and duplicated notifications are harmless ([failure model](../docs/spec/failure-model.md#notifications)), which also lets E07 coalesce them freely. A full queue is not harmless: it fails transactions until listeners drain it, so E07 must keep listeners consuming and report the queue's usage.
- Each worker process needs one session connection for `LISTEN`. E07 must measure the commit-time cost of `NOTIFY` at high rates and coalesce if needed.
