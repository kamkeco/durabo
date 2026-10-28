# ADR 0004 · Notifications are hints, never state

**Status:** proposed, for acceptance at the E02 review · **Date:** 2026-10-28 · **Epic:** E02 (policy), E07 (implementation)

## Context

With polling only, Absurd took 135 ms on average from spawn to start (255 ms p95); a `LISTEN`/`NOTIFY` prototype took 4 ms. But PostgreSQL notifications can be lost: on failover, when the listening connection dies silently, when the notification queue fills. They are delivered only at commit, need a session connection (not a transaction-mode pooler), and serialise committing transactions that send them. pgtask relies on a 30 s reconciliation poll behind its listener, so a dead listener cost 26 s on average.

## Decision

Push wake-ups (E07) are hints:

- a notification carries no state that a worker acts on without reading the database (at most a queue name), and is sent in the same transaction as the change it announces, so it can't arrive before the change is visible;
- every waiting worker also wakes at `next_due_at` from `tick` or after a poll interval, whichever is sooner;
- no guarantee depends on a notification arriving, arriving once, or arriving at all.

## Consequences

- Wake-up latency is low when notifications work, and bounded by the poll interval when they don't.
- Lost and duplicated notifications are harmless ([failure model](../docs/spec/failure-model.md#notifications)), which also lets E07 coalesce them freely.
- Each worker process needs one session connection for `LISTEN`. E07 must measure the commit-time cost of `NOTIFY` at high rates and coalesce if needed.
