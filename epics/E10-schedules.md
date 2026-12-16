# E10 · Schedules

**Size:** M · **Wave:** 2 · **Depends on:** [E05](E05-maintenance-off-the-hot-path.md)

## Goal

Recurring workflows from cron expressions and time zones, fired exactly once per occurrence by whichever worker gets there first, with explicit policies for missed and overlapping runs.

## Why

- A local time may occur twice or never occur at all. Worker downtime and schedule edits add more cases where the engine must choose exactly which occurrences to run.
- An invalid schedule must never interrupt healthy schedules sharing its batch.

## Scope

- **Cron and interval schedules,** with IANA time zones, and specified behaviour for local times that daylight saving skips or repeats.
- **Fire times computed in SQL,** using PostgreSQL's time-zone database, so every SDK agrees.
- **Missed-run policies:** skip, run once for the latest, or catch up a bounded number.
- **Overlap policies:** allow, skip while the previous occurrence is still running, or queue one.
- **Occurrences as ordinary tasks,** keyed by schedule and fire time, each created in the same transaction that advances its schedule.
- **Schedules declared in code,** which SDKs reconcile at startup (create, update or remove). There's also an administrative API, pause and resume, and a preview of the next N fire times.
- **Validation** when a schedule is written, and isolation per schedule in `tick` ([E05](E05-maintenance-off-the-hot-path.md)).

## Done when

- [x] Property tests agree with a reference cron implementation on every fire time across ten years of daylight-saving changes, in at least 20 time zones.
- [x] Fifty workers racing to fire one occurrence create exactly one task.
- [x] [Injecting a schedule that cannot fire](../e2e/tests/schedules/quarantine.e2e.ts) quarantines that schedule alone. Every other schedule keeps firing.
- [x] After three days of downtime, each missed-run policy creates exactly the occurrences it specifies.
