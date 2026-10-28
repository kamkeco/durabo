# E10 · Schedules

**Size:** M · **Wave:** 2 · **Depends on:** [E05](E05-maintenance-off-the-hot-path.md)

## Goal

Recurring workflows from cron expressions and time zones, fired exactly once per occurrence by whichever worker gets there first, with explicit policies for missed and overlapping runs.

## Why

- Absurd offers cron only as a documented pattern (#72). pgtask embeds a scheduler in its workers, but one schedule it couldn't decode stopped every schedule in the database ([pgtask report §4](../research/pgtask-report.md#4-one-bad-value)).
- Daylight-saving changes, downtime and edited definitions make schedule semantics harder than parsing cron ([Astra report](../research/astra-report.md), §5 item 10).

## Scope

- **Cron and interval schedules,** with IANA time zones, and specified behaviour for local times that daylight saving skips or repeats.
- **Fire times computed in SQL,** using PostgreSQL's time-zone database, so every SDK agrees. The Opus report suggested computing them in the SDK, but two SDKs could then disagree.
- **Missed-run policies:** skip, run once for the latest, or catch up a bounded number.
- **Overlap policies:** allow, skip while the previous occurrence is still running, or queue one.
- **Occurrences as ordinary tasks,** keyed by schedule and fire time, each created in the same transaction that advances its schedule.
- **Schedules declared in code,** which SDKs reconcile at startup (create, update or remove). There's also an administrative API, pause and resume, and a preview of the next N fire times.
- **Validation** when a schedule is written, and isolation per schedule in `tick` ([E05](E05-maintenance-off-the-hot-path.md)).

## Done when

- [ ] Property tests agree with a reference cron implementation on every fire time across ten years of daylight-saving changes, in at least 20 time zones.
- [ ] Fifty workers racing to fire one occurrence create exactly one task.
- [ ] A schedule that can't be fired (injected) is quarantined, and every other schedule keeps firing, as in part C of [`p5_poison.py`](../research/pgtask/p5_poison.py).
- [ ] After three days of downtime, each missed-run policy creates exactly the occurrences it specifies.
