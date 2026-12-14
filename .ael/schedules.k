import ael
import ael.ref
import ael.impl

ael.Invariant("once_per_fire") {
    title = "Advance only with a resolved occurrence"
    statement = "Watermarks advance monotonically under the schedule lock across retries, clock rollback, pause and redefinition. Each fire time creates at most one ordinary task while the reservation survives. A queue or key conflict must never silently discard due work."
    category = "safety"
    scope = [ref.component("schedules")]
}

impl.Bind(ref.invariant("once_per_fire")) {
    verified_by = [
        impl.file("e2e/tests/schedules/race.e2e.ts")
        impl.file("e2e/tests/schedules/clock.e2e.ts")
        impl.file("e2e/tests/schedules/handled.e2e.ts")
        impl.file("e2e/tests/schedules/backpressure.e2e.ts")
        impl.file("e2e/tests/schedules/reserved.e2e.ts")
    ]
}

ael.Measure("occurrences") {
    title = "Firing allowance"
    statement = "Maximum occurrences created for one schedule across all batches of one tick."
    scope = [ref.component("schedules")]
    unit = "tasks"
}

impl.Bind(ref.measure("occurrences")) {
    verified_by = [impl.file("e2e/tests/schedules/cap.e2e.ts")]
}

ael.Invariant("calendar_cost") {
    title = "Bound catch-up after downtime"
    statement = "Jump past a long missed interval. Read only the retained suffix plus a bounded on-time batch. A later pass can resume from next_fire_at."
    category = "budget"
    scope = [ref.component("schedules")]
    bounds = [
        ael.Bound { measure = ref.measure("occurrences"), op = "<=", limit = 10, workload = "one schedule per tick" }
    ]
}

impl.Bind(ref.invariant("calendar_cost")) {
    verified_by = [
        impl.file("e2e/tests/schedules/missed-cost.e2e.ts")
        impl.file("e2e/tests/schedules/cap.e2e.ts")
        impl.file("e2e/tests/schedules/bounds.e2e.ts")
    ]
}

ael.State(ref.component("schedules"), "ledger") {
    title = "Schedule definition and progress"
    statement = "Keep the normalized spec, owner, next and pending fire times, handled_through, last task, counters and most recent error. Deleting the schedule leaves created tasks intact."
    form = "store"
    persistence = "disk"
    concurrency = "mvcc"
    phases = ["active", "paused", "quarantined"]
    transitions = [
        ael.Transition { from = "active", to = "paused", via = [ref.component("schedules").operation("control")], condition = "Drop pending occurrence" }
        ael.Transition { from = "quarantined", to = "paused", via = [ref.component("schedules").operation("control")], condition = "Operator pauses" }
        ael.Transition { from = "paused", to = "active", via = [ref.component("schedules").operation("control")], condition = "Restart strictly after max(now, handled_through)" }
        ael.Transition { from = "active", to = "quarantined", via = [ref.component("schedules").operation("fire")], condition = "Persistent fault isolated to this schedule" }
        ael.Transition { from = "quarantined", to = "active", via = [ref.component("schedules").operation("control"), ref.component("schedules").operation("declare")], condition = "Resume with missed policy or replace definition" }
    ]
    preserves = [ref.invariant("once_per_fire")]
}

impl.Bind(ref.component("schedules").state("ledger")) {
    code = [impl.file("sql/ripresa/810_schedules.sql")]
}

ael.Operation(ref.component("schedules"), "calendar") {
    title = "Compute one canonical sequence"
    statement = "Accept five-field cron or six with leading seconds in a canonical IANA zone (UTC default). Coalesce skipped local times at the first valid instant, choose the first occurrence of a repeated time. Instead every_ms advances in elapsed time from an anchor, default local midnight 2000-01-01. Stop at the timestamp ceiling. Preview up to 1000 without writing. Reconnect and refresh_time_zones after tzdata changes."
    effects = ["io"]
    interface = ref.interface("protocol")
}

impl.Bind(ref.component("schedules").operation("calendar")) {
    code = [
        impl.file("sql/ripresa/800_schedule_times.sql")
        impl.file("sql/ripresa/805_schedule_fire_times.sql")
        impl.file("sql/ripresa/840_schedule_read.sql")
    ]
    verified_by = [
        impl.file("e2e/tests/schedules/fire-times.e2e.ts")
        impl.file("e2e/tests/schedules/cron-days.e2e.ts")
        impl.file("e2e/tests/schedules/dst.e2e.ts")
        impl.file("e2e/tests/schedules/zones.e2e.ts")
        impl.file("e2e/tests/schedules/validation.e2e.ts")
    ]
}

ael.Operation(ref.component("schedules"), "declare") {
    title = "Reconcile one application owner"
    statement = "Normalize defaults and validate enqueue options including header room. Serialize owner changes with a written witness, lock schedules in order and read database time after waits. Replace only the owner's set, at most 1000 declarations. Identical definitions leave timing and audit untouched. Restart changed time specs beyond the watermark."
    effects = ["io"]
    interface = ref.interface("protocol")
    writes = [ref.component("schedules").state("ledger")]
    preserves = [ref.invariant("once_per_fire")]
}

impl.Bind(ref.component("schedules").operation("declare")) {
    code = [impl.file("sql/ripresa/810_schedules.sql"), impl.file("sql/ripresa/830_schedule_api.sql")]
    verified_by = [
        impl.file("e2e/tests/schedules/owners.e2e.ts")
        impl.file("e2e/tests/schedules/declare.e2e.ts")
        impl.file("e2e/tests/schedules/stale.e2e.ts")
        impl.file("e2e/tests/schedules/redefine.e2e.ts")
    ]
}

ael.Operation(ref.component("schedules"), "control") {
    title = "Pause, resume or delete"
    statement = "Audit operator intent and safe metadata. A pause drops a waiting occurrence and skips the pause interval. A resumed quarantine retains overdue work. Delete only the declaration."
    effects = ["io"]
    interface = ref.interface("protocol")
    writes = [ref.component("schedules").state("ledger")]
    preserves = [ref.invariant("once_per_fire")]
}

impl.Bind(ref.component("schedules").operation("control")) {
    code = [impl.file("sql/ripresa/830_schedule_api.sql")]
    verified_by = [
        impl.file("e2e/tests/schedules/audit.e2e.ts")
        impl.file("e2e/tests/schedules/handled.e2e.ts")
        impl.file("e2e/tests/schedules/quarantine.e2e.ts")
    ]
}

ael.Operation(ref.component("schedules"), "fire") {
    title = "Plan and enqueue due occurrences"
    statement = "Under job lock 50, lock schedule and previous occurrence as needed. Within grace_ms (default 60000) keep due occurrences. For older fires skip, take latest only if none on time (default) or catch_up the newest 1–1000 (default 10). With an unfinished predecessor including quarantine, allow overlap by default, skip or queue_one retaining the latest. Commit enqueue and watermark together."
    effects = ["io"]
    writes = [ref.component("schedules").state("ledger")]
    preserves = [ref.invariant("once_per_fire"), ref.invariant("calendar_cost")]
    post = [
        "Set run_at to fire time, ripresa-schedule and ripresa-fire-at headers, and reserved key ripresa:schedule:<name>@<UTC fire time>. Count a matching key as existed and a foreign holder as dropped."
    ]
    errors = {
        "RP001" = "Full queue leaves the occurrence due."
        "55P03" = "Use NOWAIT and 10 ms lock timeout. Count contention and retry later."
        "RP004" = "Quarantine a drained version. Bisect other data faults, park an unwritable schedule with exponential backoff from 1 s to 1 h. Abort the tick on fatal errors."
    }
}

impl.Bind(ref.component("schedules").operation("fire")) {
    code = [impl.file("sql/ripresa/820_schedule_tick.sql")]
    verified_by = [
        impl.file("e2e/tests/schedules/tick.e2e.ts")
        impl.file("e2e/tests/schedules/policies.e2e.ts")
        impl.file("e2e/tests/schedules/backpressure.e2e.ts")
        impl.file("e2e/tests/schedules/quarantine.e2e.ts")
        impl.file("e2e/tests/schedules/plans.e2e.ts")
    ]
}

ael.Decision("database_calendar") {
    title = "Share a single calendar and watermark"
    statement = "Compute fire times in SQL and materialize ordinary tasks under reserved keys."
    rationale = "PostgreSQL supplies one zone database. A monotone ledger also covers skipped and pending occurrences across a clock reversal."
    governs = [ref.component("schedules").operation("calendar"), ref.component("schedules").operation("fire")]
    rejected_alternatives = {
        "worker_cron" = "Different zone database releases or restart times would disagree."
        "key_alone" = "Skipped occurrences have no task key and retention can expire older keys."
    }
}
