import ael
import ael.ref
import ael.impl

ael.Invariant("lease_fence") {
    title = "Only a live holder writes"
    statement = "A running task has exactly one current lease and open attempt. Lock the task FOR NO KEY UPDATE, verify running, epoch and token, and require expiry strictly after the post-lock clock. Hold the lock to commit every mutation. Renew cannot revive an expired lease."
    category = "safety"
    scope = [ref.component("engine")]
    description = "Lock the narrow lease row FOR SHARE when expiry can be stale. Serialize multi-task writes by descending task ID, child before parent on completion. Same-millisecond UUIDv7 ties can deadlock. Retry the whole transaction."
}

impl.Bind(ref.invariant("lease_fence")) {
    verified_by = [
        impl.file("specs/LeaseFencing.tla")
        impl.file("e2e/tests/engine/fencing.e2e.ts")
        impl.file("e2e/tests/engine/fence-clock.e2e.ts")
        impl.file("conformance/scenarios/fencing/lease-ends-at-expiry.json")
    ]
}

ael.Invariant("one_answer") {
    title = "Lost replies do not repeat effects"
    statement = "Retain operation, token, request identity and exact response on the ended attempt. A failed fence can replay only a matching task, epoch, token, operation and jsonb-equal arguments. Compare times by instant. Return the stored answer without writing, including the original due time. Any mismatch or missing evidence loses the lease."
    description = "Hash the small arguments with SHA-256 over jsonb text after recursively trimming numeric scale. Compare large values directly with the retained copy. Tick has no client request. A wait registration stores seq and name on the attempt so the resolver can be checked even after it removes the wait."
    category = "consistency"
    scope = [ref.component("engine")]
}

impl.Bind(ref.invariant("one_answer")) {
    verified_by = [
        impl.file("e2e/tests/engine/replies.e2e.ts")
        impl.file("e2e/tests/layout/answers.e2e.ts")
        impl.file("conformance/scenarios/fencing/lost-reply-replayed.json")
    ]
}

ael.Invariant("attempt_charges") {
    title = "Monotone fencing and separate budgets"
    statement = "Only a claim increments epoch. Each attempt ends once. failures + losses ≤ epoch − reset_epoch. Handler failures and live attempt deadlines can use attempts. Lease losses use the separate max_losses budget even with retry none. Suspension, release and enforced cancellation are free."
    category = "safety"
    scope = [ref.component("engine")]
}

impl.Bind(ref.invariant("attempt_charges")) {
    verified_by = [
        impl.file("specs/LeaseFencing.tla")
        impl.file("e2e/tests/engine/recovery.e2e.ts")
        impl.file("e2e/tests/engine/retries.e2e.ts")
        impl.file("e2e/tests/engine/runs.e2e.ts")
    ]
}

ael.Invariant("first_answer") {
    title = "Fenced first write or one resolver"
    statement = "Each numbered call has one kind, name and first stored answer in a run. Only a live holder or the resolver of its registered wait may record it. A replay never overwrites that answer."
    category = "safety"
    scope = [ref.component("engine")]
}

impl.Bind(ref.invariant("first_answer")) {
    verified_by = [
        impl.file("e2e/tests/engine/checkpoints.e2e.ts")
        impl.file("e2e/tests/engine/checkpoint-kinds.e2e.ts")
        impl.file("e2e/tests/waits/replay.e2e.ts")
        impl.file("conformance/scenarios/fencing/first-write-wins.json")
    ]
}

ael.Measure("missed_heads") {
    title = "Unclaimable head budget"
    statement = "Rejected or locked heads probed in one claim walk."
    scope = [ref.component("engine")]
    unit = "heads"
}

impl.Bind(ref.measure("missed_heads")) {
    verified_by = [impl.file("e2e/tests/claims/locked.e2e.ts"), impl.file("e2e/tests/flow/giveup.e2e.ts")]
}

ael.Invariant("eligible_heads") {
    title = "Claim from served ready heads"
    statement = "Only take due ready work for the supplied queue and (task, handler_version) capabilities. Recheck after locking. Never promote scheduled work in claim. Fail expired start or total deadlines before starting an attempt."
    category = "budget"
    scope = [ref.component("engine")]
    bounds = [
        ael.Bound { measure = ref.measure("missed_heads"), op = "<=", limit = 100, workload = "One claim walk, separate allowance of 100 expired heads" }
    ]
    assumes = [ref.assumption("vacuum")]
}

impl.Bind(ref.invariant("eligible_heads")) {
    verified_by = [
        impl.file("e2e/tests/claims/aging.e2e.ts")
        impl.file("e2e/tests/claims/capabilities.e2e.ts")
        impl.file("e2e/tests/claims/late.e2e.ts")
        impl.file("e2e/tests/claims/locked.e2e.ts")
        impl.file("e2e/tests/claims/envelope.e2e.ts")
    ]
}

ael.State(ref.component("engine"), "task") {
    title = "Task lifecycle"
    statement = "Insert ready when due, scheduled when delayed, or held on applicable pressure. Final states fix expiry. Retention deletes an eligible final history. Rerun creates a distinct task."
    form = "store"
    persistence = "disk"
    concurrency = "mvcc"
    phases = ["scheduled", "ready", "held", "running", "waiting", "quarantined", "succeeded", "failed", "cancelled"]
    transitions = [
        ael.Transition { from = "scheduled", to = "ready", via = [ref.component("maintenance").operation("tick")], condition = "run_at reached" }
        ael.Transition { from = "ready", to = "held", via = [ref.component("engine").operation("claim")], condition = "Slot or token unavailable" }
        ael.Transition { from = "held", to = "ready", via = [ref.component("flow").operation("admit")], condition = "Limit released, removed or jointly admitted" }
        ael.Transition { from = "ready", to = "running", via = [ref.component("engine").operation("claim")], condition = "Create next epoch, attempt and lease" }
        ael.Transition { from = "running", to = "running", via = [
                ref.component("engine").operation("renew")
                ref.component("engine").operation("checkpoint")
                ref.component("engine").operation("control")
            ], condition = "Renew, durable progress, elapsed sleep or first cancellation request" }
        ael.Transition { from = "running", to = "succeeded", via = [ref.component("engine").operation("finish")], condition = "Completion wins even with a pending cancellation" }
        ael.Transition { from = "running", to = "waiting", via = [ref.component("signals").operation("wait")], condition = "No immediate result and time remains" }
        ael.Transition { from = "waiting", to = "ready", via = [ref.component("signals").operation("resolve")], condition = "Checkpoint the unique answer and wake" }
        ael.Transition { from = "running", to = "scheduled", via = [
                ref.component("engine").operation("finish")
                ref.component("maintenance").operation("reap")
                ref.component("engine").operation("checkpoint")
                ref.component("signals").operation("continue_run")
            ], condition = "Delayed retry, durable sleep or delayed fresh run" }
        ael.Transition { from = "running", to = "ready", via = [
                ref.component("engine").operation("finish")
                ref.component("maintenance").operation("reap")
                ref.component("engine").operation("checkpoint")
                ref.component("signals").operation("continue_run")
            ], condition = "Immediate retry, release, due sleep or fresh run" }
        ael.Transition { from = "running", to = "quarantined", via = [
                ref.component("engine").operation("finish")
                ref.component("maintenance").operation("reap")
                ref.component("engine").operation("checkpoint")
                ref.component("versions").operation("patch")
            ], condition = "Unsafe replay, corrupt record or exhausted recovery budget" }
        ael.Transition { from = "running", to = "failed", via = [ref.component("engine").operation("finish"), ref.component("maintenance").operation("reap")], condition = "No retry or total deadline" }
        ael.Transition { from = "running", to = "cancelled", via = [
                ref.component("engine").operation("finish")
                ref.component("maintenance").operation("reap")
                ref.component("engine").operation("checkpoint")
                ref.component("signals").operation("wait")
                ref.component("signals").operation("continue_run")
            ], condition = "Acknowledge, enforce or honor a pending request" }
        ael.Transition { from = "scheduled", to = "failed", via = [ref.component("maintenance").operation("tick")], condition = "Start or total deadline where applicable" }
        ael.Transition { from = "ready", to = "failed", via = [ref.component("maintenance").operation("tick"), ref.component("engine").operation("claim")], condition = "Start or total deadline where applicable" }
        ael.Transition { from = "held", to = "failed", via = [ref.component("maintenance").operation("tick")], condition = "Start or total deadline where applicable" }
        ael.Transition { from = "waiting", to = "failed", via = [ref.component("maintenance").operation("tick")], condition = "Start or total deadline where applicable" }
        ael.Transition { from = "scheduled", to = "cancelled", via = [ref.component("engine").operation("control"), ref.component("signals").operation("cascade")], condition = "Cancel without a lease" }
        ael.Transition { from = "ready", to = "cancelled", via = [ref.component("engine").operation("control"), ref.component("signals").operation("cascade")], condition = "Cancel without a lease" }
        ael.Transition { from = "held", to = "cancelled", via = [ref.component("engine").operation("control"), ref.component("signals").operation("cascade")], condition = "Cancel without a lease" }
        ael.Transition { from = "waiting", to = "cancelled", via = [ref.component("engine").operation("control"), ref.component("signals").operation("cascade")], condition = "Cancel without a lease" }
        ael.Transition { from = "quarantined", to = "cancelled", via = [ref.component("engine").operation("control"), ref.component("signals").operation("cascade")], condition = "Cancel without a lease" }
        ael.Transition { from = "scheduled", to = "quarantined", via = [ref.component("maintenance").operation("tick")], condition = "An isolated maintenance error permits quarantine" }
        ael.Transition { from = "ready", to = "quarantined", via = [ref.component("maintenance").operation("tick")], condition = "An isolated maintenance error permits quarantine" }
        ael.Transition { from = "held", to = "quarantined", via = [ref.component("maintenance").operation("tick")], condition = "An isolated maintenance error permits quarantine" }
        ael.Transition { from = "waiting", to = "quarantined", via = [ref.component("maintenance").operation("tick")], condition = "An isolated maintenance error permits quarantine" }
        ael.Transition { from = "failed", to = "ready", via = [ref.component("engine").operation("control")], condition = "Resume keeps epoch and history, resets counters and clears start and total deadlines" }
        ael.Transition { from = "cancelled", to = "ready", via = [ref.component("engine").operation("control")], condition = "Resume keeps epoch and history, resets counters and clears start and total deadlines" }
        ael.Transition { from = "quarantined", to = "ready", via = [ref.component("engine").operation("control")], condition = "Resume keeps epoch and history, resets counters and clears start and total deadlines" }
    ]
    preserves = [ref.invariant("lease_fence"), ref.invariant("attempt_charges")]
}

impl.Bind(ref.component("engine").state("task")) {
    code = [
        impl.file("sql/ripresa/050_tables.sql")
        impl.file("sql/ripresa/060_constraints.sql")
        impl.file("sql/ripresa/100_queues.sql")
        impl.file("sql/ripresa/110_enqueue.sql")
        impl.file("sql/ripresa/950_admin.sql")
    ]
}

ael.State(ref.component("engine"), "attempt") {
    title = "Attempt outcome and response"
    statement = "One row per (task_id, epoch) with worker, start and end. A continued run succeeds without finishing the logical task. Expiry records lost even when cancellation wins."
    form = "store"
    persistence = "disk"
    concurrency = "mvcc"
    phases = [
        "running"
        "succeeded"
        "failed"
        "lost"
        "released"
        "suspended"
        "waiting"
        "cancelled"
        "quarantined"
    ]
    transitions = [
        ael.Transition { from = "running", to = "succeeded", via = [ref.component("engine").operation("finish"), ref.component("signals").operation("continue_run")] }
        ael.Transition { from = "running", to = "failed", via = [ref.component("engine").operation("finish"), ref.component("maintenance").operation("reap")] }
        ael.Transition { from = "running", to = "lost", via = [ref.component("maintenance").operation("reap")] }
        ael.Transition { from = "running", to = "released", via = [ref.component("engine").operation("finish")] }
        ael.Transition { from = "running", to = "suspended", via = [ref.component("engine").operation("checkpoint")] }
        ael.Transition { from = "running", to = "waiting", via = [ref.component("signals").operation("wait")] }
        ael.Transition { from = "running", to = "cancelled", via = [
                ref.component("engine").operation("finish")
                ref.component("maintenance").operation("reap")
                ref.component("engine").operation("checkpoint")
                ref.component("signals").operation("wait")
                ref.component("signals").operation("continue_run")
            ] }
        ael.Transition { from = "running", to = "quarantined", via = [
                ref.component("engine").operation("finish")
                ref.component("engine").operation("checkpoint")
                ref.component("versions").operation("patch")
            ] }
    ]
    preserves = [ref.invariant("one_answer"), ref.invariant("attempt_charges")]
}

impl.Bind(ref.component("engine").state("attempt")) {
    code = [
        impl.file("sql/ripresa/050_tables.sql")
        impl.file("sql/ripresa/055_attempt_responses.sql")
        impl.file("sql/ripresa/300_leases.sql")
        impl.file("sql/ripresa/410_tick_running.sql")
    ]
}

ael.State(ref.component("engine"), "lease") {
    title = "Narrow renewable lease"
    statement = "One unindexed expiry and granted length per running task. fillfactor 10 leaves room for HOT updates. Indexing the changing expiry or token would amplify every renewal."
    form = "store"
    persistence = "disk"
    concurrency = "mvcc"
    preserves = [ref.invariant("lease_fence")]
}

impl.Bind(ref.component("engine").state("lease")) {
    code = [
        impl.file("sql/ripresa/050_tables.sql")
        impl.file("sql/ripresa/200_claim.sql")
        impl.file("sql/ripresa/300_leases.sql")
    ]
}

ael.State(ref.component("engine"), "records") {
    title = "Run checkpoints"
    statement = "Nonnegative seq is the program-order address. Page after seq in ascending order up to 1000. Patch records use a separate negative range. Continue clears the old run. Resume preserves it."
    form = "log"
    persistence = "disk"
    concurrency = "mvcc"
    preserves = [ref.invariant("first_answer")]
}

impl.Bind(ref.component("engine").state("records")) {
    code = [impl.file("sql/ripresa/050_tables.sql"), impl.file("sql/ripresa/310_checkpoints.sql")]
}

ael.Operation(ref.component("engine"), "enqueue") {
    title = "Enqueue atomically"
    statement = "Validate every batch item before locking, create a missing queue on first use and snapshot retry, deadlines, handler version and loss budget. Allocate UUIDv7 identity and reserve any queue-scoped idempotency key under lock."
    effects = ["io"]
    interface = ref.interface("protocol")
    writes = [ref.component("engine").state("task")]
    calls = [ref.component("versions").operation("check_drain"), ref.component("flow").operation("outstanding")]
    post = [
        "Commit all items or none, returning request order from index zero. A live duplicate returns the original ID with created=false. Check key expiry after locking. Retain the key through deletion and its further reservation interval."
    ]
    errors = {
        "22023" = "Reject invalid options, including delay_ms with run_at."
        "RP001" = "Outstanding cap reached. Roll back the batch."
        "RP004" = "Cannot create a new task for a drained version."
    }
    preserves = [ref.invariant("portable"), ref.invariant("snapshots")]
}

impl.Bind(ref.component("engine").operation("enqueue")) {
    code = [impl.file("sql/ripresa/100_queues.sql"), impl.file("sql/ripresa/110_enqueue.sql")]
    verified_by = [
        impl.file("e2e/tests/engine/lifecycle.e2e.ts")
        impl.file("e2e/tests/flow/admission.e2e.ts")
        impl.file("e2e/tests/maintenance/retention.e2e.ts")
    ]
}

ael.Operation(ref.component("engine"), "claim") {
    title = "Bounded routed claim"
    statement = "Probe the partial tasks_ready index per served route and merge heads by max(run_at,enqueued_at) minus priority seconds, then run_at and UUID. Backdating buys no seniority. A release preserves place. Lock task and necessary parent with SKIP LOCKED."
    effects = ["io"]
    interface = ref.interface("protocol")
    writes = [
        ref.component("engine").state("task")
        ref.component("engine").state("lease")
        ref.component("engine").state("attempt")
    ]
    preserves = [ref.invariant("eligible_heads"), ref.invariant("lease_fence"), ref.invariant("attempt_charges")]
    calls = [ref.component("flow").operation("take")]
    pre = ["A paused or unknown queue returns no work. Accept at most 1000 capabilities and 1000 tasks."]
    post = [
        "Each success increments epoch and returns the token, database time, run, expiry and earlier run or total deadline. Aging bounds overtaking arrivals, never elapsed wait."
        "A bound sets more on actual rows. Empty give-up emits task_id NULL and more true. Back off only that shard. An ordinary empty response may idle."
    ]
}

impl.Bind(ref.component("engine").operation("claim")) {
    code = [impl.file("sql/ripresa/050_tables.sql"), impl.file("sql/ripresa/200_claim.sql")]
    verified_by = [
        impl.file("e2e/tests/claims/backlogs-unserved.e2e.ts")
        impl.file("e2e/tests/claims/backlogs-history.e2e.ts")
        impl.file("e2e/tests/claims/backlogs-due.e2e.ts")
        impl.file("e2e/tests/flow/giveup.e2e.ts")
    ]
}

ael.Operation(ref.component("engine"), "renew") {
    title = "Renew live rows only"
    statement = "Visit distinct IDs descending without waiting. Test each locked lease at a fresh fence time and compute expiry from that time."
    effects = ["io"]
    interface = ref.interface("protocol")
    reads = [ref.component("engine").state("task")]
    writes = [ref.component("engine").state("lease")]
    preserves = [ref.invariant("lease_fence"), ref.invariant("clock_control")]
    errors = {
        "busy" = "Skip contention and retry soon. No extension."
        "lost" = "Abort. No stale revival."
        "cancel_requested" = "Stop work and acknowledge after it settles."
    }
}

impl.Bind(ref.component("engine").operation("renew")) {
    code = [impl.file("sql/ripresa/300_leases.sql"), impl.file("sql/ripresa/005_clock.sql")]
    verified_by = [impl.file("e2e/tests/engine/hot.e2e.ts"), impl.file("e2e/tests/engine/fence-clock.e2e.ts")]
}

ael.Operation(ref.component("engine"), "checkpoint") {
    title = "Record a step or suspend"
    statement = "put_checkpoint accepts a step with exactly one ok or error field. A new checkpoint resets progress. sleep stores its absolute wake instant and releases the lease atomically. Replay at or past the stored instant returns elapsed without suspension."
    effects = ["io"]
    interface = ref.interface("protocol")
    writes = [
        ref.component("engine").state("task")
        ref.component("engine").state("lease")
        ref.component("engine").state("attempt")
        ref.component("engine").state("records")
    ]
    preserves = [ref.invariant("first_answer"), ref.invariant("lease_fence"), ref.invariant("one_answer")]
    errors = {
        "exists" = "Return the stored answer."
        "conflict" = "Kind or name differs. Do not overwrite."
        "quarantined" = "Corrupt stored schema. End and release once."
        "lease_lost" = "No further writes."
    }
}

impl.Bind(ref.component("engine").operation("checkpoint")) {
    code = [impl.file("sql/ripresa/310_checkpoints.sql")]
    verified_by = [impl.file("e2e/tests/engine/checkpoints.e2e.ts"), impl.file("e2e/tests/sdk-python/sleep.e2e.ts")]
}

ael.Operation(ref.component("engine"), "finish") {
    title = "End an attempt exactly once"
    statement = "Complete, fail, release, quarantine or acknowledge cancellation under the fence. A request wins over failure or release. Retry a retryable failure while failures < max_attempts and policy permits. A retry due at or after the total deadline fails."
    effects = ["io"]
    interface = ref.interface("protocol")
    writes = [
        ref.component("engine").state("task")
        ref.component("engine").state("lease")
        ref.component("engine").state("attempt")
    ]
    preserves = [ref.invariant("lease_fence"), ref.invariant("one_answer"), ref.invariant("attempt_charges")]
    calls = [ref.component("agents").operation("charge")]
    description = "Fixed delay or capped exponential base × factor^(failures−1), subtract up to the jitter fraction using numeric arithmetic and floor to milliseconds. No delay means ready now."
    post = ["Revoke the lease and record outcome, response and transition together."]
    errors = {
        "lease_lost" = "Only exact read-only response replay is allowed."
    }
}

impl.Bind(ref.component("engine").operation("finish")) {
    code = [impl.file("sql/ripresa/300_leases.sql"), impl.file("sql/ripresa/055_attempt_responses.sql")]
    verified_by = [impl.file("e2e/tests/engine/replies.e2e.ts"), impl.file("e2e/tests/engine/retries.e2e.ts")]
}

ael.Operation(ref.component("engine"), "control") {
    title = "Cancel, resume or rerun"
    statement = "First cancellation request freezes request time and lease length. Later requests and renewals cannot defer enforcement. A waiting cancellation resolves its wait. Resume resets reset_epoch to epoch, failures and losses to zero. Rerun enqueues a new identity."
    effects = ["io"]
    interface = ref.interface("protocol")
    writes = [ref.component("engine").state("task")]
    preserves = [ref.invariant("attempt_charges")]
    errors = {
        "already_finished" = "Cancel is a no-op."
        "not_found" = "The record may have expired."
    }
}

impl.Bind(ref.component("engine").operation("control")) {
    code = [impl.file("sql/ripresa/950_admin.sql"), impl.file("sql/ripresa/410_tick_running.sql")]
    verified_by = [
        impl.file("e2e/tests/engine/admin.e2e.ts")
        impl.file("e2e/tests/engine/runs.e2e.ts")
        impl.file("e2e/tests/cli/rerun.e2e.ts")
    ]
}

ael.Decision("loss_budget") {
    title = "Separate crash recovery from user retries"
    statement = "Charge losses in running_rows only. Retry after 0, 1, 10 and then 60 seconds without jitter. Quarantine at max_losses, default 10."
    rationale = "A worker crash must survive max_attempts=1. A repeatedly crashing task must eventually leave circulation."
    governs = [ref.component("maintenance").operation("reap"), ref.component("engine").operation("finish")]
    rejected_alternatives = {
        "charge_failures" = "An outage could permanently fail work with retries disabled."
        "unlimited" = "A poison task could kill successive workers indefinitely."
    }
}

ael.Decision("ready_index") {
    title = "Bounded merge over a partial index"
    statement = "Probe the ready index by capability and skip unavailable heads. Keep rejected row locks until transaction end."
    rationale = "No history scan is required. A claim should run in a short transaction because rejected locks can briefly make renew busy."
    governs = [ref.component("engine").operation("claim")]
    rejected_alternatives = {
        "subtransaction_per_head" = "Per-row savepoints released locks earlier but caused severe concurrent claim contention."
        "absolute_priority" = "Continually arriving higher priorities can starve earlier work."
    }
    assumes = [ref.assumption("vacuum")]
}

ael.Flow("takeover") {
    title = "Recover a dead worker"
    statement = "Expiry is decisive before cleanup. Recovery makes progress when workers keep ticking."
    mode = "recovery"
    trigger = "Worker stops renewing"
    steps = [
        ael.Step(ref.component("maintenance").operation("reap")) { action = "Lock and end the attempt once, honoring cancellation, total deadline and loss budget." }
        ael.Step(ref.component("maintenance").operation("tick")) { action = "Promote after any recovery delay." }
        ael.Step(ref.component("engine").operation("claim")) { action = "Grant a fresh epoch to a capable worker." }
        ael.Step(ref.component("engine").operation("checkpoint")) { action = "Replay stored answers. A superseded writer cannot append." }
    ]
    recovers = [ref.component("engine").state("task"), ref.component("engine").state("lease")]
    preserves = [ref.invariant("lease_fence"), ref.invariant("attempt_charges")]
}

impl.Bind(ref.flow("takeover")) {
    verified_by = [
        impl.file("e2e/tests/engine/recovery.e2e.ts")
        impl.file("conformance/scenarios/fencing/paused-past-lease.json")
    ]
}
