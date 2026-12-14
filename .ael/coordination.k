import ael
import ael.ref
import ael.impl

ael.Measure("tick_scopes") {
    title = "Exception scope budget"
    statement = "Shared exception scopes opened in a tick."
    scope = [ref.component("maintenance")]
    unit = "subtransactions"
}

impl.Bind(ref.measure("tick_scopes")) {
    verified_by = [impl.file("e2e/tests/maintenance/bisection.e2e.ts"), impl.file("e2e/tests/maintenance/batches.e2e.ts")]
}

ael.Invariant("poison_isolation") {
    title = "One bad row cannot block the batch"
    statement = "Charge at most 48 exception scopes across jobs, reserving four for each remaining scoped job. Bisect data errors, resume unfinished splits, and quarantine or report and defer isolated failures. Fatal errors abort the transaction."
    category = "liveness"
    scope = [ref.component("maintenance")]
    bounds = [
        ael.Bound { measure = ref.measure("tick_scopes"), op = "<=", limit = 48, workload = "One call including retries within exception blocks" }
    ]
    assumes = [ref.assumption("progress")]
}

impl.Bind(ref.invariant("poison_isolation")) {
    verified_by = [
        impl.file("e2e/tests/maintenance/faults.e2e.ts")
        impl.file("e2e/tests/maintenance/bisection.e2e.ts")
        impl.file("e2e/tests/maintenance/recovery.e2e.ts")
        impl.file("e2e/tests/maintenance/gone-deferrals.e2e.ts")
    ]
}

ael.State(ref.component("maintenance"), "progress") {
    title = "Resumable maintenance"
    statement = "Job rows, deferrals and saved bisections distinguish pending, locked and failed work. A settled or vanished row must stop consuming retries. maintenance_errors preserves job, row, SQLSTATE and error context."
    form = "store"
    persistence = "disk"
    concurrency = "mvcc"
    preserves = [ref.invariant("poison_isolation")]
}

impl.Bind(ref.component("maintenance").state("progress")) {
    code = [impl.file("sql/ripresa/400_tick.sql"), impl.file("sql/ripresa/401_tick_run.sql")]
}

ael.Operation(ref.component("maintenance"), "tick") {
    title = "Advance due work"
    statement = "Try per-job advisory transaction locks. Seal eligible buckets before assigning an xid. Visit running, promote, schedules, deadlines, waits, cascade, flow, history, retention, buckets, metrics and stream_watches in order. The 100 ms default wall budget is soft. Logical due times use database clocks."
    effects = ["io"]
    interface = ref.interface("protocol")
    writes = [ref.component("maintenance").state("progress")]
    calls = [
        ref.component("maintenance").operation("reap")
        ref.component("schedules").operation("fire")
        ref.component("signals").operation("resolve")
        ref.component("signals").operation("cascade")
        ref.component("flow").operation("admit")
        ref.component("history").operation("move")
        ref.component("history").operation("retire")
        ref.component("telemetry").operation("fold")
    ]
    preserves = [ref.invariant("poison_isolation")]
    post = [
        "Use bounded indexed batches up to 500, lock dependencies without waiting and recheck at fence time. Return per-job counts, skipped jobs, errors, deferrals, remaining work, next_due_at and due_in_ms."
    ]
    errors = {
        "40001" = "Abort and rerun from a new snapshot. Deadlock has the same retry rule."
        "fatal" = "Propagate resource, connection, configuration or engine errors. Never quarantine a row for a server failure."
    }
}

impl.Bind(ref.component("maintenance").operation("tick")) {
    code = [
        impl.file("sql/ripresa/400_tick.sql")
        impl.file("sql/ripresa/401_tick_run.sql")
        impl.file("sql/ripresa/405_tick_promote.sql")
        impl.file("sql/ripresa/420_tick_deadlines.sql")
        impl.file("sql/ripresa/490_tick_api.sql")
    ]
    verified_by = [
        impl.file("e2e/tests/maintenance/idle-jobs.e2e.ts")
        impl.file("e2e/tests/maintenance/expiry.e2e.ts")
        impl.file("e2e/tests/maintenance/plans.e2e.ts")
        impl.file("e2e/tests/maintenance/drain.e2e.ts")
    ]
}

ael.Operation(ref.component("maintenance"), "reap") {
    title = "Reap, enforce or time out"
    statement = "With locks held, an expired or absent lease ends lost. Pending cancellation wins without charge, then total deadline, then recovery backoff or exhausted-budget quarantine. For a live lease enforce a due cancellation before total, run and progress deadlines."
    effects = ["io"]
    post = [
        "Never renew here. Enforce cancellation once the lease length captured by the first request elapses, even during continuous renewal."
        "Start deadlines run from initial run_at, total from enqueue, run from claim and progress from claim or a new checkpoint. A passed total deadline forbids retry."
    ]
    errors = {
        "recovery_budget_exhausted" = "Expose loss count to operators. Resume resets the budget."
    }
}

impl.Bind(ref.component("maintenance").operation("reap")) {
    code = [impl.file("sql/ripresa/410_tick_running.sql")]
    verified_by = [
        impl.file("e2e/tests/maintenance/expiry.e2e.ts")
        impl.file("e2e/tests/engine/recovery.e2e.ts")
        impl.file("e2e/tests/engine/fence-clock.e2e.ts")
    ]
}

ael.Decision("job_budget") {
    title = "Bisect failures outside the claim"
    statement = "Run set-based slices and persist partial splits within a shared budget."
    rationale = "Subtransactions are scarce under concurrency. An isolated error must leave enough budget for other jobs."
    governs = [ref.component("maintenance").operation("tick")]
    rejected_alternatives = {
        "per_row_exception" = "One exception block per item exhausts the subtransaction budget on ordinary clean work."
        "reap_in_claim" = "Failed maintenance would obstruct healthy ready routes."
    }
}

ael.Invariant("wait_once") {
    title = "One wait and one winning resolution"
    statement = "Lock the waiting task, then read the wait and messages or children in later statements. Writers advance mailbox_seq or wait_version to expose stale snapshots. A resolver checkpoints once and removes the wait in the same transaction."
    category = "safety"
    scope = [ref.component("signals")]
}

impl.Bind(ref.invariant("wait_once")) {
    verified_by = [
        impl.file("specs/WaitMailbox.tla")
        impl.file("e2e/tests/waits/interleavings.e2e.ts")
        impl.file("e2e/tests/waits/races.e2e.ts")
        impl.file("e2e/tests/waits/isolation.e2e.ts")
        impl.file("e2e/tests/waits/timeout-clock.e2e.ts")
    ]
}

ael.Invariant("child_owner") {
    title = "Ownership follows creation"
    statement = "Only a newly created child belongs to its parent. An existing idempotency target is never adopted. No final parent or abandoned run silently leaves children running forever."
    category = "safety"
    scope = [ref.component("signals")]
    assumes = [ref.assumption("progress")]
}

impl.Bind(ref.invariant("child_owner")) {
    verified_by = [
        impl.file("specs/ChildCancel.tla")
        impl.file("e2e/tests/waits/children.e2e.ts")
        impl.file("e2e/tests/waits/cascade.e2e.ts")
        impl.file("e2e/tests/waits/retention.e2e.ts")
    ]
}

ael.State(ref.component("signals"), "wait") {
    title = "Open wait"
    statement = "At most one open receive or child wait per task. A matching message or satisfied join can resolve in the registering call. A zero timeout never opens a wait."
    form = "store"
    persistence = "disk"
    concurrency = "mvcc"
    phases = ["registering", "open", "answered", "cancelled"]
    transitions = [
        ael.Transition { from = "registering", to = "answered", via = [ref.component("signals").operation("wait")], condition = "Immediate value or timeout" }
        ael.Transition { from = "registering", to = "open", via = [ref.component("signals").operation("wait")], condition = "Suspend and release lease" }
        ael.Transition { from = "registering", to = "cancelled", via = [ref.component("signals").operation("wait")], condition = "Pending cancellation" }
        ael.Transition { from = "open", to = "answered", via = [ref.component("signals").operation("resolve")], condition = "Message, child completion or due timeout" }
        ael.Transition { from = "open", to = "cancelled", via = [ref.component("engine").operation("control"), ref.component("signals").operation("cascade")], condition = "Cancel and retain the cancellation answer" }
    ]
    preserves = [ref.invariant("wait_once")]
}

impl.Bind(ref.component("signals").state("wait")) {
    code = [impl.file("sql/ripresa/500_waits.sql"), impl.file("sql/ripresa/530_wait_jobs.sql")]
}

ael.State(ref.component("signals"), "mailbox") {
    title = "Ordered task mail"
    statement = "Unconsumed messages retain task-local send order per topic through runs. The target task lock serializes producers. Queue-specific capacity bounds stored messages."
    form = "store"
    persistence = "disk"
    concurrency = "mvcc"
}

impl.Bind(ref.component("signals").state("mailbox")) {
    code = [impl.file("sql/ripresa/510_mailboxes.sql")]
}

ael.State(ref.component("signals"), "children") {
    title = "Owned children and abandoned work"
    statement = "A parent tracks owned children and keeps a final-parent marker until cascade completes. Abandoned waits carry next_idx so a large join can be cancelled in chunks."
    form = "store"
    persistence = "disk"
    concurrency = "mvcc"
    preserves = [ref.invariant("child_owner")]
}

impl.Bind(ref.component("signals").state("children")) {
    code = [impl.file("sql/ripresa/520_children.sql"), impl.file("sql/ripresa/530_wait_jobs.sql")]
}

ael.Operation(ref.component("signals"), "wait") {
    title = "Receive or join"
    statement = "Fence before inspecting history. Select the oldest matching message, or join 1–1000 distinct owned children in spawn order with mode all or first. Store compact mode, count and winning index and page wait_results separately."
    effects = ["io"]
    reads = [ref.component("signals").state("children")]
    writes = [ref.component("signals").state("wait"), ref.component("signals").state("mailbox")]
    preserves = [ref.invariant("wait_once")]
    post = [
        "Wait deadlines start after locking. Immediate outcomes retain the attempt. A suspended attempt does no more work."
    ]
    errors = {
        "RP005" = "Before recording, refuse a parent with no timeout or total deadline keeping the only slot needed by a blocked child with no deadline or slot. For first, all candidates must be blocked."
        "conflict" = "Recorded identity differs. Leave history unchanged."
    }
}

impl.Bind(ref.component("signals").operation("wait")) {
    code = [
        impl.file("sql/ripresa/500_waits.sql")
        impl.file("sql/ripresa/510_mailboxes.sql")
        impl.file("sql/ripresa/520_children.sql")
        impl.file("sql/ripresa/775_flow_waits.sql")
    ]
    verified_by = [
        impl.file("e2e/tests/waits/deadlock.e2e.ts")
        impl.file("e2e/tests/flow/waits.e2e.ts")
        impl.file("e2e/tests/waits/replay.e2e.ts")
    ]
}

ael.Operation(ref.component("signals"), "resolve") {
    title = "Send, finish or time out"
    statement = "A producer addresses a task by ID or queue and live key. Under target lock either deliver to a matching wait or queue by sequence. A durable send writes delivery and sender checkpoint together. A final child locks its parent and checks the join. Tick resolves due waits."
    effects = ["io"]
    writes = [
        ref.component("signals").state("wait")
        ref.component("signals").state("mailbox")
        ref.component("signals").state("children")
    ]
    preserves = [ref.invariant("wait_once")]
    errors = {
        "RP003" = "No more stored messages fit."
        "finished" = "No message stored."
        "not_found" = "Target unavailable."
    }
}

impl.Bind(ref.component("signals").operation("resolve")) {
    code = [
        impl.file("sql/ripresa/500_waits.sql")
        impl.file("sql/ripresa/510_mailboxes.sql")
        impl.file("sql/ripresa/520_children.sql")
        impl.file("sql/ripresa/530_wait_jobs.sql")
    ]
    verified_by = [
        impl.file("e2e/tests/waits/mailbox.e2e.ts")
        impl.file("e2e/tests/waits/fence.e2e.ts")
        impl.file("e2e/tests/waits/timeouts.e2e.ts")
    ]
}

ael.Operation(ref.component("signals"), "spawn") {
    title = "Create a child once"
    statement = "Fence and advance the parent witness before counting open children. Apply enqueue defaults and a queue override, inherit root identity and record task ID and creation flag atomically."
    effects = ["io"]
    writes = [ref.component("signals").state("children")]
    preserves = [ref.invariant("child_owner")]
    errors = {
        "22023" = "Reject reserved ripresa: idempotency keys and ripresa- headers before taking any lock, including on replay and with a stale lease."
        "RP003" = "Open child bound reached."
        "exists" = "Return the same checkpoint without creating a child."
    }
}

impl.Bind(ref.component("signals").operation("spawn")) {
    code = [impl.file("sql/ripresa/520_children.sql")]
    verified_by = [
        impl.file("e2e/tests/waits/children.e2e.ts")
        impl.file("e2e/tests/waits/admission.e2e.ts")
        impl.file("e2e/tests/waits/inputs.e2e.ts")
    ]
}

ael.Operation(ref.component("signals"), "continue_run") {
    title = "Continue as new"
    statement = "End the attempt succeeded, increment run alone, clear numbered and patch history, reset failure and loss budgets, replace payload and optionally version or delay. Preserve ID, key, parent, total deadline, mailbox and monotone epoch."
    effects = ["io"]
    writes = [ref.component("signals").state("children")]
    post = ["Queue old open children for cancellation. Continue takes no sequence number."]
    errors = {
        "RP004" = "A drained target version cannot start a new run."
        "cancelled" = "Honor pending cancellation."
    }
}

impl.Bind(ref.component("signals").operation("continue_run")) {
    code = [impl.file("sql/ripresa/520_children.sql")]
    verified_by = [
        impl.file("e2e/tests/engine/runs.e2e.ts")
        impl.file("e2e/tests/waits/children.e2e.ts")
        impl.file("e2e/tests/versioning/writers.e2e.ts")
    ]
}

ael.Operation(ref.component("signals"), "cascade") {
    title = "Drain abandoned descendants"
    statement = "Cancel in bounded levels through final_parents, abandoned and cancel_queue. Timeouts abandon unfinished children by default unless cancel_on_timeout is false. Request cancellation on runners, cancel others immediately."
    effects = ["io"]
    writes = [ref.component("signals").state("children"), ref.component("signals").state("wait")]
    preserves = [ref.invariant("child_owner")]
    post = [
        "Retain parents while pending work or dependent children need them. Resume serializes with the side row before the final row."
    ]
}

impl.Bind(ref.component("signals").operation("cascade")) {
    code = [impl.file("sql/ripresa/530_wait_jobs.sql")]
    verified_by = [impl.file("e2e/tests/waits/cascade.e2e.ts"), impl.file("e2e/tests/waits/batches.e2e.ts")]
}

ael.Flow("suspend_resume") {
    title = "Wait without a worker"
    statement = "A committed registration releases capacity. A later attempt consumes the answer without repeating the send or spawning again."
    mode = "pipeline"
    trigger = "A workflow has no immediate result"
    steps = [
        ael.Step(ref.component("signals").operation("wait")) { action = "Register under the live fence and suspend." }
        ael.Step(ref.component("signals").operation("resolve")) { action = "Serialize the winning event against timeout and cancellation." }
        ael.Step(ref.component("engine").operation("claim")) { action = "Reclaim the now ready task under a new epoch." }
        ael.Step(ref.component("signals").operation("wait")) { action = "Return the original answer on replay." }
    ]
    preserves = [ref.invariant("wait_once")]
}

impl.Bind(ref.flow("suspend_resume")) {
    verified_by = [impl.file("e2e/tests/waits/races.e2e.ts"), impl.file("e2e/tests/waits/replay.e2e.ts")]
}

ael.Invariant("atomic_step") {
    title = "Commit application SQL and answer together"
    statement = "Only stored in the same still-open transaction carrying the original xid8 may commit successful work. A duplicate result, abort, conflict or loss rolls the body back. External calls remain outside this guarantee."
    category = "safety"
    scope = [ref.component("transactions")]
}

impl.Bind(ref.invariant("atomic_step")) {
    verified_by = [
        impl.file("e2e/tests/sdk-python/transactions.e2e.ts")
        impl.file("e2e/tests/sdk-python/transaction-abort.e2e.ts")
        impl.file("e2e/tests/sdk-python/transaction-faults.e2e.ts")
        impl.file("conformance/scenarios/transactions/lost-commit-answer.json")
    ]
}

ael.Operation(ref.component("transactions"), "record") {
    title = "Fence the transaction checkpoint"
    statement = "Verify engine_database before lending an idle connection. Begin at the selected isolation, read pg_current_xact_id first, run user SQL, encode and recheck local authority. Call transaction_checkpoint on that connection before commit."
    effects = ["io"]
    interface = ref.interface("protocol")
    preserves = [ref.invariant("atomic_step")]
    pre = [
        "The callback leaves the transaction open. Record a survived failure after rollback with a separate null-xid error checkpoint."
    ]
    post = ["Commit only stored. Return the persisted value. On exists roll back the duplicate body."]
    errors = {
        "transaction_ended" = "The callback ended its transaction. Fail without retry. Any independent commit cannot be undone."
        "conflict" = "Rollback then quarantine nondeterminism. Corruption also requires rollback before quarantine."
        "lease_lost" = "Rollback and stop."
        "serialization" = "Retry 40001 or 40P01 with the whole callback up to five more times while authorized."
    }
}

impl.Bind(ref.component("transactions").operation("record")) {
    code = [impl.file("sql/ripresa/700_transactions.sql")]
    verified_by = [
        impl.file("e2e/tests/sdk-python/transaction-sql.e2e.ts")
        impl.file("e2e/tests/sdk-python/transaction-pool.e2e.ts")
    ]
}

ael.Flow("uncertain_commit") {
    title = "Probe an unknown COMMIT"
    statement = "Never guess whether a disconnected transactional step committed."
    mode = "recovery"
    trigger = "No definitive server answer to COMMIT"
    steps = [
        ael.Step(ref.component("transactions").operation("record")) { action = "On a new READ COMMITTED transaction obtain its xid, repeat the checkpoint without the body, and always roll back the probe." }
        ael.Step(ref.component("python").operation("transaction")) { action = "exists proves commit. stored proves the original did not commit. Retry only according to policy. An inconclusive probe abandons the lease." }
        ael.Step(ref.component("maintenance").operation("reap")) { action = "Recover abandoned work using durable history." }
    ]
    recovers = [ref.component("engine").state("records")]
    preserves = [ref.invariant("atomic_step")]
}

impl.Bind(ref.flow("uncertain_commit")) {
    verified_by = [impl.file("e2e/tests/sdk-python/transaction-faults.e2e.ts")]
}
