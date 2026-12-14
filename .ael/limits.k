import ael
import ael.ref
import ael.impl

ael.Config(ref.component("flow"), "limits") {
    title = "Queue and optional key limits"
    statement = "put_queue sets max_running 1–100000, max_running_per_key 1–1000 and max_outstanding 1–1000000000. Each rate_limit is 1–1000000 starts per rate_interval_ms 1–86400000 (default 1000) with rate_burst 1–1000000 (default limit). The _per_key family applies only to tasks with a key."
    set_at = "dynamic"
    description = "NULL removes a limit including its interval and burst. Reject dangling rate options. A change keeps existing shard tat and uses new settings at claim. Ignore excess shards, initialize new shards full. In 1.0 explain reports held.rate_limit and held.rate_removed. Rate rows in flow_status follow in a later release."
}

impl.Bind(ref.component("flow").config("limits")) {
    code = [
        impl.file("sql/ripresa/100_queues.sql")
        impl.file("sql/ripresa/750_flow.sql")
        impl.file("sql/ripresa/770_flow_status.sql")
        impl.file("sql/ripresa/780_flow_rates.sql")
    ]
    verified_by = [impl.file("e2e/tests/flow/limits.e2e.ts"), impl.file("e2e/tests/flow/rates.e2e.ts")]
}

ael.Config(ref.component("flow"), "keep_slots") {
    title = "Retain queue or key slots independently"
    statement = "keep_slots and keep_slots_per_key control suspension. Configure each independently. Retention can block a child that needs the same slot."
    values = ["true", "false"]
    default = "false"
    set_at = "dynamic"
}

impl.Bind(ref.component("flow").config("keep_slots")) {
    code = [impl.file("sql/ripresa/750_flow.sql"), impl.file("sql/ripresa/775_flow_waits.sql")]
}

ael.Invariant("slot_conservation") {
    title = "No grants against debt"
    statement = "For each live limit, free tokens + holders − owed = max_running. A lowered limit honors existing holders. A locked debt can roll back and still counts. Never take capacity until all required limits agree."
    category = "safety"
    scope = [ref.component("flow")]
}

impl.Bind(ref.invariant("slot_conservation")) {
    verified_by = [
        impl.file("specs/FlowSlots.tla")
        impl.file("e2e/tests/flow/changes.e2e.ts")
        impl.file("e2e/tests/flow/crashes.e2e.ts")
        impl.file("e2e/tests/flow/snapshots.e2e.ts")
    ]
}

ael.Invariant("kept_capacity") {
    title = "Retained slots follow the task"
    statement = "A slot kept during suspension transfers to the new epoch on reclaim. Release it when no longer applicable. Refuse the provably impossible sole-slot join before storing a wait."
    category = "safety"
    scope = [ref.component("flow")]
    when = [ael.ConfigGate { config = ref.component("flow").config("keep_slots"), any_of = ["true"] }]
}

impl.Bind(ref.invariant("kept_capacity")) {
    verified_by = [
        impl.file("e2e/tests/flow/waits.e2e.ts")
        impl.file("e2e/tests/flow/waitlevels.e2e.ts")
        impl.file("conformance/scenarios/flow/slot-kept-through-sleep.json")
    ]
}

ael.Invariant("rate_spend") {
    title = "Every committed start spends once"
    statement = "Charge each applicable bucket at the claim fence. Reclaims after sleep, wake, retry, release, continuation and lease loss also spend. A rollback spends nothing. No exit refunds a token."
    category = "safety"
    scope = [ref.component("flow")]
}

impl.Bind(ref.invariant("rate_spend")) {
    verified_by = [
        impl.file("specs/FlowRates.tla")
        impl.file("e2e/tests/flow/rates-bucket.e2e.ts")
        impl.file("e2e/tests/flow/rates-model.e2e.ts")
        impl.file("e2e/tests/flow/rates.e2e.ts")
        impl.file("conformance/scenarios/rates/burst-then-rate.json")
    ]
}

ael.Invariant("joint_room") {
    title = "Reserve room in every bucket together"
    statement = "Hold shard zero in all participating buckets. Subtract all live admitted tasks from lockable tokens and write each witness even if held_due is unchanged. A slot park keeps rate_admitted, a rate park and every exit from ready or held clear it."
    category = "consistency"
    scope = [ref.component("flow")]
}

impl.Bind(ref.invariant("joint_room")) {
    verified_by = [
        impl.file("specs/FlowRatesJoint.tla")
        impl.file("e2e/tests/flow/rates-hold.e2e.ts")
        impl.file("e2e/tests/flow/room.e2e.ts")
        impl.file("e2e/tests/flow/rates-bounds.e2e.ts")
    ]
}

ael.Invariant("admission_order") {
    title = "Admission preserves claim order"
    statement = "Keep run_at when moving between held lists and when a slot or rate limit admits or releases a task (T21). The task was already due. On return to ready, set entered_at to the admission fence time and entered_by to admit."
    category = "consistency"
    scope = [ref.component("flow")]
}

impl.Bind(ref.invariant("admission_order")) {
    verified_by = [
        impl.file("e2e/tests/flow/admitted-order.e2e.ts")
        impl.file("e2e/tests/flow/rates-heavy.e2e.ts")
        impl.file("bench/flow_rates.py")
        impl.file("bench/evidence.py")
    ]
}

ael.Measure("frontier_candidates") {
    title = "Live slot candidates"
    statement = "Candidates examined per live slot admission visit, including locked and deferred tasks."
    scope = [ref.component("flow")]
    unit = "rows"
}

impl.Bind(ref.measure("frontier_candidates")) {
    verified_by = [impl.file("e2e/tests/flow/live-frontier.e2e.ts"), impl.file("e2e/tests/flow/flow-windows.e2e.ts")]
}

ael.Invariant("bounded_frontier") {
    title = "Charge the work actually examined"
    statement = "Read one bounded index window before locking by ID and retesting. Count each locked, changed or deferred candidate. Persist the last examined position and reserve one unit for that write or deletion."
    category = "budget"
    scope = [ref.component("flow")]
    bounds = [
        ael.Bound { measure = ref.measure("frontier_candidates"), op = "<=", limit = 500, workload = "One live slot visit, also limited by available work minus one" }
    ]
}

impl.Bind(ref.invariant("bounded_frontier")) {
    verified_by = [
        impl.file("e2e/tests/flow/flow-windows.e2e.ts")
        impl.file("e2e/tests/flow/live-frontier.e2e.ts")
        impl.file("e2e/tests/flow/rates-bounds.e2e.ts")
        impl.file("e2e/tests/flow/plans.e2e.ts")
    ]
}

ael.State(ref.component("flow"), "slots") {
    title = "Free, owned and owed capacity"
    statement = "Slot identities move between flow_free and flow_slots(task_id,epoch) under the task lock. flow_owed represents reductions. Removed limits leave cleanup to exits and tick."
    form = "store"
    persistence = "disk"
    concurrency = "mvcc"
    preserves = [ref.invariant("slot_conservation"), ref.invariant("kept_capacity")]
}

impl.Bind(ref.component("flow").state("slots")) {
    code = [impl.file("sql/ripresa/750_flow.sql"), impl.file("sql/ripresa/755_flow_claim.sql")]
}

ael.State(ref.component("flow"), "buckets") {
    title = "GCRA theoretical arrival times"
    statement = "Store numeric microseconds per (queue,key,shard), empty key for the queue. No refill timer. T is interval µs / limit rounded upward to 12 decimals. For S shards a shard of share b allows tat − t ≤ (b − 1) × T × S. Spend by setting tat = max(tat,t) + T × S."
    form = "store"
    persistence = "disk"
    concurrency = "mvcc"
    description = "Set S to ceil(starts per second / 100) clamped to 1..min(8,burst). Distribute floor(burst/S) and one extra to the first burst mod S shards. Offset the first probe by backend. Clamp numeric debt before casts and round due instants upward. tat updates remain HOT."
    preserves = [ref.invariant("rate_spend")]
}

impl.Bind(ref.component("flow").state("buckets")) {
    code = [impl.file("sql/ripresa/780_flow_rates.sql")]
}

ael.State(ref.component("flow"), "frontier") {
    title = "Held lists and sweep positions"
    statement = "tasks_held orders by held_by then claim order. Keep due bucket and per-list cursors, token and debt windows, removed-key release positions and count-fold positions separately. Clear a completed walk and sweep orphan positions."
    form = "store"
    persistence = "disk"
    concurrency = "mvcc"
    preserves = [ref.invariant("bounded_frontier"), ref.invariant("joint_room")]
}

impl.Bind(ref.component("flow").state("frontier")) {
    code = [impl.file("sql/ripresa/760_flow_tick.sql"), impl.file("sql/ripresa/780_flow_rates.sql")]
}

ael.State(ref.component("flow"), "count") {
    title = "Outstanding admission estimate"
    statement = "Sum adaptive flow_counts rows at the caller snapshot plus own writes. Count nonfinal tasks including quarantine. Finalization subtracts and resume adds. Transactions absent from that snapshot can overshoot max_outstanding."
    form = "store"
    persistence = "disk"
    concurrency = "mvcc"
    consistency = "Snapshot backpressure with a bounded establishing pass. No exact global serialization."
}

impl.Bind(ref.component("flow").state("count")) {
    code = [impl.file("sql/ripresa/750_flow.sql"), impl.file("sql/ripresa/765_flow_count.sql")]
}

ael.Operation(ref.component("flow"), "configure") {
    title = "Resize without waiting on holders"
    statement = "Serialize per-key changes with the exclusive queue flow lock. Key creation tries shared queue then exclusive key lock. A new limit does not retroactively claim running tasks. Record removed rates for bounded retirement without touching their buckets."
    effects = ["io"]
    writes = [ref.component("flow").state("slots"), ref.component("flow").state("frontier")]
    errors = {
        "25000" = "Per-key setting changes require a later READ COMMITTED snapshot after the lock."
        "40001" = "A stale setting or limit must restart the transaction."
    }
    preserves = [ref.invariant("slot_conservation")]
}

impl.Bind(ref.component("flow").operation("configure")) {
    code = [
        impl.file("sql/ripresa/750_flow.sql")
        impl.file("sql/ripresa/755_flow_claim.sql")
        impl.file("sql/ripresa/780_flow_rates.sql")
    ]
    verified_by = [
        impl.file("e2e/tests/flow/changes.e2e.ts")
        impl.file("e2e/tests/flow/levels.e2e.ts")
        impl.file("e2e/tests/flow/isolation.e2e.ts")
    ]
}

ael.Operation(ref.component("flow"), "outstanding") {
    title = "Apply snapshot backpressure"
    statement = "Mark counted tasks and increment a lockable count row or insert another. Establish a newly enabled count in 500-entry windows from the consumer-opposite end of ready, held, scheduled, waiting and quarantined indexes. Running and missed tasks count on next claim if still live."
    effects = ["io"]
    writes = [ref.component("flow").state("count")]
    errors = {
        "RP001" = "New tasks would not fit. Reject the full batch, exempt existing reservations."
    }
}

impl.Bind(ref.component("flow").operation("outstanding")) {
    code = [impl.file("sql/ripresa/750_flow.sql"), impl.file("sql/ripresa/765_flow_count.sql")]
    verified_by = [impl.file("e2e/tests/flow/counting.e2e.ts"), impl.file("e2e/tests/flow/admission.e2e.ts")]
}

ael.Operation(ref.component("flow"), "take") {
    title = "Acquire slots then spend"
    statement = "Under the task lock probe queue and key slots, then queue and key rate shards with SKIP LOCKED. Move no grants until all agree. Locked rate shards without a proven empty bucket leave work ready. A known shortfall parks on the first blocker."
    effects = ["io"]
    writes = [
        ref.component("flow").state("slots")
        ref.component("flow").state("buckets")
        ref.component("flow").state("frontier")
    ]
    preserves = [
        ref.invariant("slot_conservation")
        ref.invariant("rate_spend")
        ref.invariant("kept_capacity")
        ref.invariant("joint_room")
    ]
    post = [
        "At most 100 debt payments per transaction in claim. At stronger isolation share-lock the queue and applicable slot limit under the flow lock. Shard updates serialize rate decisions without share locks."
    ]
    errors = {
        "40001" = "Discard stale rate or slot views and retry the whole transaction."
        "busy" = "Back off on a give-up row. Never spend a partial grant."
    }
}

impl.Bind(ref.component("flow").operation("take")) {
    code = [impl.file("sql/ripresa/755_flow_claim.sql"), impl.file("sql/ripresa/780_flow_rates.sql")]
    verified_by = [
        impl.file("e2e/tests/flow/burst.e2e.ts")
        impl.file("e2e/tests/flow/multixacts.e2e.ts")
        impl.file("e2e/tests/flow/giveup.e2e.ts")
    ]
}

ael.Operation(ref.component("flow"), "release") {
    title = "Free on every attempt exit"
    statement = "Release each holder in the ending transaction unless suspension retains it. Pay a debt or recreate the free token, and admit held work immediately where possible. A race or rolled-back take leaves work for tick."
    effects = ["io"]
    writes = [ref.component("flow").state("slots")]
    preserves = [ref.invariant("slot_conservation"), ref.invariant("kept_capacity"), ref.invariant("admission_order")]
}

impl.Bind(ref.component("flow").operation("release")) {
    code = [impl.file("sql/ripresa/750_flow.sql")]
    verified_by = [impl.file("e2e/tests/flow/crashes.e2e.ts"), impl.file("e2e/tests/flow/limits.e2e.ts")]
}

ael.Operation(ref.component("flow"), "admit") {
    title = "Replenish held lists jointly"
    statement = "A due sweep visits up to 100 buckets round robin. Move a task to its other blocking bucket or reserve room in both without spending. Schedule held_due for min(burst,max(1,ceil(100 ms/T))) additional tokens. A spending claim can refill from lists it holds. A general visit repairs missing due times."
    effects = ["io"]
    writes = [
        ref.component("flow").state("frontier")
        ref.component("flow").state("buckets")
        ref.component("flow").state("slots")
        ref.component("flow").state("count")
    ]
    preserves = [ref.invariant("joint_room"), ref.invariant("bounded_frontier"), ref.invariant("admission_order")]
    description = "While held_due is set, park unadmitted arrivals. Producers only read the marker. A claim with spare capacity checks up to ten due buckets in its queue after its first walk, then walks once more. Retire removed rates only after locking all shards, checking current settings and moving or releasing remaining holders."
    post = [
        "For live slots revisit the first min(10,half-window) candidates then continue after the later of that head and the saved frontier. One-row lookahead decides wrap. Released head rows get priority while a locked prefix cannot starve the tail."
    ]
}

impl.Bind(ref.component("flow").operation("admit")) {
    code = [impl.file("sql/ripresa/750_flow.sql"), impl.file("sql/ripresa/760_flow_tick.sql"), impl.file("sql/ripresa/780_flow_rates.sql")]
    verified_by = [
        impl.file("conformance/scenarios/rates/held-in-order.json")
        impl.file("e2e/tests/flow/live-frontier.e2e.ts")
        impl.file("e2e/tests/flow/rates-hold.e2e.ts")
        impl.file("e2e/tests/flow/rates-bounds.e2e.ts")
        impl.file("e2e/tests/flow/flow-windows.e2e.ts")
    ]
}

ael.Flow("unstrand") {
    title = "Recover a park racing a free"
    statement = "An unlock or rollback can leave free capacity beside parked tasks. The cursor must also reach limits with no recorded due time."
    mode = "reconcile"
    trigger = "A flow maintenance pass"
    steps = [
        ael.Step(ref.component("flow").operation("release")) { action = "A concurrent free may have missed an uncommitted park." }
        ael.Step(ref.component("flow").operation("admit")) { action = "Revisit debt, held and removed limits under independent budgets. Restore eligible tasks to ready." }
        ael.Step(ref.component("engine").operation("claim")) { action = "Recheck every limit and spend only on an actual start." }
    ]
    watches = [ref.component("flow").state("frontier")]
    preserves = [ref.invariant("joint_room"), ref.invariant("bounded_frontier")]
    satisfies = [ref.requirement("bounded_work")]
}

impl.Bind(ref.flow("unstrand")) {
    verified_by = [impl.file("e2e/tests/flow/chaos.e2e.ts"), impl.file("e2e/tests/flow/live-frontier.e2e.ts")]
}

ael.Decision("joint_admission") {
    title = "Separate admission from consumption"
    statement = "Use joint reservations on the ready frontier and charge every actual start."
    rationale = "Reserving in one list at a time lets two blocked keys trade the same task indefinitely. Clearing a reservation during slot pressure can over-admit."
    governs = [ref.component("flow").operation("take"), ref.component("flow").operation("admit")]
    rejected_alternatives = {
        "independent" = "A task can bounce between two buckets that never agree on admission."
        "spend_at_admit" = "Delayed or cancelled admissions waste tokens and bunch subsequent starts."
        "skip_locked_limit" = "A LIMIT on successfully locked rows scans an unbounded locked prefix."
    }
}

ael.Decision("preserve_run_at") {
    title = "Return admitted tasks to their place in claim order (G1b)"
    statement = "Use the original run_at for admissions and releases. Claims park tasks in claim order. The existing ready index restores their place ahead of the backlog still to park."
    rationale = "Claims park at most 100 tasks per walk. With admission time as run_at, eight workers started only 183 of 200 tasks per second over 30 seconds with 9000 ready tasks. Preserving the due time also counts time held in schedule-to-start and ready age."
    governs = [ref.component("flow").operation("admit"), ref.component("flow").operation("release")]
    rejected_alternatives = {
        "reset_run_at" = "Setting run_at to now puts admitted tasks behind the ready backlog. Tokens beyond the burst go unused while claims park that backlog."
        "admitted_lookup" = "A separate search for admitted tasks costs another index probe on every claim of a rate-limited queue."
    }
}

ael.Decision("shard_rate") {
    title = "Split only fast buckets"
    statement = "Divide burst and refill between at most eight independent exact numeric shards."
    rationale = "A single update serializes a hot queue until claim commit. Rounding down an emission interval can overspend even without contention."
    governs = [ref.component("flow").operation("take")]
    rejected_alternatives = {
        "one_row" = "Fast claimers serialize on the same row."
        "floating_point" = "Rounding changes admission at the boundary and at large timestamps."
    }
}

ael.Tradeoff("admission_cost") {
    title = "Prefer bounded sweeps to strict global FIFO"
    statement = "A released row behind the revisited head can wait a full frontier round."
    rationale = "Locking every skipped row or restarting at the head ties claim latency to backlog."
    via = [ref.component("flow")]
    sides = [
        ael.TradeoffSide { item = ref.requirement("bounded_work"), direction = "improves", explanation = "Each busy row consumes a bounded visit unit." }
        ael.TradeoffSide { item = ref.requirement("survive_failure"), direction = "degrades", explanation = "An eligible tail row can wait for later maintenance after a lock clears." }
    ]
}
