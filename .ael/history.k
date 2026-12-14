import ael
import ael.ref
import ael.impl

ael.Invariant("one_location") {
    title = "No missing task during movement"
    statement = "One authoritative task row survives each move. Read live, partitioned and overflow rows in a single statement snapshot, including pending live history and both sides of a keep-move. Lease holders need only live storage. Resume must gather every piece before making work ready."
    category = "safety"
    scope = [ref.component("history")]
}

impl.Bind(ref.invariant("one_location")) {
    verified_by = [
        impl.file("specs/TaskMove.tla")
        impl.file("specs/KeepMove.tla")
        impl.file("e2e/tests/layout/both-places.e2e.ts")
        impl.file("e2e/tests/layout/move.e2e.ts")
        impl.file("e2e/tests/layout/answers.e2e.ts")
        impl.file("e2e/tests/layout/reads.e2e.ts")
    ]
}

ael.Invariant("retention_fence") {
    title = "Late and locked history stays discoverable"
    statement = "Fix expire_at at the final transition from finished_at plus that queue's current retention, saturated at the timestamp horizon. Publish a mark and signal before the seek advances. Never pass the settled horizon without separately registering late or skipped work."
    category = "safety"
    scope = [ref.component("history")]
}

impl.Bind(ref.invariant("retention_fence")) {
    verified_by = [
        impl.file("specs/RetentionFence.tla")
        impl.file("specs/RetireCursor.tla")
        impl.file("e2e/tests/layout/cursor.e2e.ts")
        impl.file("e2e/tests/maintenance/retention-change.e2e.ts")
        impl.file("e2e/tests/maintenance/retention-locked.e2e.ts")
    ]
}

ael.Invariant("no_early_drop") {
    title = "Neither side of a move can retire"
    statement = "No retirement until pre-close writers settle, the keep scan finishes, and fresh probes under the bucket lock find no source, destination or budget-owner pins. Wait out old readers of moved history before detaching. Bind every result to its bucket generation."
    category = "safety"
    scope = [ref.component("history")]
}

impl.Bind(ref.invariant("no_early_drop")) {
    verified_by = [
        impl.file("specs/BucketRetire.tla")
        impl.file("specs/KeepMove.tla")
        impl.file("e2e/tests/layout/buckets.e2e.ts")
        impl.file("e2e/tests/layout/keep-moves.e2e.ts")
        impl.file("e2e/tests/layout/maintainer.e2e.ts")
        impl.file("e2e/tests/agents/layout.e2e.ts")
    ]
}

ael.Measure("move_rows") {
    title = "History movement row budget"
    statement = "Count heads and row members charged to a bounded history move."
    scope = [ref.component("history")]
    unit = "rows"
}

impl.Bind(ref.measure("move_rows")) {
    verified_by = [impl.file("e2e/tests/layout/history-job.e2e.ts"), impl.file("e2e/tests/layout/history-cost.e2e.ts")]
}

ael.Invariant("bounded_moves") {
    title = "Completion work is independent of transcript size"
    statement = "On a final update move at most 1 MiB of history and 500 rows. Job 72 takes at most 8 MiB and 500 rows per task batch. Read in member key order only through the bound plus one lookahead."
    category = "budget"
    scope = [ref.component("history")]
    bounds = [
        ael.Bound { measure = ref.measure("move_rows"), op = "<=", limit = 500, workload = "Final transition or one history job batch" }
    ]
}

impl.Bind(ref.invariant("bounded_moves")) {
    verified_by = [
        impl.file("e2e/tests/layout/history-job.e2e.ts")
        impl.file("e2e/tests/layout/history-cost.e2e.ts")
        impl.file("e2e/tests/layout/history-oversize.e2e.ts")
    ]
}

ael.State(ref.component("history"), "placement") {
    title = "L2 history members"
    statement = "history_tables registers ordering, size and finished twin for attempts, checkpoints, messages, wait_results and E22 members. Head members travel whole first. No FK to a moving task. history_moves records pending or source history. Changing the layout requires mirroring columns and updating all paths."
    form = "store"
    persistence = "disk"
    concurrency = "mvcc"
    phases = ["live", "pending", "finished", "overflow", "moving", "deleting"]
    transitions = [
        ael.Transition { from = "live", to = "finished", via = [ref.component("history").operation("finish")], condition = "Fits the open bucket" }
        ael.Transition { from = "live", to = "pending", via = [ref.component("history").operation("finish")], condition = "Bound reached" }
        ael.Transition { from = "live", to = "overflow", via = [ref.component("history").operation("finish")], condition = "No suitable open bucket, history stays live" }
        ael.Transition { from = "pending", to = "finished", via = [ref.component("history").operation("move")], condition = "Last pending piece committed" }
        ael.Transition { from = "finished", to = "moving", via = [ref.component("history").operation("retire")], condition = "A keep requires a newer bucket" }
        ael.Transition { from = "moving", to = "finished", via = [ref.component("history").operation("retire")], condition = "Source drained and pin removed" }
        ael.Transition { from = "pending", to = "live", via = [ref.component("history").operation("resume")], condition = "Eligible resume wins before deletion and retirement" }
        ael.Transition { from = "pending", to = "deleting", via = [ref.component("history").operation("expire")], condition = "A partial deletion is irreversible" }
        ael.Transition { from = "finished", to = "live", via = [ref.component("history").operation("resume")], condition = "Eligible resume wins before deletion and retirement" }
        ael.Transition { from = "finished", to = "deleting", via = [ref.component("history").operation("expire")], condition = "A partial deletion is irreversible" }
        ael.Transition { from = "moving", to = "live", via = [ref.component("history").operation("resume")], condition = "Eligible resume wins before deletion and retirement" }
        ael.Transition { from = "moving", to = "deleting", via = [ref.component("history").operation("expire")], condition = "A partial deletion is irreversible" }
        ael.Transition { from = "overflow", to = "live", via = [ref.component("history").operation("resume")], condition = "Eligible resume wins before deletion and retirement" }
        ael.Transition { from = "overflow", to = "deleting", via = [ref.component("history").operation("expire")], condition = "A partial deletion is irreversible" }
    ]
    preserves = [ref.invariant("one_location"), ref.invariant("bounded_moves")]
}

impl.Bind(ref.component("history").state("placement")) {
    code = [
        impl.file("sql/ripresa/070_history.sql")
        impl.file("sql/ripresa/320_logs.sql")
        impl.file("sql/ripresa/330_streams.sql")
        impl.file("sql/ripresa/500_waits.sql")
        impl.file("sql/ripresa/510_mailboxes.sql")
    ]
}

ael.State(ref.component("history"), "buckets") {
    title = "Monotone bucket generations"
    statement = "Partition by bucket_at with non-reused IDs. Cap attached buckets at max(3,floor((max_locks_per_transaction−16−29)/3)), six at 64. Use at least a day, widening to fit the longest retention (at least seven days) in cap−2 buckets. Emptied buckets still count."
    form = "store"
    persistence = "disk"
    concurrency = "mvcc"
    phases = ["open", "closing", "sealed", "retiring", "emptied", "detached", "dropped"]
    transitions = [
        ael.Transition { from = "open", to = "closing", via = [ref.component("history").operation("retire")], condition = "End passed, close mark and signal written" }
        ael.Transition { from = "closing", to = "sealed", via = [ref.component("history").operation("retire")], condition = "Allocation barrier passed" }
        ael.Transition { from = "sealed", to = "retiring", via = [ref.component("history").operation("retire")], condition = "Keep scan done and fresh pins absent" }
        ael.Transition { from = "retiring", to = "emptied", via = [ref.component("history").operation("expire")], condition = "No recent maintainer, drain row by row" }
        ael.Transition { from = "retiring", to = "detached", via = [ref.component("history").operation("detach")], condition = "Concurrent detach completed" }
        ael.Transition { from = "emptied", to = "detached", via = [ref.component("history").operation("detach")], condition = "Owner returns" }
        ael.Transition { from = "detached", to = "dropped", via = [ref.component("history").operation("retire")], condition = "NOWAIT drop of detached tables then metadata" }
    ]
    preserves = [ref.invariant("no_early_drop")]
}

impl.Bind(ref.component("history").state("buckets")) {
    code = [
        impl.file("sql/ripresa/070_history.sql")
        impl.file("sql/ripresa/440_tick_buckets.sql")
        impl.file("sql/ripresa/975_maintenance.sql")
    ]
}

ael.State(ref.component("history"), "cursor") {
    title = "Due list and settled deletion fence"
    statement = "Order retention_due by (expire_at,task_id). Keep a published fence, mark, signal and optional allocation horizon separate from the settled fence. Serve retention_deferred first. Row deletion covers overflow, short queue retention relative to bucket end, keep moves, budget owners and scheduled purge."
    form = "store"
    persistence = "disk"
    concurrency = "mvcc"
    preserves = [ref.invariant("retention_fence")]
}

impl.Bind(ref.component("history").state("cursor")) {
    code = [impl.file("sql/ripresa/070_history.sql"), impl.file("sql/ripresa/430_tick_retention.sql")]
}

ael.Operation(ref.component("history"), "finish") {
    title = "Move on every final transition"
    statement = "Set final state and provenance on the live row first. Let wait, flow, metrics and notification triggers observe it, then move as the last AFTER ROW trigger. A deferred constraint rejects a leftover final row. Route into the containing or next open bucket, else overflow."
    effects = ["io"]
    writes = [ref.component("history").state("placement"), ref.component("history").state("cursor")]
    preserves = [ref.invariant("one_location"), ref.invariant("retention_fence"), ref.invariant("bounded_moves")]
    post = [
        "Register a row-delete task for immediate recheck when expiry is at or behind the published fence or a stronger snapshot sees a mismatched retention signal. A stale bucket signal instead forces 40001."
    ]
    errors = {
        "40001" = "Retry routing from a fresh transaction. Never trust an imported pre-close snapshot."
    }
}

impl.Bind(ref.component("history").operation("finish")) {
    code = [impl.file("sql/ripresa/070_history.sql")]
    verified_by = [
        impl.file("e2e/tests/layout/cursor.e2e.ts")
        impl.file("e2e/tests/layout/statements.e2e.ts")
        impl.file("e2e/tests/layout/review.e2e.ts")
        impl.file("e2e/tests/layout/move.e2e.ts")
    ]
}

ael.Operation(ref.component("history"), "move") {
    title = "Finish bounded pending copies"
    statement = "Tick job 72 locks the finished row FOR UPDATE SKIP LOCKED, takes the next members oldest first and clears pending and its move record only with the last row. A deleting task stays with the cursor."
    effects = ["io"]
    writes = [ref.component("history").state("placement")]
    preserves = [ref.invariant("one_location"), ref.invariant("bounded_moves")]
    errors = {
        "54000" = "A row exceeding the job's whole byte budget is invalid. Log a maintenance error and defer this task."
    }
}

impl.Bind(ref.component("history").operation("move")) {
    code = [impl.file("sql/ripresa/445_tick_history.sql"), impl.file("sql/ripresa/070_history.sql")]
    verified_by = [
        impl.file("e2e/tests/layout/history-job.e2e.ts")
        impl.file("e2e/tests/layout/history-oversize.e2e.ts")
    ]
}

ael.Operation(ref.component("history"), "resume") {
    title = "Reverse a complete or partial move"
    statement = "Acquire final_parents before the finished row. Mark the bucket movement under its generation check. Reunite source, destination and pending members, take back the key and remove obsolete pins and deferred records."
    effects = ["io"]
    writes = [
        ref.component("history").state("placement")
        ref.component("history").state("buckets")
        ref.component("history").state("cursor")
    ]
    preserves = [ref.invariant("one_location"), ref.invariant("no_early_drop")]
    errors = {
        "not_found" = "Deletion has begun or the history cannot be brought back from retirement."
    }
}

impl.Bind(ref.component("history").operation("resume")) {
    code = [impl.file("sql/ripresa/070_history.sql"), impl.file("sql/ripresa/950_admin.sql")]
    verified_by = [
        impl.file("e2e/tests/layout/deletion-marks.e2e.ts")
        impl.file("e2e/tests/layout/keep-moves.e2e.ts")
        impl.file("e2e/tests/layout/answers.e2e.ts")
    ]
}

ael.Operation(ref.component("history"), "expire") {
    title = "Seek bounded due work or purge explicitly"
    statement = "Job 4 takes due deferrals first, then ordered batches up to 50 candidates through the settled fence. Check keeps, task and reservation without waiting. Revisit locked work after 1 s, kept work after 1 minute doubling to 1 h, partial history immediately. After first deletion mark deleting and never resume."
    effects = ["io"]
    writes = [
        ref.component("history").state("cursor")
        ref.component("history").state("placement")
        ref.component("history").state("buckets")
    ]
    preserves = [ref.invariant("retention_fence")]
    description = "Keep final parents needed for cascade or children. Delete history in every place before heads and owner budgets. Keep the idempotency reservation through greatest(deletion, original expiry) plus the original retention. An expiry saturated at the last instant never passes naturally."
    post = [
        "Administrative purge audits reason and outcome for up to 1000 IDs. Read and delete within 10000 history rows or schedule cursor work. Without recent maintenance drain retiring buckets row by row but leave them attached."
    ]
}

impl.Bind(ref.component("history").operation("expire")) {
    code = [impl.file("sql/ripresa/430_tick_retention.sql"), impl.file("sql/ripresa/435_purge.sql")]
    verified_by = [
        impl.file("e2e/tests/layout/retention-cost.e2e.ts")
        impl.file("e2e/tests/layout/cursor.e2e.ts")
        impl.file("e2e/tests/maintenance/retention-oneway.e2e.ts")
        impl.file("e2e/tests/layout/purge.e2e.ts")
        impl.file("e2e/tests/waits/retention.e2e.ts")
        impl.file("e2e/tests/maintenance/purge.e2e.ts")
    ]
}

ael.Operation(ref.component("history"), "retire") {
    title = "Seal, keep, retire and drop"
    statement = "Before tick assigns an xid, settle published fences and closing buckets through xact_barrier. Job 73 at READ COMMITTED closes expired buckets, advances the signal, attaches ahead with CREATE LIKE and ATTACH under NOWAIT, and scans sealed tasks after pending moves complete."
    effects = ["io"]
    writes = [
        ref.component("history").state("buckets")
        ref.component("history").state("cursor")
        ref.component("history").state("placement")
    ]
    preserves = [ref.invariant("no_early_drop"), ref.invariant("retention_fence")]
    post = [
        "Move retained tasks to the newest open bucket with source and destination pins. Stop if none exists. Lock the bucket in one statement then check pins in later statements before writing retire_mark and advancing the signal. Drop detached tables without waiting."
    ]
    errors = {
        "busy" = "Retry on the next tick. Shared key 71 excludes concurrent maintenance during attach."
    }
}

impl.Bind(ref.component("history").operation("retire")) {
    code = [impl.file("sql/ripresa/440_tick_buckets.sql"), impl.file("sql/ripresa/490_tick_api.sql")]
    verified_by = [
        impl.file("e2e/tests/layout/retention-cost.e2e.ts")
        impl.file("e2e/tests/layout/buckets.e2e.ts")
        impl.file("e2e/tests/layout/keep-moves.e2e.ts")
        impl.file("e2e/tests/layout/cursor.e2e.ts")
    ]
}

ael.Operation(ref.component("history"), "detach") {
    title = "Detach with the owner session"
    description = "maintenance_next is an owner SQL protocol. Each call records maintained_at on bucket zero. After one bucket width without a run, retention may empty retiring buckets row by row. Report missing when retirement has waited longer than a bucket width or when emptied buckets block the cap. Continue to route into overflow until attach is possible."
    statement = "On one READ COMMITTED owner session, autocommit maintenance_next and each returned statement. Hold session key 71 across both detach phases. FINALIZE catalog-pending work first. After observing retirement, wait for snapshots through moved_mark and revalidate the generation."
    effects = ["io"]
    writes = [ref.component("history").state("buckets")]
    preserves = [ref.invariant("no_early_drop")]
    post = [
        "DETACH PARTITION CONCURRENTLY for the task table first, then twins. Compare-and-set detached after every table is gone. Release the key at idle. history_status reports cap, pins, overflow, waiting barriers and missing maintenance."
    ]
    errors = {
        "busy" = "Another maintainer or migration holds key 71."
        "waiting" = "Retry after reader snapshots clear."
        "disconnect" = "Resume from catalog state. Never replay a stale statement blindly."
    }
}

impl.Bind(ref.component("history").operation("detach")) {
    code = [impl.file("sql/ripresa/975_maintenance.sql")]
    verified_by = [impl.file("e2e/tests/layout/maintainer.e2e.ts"), impl.file("e2e/tests/layout/operator.e2e.ts")]
}

ael.Flow("retire_after_crash") {
    title = "Resume interrupted bucket retirement"
    statement = "Sealing closes the writer race. Detach waits separately for readers. The owner client only needs the catalog's next action."
    mode = "recovery"
    trigger = "Lost connection during a partition detach"
    steps = [
        ael.Step(ref.component("history").operation("detach")) { action = "Read pg_inherits and finalize the interrupted detach first." }
        ael.Step(ref.component("history").operation("detach")) { action = "After rechecking the generation, resume remaining twins." }
        ael.Step(ref.component("history").operation("retire")) { action = "Tick drops only tables known to be detached." }
    ]
    recovers = [ref.component("history").state("buckets")]
    preserves = [ref.invariant("no_early_drop")]
}

impl.Bind(ref.flow("retire_after_crash")) {
    verified_by = [impl.file("e2e/tests/layout/maintainer.e2e.ts"), impl.file("specs/BucketRetire.tla")]
}

ael.Decision("expiry_partitions") {
    title = "Partition finished data by expiry"
    statement = "Keep running work separate from finished histories. Use bucket retirement with a bounded cursor fallback and a privileged outside-transaction detach."
    rationale = "The cost of deleting a large expired population should not reach claimers. Short retention must remain meaningful when long queues force wide buckets."
    governs = [
        ref.component("history").operation("finish")
        ref.component("history").operation("retire")
        ref.component("history").operation("detach")
    ]
    rejected_alternatives = {
        "cascade_fk" = "Deleting the live parent would take pending history with it."
        "inline_drop" = "An attached partition drop needs a disruptive lock on readers."
        "clock_only" = "A transaction committing late could write into a bucket the clock considers closed."
    }
}

ael.Tradeoff("bucket_width") {
    title = "Bound partition fan-out"
    statement = "Widen buckets when retention grows, then send exceptional short-lived records down the row cursor."
    rationale = "Relation locks grow with every partition a read names."
    via = [ref.component("history")]
    sides = [
        ael.TradeoffSide { item = ref.requirement("bounded_work"), direction = "improves", explanation = "Hot reads consume a controlled portion of the lock budget." }
        ael.TradeoffSide { item = ref.requirement("diagnose"), direction = "degrades", explanation = "Operators must distinguish expired rows, pinned history and delayed detach to interpret storage growth." }
    ]
}
