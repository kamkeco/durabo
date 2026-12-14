import ael
import ael.ref
import ael.impl

ael.Invariant("agent_order") {
    title = "Readers see commit order"
    statement = "Lock the task with lock_lease, then allocate dense zero-based positions in later statements. The immutable log's unique position or the untrimmed stream head detects stale snapshots even after ring wrap. Retry 40001 from a new transaction."
    category = "consistency"
    scope = [ref.component("agents")]
}

impl.Bind(ref.invariant("agent_order")) {
    verified_by = [
        impl.file("specs/StreamCursor.tla")
        impl.file("e2e/tests/agents/log-isolation.e2e.ts")
        impl.file("e2e/tests/agents/streams.e2e.ts")
        impl.file("e2e/tests/agents/stale-snapshots.e2e.ts")
    ]
}

ael.Invariant("agent_members") {
    title = "Preserve heads and bodies across moves"
    statement = "logs, log_counts and stream_heads move whole with the task. log_entries and stream_chunks move in bounded batches. Keep-moves take heads first, resume restores every member before ready, and purge or retention deletes heads only with the owner. Watches are expiring hints outside history."
    category = "safety"
    scope = [ref.component("agents")]
}

impl.Bind(ref.invariant("agent_members")) {
    verified_by = [
        impl.file("e2e/tests/agents/layout.e2e.ts")
        impl.file("e2e/tests/agents/retention.e2e.ts")
        impl.file("e2e/tests/layout/keep-moves.e2e.ts")
    ]
}

ael.Invariant("audited_decision") {
    title = "Only an authenticated decision can answer approval"
    statement = "Both send overloads reject ripresa: before lookup or durable numbering. decide delivers exactly to the matching open receive, never queues and audits the authenticated actor in the same transaction. A reused name cannot consume a late answer stored for an older wait."
    category = "security"
    scope = [ref.component("agents")]
}

impl.Bind(ref.invariant("audited_decision")) {
    verified_by = [impl.file("e2e/tests/agents/send-reserved.e2e.ts"), impl.file("e2e/tests/waits/approvals.e2e.ts")]
}

ael.Invariant("budget_conservation") {
    title = "Every hold is spent or settled once"
    statement = "reserved equals the sum of live holds. A grant cannot take spent + reserved beyond budget_limit. Settled overrun or lowering a limit can leave it above. No lost, released, suspended or continued attempt gets a refund for unknown usage."
    category = "safety"
    scope = [ref.component("agents")]
}

impl.Bind(ref.invariant("budget_conservation")) {
    verified_by = [
        impl.file("specs/AgentBudget.tla")
        impl.file("e2e/tests/agents/budgets.e2e.ts")
        impl.file("e2e/tests/agents/stale-snapshots.e2e.ts")
        impl.file("conformance/scenarios/agents/budget-crash-charged.json")
    ]
}

ael.State(ref.component("agents"), "log") {
    title = "Immutable named message log"
    statement = "Persist (task,log,position,run,seq,value,created_at) across attempts, continued runs and resume. logs and log_counts witness at most 16 distinct logs per task. A name is 1–255 non-NUL UTF-8 bytes compared literally."
    form = "log"
    persistence = "disk"
    concurrency = "mvcc"
    preserves = [ref.invariant("agent_order"), ref.invariant("agent_members")]
}

impl.Bind(ref.component("agents").state("log")) {
    code = [impl.file("sql/ripresa/320_logs.sql")]
}

ael.State(ref.component("agents"), "stream") {
    title = "Single retained stream per task"
    statement = "stream_heads(next_position,kept_from) survives trimming. Store run, seq, epoch and try per chunk. stream_keep defaults to 10000, range 1–1000000. Lowering it drains excess over future appends."
    form = "stream"
    persistence = "disk"
    concurrency = "mvcc"
    preserves = [ref.invariant("agent_order"), ref.invariant("agent_members")]
}

impl.Bind(ref.component("agents").state("stream")) {
    code = [impl.file("sql/ripresa/330_streams.sql")]
}

ael.State(ref.component("agents"), "holds") {
    title = "Engine C spending authority"
    statement = "Charge task, root tree and named shared key scopes per unit. Task and tree budgets are created only with a new task, tree only at root enqueue. A duplicate creates none. put_budget audits key limits without resetting spent or holds. Units are tokens, cost in currency micro-units, model_calls and tool_calls."
    form = "store"
    persistence = "disk"
    concurrency = "mvcc"
    phases = ["available", "reserved", "settled", "charged"]
    transitions = [
        ael.Transition { from = "available", to = "reserved", via = [ref.component("agents").operation("reserve")], condition = "All selected budgets have room" }
        ael.Transition { from = "reserved", to = "settled", via = [ref.component("agents").operation("settle")], condition = "Fenced usage supplied" }
        ael.Transition { from = "reserved", to = "charged", via = [ref.component("agents").operation("charge")], condition = "Attempt leaves running with unsettled holds" }
    ]
    preserves = [ref.invariant("budget_conservation")]
    description = "Each hold belongs to (task,seq,budget,epoch). budget_status reads a shared key. task_detail includes own and tree budgets. Owner pins force row deletion. Keep-moves transfer the pin and resume clears it. Owner deletion takes budgets with it, never key budgets."
}

impl.Bind(ref.component("agents").state("holds")) {
    code = [impl.file("sql/ripresa/340_budgets.sql"), impl.file("sql/ripresa/110_enqueue.sql")]
}

ael.Operation(ref.component("agents"), "append_log") {
    title = "Write positions and one compact checkpoint"
    statement = "log_append writes 1–100 entries, each ≤1 MiB and together ≤8 MiB. Allocate after the last position, insert directory and count witness if new, and checkpoint kind log with from and count. Repeats return the original range even with different entries."
    effects = ["io"]
    writes = [ref.component("agents").state("log")]
    preserves = [ref.invariant("agent_order")]
    post = [
        "log_entries pages after a cursor up to 1000, log_tail returns a suffix in ascending order and log_head probes the next position. Read all placements in one snapshot."
    ]
    errors = {
        "RP003" = "max_task_logs or max_log_entries (default 100000, range 1–10000000). Write nothing."
        "lease_lost" = "Stale attempt cannot append."
        "quarantined" = "Corrupt stored range."
    }
}

impl.Bind(ref.component("agents").operation("append_log")) {
    code = [impl.file("sql/ripresa/320_logs.sql"), impl.file("sql/ripresa/310_checkpoints.sql")]
    verified_by = [
        impl.file("e2e/tests/agents/log.e2e.ts")
        impl.file("e2e/tests/agents/log-plans.e2e.ts")
        impl.file("e2e/tests/agents/names.e2e.ts")
    ]
}

ael.Operation(ref.component("agents"), "append_stream") {
    title = "Append transient output under the fence"
    statement = "stream_append accepts 1–1000 chunks, each ≤64 KiB and together ≤1 MiB. Allocate from the persistent head and trim up to count plus 1000. The supplied seq identifies the originating call. This operation reserves no seq and writes no checkpoint."
    effects = ["io"]
    writes = [ref.component("agents").state("stream")]
    preserves = [ref.invariant("agent_order")]
    post = [
        "Report first and last positions. Consumers distinguish partial tries by (run,seq,epoch,try). A replay cannot reconstitute an unrecorded chunk."
    ]
    errors = {
        "lease_lost" = "No chunks written."
    }
}

impl.Bind(ref.component("agents").operation("append_stream")) {
    code = [impl.file("sql/ripresa/330_streams.sql")]
    verified_by = [impl.file("e2e/tests/agents/streams.e2e.ts"), impl.file("e2e/tests/agents/streams-plans.e2e.ts")]
}

ael.Operation(ref.component("agents"), "follow") {
    title = "Read a window and surface trim gaps"
    statement = "Commit LISTEN on ripresa_stream_<32 hex> before watch_stream. Extend the watch to the later deadline under FOR SHARE (1000–600000 ms), renew halfway, then stream_read after the cursor on every hint and poll. Return oldest retained position with the same snapshot."
    effects = ["io"]
    reads = [ref.component("agents").state("stream")]
    post = [
        "Expose a gap from cursor+1 through first_position−1. Never assume a watch is durable. At most one empty hint per notifying transaction for a live watch with both streams switches enabled and notification space. Job 100 removes expired watches in batches of 500."
    ]
}

impl.Bind(ref.component("agents").operation("follow")) {
    code = [impl.file("sql/ripresa/330_streams.sql"), impl.file("sql/ripresa/450_tick_agents.sql")]
    verified_by = [
        impl.file("e2e/tests/agents/stream-watches.e2e.ts")
        impl.file("e2e/tests/agents/streams-plans.e2e.ts")
    ]
}

ael.Operation(ref.component("agents"), "decide") {
    title = "Answer a pending human approval"
    statement = "Validate approve or reject, name 1–238 bytes, reason ≤1000 bytes, data ≤64 KiB and depth ≤62 before task lookup. Lock then re-read ripresa:approval:<name>. A timeout wins only when resolved. Checkpoint decision, session_user, attribution, reason, data and fence time."
    effects = ["io"]
    calls = [ref.component("signals").operation("resolve")]
    preserves = [ref.invariant("audited_decision")]
    post = ["Only delivered decisions write approve or reject audit rows with name and reason, excluding data."]
    errors = {
        "not_waiting" = "No matching open wait. Do not queue."
        "finished" = "A final task cannot receive."
        "not_found" = "No target."
    }
}

impl.Bind(ref.component("agents").operation("decide")) {
    code = [impl.file("sql/ripresa/510_mailboxes.sql")]
    verified_by = [impl.file("e2e/tests/waits/approvals.e2e.ts")]
}

ael.Operation(ref.component("agents"), "reserve") {
    title = "Reserve before work"
    pre = [
        "Supply a live lease, sequence, amounts by unit as integers from 0 to 9007199254740991 and up to 16 key names of 1–255 bytes. Normalize repeated keys. A task has at most eight task and tree budget definitions with one per scope and unit."
    ]
    statement = "budget_reserve locks all applicable budget rows for supplied units in ascending ID order. Reserve every amount or none. Key budgets created beyond the snapshot apply from the next call. Every successful hold writes the task witness even when budget_held is already true."
    effects = ["io"]
    writes = [ref.component("agents").state("holds")]
    preserves = [ref.invariant("budget_conservation")]
    post = [
        "A repeat with the same amounts for every held unit returns exists without taking new holds. No applicable budgets returns reserved with no holds. At stronger isolation lock existing holds FOR SHARE to detect a concurrent deletion. READ COMMITTED re-reads after the task lock without that share lock."
    ]
    errors = {
        "22023" = "The seq already holds another amount or a unit was omitted."
        "exhausted" = "Return the first failing unit and key in ID order, reserve nothing."
        "lease_lost" = "No grant."
    }
}

impl.Bind(ref.component("agents").operation("reserve")) {
    code = [impl.file("sql/ripresa/340_budgets.sql")]
    verified_by = [impl.file("e2e/tests/agents/budgets.e2e.ts"), impl.file("e2e/tests/agents/stale-snapshots.e2e.ts")]
}

ael.Operation(ref.component("agents"), "settle") {
    title = "Account for actual usage"
    statement = "budget_settle fences, locks budgets in ID order and transfers holds to spent. Charge omitted units in full and add excess usage to both spent and overrun. Pair settlement with the durable result in one caller transaction."
    effects = ["io"]
    writes = [ref.component("agents").state("holds")]
    preserves = [ref.invariant("budget_conservation")]
    errors = {
        "lease_lost" = "Leave outstanding holds for the attempt-end charge."
    }
}

impl.Bind(ref.component("agents").operation("settle")) {
    code = [impl.file("sql/ripresa/340_budgets.sql")]
    verified_by = [impl.file("e2e/tests/agents/budgets.e2e.ts")]
}

ael.Operation(ref.component("agents"), "charge") {
    title = "Charge abandoned work conservatively"
    statement = "The BEFORE trigger for every running exit with budget_held groups the epoch's holds by budget, locks in ID order and spends them in full before removing them in the same transaction."
    effects = ["io"]
    writes = [ref.component("agents").state("holds")]
    preserves = [ref.invariant("budget_conservation")]
}

impl.Bind(ref.component("agents").operation("charge")) {
    code = [impl.file("sql/ripresa/340_budgets.sql")]
    verified_by = [impl.file("specs/AgentBudget.tla"), impl.file("e2e/tests/agents/budgets.e2e.ts")]
}

ael.Flow("charged_crash") {
    title = "Recover an interrupted provider call"
    statement = "The 1.0 SQL caller owns the external call. No application SDK agent wrapper ships yet."
    mode = "recovery"
    trigger = "A worker disappears after reservation"
    steps = [
        ael.Step(ref.component("agents").operation("reserve")) { action = "Record the authorized maximum before contacting the provider." }
        ael.Step(ref.component("maintenance").operation("reap")) { action = "An expired lease ends the epoch." }
        ael.Step(ref.component("agents").operation("charge")) { action = "Inside that exit, charge all outstanding holds." }
        ael.Step(ref.component("agents").operation("reserve")) { action = "A later epoch needs its own grant. Never assume free retry." }
    ]
    recovers = [ref.component("agents").state("holds")]
    preserves = [ref.invariant("budget_conservation")]
}

impl.Bind(ref.flow("charged_crash")) {
    verified_by = [impl.file("conformance/scenarios/agents/budget-crash-charged.json")]
}

ael.Decision("turn_window") {
    title = "Keep conversation windows out of replay"
    statement = "Long conversations live in indexed logs. Only a compact append answer participates in replay. Stream attempts remain distinguishable."
    rationale = "A turn can read its recent context without loading the entire transcript. Commit order matters to a reconnecting reader."
    description = "The deferred SDK design records the exact log window as a ripresa:log_read step with log, from and to. On exists use the committed entries for the cache. Stream readers restart display for (run,seq) on a later epoch or higher try in that epoch. A new run is a separate call. Appends use short transactions independent of provider work."
    governs = [
        ref.component("agents").operation("append_log")
        ref.component("agents").operation("append_stream")
        ref.component("agents").operation("follow")
        ref.component("agents").operation("decide")
    ]
    rejected_alternatives = {
        "checkpoint_per_message" = "Every resume decodes the full transcript."
        "sequence_or_clock" = "Allocation or clock order can differ from commit order. A reader advancing a cursor would skip late commits."
        "plain_send" = "An unaudited or queued response could answer a future approval."
    }
}

ael.Decision("full_charge") {
    title = "Charge uncertainty to the authorizing budgets"
    description = "The deferred SDK design requires max_tokens and a proven bound covering every billable input before allocating a sequence for a token or cost budget. Refuse an unbounded request as budget_unbounded. Reserve before each try, settle failed tries before retry and record a survived exhaustion as a step failure. SQL enforces the declared reservations. It cannot observe provider usage independently."
    statement = "Reserve before execution and conservatively charge an abandoned attempt."
    rationale = "A crash can occur after the provider charged for work but before the usage reply reached the database."
    governs = [
        ref.component("agents").operation("reserve")
        ref.component("agents").operation("settle")
        ref.component("agents").operation("charge")
    ]
    rejected_alternatives = {
        "release_on_loss" = "Repeated crashes bypass the spending limit."
        "estimate_only" = "Concurrent calls can all observe the same room."
        "queue_counter" = "A queue cannot express task, tree and shared key spending simultaneously."
    }
}

ael.Decision("agent_request_identity") {
    title = "Detect changed provider input at the client boundary"
    statement = "The 1.1 agent SDK design puts model or tool call, sha256 request digest, request_v, usage, tries and result inside a step's ok envelope. The 1.0 SQL engine treats this as ordinary application data. Neither the Python agent API nor the proposed Pydantic AI integration ships in 1.0."
    description = "Hash RFC 8785 canonical JSON, or a versioned typed projection including tool definitions and the output schema. Reject unclassified non-default fields before reserving a sequence. Exclude credentials and runtime objects. A changed digest on replay signals nondeterminism with request changed. Keep the digest out of names, logs, spans, metrics and errors."
    rationale = "Two calls may retain the same operation name and position after their billable request changed. Only a client knows which typed fields affect provider input."
    governs = [ref.component("agents").operation("reserve"), ref.component("engine").operation("checkpoint")]
    rejected_alternatives = {
        "hash_runtime_objects" = "Transient state makes a replay differ even when provider input is unchanged."
        "name_only" = "Stable names cannot detect a changed prompt, tool schema or response format."
    }
}
