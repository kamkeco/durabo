import ael
import ael.ref
import ael.impl

ael.Invariant("patch_guard") {
    title = "Patch history cannot rewrite a past choice"
    statement = "A recorded ID is true. An absent ID first seen with k ≤ last_seq is false. Beyond the recorded frontier it is true and must flush before the next lookup or outcome. Memoize the first answer per attempt. Recording never consumes a nonnegative sequence."
    category = "safety"
    scope = [ref.component("versions")]
}

impl.Bind(ref.invariant("patch_guard")) {
    verified_by = [
        impl.file("specs/PatchGuard.tla")
        impl.file("e2e/tests/versioning/patches.e2e.ts")
        impl.file("e2e/tests/sdk-python/versioning.e2e.ts")
        impl.file("conformance/scenarios/patch/old-history-keeps-old-path.json")
    ]
}

ael.Invariant("drain_empty") {
    title = "Only a settled generation can report empty"
    statement = "Fence the drain report by the mark of the exact (queue,task,version) generation. After the barrier, an independent exact check must rule out all live states, including quarantine. A capped running scan is unknown and cannot establish empty."
    category = "safety"
    scope = [ref.component("versions")]
}

impl.Bind(ref.invariant("drain_empty")) {
    verified_by = [
        impl.file("specs/VersionDrain.tla")
        impl.file("e2e/tests/versioning/barrier.e2e.ts")
        impl.file("e2e/tests/versioning/signal.e2e.ts")
        impl.file("e2e/tests/versioning/writers.e2e.ts")
        impl.file("e2e/tests/versioning/drains.e2e.ts")
    ]
}

ael.Invariant("history_snapshot") {
    title = "One snapshot per exported task"
    statement = "A multi-page task resumes only with the same filter and transaction-local token in the same read-only REPEATABLE READ or SERIALIZABLE transaction without an assigned xid. Never publish an end marker from mixed snapshots."
    category = "consistency"
    scope = [ref.component("versions")]
}

impl.Bind(ref.invariant("history_snapshot")) {
    verified_by = [
        impl.file("e2e/tests/versioning/export.e2e.ts")
        impl.file("e2e/tests/cli/export.e2e.ts")
        impl.file("e2e/tests/versioning/scratch.e2e.ts")
    ]
}

ael.Interface("history_export") {
    title = "History export format 1"
    statement = "JSON Lines start with export (format 1, protocol 1, exported_at, source_hash, snapshot, filter). Per task emit task identity, route, state, run, timing and values, attempts by epoch, checkpoints by seq including negative patches, wait_result by seq and index, then end with all three counts."
    mechanism = "format"
    delivery = "Observer-only export_page adds a page record with next, scanned and bytes for the reader. The CLI file contains complete histories."
    compatibility = "Additive format 1. An unknown format, corrupt counts or missing end cannot establish replay compatibility."
    description = "Treat files as sensitive. no_results suppresses the task result only. Payloads, headers, errors, child results and checkpoint values can still contain data."
    preserves = [ref.invariant("history_snapshot")]
}

impl.Bind(ref.interface("history_export")) {
    code = [impl.file("sql/ripresa/870_export.sql")]
    verified_by = [
        impl.file("e2e/tests/versioning/export.e2e.ts")
        impl.file("e2e/tests/sdk-python/replay-offline.e2e.ts")
    ]
}

ael.State(ref.component("versions"), "patches") {
    title = "Out-of-band patch markers"
    statement = "Store kind patch at descending negative seq, unique by change ID per run. Ordinary checkpoints skip these rows. replay_outline returns patches in decision order and last nonnegative seq or −1. Retire a call and old branch only after the last possible old replay. Never reuse its ID."
    form = "store"
    persistence = "disk"
    concurrency = "mvcc"
    preserves = [ref.invariant("patch_guard")]
}

impl.Bind(ref.component("versions").state("patches")) {
    code = [impl.file("sql/ripresa/850_patches.sql")]
}

ael.State(ref.component("versions"), "drain") {
    title = "Handler retirement"
    statement = "The transaction's xid identifies one drain generation. Persist horizon and settled_at by compare-and-set on that mark. Empty is a fresh report, not permission to delete history."
    form = "store"
    persistence = "disk"
    concurrency = "mvcc"
    phases = ["not_draining", "settling", "draining", "empty"]
    transitions = [
        ael.Transition { from = "not_draining", to = "settling", via = [ref.component("versions").operation("drain")], condition = "Create generation" }
        ael.Transition { from = "settling", to = "draining", via = [ref.component("versions").operation("barrier")], condition = "Settled with work or an incomplete scan" }
        ael.Transition { from = "settling", to = "empty", via = [ref.component("versions").operation("barrier")], condition = "Settled and provably empty" }
        ael.Transition { from = "draining", to = "empty", via = [ref.component("versions").operation("barrier")], condition = "Last task finished" }
        ael.Transition { from = "empty", to = "draining", via = [ref.component("versions").operation("barrier")], condition = "An old task becomes live again" }
        ael.Transition { from = "settling", to = "not_draining", via = [ref.component("versions").operation("drain")], condition = "Audited undrain invalidates the generation" }
        ael.Transition { from = "draining", to = "not_draining", via = [ref.component("versions").operation("drain")], condition = "Audited undrain invalidates the generation" }
        ael.Transition { from = "empty", to = "not_draining", via = [ref.component("versions").operation("drain")], condition = "Audited undrain invalidates the generation" }
    ]
    preserves = [ref.invariant("drain_empty")]
}

impl.Bind(ref.component("versions").state("drain")) {
    code = [impl.file("sql/ripresa/855_drains.sql")]
}

ael.Operation(ref.component("versions"), "patch") {
    title = "Fence an in-place code change"
    description = "The engine checks the task name grammar. The SDK also reserves the ripresa: prefix. The Python context uses k equal to the number of reserved positions, even before asynchronous calls begin. Persist only newly taken choices. A recorded patch stays true even when later calls have crossed k. The guard also accounts for E22 log checkpoints."
    statement = "At READ COMMITTED lock the leased task in one statement and inspect history in later statements. Return exists for a recorded ID. Refuse an absent ID with any nonnegative checkpoint at or beyond k. Every checkpoint writer must lock the same task first."
    effects = ["io"]
    writes = [ref.component("versions").state("patches")]
    preserves = [ref.invariant("patch_guard")]
    errors = {
        "25000" = "An old snapshot cannot rule out a concurrent checkpoint."
        "RP003" = "1000 patches per run reached."
        "conflict" = "Quarantine the diff against the recorded operation."
        "quarantined" = "Replay the exact engine response for a corrupt patch."
    }
}

impl.Bind(ref.component("versions").operation("patch")) {
    code = [impl.file("sql/ripresa/850_patches.sql"), impl.file("sql/ripresa/310_checkpoints.sql")]
    verified_by = [
        impl.file("e2e/tests/versioning/patches.e2e.ts")
        impl.file("e2e/tests/engine/checkpoint-kinds.e2e.ts")
    ]
}

ael.Operation(ref.component("versions"), "drain") {
    title = "Close or reopen a route"
    statement = "Audit administrative changes, create the queue if absent and maintain its drain count. Serialize nextval(drain_signal) and acknowledgment under the drain_ack row lock before committing a new generation. A rolled-back sequence advance needs catch-up."
    effects = ["io"]
    writes = [ref.component("versions").state("drain")]
    post = ["Re-draining after undrain gets a new mark. The former barrier conveys no authority."]
    preserves = [ref.invariant("drain_empty")]
}

impl.Bind(ref.component("versions").operation("drain")) {
    code = [impl.file("sql/ripresa/855_drains.sql")]
    verified_by = [impl.file("e2e/tests/versioning/signal.e2e.ts"), impl.file("e2e/tests/versioning/drains.e2e.ts")]
}

ael.Operation(ref.component("versions"), "check_drain") {
    title = "Gate every new task or run"
    statement = "Check enqueue including batch, spawn, rerun, schedule occurrences and continuation. Existing work remains claimable. At stronger isolation assign an xid before reading the external sequence and compare it to the MVCC acknowledgment even for imported snapshots."
    effects = ["io"]
    reads = [ref.component("versions").state("drain")]
    preserves = [ref.invariant("drain_empty")]
    errors = {
        "40001" = "An unseen drain or signal mismatch forces a new transaction."
        "RP004" = "Refuse a new task or run for a drained route."
    }
}

impl.Bind(ref.component("versions").operation("check_drain")) {
    code = [
        impl.file("sql/ripresa/855_drains.sql")
        impl.file("sql/ripresa/110_enqueue.sql")
        impl.file("sql/ripresa/520_children.sql")
    ]
    verified_by = [impl.file("e2e/tests/versioning/writers.e2e.ts"), impl.file("e2e/tests/versioning/signal.e2e.ts")]
}

ael.Operation(ref.component("versions"), "barrier") {
    title = "Prove older writers have passed"
    statement = "At READ COMMITTED wait for relevant backend xmin values above the mark, clear cached activity snapshots, then allocate a fresh xid as horizon. No older backend xid may remain, then no older prepared transaction. In this order PREPARE cannot disappear between checks. Save the horizon across retries."
    effects = ["io"]
    writes = [ref.component("versions").state("drain")]
    preserves = [ref.invariant("drain_empty")]
    pre = [
        "drain_status requires primary, no preassigned xid and READ COMMITTED. Long transactions anywhere in the cluster can hold snapshot xmin back."
    ]
    post = [
        "Recheck the generation in a later statement. Probe each live range, and scan running up to 100000. Report dependent schedules to 100 separately. History sealing shares xact_barrier, and detach uses its snapshot phase only."
    ]
    errors = {
        "25000" = "Reject unsafe isolation or existing xid."
        "25006" = "No status on standby."
        "40001" = "Generation changed. Discard this result."
    }
}

impl.Bind(ref.component("versions").operation("barrier")) {
    code = [impl.file("sql/ripresa/855_drains.sql")]
    verified_by = [impl.file("e2e/tests/versioning/barrier.e2e.ts"), impl.file("e2e/tests/versioning/drains.e2e.ts")]
}

ael.Operation(ref.component("versions"), "inventory") {
    title = "Report routes with explicit uncertainty"
    statement = "version_inventory merges tasks_versions, tasks_ready, running and drained keys. The 10000-entry budget reserves up to 1250 running and 2500 live worker rows. Per-state counts stop at 1000. Split scheduled versus sleeping by started_at. Preserve running_seen and independent exactness flags."
    effects = ["io"]
    reads = [ref.component("versions").state("drain")]
    post = [
        "stranded requires live non-quarantined work and proven absence of a matching live non-draining worker. Unknown is NULL. Only drain_status proves empty."
    ]
}

impl.Bind(ref.component("versions").operation("inventory")) {
    code = [impl.file("sql/ripresa/860_inventory.sql")]
    verified_by = [
        impl.file("e2e/tests/versioning/inventory.e2e.ts")
        impl.file("e2e/tests/versioning/stranded-scale.e2e.ts")
        impl.file("e2e/tests/versioning/plans.e2e.ts")
    ]
}

ael.Operation(ref.component("versions"), "export") {
    title = "Page a stable task history"
    statement = "Apply all filters conjunctively, including exclusive before_id with task_ids. Default live. Bound output by 1000 tasks, a 10000-entry scan budget plus lookahead and 32 MiB. If another task cannot fit defer it whole. Only the first task can span calls."
    effects = ["io"]
    interface = ref.interface("history_export")
    preserves = [ref.invariant("history_snapshot")]
    errors = {
        "22023" = "Cursor or filter changed."
        "25000" = "Lost snapshot token or xid assigned. Restart the task."
    }
}

impl.Bind(ref.component("versions").operation("export")) {
    code = [impl.file("sql/ripresa/870_export.sql")]
    verified_by = [impl.file("e2e/tests/versioning/export.e2e.ts"), impl.file("e2e/tests/cli/export.e2e.ts")]
}

ael.Flow("replay_check") {
    title = "Test a handler change offline"
    statement = "Validate an export before retiring the old handler. A report at the recorded frontier does not prove behavior after it."
    mode = "pipeline"
    trigger = "Deployment compatibility check"
    steps = [
        ael.Step(ref.component("versions").operation("export")) { action = "Read a consistent history." }
        ael.Step(ref.component("cli").operation("export")) { action = "Publish complete tasks or flag an incomplete export." }
        ael.Step(ref.component("python").operation("offline")) { action = "Dispatch matching code, substitute recorded answers and report the first incompatible operation." }
    ]
    preserves = [ref.invariant("history_snapshot")]
}

impl.Bind(ref.flow("replay_check")) {
    verified_by = [
        impl.file("e2e/tests/versioning/replay-ci.e2e.ts")
        impl.file("e2e/tests/sdk-python/replay-offline.e2e.ts")
    ]
}

ael.Decision("global_seq") {
    title = "Identify by position and check kind and name"
    statement = "Keep one global sequence and place patches outside its numbering. A divergence records type nondeterminism, message, seq, replayed and recorded identities. A premature return uses kind return with no name."
    rationale = "Inserting a patch cannot shift existing steps. Removing, renaming or reordering an operation must be detectable."
    governs = [ref.component("versions").operation("patch"), ref.component("python").operation("replay")]
    rejected_alternatives = {
        "per_name" = "A sequence per name silently accepts reordered effects."
        "numbered_patch" = "A new marker would shift the very calls it must preserve."
        "write_witness" = "Writing a new witness for every checkpoint penalizes the common path for a rare patch."
    }
}

ael.Decision("allocation_barrier") {
    title = "Wait off the enqueue path"
    statement = "Use an allocation horizon plus a precommit signal and generation-fenced reads."
    rationale = "Retirement must include transactions crossing a drain and readers importing old snapshots without serializing normal enqueues."
    governs = [
        ref.component("versions").operation("barrier")
        ref.component("versions").operation("check_drain")
        ref.component("history").operation("retire")
    ]
    rejected_alternatives = {
        "xmin_only" = "Prepared or snapshot-free transactions can still commit."
        "snapshot_xmax" = "latest completed plus one can equal a running xid."
        "before_xid" = "A writer can miss a signal and acquire an xid above the barrier horizon."
    }
}
