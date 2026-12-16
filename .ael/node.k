import ael
import ael.ref
import ael.impl

ael.Interface("node_admin") {
    title = "durabo/admin"
    statement = "Re-export the driver-neutral connection options, limits, profile checks, protocol negotiation, engine file helpers, SQLSTATE mapping and migration checks. Importing this entry point must not create a pool, start a worker or load pg at runtime."
    mechanism = "api"
    compatibility = "The CLI bundles its own driver in 1.0. The application SDK is targeted for 1.1."
}

impl.Bind(ref.interface("node_admin")) {
    code = [
        impl.file("sdk/typescript/src/admin.ts")
        impl.symbol("clientConfig", file="sdk/typescript/src/conn.ts")
        impl.symbol("sqlstate", file="sdk/typescript/src/dberrors.ts")
        impl.symbol("mapDbError", file="sdk/typescript/src/dberrors.ts")
    ]
    verified_by = [
        impl.file("e2e/tests/cli/packages.e2e.ts")
        impl.file("e2e/tests/cli/commands.e2e.ts")
        impl.file("e2e/tests/sdk-typescript/producer.e2e.ts")
    ]
}

ael.Operation(ref.component("admin"), "prepare") {
    title = "Prepare client operations"
    statement = "Check names, durations, timestamps and JSON sizes before binding values. Map actual server SQLSTATE separately from driver errors. Retry serialization or deadlock only where the client owns the transaction. Distinguish borrowed connections."
    effects = ["io"]
    interface = ref.interface("node_admin")
}

impl.Bind(ref.component("admin").operation("prepare")) {
    code = [
        impl.symbol("clientConfig", file="sdk/typescript/src/conn.ts")
        impl.symbol("producerLimits", file="sdk/typescript/src/conn.ts")
        impl.symbol("workerLimits", file="sdk/typescript/src/conn.ts")
        impl.symbol("encodeJson", file="sdk/typescript/src/profile.ts")
        impl.symbol("checkName", file="sdk/typescript/src/profile.ts")
        impl.symbol("checkTimestamp", file="sdk/typescript/src/profile.ts")
        impl.symbol("checkLease", file="sdk/typescript/src/profile.ts")
        impl.symbol("owned", file="sdk/typescript/src/dberrors.ts")
        impl.symbol("borrowed", file="sdk/typescript/src/dberrors.ts")
        impl.symbol("sqlstate", file="sdk/typescript/src/dberrors.ts")
        impl.symbol("mapDbError", file="sdk/typescript/src/dberrors.ts")
        impl.symbol("PROTOCOL_RANGE", file="sdk/typescript/src/sql.ts")
    ]
    verified_by = [
        impl.file("e2e/tests/sdk-typescript/producer.e2e.ts")
        impl.file("e2e/tests/sdk-typescript/retryability.e2e.ts")
        impl.file("e2e/tests/cli/isolation.e2e.ts")
    ]
}

ael.Operation(ref.component("admin"), "protocol") {
    title = "Check the TypeScript client subset"
    statement = "Negotiate protocol_range and check the required function set. Standalone TypeScript migrate can install an absent engine transactionally from ordered files or check an existing installation. CLI upgrades use their own E17 session loop."
    effects = ["io"]
    interface = ref.interface("node_admin")
}

impl.Bind(ref.component("admin").operation("protocol")) {
    code = [
        impl.symbol("checkProtocol", file="sdk/typescript/src/migrate.ts")
        impl.symbol("engineFiles", file="sdk/typescript/src/migrate.ts")
        impl.symbol("sourceHash", file="sdk/typescript/src/migrate.ts")
        impl.symbol("migrate", file="sdk/typescript/src/migrate.ts")
        impl.symbol("REQUIRED_FUNCTIONS", file="sdk/typescript/src/migrate.ts")
    ]
    verified_by = [impl.file("e2e/tests/sdk-typescript/worker.e2e.ts"), impl.file("e2e/tests/cli/migrate.e2e.ts")]
}

ael.Constraint("node_scope") {
    title = "Tested application SDK with declared gaps"
    statement = "TypeScript runs the conformance corpus with explicit pending cases and known differences. This worker polls, serves one version per task, and lacks transaction, patched, E22 wrappers, encryption, codec envelopes and full session-setting support through transaction poolers."
    category = "compatibility"
    scope = [ref.component("typescript")]
    description = "Consult conformance/runners.json for the executable list, including numeric decoding and typed step errors, oversized outcomes and child-wait replay differences. An unexpected divergence or a stale known result must be reviewed."
}

impl.Bind(ref.constraint("node_scope")) {
    verified_by = [
        impl.file("conformance/runners.json")
        impl.file("e2e/tests/conformance/coverage.e2e.ts")
        impl.file("e2e/tests/conformance/play.e2e.ts")
    ]
}

ael.Invariant("slot_generation") {
    title = "Ignore messages about prior leases"
    statement = "Tag shared slot state by generation and change it atomically. A stale renew or abort cannot overwrite a new claim. Check shared memory synchronously before durable calls even when event delivery stalls."
    category = "safety"
    scope = [ref.component("typescript")]
}

impl.Bind(ref.invariant("slot_generation")) {
    verified_by = [
        impl.file("e2e/tests/sdk-typescript/fencing.e2e.ts")
        impl.file("e2e/tests/sdk-typescript/stuck.e2e.ts")
        impl.file("e2e/tests/sdk-typescript/drain.e2e.ts")
    ]
}

ael.State(ref.component("typescript"), "slots") {
    title = "Shared lease slots"
    statement = "Share generation and state in one Int32 and monotonic send time in a BigInt64. Compare and swap transitions between main and keeper threads. AbortSignal dispatch can lag the authoritative shared flag."
    form = "pool"
    persistence = "memory"
    concurrency = "atomic"
    preserves = [ref.invariant("slot_generation")]
}

impl.Bind(ref.component("typescript").state("slots")) {
    code = [
        impl.symbol("sharedLeases", file="sdk/typescript/src/lease-shared.ts")
        impl.symbol("transition", file="sdk/typescript/src/lease-shared.ts")
        impl.symbol("genOf", file="sdk/typescript/src/lease-shared.ts")
        impl.symbol("markRenewed", file="sdk/typescript/src/lease-shared.ts")
        impl.symbol("Leases", file="sdk/typescript/src/lease.ts")
        impl.symbol("Lease", file="sdk/typescript/src/lease.ts")
    ]
}

ael.Operation(ref.component("typescript"), "produce") {
    title = "Register, submit and observe"
    statement = "Bind queue, name and version to TaskHandle. Enqueue one or many, await TaskRef results, send messages or declare schedules through parameterized calls. Share error and value mapping with the admin entry point."
    effects = ["io"]
    calls = [ref.component("admin").operation("prepare")]
}

impl.Bind(ref.component("typescript").operation("produce")) {
    code = [
        impl.symbol("App::task", file="sdk/typescript/src/app.ts")
        impl.symbol("TaskHandle::enqueue", file="sdk/typescript/src/app.ts")
        impl.symbol("App::enqueueMany", file="sdk/typescript/src/app.ts")
        impl.symbol("TaskRef::result", file="sdk/typescript/src/app.ts")
        impl.symbol("App::send", file="sdk/typescript/src/app.ts")
        impl.symbol("App::reconcileSchedules", file="sdk/typescript/src/app.ts")
        impl.symbol("ENQUEUE", file="sdk/typescript/src/sql.ts")
        impl.symbol("ENQUEUE_MANY", file="sdk/typescript/src/sql.ts")
        impl.symbol("PRODUCER_SEND", file="sdk/typescript/src/sql.ts")
    ]
    verified_by = [
        impl.file("e2e/tests/sdk-typescript/producer.e2e.ts")
        impl.file("e2e/tests/sdk-typescript/keys.e2e.ts")
        impl.file("e2e/tests/sdk-typescript/schedules.e2e.ts")
    ]
}

ael.Operation(ref.component("typescript"), "dispatch") {
    title = "Run the poll-based Node worker"
    statement = "Register task capabilities, poll up to free slots and run tick while busy. Check age before user code. On shutdown drain then abort, tracking outstanding step bodies before release. Reap stragglers under the local cutoff."
    effects = ["io"]
    writes = [ref.component("typescript").state("slots")]
    preserves = [ref.invariant("slot_generation"), ref.invariant("no_late_start")]
}

impl.Bind(ref.component("typescript").operation("dispatch")) {
    code = [
        impl.symbol("Worker::run", file="sdk/typescript/src/worker.ts")
        impl.symbol("Worker::#claimLoop", file="sdk/typescript/src/worker.ts")
        impl.symbol("Worker::#late", file="sdk/typescript/src/worker.ts")
        impl.symbol("Worker::#execute", file="sdk/typescript/src/worker.ts")
        impl.symbol("Worker::#tickLoop", file="sdk/typescript/src/worker.ts")
        impl.symbol("Worker::#shutdown", file="sdk/typescript/src/worker.ts")
        impl.symbol("Worker::#awaitStragglers", file="sdk/typescript/src/worker.ts")
    ]
    verified_by = [
        impl.file("e2e/tests/sdk-typescript/worker.e2e.ts")
        impl.file("e2e/tests/sdk-typescript/drain.e2e.ts")
        impl.file("e2e/tests/sdk-typescript/flow.e2e.ts")
        impl.file("e2e/tests/sdk-typescript/rates.e2e.ts")
    ]
}

ael.Operation(ref.component("typescript"), "keep") {
    title = "Enforce local deadlines from the keeper thread"
    statement = "A worker_thread opens the renewal connection on first seeing a lease. Renew when a lease is due, lease/3 after sending its claim or last successful renewal. Batch leases at least halfway to renewal and retry busy rows within 500 ms. Destroy a stalled renewal socket after 0.9 × lease/3. Watch shared state every 50 ms, mark deadline at two thirds and signal abort. Do not renew abandoned work. Escalate stuck work or keeper failure to process termination by default."
    effects = ["io"]
    writes = [ref.component("typescript").state("slots")]
    preserves = [ref.invariant("slot_generation")]
}

impl.Bind(ref.component("typescript").operation("keep")) {
    code = [
        impl.symbol("renewLoop", file="sdk/typescript/src/keeper-thread.ts")
        impl.symbol("watch", file="sdk/typescript/src/keeper-thread.ts")
        impl.symbol("watchdog", file="sdk/typescript/src/keeper-thread.ts")
        impl.symbol("exitProcess", file="sdk/typescript/src/keeper-thread.ts")
        impl.symbol("Leases::acquire", file="sdk/typescript/src/lease.ts")
        impl.symbol("Leases::release", file="sdk/typescript/src/lease.ts")
        impl.symbol("Lease::held", file="sdk/typescript/src/lease.ts")
    ]
    verified_by = [
        impl.file("e2e/tests/sdk-typescript/stuck.e2e.ts")
        impl.file("e2e/tests/sdk-typescript/fencing.e2e.ts")
    ]
}

ael.Operation(ref.component("typescript"), "replay") {
    title = "Replay JavaScript promises against checkpoints"
    statement = "Allocate sequences in call order, page history, reconstruct failures and compare replay shape. Persist race winners, sleep and wait outcomes. An unknown response abandons the run. A definitive refusal closes the sequence. Enforce the declared subset of the worker protocol."
    effects = ["io"]
    reads = [ref.component("typescript").state("slots")]
    preserves = [ref.invariant("ordered_history"), ref.invariant("known_answers")]
}

impl.Bind(ref.component("typescript").operation("replay")) {
    code = [
        impl.symbol("Context::step", file="sdk/typescript/src/context.ts")
        impl.symbol("Context::idempotencyKey", file="sdk/typescript/src/context.ts")
        impl.symbol("Context::race", file="sdk/typescript/src/context.ts")
        impl.symbol("Context::sleep", file="sdk/typescript/src/context.ts")
        impl.symbol("Context::receive", file="sdk/typescript/src/context.ts")
        impl.symbol("Context::waitAll", file="sdk/typescript/src/context.ts")
        impl.symbol("Context::waitFirst", file="sdk/typescript/src/context.ts")
        impl.symbol("Context::continueAsNew", file="sdk/typescript/src/context.ts")
        impl.symbol("Run::load", file="sdk/typescript/src/run.ts")
        impl.symbol("Run::durable", file="sdk/typescript/src/run.ts")
        impl.symbol("Run::checkReplayed", file="sdk/typescript/src/run.ts")
        impl.symbol("Run::flushFailures", file="sdk/typescript/src/run.ts")
        impl.symbol("Run::#abandon", file="sdk/typescript/src/run.ts")
        impl.symbol("Run::quarantine", file="sdk/typescript/src/run.ts")
    ]
    verified_by = [
        impl.file("e2e/tests/sdk-typescript/history.e2e.ts")
        impl.file("e2e/tests/sdk-typescript/abandoned.e2e.ts")
        impl.file("e2e/tests/sdk-typescript/confirmed.e2e.ts")
        impl.file("e2e/tests/sdk-typescript/outcomes.e2e.ts")
        impl.file("e2e/tests/sdk-typescript/race.e2e.ts")
        impl.file("e2e/tests/sdk-typescript/waits.e2e.ts")
    ]
}

ael.Decision("admin_entry") {
    title = "Keep the tool entry point driver-neutral"
    statement = "Use durabo/admin for shared protocol validation and leave connection ownership with the CLI."
    rationale = "Bundling the application SDK would pull in a pool and Node worker machinery unrelated to operator commands."
    governs = [ref.component("admin"), ref.component("cli")]
    rejected_alternatives = {
        "import_worker" = "A worker import introduces a runtime driver and keeper dependencies in standalone packages."
        "duplicate_profile" = "Duplicated validation would drift on protocol limits and SQLSTATE mapping."
    }
}
