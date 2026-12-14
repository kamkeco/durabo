import ael
import ael.ref
import ael.impl

# The install image includes every lexical SQL input and its byte-preserving bundler.
# AEL 0.2 indexes the bundler, not SQL. The engine owns that image as one unit.
# Each SQL subsystem anchors its actual files on its states and operations.
ael.Component("engine") {
    title = "Protocol 1 engine and install image"
    statement = "PostgreSQL owns task identity, claims, fenced mutations and durable recovery. The CLI embeds the ordered install image and its migration bundle."
    runtime = "PostgreSQL 15–18, UTF-8, SQL and PL/pgSQL"
    implements = [ref.interface("protocol"), ref.interface("json_values")]
    satisfies = [ref.requirement("survive_failure"), ref.requirement("bounded_work")]
    preserves = [ref.invariant("clock_control"), ref.invariant("lease_fence"), ref.invariant("portable"), ref.invariant("snapshots")]
    uses = [
        ael.Use(ref.component("flow")) { purpose = "Reserve capacity and rate before starting an attempt." }
        ael.Use(ref.component("versions")) { purpose = "Check the drain before creating a task or run." }
        ael.Use(ref.component("agents")) { purpose = "Charge unsettled holds on every attempt exit." }
        ael.Use(ref.component("wake")) { purpose = "Signal transitions through task triggers." }
        ael.Use(ref.component("telemetry")) { purpose = "Capture transition deltas in the writer transaction." }
    ]
}
impl.Bind(ref.component("engine")) {
    owns = [impl.glob("{sql/ripresa/*.sql,sql/migrations/bundle.json,cli/build.mjs}")]
}

ael.Component("maintenance") {
    title = "Cooperative maintenance"
    statement = "Run bounded database jobs off the claim path, isolate bad rows and report the next due work."
    parent = ref.component("engine")
    uses = [
        ael.Use(ref.component("history")) { purpose = "Seal, move, expire and prepare buckets." }
        ael.Use(ref.component("flow")) { purpose = "Advance admission and retire removed limits." }
        ael.Use(ref.component("signals")) { purpose = "Resolve timeouts and cascade cancellation." }
        ael.Use(ref.component("schedules")) { purpose = "Dispatch due occurrences." }
        ael.Use(ref.component("telemetry")) { purpose = "Fold counts after the jobs that write them." }
    ]
    satisfies = [ref.requirement("bounded_work"), ref.requirement("survive_failure")]
}

ael.Component("signals") {
    title = "Wait resolution and child ownership"
    statement = "Serialize mailbox delivery, child joins and abandonment against one open wait."
    parent = ref.component("engine")
}

ael.Component("transactions") {
    title = "Transactional checkpoints"
    statement = "Commit an application write and its replayable answer on the same PostgreSQL connection."
    parent = ref.component("engine")
}

ael.Component("schedules") {
    title = "Calendar and occurrence ledger"
    statement = "Resolve local calendar times and enqueue each occurrence under its schedule lock."
    parent = ref.component("engine")
}

ael.Component("flow") {
    title = "Slots, admission and rate limits"
    statement = "Charge live capacity and starts under the applicable queue and key limits."
    parent = ref.component("engine")
}

ael.Component("wake") {
    title = "Armed wake channels"
    statement = "Bind interest to a live listener session and signal ready transitions at commit."
    parent = ref.component("engine")
    implements = [ref.interface("wake_hints")]
}

ael.Component("history") {
    title = "Expiry partitions and retention"
    statement = "Move final histories in bounded pieces, protect readers and reclaim expired data."
    parent = ref.component("engine")
    satisfies = [ref.requirement("bounded_work")]
}

ael.Component("upgrades") {
    title = "Engine migration interpreter"
    statement = "Authenticate one owner session, validate migration bytes and decide each resumable step."
    parent = ref.component("engine")
    implements = [ref.interface("bundle")]
    satisfies = [ref.requirement("online_upgrade")]
}

ael.Component("versions") {
    title = "Workflow compatibility"
    statement = "Guard patch decisions, drain handler versions and export replay histories."
    parent = ref.component("engine")
    implements = [ref.interface("history_export")]
}

ael.Component("agents") {
    title = "Durable agent primitives"
    statement = "Persist long conversations, stream positions, decisions and spending across attempts."
    parent = ref.component("engine")
    uses = [ael.Use(ref.component("signals")) { purpose = "Decide by delivering one reserved mailbox message under the task lock." }]
}

ael.Component("telemetry") {
    title = "Database observability"
    statement = "Publish bounded transition aggregates and explain one task without revealing its values."
    parent = ref.component("engine")
    implements = [ref.interface("observability")]
    satisfies = [ref.requirement("diagnose"), ref.requirement("bounded_work")]
}

ael.Component("access") {
    title = "Privileges and operator reads"
    statement = "Restrict the public SQL surface by role and audit administrative changes."
    parent = ref.component("engine")
}

ael.Component("python") {
    title = "Python worker and client"
    statement = "Run user code under local lease deadlines, coordinate replay and drive the SQL protocol."
    runtime = "Python 3.11+ with psycopg 3"
    implements = [ref.interface("python_api"), ref.interface("encryption"), ref.interface("observability")]
    consumes = [ref.interface("protocol"), ref.interface("wake_hints"), ref.interface("history_export")]
    satisfies = [ref.requirement("survive_failure"), ref.requirement("diagnose")]
    uses = [
        ael.Use(ref.component("values")) { purpose = "Validate before assigning sequence numbers and decode stored answers." }
        ael.Use(ref.component("engine")) { via = [ref.interface("protocol")], purpose = "Use the public SQL API for all durable transitions." }
    ]
}
impl.Bind(ref.component("python")) {
    owns = [
        impl.glob("sdk/python/src/ripresa/{__init__,__main__,_app,_task,_schedules,_migrate}.py")
        impl.glob("sdk/python/src/ripresa/{_conn,_dberrors,_hello,_sql,_clock,_otel,_health}.py")
        impl.glob("sdk/python/src/ripresa/{_context,_run,_waits,_transaction,_stepfail,_failure,_replay,_encryption,encryption}.py")
        impl.glob("sdk/python/src/ripresa/{_worker,_work,_hold,_lease,_listener,_faults,_test_install,_testing_worker,_testing_faults}.py")
        impl.glob("sdk/python/src/ripresa/{testing/**,adapters/**,py.typed}")
    ]
}

ael.Component("values") {
    title = "Python value boundary"
    statement = "Check the cross-language profile and convert typed values to stable JSON envelopes."
    runtime = "Python"
    consumes = [ref.interface("json_values")]
    forbids = [ael.Forbid(ref.component("python")) { reason = "The profile and codecs must work offline with no worker, connection or app configuration." }]
}
impl.Bind(ref.component("values")) {
    owns = [impl.glob("sdk/python/src/ripresa/{_profile,_codec,_errors}.py")]
}

ael.Component("typescript") {
    title = "TypeScript application SDK"
    statement = "Run the tested Node worker and producer. Application release and API stability start in 1.1."
    runtime = "Node.js with pg"
    consumes = [ref.interface("protocol"), ref.interface("json_values")]
    uses = [
        ael.Use(ref.component("admin")) { purpose = "Reuse value checks, SQL calls and connection limits." }
        ael.Use(ref.component("engine")) { via = [ref.interface("protocol")], purpose = "Claim and persist through protocol 1." }
    ]
}
impl.Bind(ref.component("typescript")) {
    owns = [
        impl.glob("sdk/typescript/src/{app,index,context,log,run,schedules,step-errors,util}.ts")
        impl.glob("sdk/typescript/src/{keeper-thread,lease-shared,lease,worker}.ts")
    ]
}

ael.Component("admin") {
    title = "Node protocol client"
    statement = "Share protocol checks, SQL, driver configuration and value validation with the CLI via ripresa/admin."
    runtime = "Node.js"
    implements = [ref.interface("node_admin")]
    consumes = [ref.interface("protocol")]
    forbids = [ael.Forbid(ref.component("typescript")) { reason = "ripresa/admin is safe to bundle without loading the application worker, its pool or keeper thread." }]
}
impl.Bind(ref.component("admin")) {
    owns = [impl.glob("sdk/typescript/src/{admin,conn,dberrors,errors,migrate,profile,safe,sql}.ts")]
}

ael.Component("cli") {
    title = "Operator CLI"
    statement = "Inspect and administer databases, install the SQL image and execute migration instructions."
    runtime = "Node.js executable, ripresa"
    implements = [ref.interface("command_line")]
    consumes = [ref.interface("protocol"), ref.interface("node_admin"), ref.interface("history_export")]
    uses = [
        ael.Use(ref.component("admin")) { via = [ref.interface("node_admin")], purpose = "Configure the CLI driver and negotiate the protocol without starting workers." }
        ael.Use(ref.component("engine")) { via = [ref.interface("protocol")], purpose = "Run operator commands and install the embedded SQL image." }
    ]
    forbids = [ael.Forbid(ref.component("typescript")) { reason = "The standalone CLI bundles only the admin client. Application worker imports would load a second driver or worker infrastructure." }]
    satisfies = [ref.requirement("diagnose")]
}
impl.Bind(ref.component("cli")) {
    owns = [impl.glob("cli/src/**"), impl.glob("cli/packaging/**")]
}
