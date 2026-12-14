import ael
import ael.ref
import ael.impl

ael.Requirement("survive_failure") {
    title = "Resume on any eligible worker"
    statement = "A committed workflow survives worker death. Re-execution consumes durable answers, and expired holders cannot change history. External effects can repeat before their checkpoint commits."
}

ael.Requirement("bounded_work") {
    title = "Keep foreground work bounded"
    statement = "Claims, wake checks and normal scrapes scale with served heads, active dimensions and explicit budgets. Recovery and retention make resumable progress without walking all history."
}

impl.Bind(ref.requirement("bounded_work")) {
    verified_by = [
        impl.file("bench/claims.py")
        impl.file("bench/scale.py")
        impl.file("bench/wake_sdk.py")
        impl.file("bench/wake_cost.py")
        impl.file("bench/compare/drain.py")
        impl.file("bench/reference.py")
        impl.file("bench/evidence.py")
        impl.file("e2e/tests/harness/benchmarks.e2e.ts")
    ]
}

ael.Requirement("diagnose") {
    title = "Explain a stalled workflow"
    statement = "Operators can distinguish unavailable workers, stuck maintenance, retries, waits, limits and quarantines without payload access."
}

ael.Requirement("online_upgrade") {
    title = "Upgrade under a mixed fleet"
    statement = "Existing protocol clients keep working through additive upgrades. A replacement owner can continue from committed steps."
}

ael.Constraint("release") {
    title = "Durabo release boundary"
    statement = "The package and CLI use durabo, environment variables use DURABO_*, and the SQL schemas are durabo and durabo_v1. Encrypted values use durabo/1. The 1.0 surface covers SQL including E22, Python, CLI and observability. Application TypeScript, the web UI and E22 SDK wrappers are 1.1 work. The tested Node admin client already ships inside the CLI."
    category = "compatibility"
    scope = [ref.component("engine"), ref.component("cli"), ref.component("python"), ref.component("typescript")]
    description = "1.x is additive. Keep public arguments, results, errors, replay semantics, state transitions and telemetry names stable. Preserve historical checksums. Recovery, upgrades and observability stay open under Apache-2.0. Signing requires a passing reference run committed under the release engine's SQL hash. Release CI also checks fencing under faults."
}

impl.Bind(ref.constraint("release")) {
    verified_by = [
        impl.file("e2e/tests/stable/inventory.e2e.ts")
        impl.file("e2e/tests/harness/workflows.e2e.ts")
    ]
}

ael.Constraint("plain_postgres") {
    title = "One ordinary PostgreSQL database"
    statement = "PostgreSQL 15–18 in UTF-8, no required extension or coordinator. Apply sql/durabo lexically in one transaction on a fresh database. Keep hot SQL static with cached plans."
    category = "platform"
    scope = [ref.component("engine")]
}

impl.Bind(ref.constraint("plain_postgres")) {
    verified_by = [impl.file("e2e/tests/security/install.e2e.ts"), impl.file("e2e/tests/security/check-sql.e2e.ts")]
}

ael.Interface("protocol") {
    title = "durabo_v1"
    statement = "Clients bind parameters to versioned SECURITY DEFINER functions. hello checks the caller protocol without session state. protocol_range advertises compatibility. Expected outcomes are data."
    mechanism = "wire"
    delivery = "PostgreSQL transaction commit. A missing response leaves the outcome unknown."
    compatibility = "Protocol 1, additive in 1.x. See the checked public signatures in docs/stable/sql.md."
    description = "22023 and native decode errors reject inputs. RP001 full queue, RP002 protocol, RP003 task bound, RP004 drained handler, RP005 slot deadlock. Retry 40001 and 40P01 from a fresh transaction. 25000 rejects unsupported isolation. A notification overflow can fail COMMIT with 54000."
    preserves = [ref.invariant("lease_fence"), ref.invariant("portable"), ref.invariant("snapshots")]
}

impl.Bind(ref.interface("protocol")) {
    code = [
        impl.file("sql/durabo/000_schemas.sql")
        impl.file("sql/durabo/100_queues.sql")
        impl.file("sql/durabo/960_roles.sql")
        impl.file("sql/durabo/990_finish.sql")
    ]
    verified_by = [
        impl.file("e2e/tests/stable/inventory.e2e.ts")
        impl.file("e2e/tests/engine/fuzz-coverage.e2e.ts")
        impl.file("e2e/tests/engine/generative-families.e2e.ts")
    ]
}

ael.Interface("json_values") {
    title = "Cross-language value profile"
    statement = "Validate before locks. SQL NULL becomes JSON null. Measure jsonb text in UTF-8, up to 1 MiB and 64 containers. All numbers lie within ±9007199254740991. Reserve wrapper bytes and nesting before storing."
    mechanism = "format"
    compatibility = "Protocol 1. Reject unknown options, treat JSON null options as absent and a SQL NULL options object as empty."
    description = "String headers ≤16 KiB. Errors ≤64 KiB with type and message. Queue and task names match ^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$. Step and wait names use 1–255 UTF-8 bytes, keys 1–512, no NUL. Offset timestamps from 1970-01-01 to 9999-12-31 00:00 UTC inclusive. Saturate computed times, refuse a lease with no future time. Durations 0–3153600000000 ms, leases 1000–3600000 ms, attempts 1–1000, signed int16 priority, version 1–2147483647. Batches and capabilities ≤1000."
    preserves = [ref.invariant("portable")]
}

impl.Bind(ref.interface("json_values")) {
    code = [impl.file("sql/durabo/010_value_profile.sql"), impl.file("sql/durabo/060_constraints.sql")]
    verified_by = [
        impl.file("e2e/tests/engine/value-profile.e2e.ts")
        impl.file("e2e/tests/sdk-python/boundary.e2e.ts")
        impl.file("e2e/tests/conformance/boundaries.e2e.ts")
    ]
}

ael.Invariant("portable") {
    title = "Read every accepted value"
    statement = "Writers check the fully wrapped representation against the shared profile. SDKs can decode and replay accepted values without losing integer precision or rejecting an engine timestamp."
    category = "safety"
    scope = [ref.component("engine"), ref.component("values"), ref.component("admin")]
}

impl.Bind(ref.invariant("portable")) {
    verified_by = [
        impl.file("e2e/tests/engine/value-profile.e2e.ts")
        impl.file("e2e/tests/engine/generative-families.e2e.ts")
        impl.file("e2e/tests/conformance/boundaries.e2e.ts")
    ]
}

ael.Invariant("snapshots") {
    title = "Protect absent rows and aggregates"
    statement = "A lock does not advance an old snapshot. Protect decisions with a conflicting write or FOR SHARE or stronger on each mutable row, a set witness, uniqueness conflict, an ordered external signal, or a documented fresh READ COMMITTED statement. Retry a stale decision in a new transaction."
    category = "consistency"
    scope = [ref.component("engine")]
    description = "queue_fresh takes FOR SHARE SKIP LOCKED at stronger isolation. Contention gives 40001 or a claim give-up row. At READ COMMITTED concurrent configuration applies from the next call. An advisory lock alone cannot reveal a missing row."
}

impl.Bind(ref.invariant("snapshots")) {
    verified_by = [impl.file("e2e/tests/engine/snapshots-all.e2e.ts"), impl.file("e2e/tests/engine/snapshots.e2e.ts")]
}

ael.Config(ref.component("engine"), "test_install") {
    title = "Virtual clock eligibility"
    statement = "Only an installation stamped by durabo.install_test=on honors a valid durabo.fake_now on both clocks. Ignore it elsewhere."
    values = ["off", "on"]
    default = "off"
    set_at = "boot"
}

impl.Bind(ref.component("engine").config("test_install")) {
    code = [
        impl.file("sql/durabo/000_schemas.sql")
        impl.file("sql/durabo/005_clock.sql")
        impl.file("sql/durabo/990_finish.sql")
    ]
}

ael.Invariant("clock_control") {
    title = "No client clock authority"
    statement = "On ordinary installs session settings cannot change eligibility, expiry or retention."
    category = "security"
    scope = [ref.component("engine")]
    when = [ael.ConfigGate { config = ref.component("engine").config("test_install"), any_of = ["off"] }]
}

impl.Bind(ref.invariant("clock_control")) {
    verified_by = [
        impl.file("e2e/tests/security/install.e2e.ts")
        impl.file("e2e/tests/sdk-python/virtual-clock-gate.e2e.ts")
    ]
}

ael.Assumption("progress") {
    title = "Progress needs live clients"
    statement = "Eligible workers resume polling, tick continues to commit, row locks are eventually released, and database time eventually advances."
    if_broken = "A due task can wait indefinitely. Clock jumps can shorten or extend effective lease time. Fences still reject superseded epochs."
}

ael.Assumption("vacuum") {
    title = "Physical work depends on vacuum"
    statement = "Autovacuum keeps up and long snapshots and old cluster transactions release their horizons."
    if_broken = "Index probes traverse retained dead versions. HOT renewal and cut or partition cleanup can lag even with bounded live rows."
}

ael.Decision("database_authority") {
    title = "Keep coordination in the database"
    statement = "Use shared tables, engine UUIDv7 IDs and versioned static SQL. Workers run application code and can be replaced independently."
    rationale = "Shared tables avoid queue DDL. Built-in SQL works on managed services and a single transition implementation keeps every language interoperable."
    governs = [ref.component("engine"), ref.component("python"), ref.component("typescript")]
    rejected_alternatives = {
        "per_queue_tables" = "Per-queue DDL multiplies catalog, planning and upgrade work."
        "client_state_machine" = "Each worker would have to reproduce every fence, timeout and recovery fix."
        "extensions" = "A mandatory server installation excludes managed databases."
    }
    motivated_by = [ref.constraint("plain_postgres")]
}

ael.Decision("two_clocks") {
    title = "Select at statement time, decide after locking"
    statement = "durabo.now() fixes selection and report time. Sample durabo.fence_now() after each row lock for expiry, due times and transition timestamps. Wall time also budgets tick work and supplies UUID time."
    rationale = "A statement can wait through expiry. Only the authority that holds the lock can safely decide whether to write."
    governs = [ref.component("engine"), ref.component("maintenance")]
    rejected_alternatives = {
        "transaction_time" = "A transaction may have started before its lease expired."
        "worker_clock" = "Clock skew could deliver a sleep early or renew an expired lease."
    }
}
