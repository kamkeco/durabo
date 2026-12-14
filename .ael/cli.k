import ael
import ael.ref
import ael.impl

ael.Interface("command_line") {
    title = "ripresa command line"
    statement = "Expose help, status, queues, tasks, schedules, versions, workers, doctor, export and migrate with human and machine output. Keep diagnostic messages and warnings separate from successful data. Use actionable errors and documented exit codes."
    mechanism = "api"
    compatibility = "1.x preserves stable commands, JSON shapes and exits. Runtime name ripresa."
    description = "0 success, 1 doctor problems, 2 usage, 3 connection, 4 schema or protocol, 5 permission, 6 missing object or held migration lock, 7 refused or incomplete, 70 internal, 130 interrupted, 143 terminated."
}

impl.Bind(ref.interface("command_line")) {
    code = [
        impl.symbol("main", file="cli/src/main.ts")
        impl.symbol("COMMANDS", file="cli/src/main.ts")
        impl.symbol("fail", file="cli/src/main.ts")
        impl.symbol("interrupt", file="cli/src/main.ts")
        impl.symbol("resolve", file="cli/src/args.ts")
        impl.symbol("tokenize", file="cli/src/args.ts")
        impl.symbol("EXIT", file="cli/src/errors.ts")
        impl.symbol("toCliError", file="cli/src/errors.ts")
        impl.file("cli/packaging/wheel.py")
    ]
    verified_by = [
        impl.file("e2e/tests/cli/commands.e2e.ts")
        impl.file("e2e/tests/cli/errors.e2e.ts")
        impl.file("e2e/tests/cli/packages.e2e.ts")
        impl.file("e2e/tests/stable/inventory.e2e.ts")
    ]
}

ael.Invariant("safe_output") {
    title = "Bound diagnostic output and redact connections"
    statement = "Never disclose URL credentials, password files or key material in errors. Keep payload access behind the engine privilege checks. An explicit history export can contain values and must be protected as production data."
    category = "security"
    scope = [ref.component("cli")]
}

impl.Bind(ref.invariant("safe_output")) {
    verified_by = [
        impl.file("e2e/tests/cli/secrets.e2e.ts")
        impl.file("e2e/tests/cli/values.e2e.ts")
        impl.file("e2e/tests/cli/pgpass.e2e.ts")
        impl.file("e2e/tests/cli/errors.e2e.ts")
    ]
}

ael.Invariant("confirmed_stop") {
    title = "A disconnect does not confirm cancellation"
    statement = "Refuse subsequent work once signalled. Report the end of backend activity only when confirmed. Identify an unreachable control connection or a backend still visible at the deadline."
    category = "safety"
    scope = [ref.component("cli")]
}

impl.Bind(ref.invariant("confirmed_stop")) {
    verified_by = [
        impl.file("e2e/tests/cli/migrate-exits.e2e.ts")
        impl.file("e2e/tests/cli/migrate-deadline.e2e.ts")
        impl.file("e2e/tests/versioning/signal.e2e.ts")
    ]
}

ael.Invariant("whole_task") {
    title = "Emit a complete task history or name an omission"
    statement = "Keep lines until the task end record. A failed continuation invalidates all held lines for that task. Never append a continuation from a different snapshot."
    category = "consistency"
    scope = [ref.component("cli")]
}

impl.Bind(ref.invariant("whole_task")) {
    verified_by = [
        impl.file("e2e/tests/cli/export.e2e.ts")
        impl.file("e2e/tests/versioning/export.e2e.ts")
        impl.file("e2e/tests/versioning/replay-ci.e2e.ts")
    ]
}

ael.Operation(ref.component("cli"), "connect") {
    title = "Prepare one bounded database session"
    statement = "Read --url, RIPRESA_URL or PG variables and password file settings. Apply TLS and channel binding policy, UTF-8, owned isolation and timeouts. Negotiate before ordinary calls. Keep login values out of diagnostics. Retry rolled back owned transactions on 40001 and 40P01."
    effects = ["io"]
    calls = [ref.component("admin").operation("prepare")]
    preserves = [ref.invariant("safe_output")]
}

impl.Bind(ref.component("cli").operation("connect")) {
    code = [
        impl.symbol("settingsFrom", file="cli/src/db.ts")
        impl.symbol("newClient", file="cli/src/db.ts")
        impl.symbol("connect", file="cli/src/db.ts")
        impl.symbol("Db::hello", file="cli/src/db.ts")
        impl.symbol("Db::transaction", file="cli/src/db.ts")
        impl.symbol("redact", file="cli/src/db.ts")
        impl.symbol("requireBinding", file="cli/src/db.ts")
        impl.symbol("passwordFromFile", file="cli/src/pgpass.ts")
        impl.symbol("tlsSettings", file="cli/src/tls.ts")
        impl.symbol("fallsBack", file="cli/src/tls.ts")
        impl.symbol("tlsError", file="cli/src/tls.ts")
    ]
    verified_by = [
        impl.file("e2e/tests/cli/pgpass.e2e.ts")
        impl.file("e2e/tests/cli/secrets.e2e.ts")
        impl.file("e2e/tests/cli/tls.e2e.ts")
        impl.file("e2e/tests/cli/channel-binding.e2e.ts")
        impl.file("e2e/tests/cli/isolation.e2e.ts")
        impl.file("e2e/tests/cli/query-utf8.e2e.ts")
    ]
}

ael.Operation(ref.component("cli"), "read") {
    title = "Page and diagnose through the public API"
    statement = "Bind task filters to their continuation. Budget counts, distinguish unknown from empty and show hold reasons and recovery guidance. Diagnose version, installation, grants, schema, LISTEN, pooler, tick, quarantine, deployment coverage, workers and retention. Separate warnings from problems and explicit skips."
    effects = ["io"]
    interface = ref.interface("command_line")
    preserves = [ref.invariant("safe_output")]
    satisfies = [ref.requirement("diagnose")]
}

impl.Bind(ref.component("cli").operation("read")) {
    code = [
        impl.symbol("tasksList", file="cli/src/commands/tasks.ts")
        impl.symbol("tasksFind", file="cli/src/commands/tasks.ts")
        impl.symbol("tasksShow", file="cli/src/commands/tasks.ts")
        impl.symbol("status", file="cli/src/commands/overview.ts")
        impl.symbol("queues", file="cli/src/commands/overview.ts")
        impl.symbol("workers", file="cli/src/commands/overview.ts")
        impl.symbol("doctor", file="cli/src/commands/doctor.ts")
        impl.symbol("gatherFacts", file="cli/src/commands/doctor-checks.ts")
        impl.symbol("checkEngine", file="cli/src/commands/doctor-checks.ts")
        impl.symbol("checkPrivileges", file="cli/src/commands/doctor-checks.ts")
        impl.symbol("checkTick", file="cli/src/commands/doctor-checks.ts")
        impl.symbol("checkRetention", file="cli/src/commands/doctor-checks.ts")
        impl.symbol("checkVersions", file="cli/src/commands/doctor-checks.ts")
        impl.symbol("schedulesShow", file="cli/src/commands/schedules.ts")
        impl.symbol("schedulesPreview", file="cli/src/commands/schedules.ts")
        impl.symbol("versionsStatus", file="cli/src/commands/versions.ts")
        impl.symbol("bounded", file="cli/src/output.ts")
        impl.symbol("encodeCursor", file="cli/src/output.ts")
        impl.symbol("decodeCursor", file="cli/src/output.ts")
    ]
    verified_by = [
        impl.file("e2e/tests/cli/filters.e2e.ts")
        impl.file("e2e/tests/cli/doctor.e2e.ts")
        impl.file("e2e/tests/cli/find.e2e.ts")
        impl.file("e2e/tests/cli/json-times.e2e.ts")
        impl.file("e2e/tests/cli/pagination.e2e.ts")
        impl.file("e2e/tests/cli/flow.e2e.ts")
        impl.file("e2e/tests/cli/versions.e2e.ts")
    ]
}

ael.Operation(ref.component("cli"), "administer") {
    title = "Apply audited operator changes"
    statement = "Request task cancellation, resume or rerun, change queue limits and pauses, pause or resume schedules and manage version drains. Supply audit identity and reason. Bulk selection visits at most 20 pages and 1000 tasks, supports dry-run, requires --yes for multiple tasks and reports each independent result and any continuation."
    effects = ["io"]
    interface = ref.interface("command_line")
    preserves = [ref.invariant("safe_output")]
}

impl.Bind(ref.component("cli").operation("administer")) {
    code = [
        impl.symbol("bulk", file="cli/src/commands/tasks.ts")
        impl.symbol("tasksCancel", file="cli/src/commands/tasks.ts")
        impl.symbol("tasksResume", file="cli/src/commands/tasks.ts")
        impl.symbol("tasksRerun", file="cli/src/commands/tasks.ts")
        impl.symbol("queuesSet", file="cli/src/commands/queues.ts")
        impl.symbol("queuesPause", file="cli/src/commands/queues.ts")
        impl.symbol("queuesResume", file="cli/src/commands/queues.ts")
        impl.symbol("versionsDrain", file="cli/src/commands/versions.ts")
        impl.symbol("versionsUndrain", file="cli/src/commands/versions.ts")
        impl.symbol("schedulesPause", file="cli/src/commands/schedules.ts")
        impl.symbol("schedulesResume", file="cli/src/commands/schedules.ts")
    ]
    verified_by = [
        impl.file("e2e/tests/cli/bulk.e2e.ts")
        impl.file("e2e/tests/cli/rerun.e2e.ts")
        impl.file("e2e/tests/cli/queues.e2e.ts")
        impl.file("e2e/tests/cli/deleting.e2e.ts")
        impl.file("e2e/tests/cli/versions.e2e.ts")
    ]
}

ael.Operation(ref.component("cli"), "export") {
    title = "Write format 1 in complete task units"
    statement = "Use REPEATABLE READ READ ONLY pages. Commit at task boundaries or hold one snapshot for --snapshot whole. Buffer up to 64 MiB then spill to a temporary file with cleanup. Retry a failed continuation from the task start up to three times. Whole-snapshot failures stop the export."
    effects = ["io"]
    interface = ref.interface("command_line")
    preserves = [ref.invariant("whole_task")]
    errors = {
        "7" = "Identify omitted incomplete tasks on stderr."
    }
}

impl.Bind(ref.component("cli").operation("export")) {
    code = [
        impl.symbol("exportCommand", file="cli/src/commands/export.ts")
        impl.symbol("Held::add", file="cli/src/commands/export.ts")
        impl.symbol("Held::flush", file="cli/src/commands/export.ts")
        impl.symbol("Held::drop", file="cli/src/commands/export.ts")
        impl.symbol("restartable", file="cli/src/commands/export.ts")
    ]
    verified_by = [
        impl.file("e2e/tests/cli/export.e2e.ts")
        impl.file("e2e/tests/versioning/scratch.e2e.ts")
        impl.file("e2e/tests/versioning/signal.e2e.ts")
    ]
}

ael.Operation(ref.component("cli"), "migrate") {
    title = "Drive the engine migration loop"
    statement = "Install an absent database atomically from the embedded ordered image. Check partial installations. Plan dry runs under rollback. Carry original bundle text through load, step and report on one owner session. Bound lock waits across retries and optional takeover. Retry 55P03, 40001 and 40P01 with exponential delay from 200 ms to 5 s, stopping by default after 20 consecutive failures."
    effects = ["io"]
    interface = ref.interface("command_line")
    preserves = [ref.invariant("confirmed_stop")]
    errors = {
        "held" = "Exit 6 and report the holder."
        "failed" = "Exit 7 with the failed step and repair advice. A new run resumes from the engine ledger."
    }
}

impl.Bind(ref.component("cli").operation("migrate")) {
    code = [
        impl.symbol("EngineMigrator::plan", file="cli/src/commands/migrate.ts")
        impl.symbol("EngineMigrator::apply", file="cli/src/commands/migrate.ts")
        impl.symbol("install", file="cli/src/commands/migrate.ts")
        impl.symbol("setRole", file="cli/src/commands/migrate.ts")
        impl.symbol("engineSql", file="cli/src/engine-sql.ts")
        impl.symbol("engineBundle", file="cli/src/engine-sql.ts")
        impl.symbol("runLoop", file="cli/src/migrate-loop.ts")
        impl.symbol("takeLock", file="cli/src/migrate-loop.ts")
        impl.symbol("LockDeadline::call", file="cli/src/migrate-loop.ts")
        impl.symbol("runStep", file="cli/src/migrate-loop.ts")
        impl.symbol("callFailed", file="cli/src/migrate-loop.ts")
        impl.symbol("refusal", file="cli/src/migrate-loop.ts")
        impl.symbol("endOwnSession", file="cli/src/migrate-loop.ts")
    ]
    verified_by = [
        impl.file("e2e/tests/cli/migrate.e2e.ts")
        impl.file("e2e/tests/cli/migrate-audit.e2e.ts")
        impl.file("e2e/tests/cli/migrate-deadline.e2e.ts")
        impl.file("e2e/tests/cli/migrate-online.e2e.ts")
        impl.file("e2e/tests/cli/migrate-refusals.e2e.ts")
        impl.file("e2e/tests/cli/migrate-retries.e2e.ts")
    ]
}

ael.Operation(ref.component("cli"), "stop") {
    title = "Stop sessions within a bounded deadline"
    statement = "Halt new statements and use a second connection to request cancellation. After one second request termination of the unresponsive owned backend. Otherwise roll back, unlock and close. Check pg_stat_activity for up to five seconds total and name unconfirmed sessions."
    effects = ["io"]
    preserves = [ref.invariant("confirmed_stop")]
}

impl.Bind(ref.component("cli").operation("stop")) {
    code = [
        impl.symbol("interrupt", file="cli/src/main.ts")
        impl.symbol("stopSessions", file="cli/src/stop.ts")
        impl.symbol("stopMessage", file="cli/src/stop.ts")
        impl.symbol("Db::halt", file="cli/src/db.ts")
        impl.symbol("Db::end", file="cli/src/db.ts")
    ]
    verified_by = [impl.file("e2e/tests/cli/migrate-exits.e2e.ts"), impl.file("e2e/tests/versioning/signal.e2e.ts")]
}

ael.Decision("hold_export") {
    title = "Buffer one incomplete task"
    statement = "Keep one task across pages and hold its snapshot until complete. Whole-export consistency is opt-in."
    rationale = "A server disconnect can invalidate a continuation. Complete earlier tasks remain usable."
    governs = [ref.component("cli").operation("export")]
    rejected_alternatives = {
        "stream_partial" = "A consumer could accept a truncated history as the complete workflow."
        "always_whole" = "One long transaction retains an old snapshot throughout a large export."
    }
}
