import ael
import ael.ref
import ael.impl

ael.Invariant("least_privilege") {
    title = "Converge exact grants at every install and upgrade"
    statement = "Grant nothing to PUBLIC in either schema, including default type USAGE. Only the owner has direct privileges in ripresa. Public functions run as SECURITY DEFINER with search_path pg_catalog, ripresa, pg_temp. Internal helpers run as invoker. Treat each overload separately and fail closed on an unmapped signature."
    category = "security"
    scope = [ref.component("access"), ref.component("upgrades")]
}

impl.Bind(ref.invariant("least_privilege")) {
    verified_by = [
        impl.file("e2e/tests/security/access.e2e.ts")
        impl.file("e2e/tests/security/grants.e2e.ts")
        impl.file("e2e/tests/security/install.e2e.ts")
        impl.file("e2e/tests/security/threats.e2e.ts")
        impl.file("e2e/tests/security/check-sql.e2e.ts")
        impl.file("e2e/tests/migrations/grants.e2e.ts")
    ]
}

ael.Invariant("actor") {
    title = "Record the authenticated actor"
    statement = "Capture session_user and a separate caller-asserted on_behalf_of. Audit safe fields and reasons, excluding payloads, checkpoint values, results and raw errors. Lock order and the task's audit_id identify the last cancel or resume even if statement times invert."
    category = "security"
    scope = [ref.component("access")]
}

impl.Bind(ref.invariant("actor")) {
    verified_by = [
        impl.file("e2e/tests/engine/audit-order.e2e.ts")
        impl.file("e2e/tests/security/queue-audit.e2e.ts")
        impl.file("e2e/tests/security/admin-clock.e2e.ts")
        impl.file("e2e/tests/security/canary.e2e.ts")
    ]
}

ael.Invariant("operator_data") {
    title = "Separate operation from payload access"
    statement = "Expose result bytes to an administrator alone. Require session_user EXECUTE on task(uuid) for task_detail to include a result. An observer can read values and export histories. Restricted roles share one installation trust boundary across queues."
    category = "security"
    scope = [ref.component("access")]
}

impl.Bind(ref.invariant("operator_data")) {
    verified_by = [
        impl.file("e2e/tests/security/boundary.e2e.ts")
        impl.file("e2e/tests/security/access.e2e.ts")
        impl.file("e2e/tests/cli/values.e2e.ts")
    ]
}

ael.Config(ref.component("access"), "harden_defaults") {
    title = "Owner-wide default hardening"
    statement = "Set ripresa.install_harden_defaults before install for a dedicated owner to revoke PUBLIC's future function EXECUTE and type USAGE throughout this database. The normal install leaves owner defaults unchanged. A manual object created later can otherwise have PUBLIC grants until convergence."
    values = ["on", "off"]
    default = "off"
}

impl.Bind(ref.component("access").config("harden_defaults")) {
    code = [impl.file("sql/ripresa/990_finish.sql")]
    verified_by = [impl.file("e2e/tests/security/install.e2e.ts")]
}

ael.State(ref.component("access"), "mapping") {
    title = "Role functions and deployment grants"
    statement = "The owner maps producer, worker, observer and administrator onto existing database roles. Producers submit and address tasks, workers claim and checkpoint, observers read, administrators operate. Cap each at 100 grantees. Membership and role provisioning remain with the deployment."
    form = "store"
    persistence = "disk"
    concurrency = "mvcc"
    preserves = [ref.invariant("least_privilege")]
}

impl.Bind(ref.component("access").state("mapping")) {
    code = [impl.file("sql/ripresa/960_roles.sql")]
}

ael.State(ref.component("access"), "audit") {
    title = "Administrative event ledger"
    statement = "Record queue setting changes, operator actions, schedule changes, grants, migrations and repairs in the same transaction as the changes. Retain safe metadata only."
    form = "log"
    persistence = "disk"
    concurrency = "mvcc"
    preserves = [ref.invariant("actor")]
}

impl.Bind(ref.component("access").state("audit")) {
    code = [impl.file("sql/ripresa/050_tables.sql"), impl.file("sql/ripresa/950_admin.sql")]
}

ael.Operation(ref.component("access"), "grants") {
    title = "Converge ACLs by exact signature"
    statement = "Owner only. Write grants_lock before reading catalogs. Replace provided lists, retain omitted ones, forget dropped roles. Revoke grant options with cascade, column privileges and surplus ACLs before granting mapped schema usage, function execution and observer view reads. Check owner and final ACLs. Restrict dynamic SQL to reviewed fixed syntax and identifier handling."
    effects = ["io"]
    interface = ref.interface("protocol")
    writes = [ref.component("access").state("mapping"), ref.component("access").state("audit")]
    preserves = [ref.invariant("least_privilege"), ref.invariant("actor")]
    errors = {
        "40001" = "Restart a stale convergence from a fresh transaction."
        "42501" = "Fail on mixed ownership or residual privileges."
    }
}

impl.Bind(ref.component("access").operation("grants")) {
    code = [
        impl.file("sql/ripresa/000_schemas.sql")
        impl.file("sql/ripresa/960_roles.sql")
        impl.file("sql/ripresa/974_migration_finish.sql")
        impl.file("sql/ripresa/990_finish.sql")
    ]
    verified_by = [
        impl.file("e2e/tests/security/access.e2e.ts")
        impl.file("e2e/tests/security/grants.e2e.ts")
        impl.file("e2e/tests/security/check-sql.e2e.ts")
        impl.file("e2e/tests/migrations/rolemap.e2e.ts")
    ]
}

ael.Operation(ref.component("access"), "audit_change") {
    title = "Attach an operator event"
    statement = "Sanitize options, bound reasons and attribute actions to the login. Point cancel and resume at the exact audit event under the task lock. Omit no-op changes to default queue settings."
    effects = ["io"]
    writes = [ref.component("access").state("audit")]
    preserves = [ref.invariant("actor")]
}

impl.Bind(ref.component("access").operation("audit_change")) {
    code = [
        impl.file("sql/ripresa/100_queues.sql")
        impl.file("sql/ripresa/830_schedule_api.sql")
        impl.file("sql/ripresa/950_admin.sql")
    ]
    verified_by = [
        impl.file("e2e/tests/engine/audit-order.e2e.ts")
        impl.file("e2e/tests/security/queue-audit.e2e.ts")
        impl.file("e2e/tests/schedules/audit.e2e.ts")
    ]
}

ael.Operation(ref.component("access"), "inspect") {
    title = "Read bounded operator views"
    statement = "Budget filtered walks at 10000 visited rows. Return continuation for the examined prefix even on an empty filtered page. Bound counts and mark caps. Distinguish task values from sizes and restrict key lookup to producers. Read fleet, schema and role health with bounded pages. Never require internal table privileges."
    effects = ["io"]
    interface = ref.interface("protocol")
    reads = [ref.component("access").state("mapping"), ref.component("access").state("audit")]
    preserves = [ref.invariant("operator_data")]
    satisfies = [ref.requirement("bounded_work"), ref.requirement("diagnose")]
}

impl.Bind(ref.component("access").operation("inspect")) {
    code = [
        impl.file("sql/ripresa/930_reads_tasks.sql")
        impl.file("sql/ripresa/931_reads_task_pages.sql")
        impl.file("sql/ripresa/932_reads_task_detail.sql")
        impl.file("sql/ripresa/935_reads_fleet.sql")
        impl.file("sql/ripresa/940_reads_health.sql")
        impl.file("sql/ripresa/960_roles.sql")
    ]
    verified_by = [
        impl.file("e2e/tests/cli/filters.e2e.ts")
        impl.file("e2e/tests/cli/find.e2e.ts")
        impl.file("e2e/tests/cli/pagination.e2e.ts")
        impl.file("e2e/tests/cli/doctor.e2e.ts")
        impl.file("e2e/tests/cli/plans.e2e.ts")
        impl.file("e2e/tests/security/access.e2e.ts")
    ]
}

ael.Decision("existing_roles") {
    title = "Map existing roles within one database"
    statement = "Keep public privileges as a checked signature table and restrict installation to its owner."
    rationale = "A database-scoped library should not provision cluster-wide identities. Operators need to manage tasks without inheriting all value reads."
    governs = [ref.component("access").operation("grants"), ref.component("access").operation("inspect")]
    rejected_alternatives = {
        "create_roles" = "Cluster-wide side effects require additional privileges and collide across databases."
        "default_only" = "Per-schema defaults cannot remove PostgreSQL's global defaults or grants already issued."
        "administrator_reads_all" = "Mutating queue configuration alone does not justify reading an application's results."
    }
}
