import ael
import ael.ref
import ael.impl

ael.Interface("bundle") {
    title = "Format 1 migration bundle"
    statement = "Send original JSON text as a jsonb parameter. The engine validates the closed vocabulary, consecutive versions starting at 1 and mandatory lowercase SHA-256 over UTF-8 jsonb text with only checksum removed. The base has adoption requirements and no steps. Each later migration has 1–1000 steps ending in select durabo.migration_finish()."
    mechanism = "format"
    compatibility = "Machinery version 1 remains callable while later migrations upgrade it. Never edit applied migration bytes. Only expand protocol_range.max atomically with the implementing step. Keep min=1 through 1.x."
    description = "Each step declares kind, statement, strongest locks, lock_budget_ms and timeout_ms. A write-blocking lock requires catalog-only tx work with a positive lock budget. Condition names are schema-qualified and catalog checks require owner-owned objects."
}

impl.Bind(ref.interface("bundle")) {
    code = [
        impl.file("sql/durabo/970_migrations.sql")
        impl.file("sql/durabo/971_migrate_lock.sql")
        impl.file("sql/durabo/972_migrate_load.sql")
        impl.file("sql/migrations/bundle.json")
    ]
    verified_by = [
        impl.file("e2e/tests/migrations/bundle.e2e.ts")
        impl.file("e2e/tests/migrations/version.e2e.ts")
        impl.file("e2e/tests/migrations/replace.e2e.ts")
    ]
}

ael.Invariant("owner_session") {
    title = "One authorized migration session"
    statement = "Before mutation verify current owner, safe schema CREATE grants, READ COMMITTED and both session keys (1146442305,70) and (1146442305,71). No concurrent maintainer. Advisory ownership alone is insufficient. Recheck ownership and converge grants on reports."
    category = "security"
    scope = [ref.component("upgrades")]
}

impl.Bind(ref.invariant("owner_session")) {
    verified_by = [
        impl.file("specs/MigrationLoop.tla")
        impl.file("e2e/tests/migrations/owner.e2e.ts")
        impl.file("e2e/tests/migrations/rolemap.e2e.ts")
        impl.file("e2e/tests/migrations/cluster.e2e.ts")
        impl.file("e2e/tests/migrations/isolation.e2e.ts")
    ]
}

ael.Invariant("step_commit") {
    title = "No unreported step or blind retry"
    statement = "Transactional statements, privileges and reports commit together. A nontransactional started marker commits before the command and persists until verified completion or proven undo. Every retry goes through migrate_next."
    category = "safety"
    scope = [ref.component("upgrades")]
}

impl.Bind(ref.invariant("step_commit")) {
    verified_by = [
        impl.file("specs/MigrationLoop.tla")
        impl.file("e2e/tests/migrations/loop.e2e.ts")
        impl.file("e2e/tests/migrations/recovery.e2e.ts")
        impl.file("e2e/tests/migrations/txcontrol.e2e.ts")
        impl.file("e2e/tests/migrations/online.e2e.ts")
    ]
}

ael.Invariant("migration_audit") {
    title = "Committed migration work names its login"
    statement = "Audit migrate_install, migrate_adopt, migrate_register, migrate_replace, migrate_takeover, migrate_start, migrate_reset, migrate_cleanup, migrate_step, migrate_apply and migrate_fail in their own action transactions. Record SQLSTATE without error text. Audit migrate_batch on the first committed again per step per run, with rows and attempt."
    category = "security"
    scope = [ref.component("upgrades")]
    description = "actor is session_user even after SET ROLE. Capture on_behalf_of separately. Clear the session dry-run and batch markers on acquisition. Startup options cannot mute real audit. Rolling back a dry run leaves no audit or migration changes."
}

impl.Bind(ref.invariant("migration_audit")) {
    verified_by = [
        impl.file("e2e/tests/cli/migrate-audit.e2e.ts")
        impl.file("e2e/tests/migrations/loop.e2e.ts")
        impl.file("e2e/tests/migrations/replace.e2e.ts")
        impl.file("e2e/tests/cli/migrate-takeover.e2e.ts")
        impl.file("e2e/tests/sdk-python/migrate-takeover.e2e.ts")
    ]
}

ael.State(ref.component("upgrades"), "ledger") {
    title = "Registered migrations and step recovery"
    statement = "migrations and step records preserve checksums, attempts, progress and failures. Keep replaced steps and checksum lineage. schema_version reads a single exact highest-applied record."
    form = "store"
    persistence = "disk"
    concurrency = "mvcc"
    phases = ["registered", "running", "started", "cleanup", "done", "applied"]
    transitions = [
        ael.Transition { from = "registered", to = "running", via = [ref.component("upgrades").operation("execute")], condition = "Begin tx, batch or check" }
        ael.Transition { from = "running", to = "registered", via = [ref.component("upgrades").operation("execute")], condition = "Positive batch count requires another chunk or transaction aborted" }
        ael.Transition { from = "running", to = "done", via = [ref.component("upgrades").operation("execute")], condition = "Report committed in the marked transaction" }
        ael.Transition { from = "registered", to = "started", via = [ref.component("upgrades").operation("outside")], condition = "Commit intent before nontx" }
        ael.Transition { from = "started", to = "cleanup", via = [ref.component("upgrades").operation("outside")], condition = "Unmet postcondition and applicable cleanup" }
        ael.Transition { from = "started", to = "registered", via = [ref.component("upgrades").operation("outside")], condition = "cleanup_if rules out partial effects" }
        ael.Transition { from = "cleanup", to = "registered", via = [ref.component("upgrades").operation("outside")], condition = "Undo confirmed, verify before retry" }
        ael.Transition { from = "started", to = "done", via = [ref.component("upgrades").operation("outside")], condition = "Catalog proves completion" }
        ael.Transition { from = "cleanup", to = "done", via = [ref.component("upgrades").operation("outside")], condition = "Completing cleanup verified" }
        ael.Transition { from = "done", to = "applied", via = [ref.component("upgrades").operation("execute")], condition = "Last tx step finishes migration and converges grants" }
    ]
    preserves = [ref.invariant("step_commit"), ref.invariant("migration_audit")]
}

impl.Bind(ref.component("upgrades").state("ledger")) {
    code = [
        impl.file("sql/durabo/970_migrations.sql")
        impl.file("sql/durabo/972_migrate_load.sql")
        impl.file("sql/durabo/973_migrate_steps.sql")
        impl.file("sql/durabo/974_migration_finish.sql")
    ]
}

ael.Operation(ref.component("upgrades"), "lock") {
    title = "Acquire or diagnose migration lock"
    statement = "Use a dedicated owner or SET ROLE session, autocommit READ COMMITTED, client_connection_check_interval 1 s. Acquire migration then maintenance key without stacking. Report holder PID, login, application and advice. Takeover commits an intent for a single key, caller and holder without signalling that holder. Match the caller login, PID and backend start. Check the 60 s window after the audit read. Retry the key and verify the exact grant and session in this database before any signal, including the own-login handoff. Reject dry-run takeover before connecting."
    effects = ["io"]
    pre = [
        "Never use transaction pooling. Inspect machinery_version first. Install absent databases atomically, or bootstrap only 970–974 for a qualifying legacy install."
        "Before requesting takeover, record backend_start as the login role in durabo.migrate_caller_start. The engine uses this value if SET ROLE hides the caller's start."
    ]
    preserves = [ref.invariant("owner_session")]
    post = [
        "Close the session on every exit. On a borrowed session roll back open work, reset timeouts and release both keys through migrate_unlock. It can unlock at any isolation."
    ]
    errors = {
        "42501" = "Owner or schema privilege checks failed."
        "55000" = "Refuse takeover if the caller's backend start is unavailable."
        "held" = "Return the lock holder and wait or stop within the caller deadline."
    }
}

impl.Bind(ref.component("upgrades").operation("lock")) {
    code = [impl.file("sql/durabo/050_tables.sql"), impl.file("sql/durabo/971_migrate_lock.sql")]
    verified_by = [
        impl.file("e2e/tests/cli/migrate-deadline.e2e.ts")
        impl.file("e2e/tests/migrations/owner.e2e.ts")
        impl.file("e2e/tests/sdk-python/migrate-cancel.e2e.ts")
        impl.file("e2e/tests/cli/migrate-takeover.e2e.ts")
        impl.file("e2e/tests/sdk-python/migrate-takeover.e2e.ts")
    ]
}

ael.Operation(ref.component("upgrades"), "load") {
    title = "Adopt and register the bundle"
    statement = "Validate adoption requirements, checksums and full step shape. Accept a replacement only when replaces names the recorded checksum, the migration is unapplied and every started or done step remains byte-equivalent as jsonb at the same position. A changed batch must handle already committed chunks."
    effects = ["io"]
    interface = ref.interface("bundle")
    writes = [ref.component("upgrades").state("ledger")]
    preserves = [ref.invariant("owner_session"), ref.invariant("migration_audit")]
    errors = {
        "newer" = "An older client must leave a newer database alone."
        "checksum" = "Refuse unrecognized drift. Repair an applied version with a forward migration."
    }
}

impl.Bind(ref.component("upgrades").operation("load")) {
    code = [
        impl.file("sql/durabo/970_migrations.sql")
        impl.file("sql/durabo/972_migrate_load.sql")
        impl.file("sql/durabo/974_migration_finish.sql")
        impl.file("sql/durabo/990_finish.sql")
    ]
    verified_by = [
        impl.file("e2e/tests/migrations/adopt.e2e.ts")
        impl.file("e2e/tests/migrations/replace.e2e.ts")
        impl.file("e2e/tests/migrations/client.e2e.ts")
    ]
}

ael.Operation(ref.component("upgrades"), "execute") {
    title = "Run and report one transactional step"
    statement = "migrate_next chooses one statement. BEGIN, migrate_begin, run with local timeouts and standard_conforming_strings enabled, migrate_done, COMMIT. Batch repeats until zero rows. Gate skipped rows separately. A check query must return at least one row."
    effects = ["io"]
    writes = [ref.component("upgrades").state("ledger")]
    preserves = [ref.invariant("owner_session"), ref.invariant("step_commit"), ref.invariant("migration_audit")]
    post = [
        "A deferred unused transaction marker blocks COMMIT and PREPARE. Reports verify conditions, reject cluster catalog changes and converge privileges. migration_finish locks down the final schema."
    ]
    errors = {
        "55000" = "Refuse missing cluster accounting where track_counts is required."
        "2D000" = "Transaction control cannot bypass a required report."
        "retry" = "Rollback, restore timeouts, report migrate_failed. Retry 55P03, 40001 or 40P01 via migrate_next with jittered 200 ms doubling to 5 s. Stop on the twentieth consecutive failure by default. Reset after committed progress."
    }
}

impl.Bind(ref.component("upgrades").operation("execute")) {
    code = [impl.file("sql/durabo/973_migrate_steps.sql"), impl.file("sql/durabo/974_migration_finish.sql")]
    verified_by = [
        impl.file("e2e/tests/migrations/grants.e2e.ts")
        impl.file("e2e/tests/migrations/txcontrol.e2e.ts")
        impl.file("e2e/tests/migrations/cluster.e2e.ts")
        impl.file("e2e/tests/cli/migrate-retries.e2e.ts")
    ]
}

ael.Operation(ref.component("upgrades"), "outside") {
    title = "Reconcile an interrupted outside command"
    statement = "Restrict nontx and cleanup to reviewed concurrent index or detach operations. Commit migrate_started first, set session timeouts, execute outside BEGIN and restore both settings. Re-read catalog postconditions on recovery. A successful prior effect is found without reexecution."
    effects = ["io"]
    writes = [ref.component("upgrades").state("ledger")]
    preserves = [ref.invariant("step_commit"), ref.invariant("migration_audit")]
    errors = {
        "partial" = "When cleanup_if holds or is absent, issue cleanup and report migrate_cleaned. A completes cleanup must verify. An undoes cleanup re-enters selection. Never clear started merely on handout."
    }
}

impl.Bind(ref.component("upgrades").operation("outside")) {
    code = [impl.file("sql/durabo/971_migrate_lock.sql"), impl.file("sql/durabo/973_migrate_steps.sql")]
    verified_by = [impl.file("e2e/tests/migrations/recovery.e2e.ts"), impl.file("e2e/tests/cli/migrate-online.e2e.ts")]
}

ael.Config(ref.component("upgrades"), "dry_run") {
    title = "Rollback-only planning"
    statement = "After acquisition run adopt, load and migrate_plan inside BEGIN with a transaction-local durabo.migrate_dry_run=on, then roll back. Do not bootstrap or execute steps."
    values = ["off", "on"]
    default = "off"
    set_at = "dynamic"
}

impl.Bind(ref.component("upgrades").config("dry_run")) {
    code = [
        impl.file("sql/durabo/971_migrate_lock.sql")
        impl.file("sql/durabo/972_migrate_load.sql")
        impl.file("sql/durabo/973_migrate_steps.sql")
    ]
    verified_by = [impl.file("e2e/tests/cli/migrate-audit.e2e.ts"), impl.file("e2e/tests/cli/migrate.e2e.ts")]
}

ael.Flow("resume_migration") {
    title = "Recover a disconnected upgrader"
    statement = "The engine determines the next safe action from committed ledger and catalog state."
    mode = "recovery"
    trigger = "Lost session during concurrent DDL"
    steps = [
        ael.Step(ref.component("upgrades").operation("lock")) { action = "Take both keys on a new session." }
        ael.Step(ref.component("upgrades").operation("load")) { action = "Confirm the exact version and any authorized replacement." }
        ael.Step(ref.component("upgrades").operation("outside")) { action = "Verify, finalize or undo the interrupted statement before continuing." }
        ael.Step(ref.component("upgrades").operation("execute")) { action = "Complete remaining steps and read schema_version before releasing keys." }
    ]
    recovers = [ref.component("upgrades").state("ledger")]
    preserves = [ref.invariant("step_commit")]
}

impl.Bind(ref.flow("resume_migration")) {
    verified_by = [impl.file("e2e/tests/migrations/recovery.e2e.ts"), impl.file("specs/MigrationLoop.tla")]
}

ael.Flow("upgrade_gate") {
    title = "Exercise a mixed fleet and compare schemas"
    statement = "CI selects ci/upgrade-from. HEAD currently exercises a test-only DEMO migration. A pinned archive instead uses the earlier engine and workers, and changed SQL then requires a bundle step."
    mode = "pipeline"
    trigger = "Upgrade release gate on the PostgreSQL matrix"
    steps = [
        ael.Step(ref.component("engine").operation("enqueue")) { action = "Seed real workflow traffic, including children and waits. Heavy mode seeds 200000 tasks." }
        ael.Step(ref.component("cli").operation("migrate")) { action = "Keep old workers live across migration, add current workers, and check lock waits and online step budgets." }
        ael.Step(ref.component("engine").operation("claim")) { action = "Confirm work completes on the mixed fleet. Compare upgraded catalogs with a fresh install and check compatibility." }
    ]
    satisfies = [ref.requirement("online_upgrade")]
    description = "Keep step timings on success and terminal errors. Match the leading /* durabo-migrate <version>.<step>#<attempt> <run_id> */ comment with the JSON event. Subtract only eligible waits for the same invocation and attempt sampled during the measured command. Attribute waits behind it by backend PID. The heavy job warms for 30 seconds and overlaps for 60. The short e2e path runs one worker of each SDK."
}

impl.Bind(ref.flow("upgrade_gate")) {
    verified_by = [impl.file("e2e/tests/migrations/upgrade.e2e.ts"), impl.file("e2e/tests/migrations/upgrade.ts")]
}

ael.Decision("engine_interpreter") {
    title = "Keep migration policy in SQL"
    statement = "Let clients carry bytes and run statements under the owner. Keep ordering, validation and postconditions in the database."
    rationale = "Concurrent DDL needs a session outside a transaction. One ledger makes interrupted runs resumable across Python and the CLI."
    governs = [
        ref.component("upgrades").operation("load")
        ref.component("upgrades").operation("execute")
        ref.component("upgrades").operation("outside")
    ]
    rejected_alternatives = {
        "client_specific" = "Two migration interpreters could disagree about a partially applied step."
        "single_transaction" = "Concurrent operations cannot run there and long locks stall workers."
        "blind_retry" = "An interrupted index build can leave an invalid index blocking the next attempt."
        "finish_only" = "Delaying convergence to the final step exposes new functions to PUBLIC between commits."
    }
}
