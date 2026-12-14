import ael
import ael.ref
import ael.impl

ael.Interface("python_api") {
    title = "Python application, worker and context"
    statement = "App registers versioned handlers, producers and declarations. SyncApp and SyncContext bridge synchronous code. Context offers steps, transactions, waits, sleep, messages, child tasks, patches, idempotency and fencing. Application code must be deterministic outside recorded operations."
    mechanism = "api"
    delivery = "At-least-once execution with durable answers. A side effect before the write can repeat."
    compatibility = "Python 3.11+ on psycopg 3. Async and synchronous calls share protocol 1. Agent primitives remain SQL-only in 1.0."
}

impl.Bind(ref.interface("python_api")) {
    code = [
        impl.file("sdk/python/src/ripresa/__init__.py")
        impl.symbol("App", file="sdk/python/src/ripresa/_app.py")
        impl.symbol("SyncApp", file="sdk/python/src/ripresa/_app.py")
        impl.symbol("Context", file="sdk/python/src/ripresa/_context.py")
        impl.symbol("SyncContext", file="sdk/python/src/ripresa/_context.py")
        impl.symbol("Worker", file="sdk/python/src/ripresa/_worker.py")
    ]
    verified_by = [
        impl.file("e2e/tests/sdk-python/typing.e2e.ts")
        impl.file("e2e/tests/sdk-python/python-versions.e2e.ts")
        impl.file("e2e/tests/conformance/apis.e2e.ts")
        impl.file("e2e/tests/stable/inventory.e2e.ts")
    ]
}

ael.Config(ref.component("python"), "stuck_handler") {
    title = "Process policy on stuck work"
    statement = "By default exit when tracked user work cannot be stopped in time. warn is an explicit opt-out that permits overlap with another holder."
    values = ["exit", "warn"]
    default = "exit"
}

impl.Bind(ref.component("python").config("stuck_handler")) {
    code = [
        impl.symbol("Worker::__init__", file="sdk/python/src/ripresa/_worker.py")
        impl.symbol("Keeper::_stuck", file="sdk/python/src/ripresa/_lease.py")
    ]
    verified_by = [impl.file("e2e/tests/sdk-python/stuck.e2e.ts")]
}

ael.Invariant("no_late_start") {
    title = "Drop an old dispatch"
    statement = "Use monotonic elapsed time from sending claim through loading history. Start no handler past half a lease. Discard without release and let expiry recover the row."
    category = "safety"
    scope = [ref.component("python"), ref.component("typescript")]
}

impl.Bind(ref.invariant("no_late_start")) {
    verified_by = [
        impl.file("e2e/tests/sdk-python/late-claim.e2e.ts")
        impl.file("e2e/tests/sdk-python/claim.e2e.ts")
        impl.file("e2e/tests/sdk-typescript/worker.e2e.ts")
    ]
}

ael.Invariant("no_overlap") {
    title = "Bound the lifetime of tracked work"
    statement = "After abort, stop extending authority. Wait for tracked code to settle before reporting an outcome. The independent watchdog ends the process before another attempt can claim under the lease timing assumptions. Detached external processes need their own fencing."
    category = "safety"
    scope = [ref.component("python")]
    when = [ael.ConfigGate { config = ref.component("python").config("stuck_handler"), any_of = ["exit"] }]
}

impl.Bind(ref.invariant("no_overlap")) {
    verified_by = [
        impl.file("e2e/tests/sdk-python/stuck.e2e.ts")
        impl.file("e2e/tests/sdk-python/work.e2e.ts")
        impl.file("e2e/tests/sdk-python/lease-race.e2e.ts")
        impl.file("e2e/tests/sdk-python/suspended.e2e.ts")
    ]
}

ael.Invariant("known_answers") {
    title = "Do not let user code branch on an ambiguous write"
    statement = "Exhausted retries with no definitive answer abandon the attempt. Never let an unconfirmed write become a handler-visible failure followed by a new durable branch. Confirmed refusals block subsequent numbered calls."
    category = "safety"
    scope = [ref.component("python"), ref.component("typescript")]
}

impl.Bind(ref.invariant("known_answers")) {
    verified_by = [
        impl.file("e2e/tests/sdk-python/durable-failures.e2e.ts")
        impl.file("e2e/tests/sdk-python/database-errors.e2e.ts")
        impl.file("e2e/tests/sdk-typescript/abandoned.e2e.ts")
        impl.file("e2e/tests/sdk-typescript/confirmed.e2e.ts")
        impl.file("e2e/tests/conformance/play.e2e.ts")
    ]
}

ael.Invariant("ordered_history") {
    title = "Validate before allocating an operation number"
    statement = "Reserve synchronously in program order before awaiting. No nested durable calls in a step. Consume matching recorded answers, including survived failures and race choices. Detect incompatible replay before a new outcome."
    category = "consistency"
    scope = [ref.component("python"), ref.component("typescript")]
}

impl.Bind(ref.invariant("ordered_history")) {
    verified_by = [
        impl.file("e2e/tests/sdk-python/replay.e2e.ts")
        impl.file("e2e/tests/sdk-python/replay-unread.e2e.ts")
        impl.file("e2e/tests/sdk-python/step-failures.e2e.ts")
        impl.file("e2e/tests/sdk-typescript/history.e2e.ts")
        impl.file("e2e/tests/sdk-typescript/race.e2e.ts")
    ]
}

ael.Invariant("session_contract") {
    title = "Check the session actually serving each call"
    statement = "Negotiate protocol 1, bind parameters and establish READ COMMITTED on owned engine connections. Validate session settings where startup overrides may be lost. Preserve application settings on lent connections. Fail a protocol mismatch before processing."
    category = "safety"
    scope = [ref.component("python")]
}

impl.Bind(ref.invariant("session_contract")) {
    verified_by = [
        impl.file("e2e/tests/sdk-python/hello.e2e.ts")
        impl.file("e2e/tests/sdk-python/session-settings.e2e.ts")
        impl.file("e2e/tests/sdk-python/connections.e2e.ts")
        impl.file("e2e/tests/sdk-python/isolation.e2e.ts")
        impl.file("e2e/tests/sdk-python/producer-pool.e2e.ts")
    ]
}

ael.State(ref.component("python"), "authority") {
    title = "Local attempt authority"
    statement = "Measure from the send of the latest successful claim or renew, independently of task wall time. Track all work that may execute handler code, including tasks and executor calls."
    form = "model"
    persistence = "memory"
    concurrency = "mutex"
    phases = ["loading", "active", "stopping", "ended", "abandoned"]
    transitions = [
        ael.Transition { from = "loading", to = "active", via = [ref.component("python").operation("dispatch")], condition = "History loaded within the start window" }
        ael.Transition { from = "loading", to = "abandoned", via = [ref.component("python").operation("dispatch")], condition = "Late reply, late history or unreadable connection" }
        ael.Transition { from = "active", to = "active", via = [ref.component("python").operation("renew")], condition = "Renewed and still eligible" }
        ael.Transition { from = "active", to = "stopping", via = [ref.component("python").operation("renew"), ref.component("python").operation("finish")], condition = "Abort, settle, suspend or cancel" }
        ael.Transition { from = "active", to = "abandoned", via = [ref.component("python").operation("call")], condition = "No conclusive response, abort remaining work" }
        ael.Transition { from = "stopping", to = "ended", via = [ref.component("python").operation("finish")], condition = "Quiescent or confirmed suspension" }
        ael.Transition { from = "stopping", to = "abandoned", via = [ref.component("python").operation("finish")], condition = "Lost authority or unknown outcome" }
    ]
    preserves = [ref.invariant("no_late_start"), ref.invariant("no_overlap")]
}

impl.Bind(ref.component("python").state("authority")) {
    code = [
        impl.symbol("Lease", file="sdk/python/src/ripresa/_lease.py")
        impl.symbol("Keeper", file="sdk/python/src/ripresa/_lease.py")
        impl.symbol("CountingExecutor", file="sdk/python/src/ripresa/_work.py")
        impl.symbol("task_factory", file="sdk/python/src/ripresa/_work.py")
    ]
}

ael.State(ref.component("python"), "cursor") {
    title = "Attempt-local replay position"
    statement = "Track the next number, unread outline, cached answers and provisional failures. A new attempt reconstructs from durable history. A refused write closes further numbered calls."
    form = "model"
    persistence = "memory"
    concurrency = "single_owner"
    preserves = [ref.invariant("ordered_history"), ref.invariant("known_answers")]
}

impl.Bind(ref.component("python").state("cursor")) {
    code = [
        impl.symbol("Run", file="sdk/python/src/ripresa/_run.py")
        impl.symbol("Run::load", file="sdk/python/src/ripresa/_run.py")
        impl.symbol("Run::lookup", file="sdk/python/src/ripresa/_run.py")
        impl.symbol("Run::outline", file="sdk/python/src/ripresa/_run.py")
    ]
}

ael.Operation(ref.component("python"), "connect") {
    title = "Negotiate before work"
    statement = "Set owned connection defaults after DSN options, check required pooler settings and hello at connection boundaries. Bound socket, keepalive and statement timeouts below lease/3 on lease-sensitive connections. The listener has its own idle and call policy. Preserve exact numeric decoding."
    effects = ["io"]
    interface = ref.interface("python_api")
    preserves = [ref.invariant("session_contract")]
    errors = {
        "RP002" = "Raise ProtocolMismatch and stop claiming."
    }
}

impl.Bind(ref.component("python").operation("connect")) {
    code = [
        impl.symbol("greet", file="sdk/python/src/ripresa/_hello.py")
        impl.symbol("greet_sync", file="sdk/python/src/ripresa/_hello.py")
        impl.symbol("accept", file="sdk/python/src/ripresa/_hello.py")
        impl.symbol("connect_kwargs", file="sdk/python/src/ripresa/_conn.py")
        impl.symbol("Limits::for_lease", file="sdk/python/src/ripresa/_conn.py")
        impl.symbol("check_session", file="sdk/python/src/ripresa/_conn.py")
        impl.symbol("exact_loads", file="sdk/python/src/ripresa/_conn.py")
        impl.symbol("Worker::_greet", file="sdk/python/src/ripresa/_worker.py")
        impl.symbol("Worker::refused", file="sdk/python/src/ripresa/_worker.py")
    ]
    verified_by = [
        impl.file("e2e/tests/sdk-python/session-settings.e2e.ts")
        impl.file("e2e/tests/sdk-python/hello.e2e.ts")
        impl.file("e2e/tests/sdk-python/isolation.e2e.ts")
    ]
}

ael.Operation(ref.component("python"), "virtual_time") {
    title = "Move only the test engine's clock"
    statement = "An App-local VirtualClock pauses new claims and waits out in-flight claims before a forward jump. Refuse while a lease or tracked user work remains. Synchronize fake_now on each owned connection, renewer and listener only after checking the test stamp. Keep watchdogs, renewals, polling, result timeouts and step retries on real monotonic time."
    effects = ["io"]
    errors = {
        "NotATestInstall" = "A real installation cannot accept the requested virtual clock."
        "AttemptRunning" = "Move no time while an attempt still owns work."
    }
}

impl.Bind(ref.component("python").operation("virtual_time")) {
    code = [
        impl.symbol("VirtualClock::advance", file="sdk/python/src/ripresa/_clock.py")
        impl.symbol("VirtualClock::_still", file="sdk/python/src/ripresa/_clock.py")
        impl.symbol("sync_fake_now", file="sdk/python/src/ripresa/_clock.py")
        impl.symbol("Worker::held_attempts", file="sdk/python/src/ripresa/_worker.py")
    ]
    verified_by = [
        impl.file("e2e/tests/sdk-python/virtual-clock-gate.e2e.ts")
        impl.file("e2e/tests/sdk-python/virtual-clock-jump.e2e.ts")
        impl.file("e2e/tests/sdk-python/virtual-clock-leases.e2e.ts")
        impl.file("e2e/tests/sdk-python/inproc-worker.e2e.ts")
    ]
}

ael.Operation(ref.component("python"), "produce") {
    title = "Submit work and wait for results"
    statement = "Validate all items and encode values before enqueue. Use the caller transaction when provided. Watch before checking the result again, read committed state on hints and timeouts. Reconcile only the configured schedule owner. Keep producer and worker pool lifetimes independent."
    effects = ["io"]
    interface = ref.interface("python_api")
    calls = [ref.component("values").operation("profile"), ref.component("python").operation("envelope")]
}

impl.Bind(ref.component("python").operation("produce")) {
    code = [
        impl.symbol("App::enqueue", file="sdk/python/src/ripresa/_app.py")
        impl.symbol("App::enqueue_many", file="sdk/python/src/ripresa/_app.py")
        impl.symbol("App::result", file="sdk/python/src/ripresa/_app.py")
        impl.symbol("App::send", file="sdk/python/src/ripresa/_app.py")
        impl.symbol("App::cancel", file="sdk/python/src/ripresa/_app.py")
        impl.symbol("App::reconcile_schedules", file="sdk/python/src/ripresa/_app.py")
        impl.symbol("SyncApp::enqueue_many", file="sdk/python/src/ripresa/_app.py")
        impl.symbol("SyncApp::result", file="sdk/python/src/ripresa/_app.py")
        impl.symbol("Schedule::item", file="sdk/python/src/ripresa/_schedules.py")
        impl.symbol("items", file="sdk/python/src/ripresa/_schedules.py")
    ]
    verified_by = [
        impl.file("e2e/tests/sdk-python/producer.e2e.ts")
        impl.file("e2e/tests/sdk-python/producer-pool.e2e.ts")
        impl.file("e2e/tests/sdk-python/schedules.e2e.ts")
        impl.file("e2e/tests/notify/results.e2e.ts")
    ]
}

ael.Operation(ref.component("python"), "listen") {
    title = "Maintain a responsive idle listener"
    statement = "Open before first claim. Keep reading notifications while full, check silent backends by private ping and reconnect with backoff. Resolve shard flags, arm only after the configured delay, recheck after acquiring, and release before dispatch. Preserve owed handovers across a failed session. Poll with jitter independently in either mode."
    effects = ["io"]
    preserves = [ref.invariant("poll_backstop")]
}

impl.Bind(ref.component("python").operation("listen")) {
    code = [
        impl.symbol("Worker::_listen", file="sdk/python/src/ripresa/_worker.py")
        impl.symbol("Worker::_wake_loop", file="sdk/python/src/ripresa/_worker.py")
        impl.symbol("Worker::_arm_after", file="sdk/python/src/ripresa/_worker.py")
        impl.symbol("Worker::_poll_loop", file="sdk/python/src/ripresa/_worker.py")
        impl.symbol("Listener::connect", file="sdk/python/src/ripresa/_listener.py")
        impl.symbol("Listener::arm", file="sdk/python/src/ripresa/_listener.py")
        impl.symbol("Listener::check", file="sdk/python/src/ripresa/_listener.py")
        impl.symbol("Listener::release", file="sdk/python/src/ripresa/_listener.py")
        impl.symbol("Listener::pay", file="sdk/python/src/ripresa/_listener.py")
        impl.symbol("Listener::health", file="sdk/python/src/ripresa/_listener.py")
        impl.symbol("Listener::_read", file="sdk/python/src/ripresa/_listener.py")
    ]
    verified_by = [
        impl.file("e2e/tests/sdk-python/wake.e2e.ts")
        impl.file("e2e/tests/sdk-python/wake-delay.e2e.ts")
        impl.file("e2e/tests/sdk-python/wake-faults.e2e.ts")
        impl.file("e2e/tests/sdk-python/wake-notify-faults.e2e.ts")
        impl.file("e2e/tests/sdk-python/wake-stop.e2e.ts")
    ]
}

ael.Operation(ref.component("python"), "dispatch") {
    title = "Claim only for available capacity"
    statement = "Register worker identity and exact task-version capabilities, rotate queues, cap claims by free slots, prefetch histories except at epoch one. Tick independently at least once a second while busy by default and use next due time when idle. Never invoke an unknown handler. Check dispatch age again after loading history."
    effects = ["io"]
    interface = ref.interface("python_api")
    writes = [ref.component("python").state("authority"), ref.component("python").state("cursor")]
    calls = [ref.component("python").operation("connect"), ref.component("python").operation("listen")]
    preserves = [ref.invariant("no_late_start"), ref.invariant("session_contract")]
}

impl.Bind(ref.component("python").operation("dispatch")) {
    code = [
        impl.symbol("Worker::run", file="sdk/python/src/ripresa/_worker.py")
        impl.symbol("Worker::_run", file="sdk/python/src/ripresa/_worker.py")
        impl.symbol("Worker::_claim_round", file="sdk/python/src/ripresa/_worker.py")
        impl.symbol("Worker::_tick_loop", file="sdk/python/src/ripresa/_worker.py")
        impl.symbol("Worker::_attempt", file="sdk/python/src/ripresa/_worker.py")
        impl.symbol("Worker::_execute", file="sdk/python/src/ripresa/_worker.py")
        impl.symbol("Worker::_quarantine_unknown", file="sdk/python/src/ripresa/_worker.py")
        impl.symbol("Run::load", file="sdk/python/src/ripresa/_run.py")
    ]
    verified_by = [
        impl.file("e2e/tests/sdk-python/claim.e2e.ts")
        impl.file("e2e/tests/sdk-python/late-claim.e2e.ts")
        impl.file("e2e/tests/sdk-python/tick-due-now.e2e.ts")
        impl.file("e2e/tests/sdk-python/worker.e2e.ts")
    ]
}

ael.Operation(ref.component("python"), "renew") {
    title = "Renew and fence independently of the event loop"
    statement = "Use a dedicated connection and keeper thread. Renew at one third from send and coalesce other halfway-due leases. Abort at two thirds without success even if a call hangs. The watchdog enforces the earlier exit cutoff by subtracting 5 percent clamped to 100 ms–1 s. A suspended handler has at most one second to unwind."
    effects = ["io"]
    writes = [ref.component("python").state("authority")]
    preserves = [ref.invariant("no_overlap")]
    errors = {
        "70" = "Stuck tracked work in exit mode. The no-GIL faulthandler backstop can exit 1."
        "71" = "Renewal or watchdog thread died."
    }
}

impl.Bind(ref.component("python").operation("renew")) {
    code = [
        impl.symbol("Keeper::_renew_loop", file="sdk/python/src/ripresa/_lease.py")
        impl.symbol("Keeper::_renew", file="sdk/python/src/ripresa/_lease.py")
        impl.symbol("Keeper::_watch_loop", file="sdk/python/src/ripresa/_lease.py")
        impl.symbol("Keeper::_stuck", file="sdk/python/src/ripresa/_lease.py")
        impl.symbol("Keeper::_failed", file="sdk/python/src/ripresa/_lease.py")
        impl.symbol("Lease::renewed", file="sdk/python/src/ripresa/_lease.py")
        impl.symbol("Lease::take_abort", file="sdk/python/src/ripresa/_lease.py")
        impl.symbol("deadline_margin", file="sdk/python/src/ripresa/_lease.py")
        impl.symbol("_Backstop", file="sdk/python/src/ripresa/_lease.py")
    ]
    verified_by = [
        impl.file("e2e/tests/sdk-python/fencing.e2e.ts")
        impl.file("e2e/tests/sdk-python/lease-race.e2e.ts")
        impl.file("e2e/tests/sdk-python/stuck.e2e.ts")
        impl.file("e2e/tests/sdk-python/suspended.e2e.ts")
    ]
}

ael.Operation(ref.component("python"), "replay") {
    title = "Consume a global ordered history"
    statement = "After validation reserve sequence synchronously. Compare kind and name at that number. Use the previous answer even if arguments differ. Flush failures the handler survived before subsequent lookup or outcome. A conflict, premature successful return or unrebuildable failure quarantines as nondeterminism. Undecodable data quarantines separately. Evaluate patched against the durable outline."
    effects = ["io"]
    interface = ref.interface("python_api")
    writes = [ref.component("python").state("cursor")]
    preserves = [ref.invariant("ordered_history")]
}

impl.Bind(ref.component("python").operation("replay")) {
    code = [
        impl.symbol("Run::reserve", file="sdk/python/src/ripresa/_run.py")
        impl.symbol("Run::lookup", file="sdk/python/src/ripresa/_run.py")
        impl.symbol("Run::flush", file="sdk/python/src/ripresa/_run.py")
        impl.symbol("Run::diverged", file="sdk/python/src/ripresa/_run.py")
        impl.symbol("Run::patched", file="sdk/python/src/ripresa/_run.py")
        impl.symbol("Run::returning", file="sdk/python/src/ripresa/_run.py")
        impl.symbol("Run::quarantine", file="sdk/python/src/ripresa/_run.py")
        impl.symbol("_Base::patched", file="sdk/python/src/ripresa/_context.py")
        impl.symbol("Context::_replay", file="sdk/python/src/ripresa/_context.py")
        impl.symbol("rebuild", file="sdk/python/src/ripresa/_stepfail.py")
        impl.symbol("survived", file="sdk/python/src/ripresa/_stepfail.py")
    ]
    verified_by = [
        impl.file("e2e/tests/sdk-python/replay.e2e.ts")
        impl.file("e2e/tests/sdk-python/replay-unread.e2e.ts")
        impl.file("e2e/tests/sdk-python/pytest-plugin.e2e.ts")
        impl.file("e2e/tests/sdk-python/versioning.e2e.ts")
        impl.file("e2e/tests/sdk-python/step-failures.e2e.ts")
    ]
}

ael.Operation(ref.component("python"), "step") {
    title = "Run an external step under a stable key"
    statement = "Use <task_id>:<seq>:<name> on run 1, then <task_id>:r<run>:<seq>:<name>. A reconciled step reserves n and n+1 together. Store ripresa:started at n+1 before the body. With an earlier marker and missing result, reconcile before repeating. Record the ctx.race winner index at ripresa:race. Restrict races to in-attempt steps and avoid completion-order combinators."
    effects = ["io"]
    interface = ref.interface("python_api")
    calls = [ref.component("python").operation("replay"), ref.component("python").operation("call")]
    preserves = [ref.invariant("ordered_history")]
}

impl.Bind(ref.component("python").operation("step")) {
    code = [
        impl.symbol("_Base::idempotency_key", file="sdk/python/src/ripresa/_context.py")
        impl.symbol("_Base::fencing_token", file="sdk/python/src/ripresa/_context.py")
        impl.symbol("_Base::_started", file="sdk/python/src/ripresa/_context.py")
        impl.symbol("Context::step", file="sdk/python/src/ripresa/_context.py")
        impl.symbol("Context::_step_at", file="sdk/python/src/ripresa/_context.py")
        impl.symbol("SyncContext::step", file="sdk/python/src/ripresa/_context.py")
        impl.symbol("Context::race", file="sdk/python/src/ripresa/_context.py")
        impl.symbol("Context::_race", file="sdk/python/src/ripresa/_context.py")
        impl.symbol("Run::step_failed", file="sdk/python/src/ripresa/_run.py")
    ]
    verified_by = [
        impl.file("e2e/tests/sdk-python/keys.e2e.ts")
        impl.file("e2e/tests/sdk-python/step-failures.e2e.ts")
        impl.file("e2e/tests/sdk-python/replay.e2e.ts")
    ]
}

ael.Operation(ref.component("python"), "wait") {
    title = "Replay suspensions and delivery"
    statement = "Compare a recorded wake with claim database time. Skip elapsed sleeps or suspend again to the original time. Flush prior records before a wait. Quiesce concurrent calls for suspension and continue_as_new. Decode resolved child waits and messages through their outcome envelopes."
    effects = ["io"]
    interface = ref.interface("python_api")
    preserves = [ref.invariant("ordered_history"), ref.invariant("known_answers")]
}

impl.Bind(ref.component("python").operation("wait")) {
    code = [
        impl.symbol("Context::sleep", file="sdk/python/src/ripresa/_context.py")
        impl.symbol("Context::sleep_until", file="sdk/python/src/ripresa/_context.py")
        impl.symbol("Context::receive", file="sdk/python/src/ripresa/_context.py")
        impl.symbol("Context::send", file="sdk/python/src/ripresa/_context.py")
        impl.symbol("Context::spawn", file="sdk/python/src/ripresa/_context.py")
        impl.symbol("Context::wait_all", file="sdk/python/src/ripresa/_context.py")
        impl.symbol("Context::wait_first", file="sdk/python/src/ripresa/_context.py")
        impl.symbol("Context::continue_as_new", file="sdk/python/src/ripresa/_context.py")
        impl.symbol("Run::wait", file="sdk/python/src/ripresa/_run.py")
        impl.symbol("Run::resleep", file="sdk/python/src/ripresa/_run.py")
        impl.symbol("Run::suspend", file="sdk/python/src/ripresa/_run.py")
        impl.symbol("wait_outcome", file="sdk/python/src/ripresa/_waits.py")
        impl.symbol("child_outcome", file="sdk/python/src/ripresa/_waits.py")
        impl.symbol("message_json", file="sdk/python/src/ripresa/_waits.py")
    ]
    verified_by = [
        impl.file("e2e/tests/sdk-python/sleep.e2e.ts")
        impl.file("e2e/tests/sdk-python/waits.e2e.ts")
        impl.file("e2e/tests/sdk-python/wait-deadlock.e2e.ts")
        impl.file("e2e/tests/sdk-python/suspended.e2e.ts")
    ]
}

ael.Operation(ref.component("python"), "call") {
    title = "Classify each durable engine response"
    statement = "Retry transient rollback errors within policy. Shield record writes through handler cancellation. Deliver cancellation only after a conclusive non-terminal answer. A failed quarantine stops the attempt. Never invent a completion or failure after ambiguous history I/O."
    effects = ["io"]
    writes = [ref.component("python").state("authority"), ref.component("python").state("cursor")]
    preserves = [ref.invariant("known_answers")]
    errors = {
        "unanswered" = "Missing server SQLSTATE, class 58 or XX, FATAL or PANIC. Abort silently to the handler, diagnose locally and await expiry."
        "refused" = "A definite rollback on a live session reaches the handler. Already-started calls finish but no new numbered call may start. continue_as_new takes no number."
        "invalid" = "Map 22023 and decoding errors to ValueProfileError. Preserve separate protocol, capacity, bounds, version and deadlock errors."
    }
}

impl.Bind(ref.component("python").operation("call")) {
    code = [
        impl.symbol("unanswered", file="sdk/python/src/ripresa/_dberrors.py")
        impl.symbol("no_answer_code", file="sdk/python/src/ripresa/_dberrors.py")
        impl.symbol("mapped_error", file="sdk/python/src/ripresa/_dberrors.py")
        impl.symbol("earlier_unanswered", file="sdk/python/src/ripresa/_dberrors.py")
        impl.symbol("Run::_fetch", file="sdk/python/src/ripresa/_run.py")
        impl.symbol("Run::abandon", file="sdk/python/src/ripresa/_run.py")
        impl.symbol("Run::write", file="sdk/python/src/ripresa/_run.py")
        impl.symbol("Run::admit", file="sdk/python/src/ripresa/_run.py")
        impl.symbol("shielded", file="sdk/python/src/ripresa/_run.py")
    ]
    verified_by = [
        impl.file("e2e/tests/sdk-python/database-errors.e2e.ts")
        impl.file("e2e/tests/sdk-python/durable-failures.e2e.ts")
        impl.file("e2e/tests/sdk-python/errors.e2e.ts")
        impl.file("e2e/tests/sdk-python/no-silent-failure.e2e.ts")
    ]
}

ael.Operation(ref.component("python"), "transaction") {
    title = "Commit or reconcile the transaction boundary"
    statement = "Check the lent database and transaction identity, run callback and record the result on one connection, then commit only the winning checkpoint. Roll back any duplicate body. Retry full transactions for serialization failures and deadlocks. Probe unknown commit without invoking the callback. Restore connection settings on return."
    effects = ["io"]
    interface = ref.interface("python_api")
    preserves = [ref.invariant("known_answers"), ref.invariant("ordered_history")]
}

impl.Bind(ref.component("python").operation("transaction")) {
    code = [
        impl.symbol("Context::transaction", file="sdk/python/src/ripresa/_context.py")
        impl.symbol("SyncContext::transaction", file="sdk/python/src/ripresa/_context.py")
        impl.symbol("transact", file="sdk/python/src/ripresa/_transaction.py")
        impl.symbol("transact_sync", file="sdk/python/src/ripresa/_transaction.py")
        impl.symbol("_attempt", file="sdk/python/src/ripresa/_transaction.py")
        impl.symbol("_attempt_sync", file="sdk/python/src/ripresa/_transaction.py")
        impl.symbol("probe", file="sdk/python/src/ripresa/_transaction.py")
        impl.symbol("probe_sync", file="sdk/python/src/ripresa/_transaction.py")
        impl.symbol("_doubt", file="sdk/python/src/ripresa/_transaction.py")
        impl.symbol("_Hold::_restore", file="sdk/python/src/ripresa/_transaction.py")
        impl.symbol("Worker::_open_transaction_pools", file="sdk/python/src/ripresa/_worker.py")
    ]
    verified_by = [
        impl.file("e2e/tests/sdk-python/transactions.e2e.ts")
        impl.file("e2e/tests/sdk-python/transaction-abort.e2e.ts")
        impl.file("e2e/tests/sdk-python/transaction-faults.e2e.ts")
        impl.file("e2e/tests/sdk-python/transaction-pool.e2e.ts")
    ]
}

ael.Operation(ref.component("python"), "finish") {
    title = "Settle tracked work before reporting"
    statement = "Complete a valid result. Reject an oversized result non-retryably. Convert exceptions to bounded sanitized failure records. On shutdown stop claiming and renew through grace, then abort. A second stop skips grace. Stop renewing aborted work, release only stopped handlers and acknowledge cancellation immediately after quiescence. A lost lease authorizes no outcome."
    effects = ["io"]
    writes = [ref.component("python").state("authority")]
    preserves = [ref.invariant("no_overlap"), ref.invariant("known_answers")]
}

impl.Bind(ref.component("python").operation("finish")) {
    code = [
        impl.symbol("Worker::_finish_call", file="sdk/python/src/ripresa/_worker.py")
        impl.symbol("Worker::_fail", file="sdk/python/src/ripresa/_worker.py")
        impl.symbol("Worker::_abort", file="sdk/python/src/ripresa/_worker.py")
        impl.symbol("Worker::_request_stop", file="sdk/python/src/ripresa/_worker.py")
        impl.symbol("Worker::_shutdown", file="sdk/python/src/ripresa/_worker.py")
        impl.symbol("Run::quiesce", file="sdk/python/src/ripresa/_run.py")
        impl.symbol("Run::drain", file="sdk/python/src/ripresa/_run.py")
        impl.symbol("error_object", file="sdk/python/src/ripresa/_failure.py")
        impl.symbol("minimal_error", file="sdk/python/src/ripresa/_failure.py")
        impl.symbol("database_error", file="sdk/python/src/ripresa/_failure.py")
    ]
    verified_by = [
        impl.file("e2e/tests/sdk-python/drain.e2e.ts")
        impl.file("e2e/tests/sdk-python/work.e2e.ts")
        impl.file("e2e/tests/sdk-python/stuck.e2e.ts")
        impl.file("e2e/tests/sdk-python/diagnostics.e2e.ts")
    ]
}

ael.Operation(ref.component("python"), "offline") {
    title = "Rehearse the selected handler against an export"
    description = "Recorded sleeps count as elapsed. A missing call, gap, open wait or continuation can end a compatible prefix. Report compatible, diverged, undecodable, raised, unserved or skipped per task. Exit 1 for divergence or undecodability and optional --fail-on categories, 2 for usage or unreadable input, 0 otherwise."
    statement = "Parse and validate the line stream. Run the registered handler against an offline cursor, without production connections, step bodies or transaction callbacks. Distinguish incompatible history from reaching the end of an incomplete prefix. Code outside recorded operations still executes and must be safe to run."
    effects = ["io"]
    interface = ref.interface("python_api")
    preserves = [ref.invariant("ordered_history")]
}

impl.Bind(ref.component("python").operation("offline")) {
    code = [
        impl.symbol("read_histories", file="sdk/python/src/ripresa/_replay.py")
        impl.symbol("_Offline", file="sdk/python/src/ripresa/_replay.py")
        impl.symbol("_OfflineRun::lookup", file="sdk/python/src/ripresa/_replay.py")
        impl.symbol("replay_one", file="sdk/python/src/ripresa/_replay.py")
        impl.symbol("replay_all", file="sdk/python/src/ripresa/_replay.py")
        impl.symbol("main", file="sdk/python/src/ripresa/_replay.py")
    ]
    verified_by = [
        impl.file("e2e/tests/sdk-python/replay-offline.e2e.ts")
        impl.file("e2e/tests/versioning/replay-ci.e2e.ts")
    ]
}

ael.Operation(ref.component("python"), "migrate") {
    title = "Drive owner steps from Python"
    statement = "Use the packaged SQL and original migration text on a dedicated bounded connection. Handle adoption, refusal, plan, transactional and outside steps, failure reports, cancellation and ownership cleanup."
    effects = ["io"]
    interface = ref.interface("python_api")
}

impl.Bind(ref.component("python").operation("migrate")) {
    code = [
        impl.symbol("App::migrate", file="sdk/python/src/ripresa/_app.py")
        impl.symbol("SyncApp::migrate", file="sdk/python/src/ripresa/_app.py")
        impl.symbol("run", file="sdk/python/src/ripresa/_migrate.py")
        impl.symbol("bundle_text", file="sdk/python/src/ripresa/_migrate.py")
        impl.symbol("_Loop::lock", file="sdk/python/src/ripresa/_migrate.py")
        impl.symbol("_Loop::load", file="sdk/python/src/ripresa/_migrate.py")
        impl.symbol("_Loop::transactional", file="sdk/python/src/ripresa/_migrate.py")
        impl.symbol("_Loop::outside", file="sdk/python/src/ripresa/_migrate.py")
        impl.symbol("_Loop::finish", file="sdk/python/src/ripresa/_migrate.py")
    ]
    verified_by = [
        impl.file("e2e/tests/sdk-python/migrate.e2e.ts")
        impl.file("e2e/tests/sdk-python/migrate-refusals.e2e.ts")
        impl.file("e2e/tests/sdk-python/migrate-cancel.e2e.ts")
    ]
}

ael.Flow("lost_answer") {
    title = "Recover from ambiguous durable writes"
    statement = "A handler cannot decide that an effect failed solely from losing the reply."
    mode = "recovery"
    trigger = "A server answer goes missing during a durable call"
    steps = [
        ael.Step(ref.component("python").operation("call")) { action = "Abandon without a handler-visible outcome." }
        ael.Step(ref.component("maintenance").operation("reap")) { action = "Expire the lease and apply recovery policy." }
        ael.Step(ref.component("python").operation("dispatch")) { action = "If retryable, claim with a later epoch." }
        ael.Step(ref.component("python").operation("replay")) { action = "Use the committed row or repeat the call under its original key." }
    ]
    recovers = [ref.component("python").state("cursor")]
    preserves = [ref.invariant("known_answers"), ref.invariant("ordered_history")]
}

impl.Bind(ref.flow("lost_answer")) {
    verified_by = [
        impl.file("e2e/tests/sdk-python/durable-failures.e2e.ts")
        impl.file("e2e/tests/sdk-python/fault-points.e2e.ts")
    ]
}

ael.Decision("keeper") {
    title = "Separate renewal from the handler and watchdog"
    statement = "Use independent renewal and local enforcement. Exit on uncooperative work by default."
    rationale = "User code can monopolize a loop and a network call can hang. SQL fencing protects database mutations but cannot stop external actions."
    governs = [ref.component("python").operation("renew"), ref.component("python").operation("finish")]
    rejected_alternatives = {
        "loop_timer" = "A stalled event loop also stalls its timer."
        "early_release" = "An aborted thread could continue user code during the next claim."
        "renew_forever" = "A wedged handler could prevent recovery indefinitely."
    }
}
