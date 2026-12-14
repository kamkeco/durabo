import ael
import ael.ref
import ael.impl

impl.Bind(ref.interface("observability")) {
    code = [
        impl.file("sql/ripresa/905_metrics_read.sql")
        impl.file("sql/ripresa/910_explain.sql")
        impl.symbol("Telemetry", file="sdk/python/src/ripresa/_otel.py")
        impl.symbol("Correlate", file="sdk/python/src/ripresa/_otel.py")
    ]
    verified_by = [
        impl.file("e2e/tests/stable/inventory.e2e.ts")
        impl.file("e2e/tests/metrics/scrape.e2e.ts")
        impl.file("e2e/tests/metrics/explain.e2e.ts")
        impl.file("e2e/tests/sdk-python/otel.e2e.ts")
        impl.file("e2e/tests/sdk-python/logs.e2e.ts")
    ]
}

ael.Invariant("count_identity") {
    title = "Account for each visible transition exactly once"
    statement = "In one snapshot for every live state, queue and routing key, the newest cut of any generation plus live pending plus visible deltas from low equals the task table. Each fold transfers a contribution atomically. Repairs adjust only live gauges."
    category = "consistency"
    scope = [ref.component("telemetry")]
}

impl.Bind(ref.invariant("count_identity")) {
    verified_by = [
        impl.file("specs/MetricRounds.tla")
        impl.file("e2e/tests/metrics/counts.e2e.ts")
        impl.file("e2e/tests/metrics/provenance.e2e.ts")
        impl.file("e2e/tests/metrics/reset.e2e.ts")
        impl.file("e2e/tests/metrics/repair.e2e.ts")
    ]
}

ael.Invariant("publication") {
    title = "A scrape observes a whole generation"
    statement = "Until every key has been applied, retain its previously published cut. Publish the generation, seal time and low together. Advance low only when no writer can commit an earlier id, including the sealing tick itself."
    category = "safety"
    scope = [ref.component("telemetry")]
}

impl.Bind(ref.invariant("publication")) {
    verified_by = [
        impl.file("specs/MetricRounds.tla")
        impl.file("e2e/tests/metrics/fold.e2e.ts")
        impl.file("e2e/tests/metrics/tick.e2e.ts")
        impl.file("e2e/tests/metrics/scrape.e2e.ts")
    ]
}

ael.Invariant("honest_probes") {
    title = "Report unknowns and lower bounds"
    statement = "Label cut age and exactness. A truncated probe does not prove absence. Suppress unmeasured lag, report caps and distinguish ready.worker_unknown from an exhaustive miss."
    category = "consistency"
    scope = [ref.component("telemetry")]
}

impl.Bind(ref.invariant("honest_probes")) {
    verified_by = [
        impl.file("e2e/tests/metrics/explain.e2e.ts")
        impl.file("e2e/tests/metrics/demand.e2e.ts")
        impl.file("e2e/tests/metrics/scrape.e2e.ts")
        impl.file("e2e/tests/cli/doctor.e2e.ts")
    ]
}

ael.Invariant("telemetry_privacy") {
    title = "Keep user values out of instrumentation"
    statement = "No payload, result, checkpoint value, message body, raw header or exception message in spans or metric labels. Restrict causes and job labels to the catalog. Debug logging does not widen the tracing contract."
    category = "security"
    scope = [ref.component("telemetry"), ref.component("python")]
}

impl.Bind(ref.invariant("telemetry_privacy")) {
    verified_by = [
        impl.file("e2e/tests/sdk-python/otel.e2e.ts")
        impl.file("e2e/tests/sdk-python/logs.e2e.ts")
        impl.file("e2e/tests/security/canary.e2e.ts")
        impl.file("e2e/tests/metrics/scrape.e2e.ts")
    ]
}

ael.Measure("fresh_span") {
    title = "Freshness fallback threshold"
    statement = "Maximum delta identity span examined to answer an exact-now query, even if most ids are gaps."
    scope = [ref.component("telemetry")]
    unit = "ids"
}

impl.Bind(ref.measure("fresh_span")) {
    verified_by = [impl.file("e2e/tests/metrics/scrape.e2e.ts")]
}

ael.Config(ref.component("telemetry"), "metrics_k") {
    title = "Exact-now budget"
    statement = "Clamp ripresa.metrics_k to 1–20000. At a larger span, metrics falls back to the published generation and metric_key_now returns unknown."
    default = "20000"
    set_at = "dynamic"
}

impl.Bind(ref.component("telemetry").config("metrics_k")) {
    code = [impl.file("sql/ripresa/905_metrics_read.sql")]
    verified_by = [impl.file("e2e/tests/metrics/scrape.e2e.ts")]
}

ael.Invariant("fresh_budget") {
    title = "Cap work to recover the unpublished tail"
    statement = "A long writer may hold low back indefinitely. Decline an exact answer before walking an unbounded tail."
    category = "budget"
    scope = [ref.component("telemetry")]
    bounds = [
        ael.Bound { measure = ref.measure("fresh_span"), op = "<=", limit = 20000, workload = "metrics(p_fresh => true) and metric_key_now" }
    ]
}

impl.Bind(ref.invariant("fresh_budget")) {
    verified_by = [impl.file("e2e/tests/metrics/scrape.e2e.ts"), impl.file("e2e/tests/metrics/fold.e2e.ts")]
}

ael.State(ref.component("telemetry"), "deltas") {
    title = "Transaction-local transition evidence"
    statement = "Store top-level xid, increasing identity, routing key, edge, operation, closed cause and database latency. Ignore deletion of terminal rows. Test truncation empties the fold projections and restarts the round while retaining increasing identities."
    form = "log"
    persistence = "disk"
    concurrency = "mvcc"
    preserves = [ref.invariant("count_identity")]
}

impl.Bind(ref.component("telemetry").state("deltas")) {
    code = [impl.file("sql/ripresa/900_metrics_counts.sql")]
}

ael.State(ref.component("telemetry"), "round") {
    title = "One resumable round"
    statement = "Persist seal snapshot, cursor, key directory, cumulative pending sums, per-generation queue and key cuts, and publication history."
    form = "store"
    persistence = "disk"
    concurrency = "mvcc"
    phases = ["seal", "fold", "apply"]
    transitions = [
        ael.Transition { from = "seal", to = "fold", via = [ref.component("telemetry").operation("fold")], condition = "Capture allocated id, writer horizon, snapshot and greatest visible id" }
        ael.Transition { from = "fold", to = "apply", via = [ref.component("telemetry").operation("fold")], condition = "Finish transferring eligible deltas and flush the run" }
        ael.Transition { from = "apply", to = "seal", via = [ref.component("telemetry").operation("fold")], condition = "Publish with the last applied batch" }
    ]
    preserves = [ref.invariant("publication"), ref.invariant("count_identity")]
}

impl.Bind(ref.component("telemetry").state("round")) {
    code = [impl.file("sql/ripresa/901_metrics_fold.sql")]
}

ael.Operation(ref.component("telemetry"), "capture") {
    title = "Append from OLD and NEW"
    statement = "In the task mutation set entered_at, entered_by, error and route together. Insert one m delta, or o and i on a route change with events charged only to the outgoing key. Compute schedule-to-start from OLD.run_at to NEW.entered_at at claim, including time held by a limit or spent in a released attempt. Measure attempt duration from entry to running. Rollback removes the evidence too."
    effects = ["io"]
    writes = [ref.component("telemetry").state("deltas")]
    preserves = [ref.invariant("count_identity"), ref.invariant("telemetry_privacy")]
}

impl.Bind(ref.component("telemetry").operation("capture")) {
    code = [impl.file("sql/ripresa/050_tables.sql"), impl.file("sql/ripresa/900_metrics_counts.sql")]
    verified_by = [impl.file("e2e/tests/metrics/provenance.e2e.ts"), impl.file("e2e/tests/metrics/counts.e2e.ts")]
}

ael.Operation(ref.component("telemetry"), "fold") {
    title = "Fold one sealed snapshot across ticks"
    statement = "Job 80 takes its own transaction lock and runs once per transaction at READ COMMITTED. Exclude all writes of the sealing transaction. Delete up to 99 visible deltas per batch in id order, flush each changed pending key once per run in batches of 248, then apply 165 keys per batch. Carry unfinished work forward. Publish at most once per run."
    effects = ["io"]
    writes = [ref.component("telemetry").state("round"), ref.component("telemetry").state("deltas")]
    preserves = [ref.invariant("publication"), ref.invariant("count_identity")]
}

impl.Bind(ref.component("telemetry").operation("fold")) {
    code = [impl.file("sql/ripresa/401_tick_run.sql"), impl.file("sql/ripresa/901_metrics_fold.sql")]
    verified_by = [
        impl.file("specs/MetricRounds.tla")
        impl.file("e2e/tests/metrics/tick.e2e.ts")
        impl.file("e2e/tests/metrics/fold.e2e.ts")
    ]
}

ael.Operation(ref.component("telemetry"), "scrape") {
    title = "Serve metrics from one statement snapshot"
    statement = "metrics defaults to all queues, histograms enabled, p_fresh false. Probe published counts without reading pending or deltas. On request combine the newest cuts, pending and visible tail within K. An overrun sets ripresa_metrics_exact to zero. metric_key_now instead yields false and NULL counts. Histograms are cumulative through inclusive le, +Inf, sum and count."
    effects = ["io"]
    interface = ref.interface("observability")
    reads = [ref.component("telemetry").state("round"), ref.component("telemetry").state("deltas")]
    errors = {
        "25000" = "Only READ COMMITTED is supported for this read."
    }
    preserves = [ref.invariant("publication"), ref.invariant("fresh_budget"), ref.invariant("honest_probes")]
    satisfies = [ref.requirement("bounded_work")]
}

impl.Bind(ref.component("telemetry").operation("scrape")) {
    code = [impl.file("sql/ripresa/901_metrics_fold.sql"), impl.file("sql/ripresa/905_metrics_read.sql")]
    verified_by = [impl.file("e2e/tests/metrics/scrape.e2e.ts")]
}

ael.Operation(ref.component("telemetry"), "demand") {
    title = "Separate counts from due work"
    statement = "Use a published cut no older than ten seconds or count running and probe ready up to p_cap (default 10000). Return counts_as_of and counts_exact. Probe global due schedules of tasks and timed out waits independently to that cap. due_unknown marks a lower bound as of due_as_of. Oldest ready age samples run_at at the claim heads of the first 1000 routes. As in ready_versions.oldest_run_at, admission preserves the original due time."
    effects = ["io"]
    interface = ref.interface("observability")
    reads = [ref.component("telemetry").state("round")]
    errors = {
        "25000" = "Only READ COMMITTED is supported for this read."
    }
    preserves = [ref.invariant("honest_probes")]
}

impl.Bind(ref.component("telemetry").operation("demand")) {
    code = [impl.file("sql/ripresa/905_metrics_read.sql")]
    verified_by = [impl.file("e2e/tests/metrics/demand.e2e.ts")]
}

ael.Operation(ref.component("telemetry"), "recount") {
    title = "Repair a queue under a witness"
    statement = "An administrator writes the repair witness first. From a fresh single statement snapshot compare all live rows with the full identity including the uncapped tail. Insert r deltas for differences, audit the repair and return was and now. Historical totals and histograms are unrecoverable."
    effects = ["io"]
    interface = ref.interface("protocol")
    reads = [ref.component("telemetry").state("round"), ref.component("telemetry").state("deltas")]
    errors = {
        "25000" = "Only READ COMMITTED is supported for this read."
    }
    writes = [ref.component("telemetry").state("deltas")]
    preserves = [ref.invariant("count_identity")]
}

impl.Bind(ref.component("telemetry").operation("recount")) {
    code = [impl.file("sql/ripresa/915_metrics_repair.sql")]
    verified_by = [impl.file("e2e/tests/metrics/repair.e2e.ts")]
}

ael.Operation(ref.component("telemetry"), "explain") {
    title = "Explain the next action in engine order"
    statement = "Use one snapshot, task provenance, pointed-to audit record, attempt tail and bounded worker, slot, rate bucket, queue, child and sleep probes. Distinguish due maintenance from a future timer. Return reason, facts, next and possible actions. Omit task values, truncate the error message to 500 characters. At the 1000-row cap mark uncertainty. Slot probes do not predict rate admission."
    description = "After held.past_deadline, check for a slot limit, then the bucket named by held_by. In 1.0 held.rate_limit reports queue or key scope, effective settings, tokens, next_token_at (null with a token available) and a capped held count. Use held_due for next.at, falling back to next_token_at. A bucket awaiting retirement gives held.rate_removed. Use held.limit_removed only when neither a slot limit nor a bucket matches. Name a removed concurrency limit only while flow_removed confirms it, since a retired bucket can have a late hold. Both removal reasons measure waiting_ms from entered_at. Admission restores ready reasons and ready.next measures waiting_ms from run_at, including time held."
    post = [
        "explain_rate reads shard zero, the queue, up to eight shards and up to 1001 held rows. With one shard and 1001 held tasks, the held.rate_limit case in e2e/tests/metrics/explain.e2e.ts measured 1006 entries for explain."
    ]
    effects = ["io"]
    interface = ref.interface("observability")
    preserves = [ref.invariant("honest_probes")]
    satisfies = [ref.requirement("diagnose")]
}

impl.Bind(ref.component("telemetry").operation("explain")) {
    code = [impl.file("sql/ripresa/910_explain.sql"), impl.file("sql/ripresa/932_reads_task_detail.sql")]
    verified_by = [impl.file("e2e/tests/metrics/explain.e2e.ts"), impl.file("e2e/tests/engine/audit-order.e2e.ts")]
}

ael.Operation(ref.component("telemetry"), "lag") {
    title = "Find the oldest due maintenance"
    statement = "Probe each job head. Limit the running scan to 2500 by default and 100 on scrape. Search up to 20 retention candidates from the cursor, skipping deferred rows and naming any fence. A capped miss returns NULL due_at and lag_ms. Worker health caps each age range at 1000 and pages examples independently."
    effects = ["io"]
    interface = ref.interface("observability")
    preserves = [ref.invariant("honest_probes")]
}

impl.Bind(ref.component("telemetry").operation("lag")) {
    code = [impl.file("sql/ripresa/940_reads_health.sql"), impl.file("sql/ripresa/905_metrics_read.sql")]
    verified_by = [
        impl.file("e2e/tests/metrics/scrape.e2e.ts")
        impl.file("e2e/tests/maintenance/idle-jobs.e2e.ts")
        impl.file("e2e/tests/cli/doctor.e2e.ts")
    ]
}

ael.Flow("publish") {
    title = "Publish consistent transition counts"
    statement = "Changes may cross arbitrarily many foreground commits and maintenance runs. Readers continue to serve the old cut during apply."
    mode = "loop"
    trigger = "A task changes state"
    steps = [
        ael.Step(ref.component("telemetry").operation("capture")) { action = "Commit evidence with the mutation." }
        ael.Step(ref.component("maintenance").operation("tick")) { action = "Offer bounded work under a job lock." }
        ael.Step(ref.component("telemetry").operation("fold")) { action = "Resume and publish only a complete cut." }
        ael.Step(ref.component("telemetry").operation("scrape")) { action = "Report the chosen generation and freshness." }
    ]
    watches = [ref.component("telemetry").state("deltas")]
    preserves = [ref.invariant("count_identity"), ref.invariant("publication")]
}

impl.Bind(ref.flow("publish")) {
    verified_by = [impl.file("specs/MetricRounds.tla"), impl.file("e2e/tests/metrics/fold.e2e.ts")]
}

ael.Config(ref.component("python"), "tracing") {
    title = "Optional OpenTelemetry API"
    statement = "Use the application provider with semantic conventions 1.45.0. Importing the SDK does not install an exporter. Preserve application-supplied propagation headers."
    values = ["enabled", "disabled"]
}

impl.Bind(ref.component("python").config("tracing")) {
    code = [
        impl.symbol("ENABLED", file="sdk/python/src/ripresa/_otel.py")
        impl.symbol("SEMCONV_VERSION", file="sdk/python/src/ripresa/_otel.py")
    ]
    verified_by = [impl.file("e2e/tests/sdk-python/otel.e2e.ts")]
}

ael.Operation(ref.component("python"), "instrument") {
    title = "Propagate trace context and correlate logs"
    statement = "Inject W3C traceparent and tracestate, dropping added state then parent with warning and counter if headers exceed 16 KiB. Attempts are siblings. A continued run starts a root linked to the producer. Record replay and timings, suppress topic names, and attach only error.type, optional ripresa.error.code and an exception.type event on failure. LogRecord correlation includes nonrecording trace IDs and zero IDs when absent."
    effects = ["io"]
    interface = ref.interface("observability")
    preserves = [ref.invariant("telemetry_privacy")]
}

impl.Bind(ref.component("python").operation("instrument")) {
    code = [
        impl.symbol("Telemetry::inject", file="sdk/python/src/ripresa/_otel.py")
        impl.symbol("Telemetry::attempt_parent", file="sdk/python/src/ripresa/_otel.py")
        impl.symbol("Telemetry::span", file="sdk/python/src/ripresa/_otel.py")
        impl.symbol("Span::failed", file="sdk/python/src/ripresa/_otel.py")
        impl.symbol("Correlate::filter", file="sdk/python/src/ripresa/_otel.py")
        impl.symbol("op_name", file="sdk/python/src/ripresa/_otel.py")
        impl.symbol("trace_ids", file="sdk/python/src/ripresa/_otel.py")
        impl.symbol("Worker::_fetch_measured", file="sdk/python/src/ripresa/_worker.py")
    ]
    verified_by = [impl.file("e2e/tests/sdk-python/logs.e2e.ts"), impl.file("e2e/tests/sdk-python/otel.e2e.ts")]
}

ael.Operation(ref.component("python"), "health") {
    title = "Inspect a worker without a query"
    statement = "Live checks lifecycle, claim-loop bound, ticker and keeper. Ready additionally requires registration, no stop or drain, a recent pool answer within max(5 s, lease/3), and a healthy keeper for held leases. Optional loopback HTTP serves GET and HEAD /livez and /readyz with 200 or 503. Use health().ready for the gauge."
    effects = ["io"]
    interface = ref.interface("observability")
    satisfies = [ref.requirement("diagnose")]
}

impl.Bind(ref.component("python").operation("health")) {
    code = [
        impl.symbol("serve", file="sdk/python/src/ripresa/_health.py")
        impl.symbol("Health::to_json", file="sdk/python/src/ripresa/_health.py")
        impl.symbol("Worker::health", file="sdk/python/src/ripresa/_worker.py")
        impl.symbol("Worker::run", file="sdk/python/src/ripresa/_worker.py")
    ]
    verified_by = [impl.file("e2e/tests/sdk-python/health.e2e.ts"), impl.file("e2e/tests/sdk-python/otel.e2e.ts")]
}

ael.Decision("deferred_counts") {
    title = "Append first and consolidate in bounded rounds"
    statement = "Capture database transitions and latencies with an insert-only foreground cost. Serve the newest complete cut by default."
    rationale = "One committed cut gives operators meaningful totals even while earlier identity holders remain active."
    governs = [
        ref.component("telemetry").operation("capture")
        ref.component("telemetry").operation("fold")
        ref.component("telemetry").operation("scrape")
    ]
    rejected_alternatives = {
        "hot_counter" = "A queue counter makes every claim wait for previous writers to commit."
        "full_scan" = "Scrape cost would grow with backlog and retained history."
        "sdk_only" = "A crash, expiry or SQL caller can bypass a worker metric."
        "highest_id" = "A transaction can allocate an earlier identity and commit later."
    }
}

ael.Tradeoff("scrape_lag") {
    title = "Bound normal reads by allowing delayed counts"
    statement = "Exact counts of the current snapshot are optional and can be unavailable."
    rationale = "Publication time and explicit uncertainty keep a slow writer from making every scrape expensive."
    via = [ref.component("telemetry")]
    sides = [
        ael.TradeoffSide { item = ref.requirement("bounded_work"), direction = "improves", explanation = "Published reads cost a fixed amount per queue plus bounded probes." }
        ael.TradeoffSide { item = ref.requirement("diagnose"), direction = "degrades", explanation = "A sudden surge can precede its first visible cut." }
    ]
}
