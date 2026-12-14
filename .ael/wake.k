import ael
import ael.ref
import ael.impl

ael.Interface("wake_hints") {
    title = "Payload-free wake and result hints"
    statement = "Use queue_channels for ripresa_wake_0 through ripresa_wake_63, result_channel for ripresa_result_<32 hex> and a private ripresa_ping_ suffix. A wake is empty or handover. Never include task data."
    mechanism = "stream"
    delivery = "Transactional NOTIFY is lossy and coalescible. Re-read committed state after every hint and on independent safety polls."
    compatibility = "Protocol 1 channels and wake_* statuses."
}

impl.Bind(ref.interface("wake_hints")) {
    code = [
        impl.file("sql/ripresa/600_notify.sql")
        impl.file("sql/ripresa/610_notify_api.sql")
        impl.file("sql/ripresa/620_wake.sql")
    ]
    verified_by = [
        impl.file("e2e/tests/notify/shards.e2e.ts")
        impl.file("e2e/tests/notify/wakeups.e2e.ts")
        impl.file("e2e/tests/notify/results.e2e.ts")
    ]
}

ael.Config(ref.component("wake"), "notifications") {
    title = "Notification switches"
    statement = "Wake and result switches combine installation and queue settings. Disable both where a transaction must PREPARE. Pings are independent."
    set_at = "dynamic"
    values = ["on", "off"]
    default = "on"
}

impl.Bind(ref.component("wake").config("notifications")) {
    code = [impl.file("sql/ripresa/600_notify.sql"), impl.file("sql/ripresa/610_notify_api.sql")]
    verified_by = [impl.file("e2e/tests/notify/switch.e2e.ts"), impl.file("e2e/tests/notify/flip.e2e.ts")]
}

ael.Config(ref.component("python"), "wake_ups") {
    title = "Dedicated listener"
    statement = "Enable with direct or session pooling. Use listener_dsn or poll only for a transaction pooler. Safety polling remains active in either mode."
    values = ["on", "off"]
    default = "on"
}

ael.Config(ref.component("python"), "arm_delay") {
    title = "Delay between last task and arming"
    statement = "Poll at roughly 10 ms while the worker has recently claimed. Zero arms immediately. This trades idle queries for fewer commit notifications between tasks."
    default = "0.25"
    description = "Seconds. The independent poll_interval defaults to 1 s jittered by a factor of 0.8–1.2."
}

ael.Invariant("armed_recheck") {
    title = "No gap between listening and recheck"
    statement = "Use nonblocking advisory tries only. Either a producer holds the shared arm through commit and a later sentinel's fresh recheck sees the work, or a sentinel holds it exclusively and the producer attempts a notification. After acquiring shared cover, prove a sentinel still holds the arm."
    category = "safety"
    scope = [ref.component("wake")]
    when = [ael.ConfigGate { config = ref.component("wake").config("notifications"), any_of = ["on"] }]
}

impl.Bind(ref.invariant("armed_recheck")) {
    verified_by = [
        impl.file("specs/WakeArming.tla")
        impl.file("specs/WakeArmingShards.tla")
        impl.file("e2e/tests/notify/producer.e2e.ts")
        impl.file("e2e/tests/notify/listener.e2e.ts")
    ]
}

ael.Invariant("poll_backstop") {
    title = "A missed hint delays work only"
    statement = "Poll independently of hints, even after a lost listener, crashed sentinel, disabled switch, suppressed NOTIFY or missing handover. Before dispatch release every shard key. A busy worker cannot stand sentinel."
    category = "liveness"
    scope = [ref.component("python")]
    assumes = [ref.assumption("progress")]
}

impl.Bind(ref.invariant("poll_backstop")) {
    verified_by = [
        impl.file("e2e/tests/sdk-python/wake.e2e.ts")
        impl.file("e2e/tests/sdk-python/wake-silent.e2e.ts")
        impl.file("e2e/tests/sdk-python/wake-stop.e2e.ts")
        impl.file("e2e/tests/sdk-python/wake-faults.e2e.ts")
    ]
}

ael.State(ref.component("wake"), "keys") {
    title = "Listener session ownership"
    statement = "One exclusive sentinel per shard on (lock_space,1000+s), any number of shared covers on 1100+s. Session locks survive rollback. A disconnected backend can retain them until it exits."
    form = "store"
    persistence = "kernel"
    concurrency = "rwlock"
    phases = ["free", "armed", "covered"]
    transitions = [
        ael.Transition { from = "free", to = "armed", via = [ref.component("wake").operation("arm")], condition = "Exclusive try succeeded" }
        ael.Transition { from = "free", to = "covered", via = [ref.component("wake").operation("arm")], condition = "Cover acquired and shared arm try fails" }
        ael.Transition { from = "armed", to = "free", via = [ref.component("wake").operation("release")], condition = "Release or backend exit" }
        ael.Transition { from = "covered", to = "free", via = [ref.component("wake").operation("release")], condition = "Release or backend exit" }
    ]
    preserves = [ref.invariant("armed_recheck")]
}

impl.Bind(ref.component("wake").state("keys")) {
    code = [impl.file("sql/ripresa/620_wake.sql")]
}

ael.State(ref.component("wake"), "assignment") {
    title = "Persistent queue to shard mapping"
    statement = "Assign even before queue creation, in name order. Keep a name's assignment across deletion. Choose a least-used shard among the last 63 assignments, rotating by turn and trying assignment keys 1200+s. SERIALIZABLE uses turn without the recent-name scan. Collisions cost extra wakeups only."
    form = "store"
    persistence = "disk"
    concurrency = "mvcc"
}

impl.Bind(ref.component("wake").state("assignment")) {
    code = [impl.file("sql/ripresa/600_notify.sql"), impl.file("sql/ripresa/610_notify_api.sql")]
}

ael.Operation(ref.component("wake"), "arm") {
    title = "Acquire, then recheck"
    statement = "LISTEN must have committed. wake_arm on 1–64 distinct unowned channels validates the actual queue capability set, tries arm then cover, and probes eligible ready heads after obtaining a key. wake_check repeats on retained keys."
    effects = ["io"]
    interface = ref.interface("wake_hints")
    reads = [ref.component("wake").state("assignment")]
    writes = [ref.component("wake").state("keys")]
    preserves = [ref.invariant("armed_recheck")]
    post = [
        "work on a lockable row. After 100 misses or a plain committed recheck finding a skipped row return locked. Only empty may sleep armed or covered. Release acquired keys on error."
    ]
    errors = {
        "25000" = "A snapshot older than the key is unsafe. Require READ COMMITTED in autocommit."
        "retry" = "No key, retry the claim with jitter."
    }
}

impl.Bind(ref.component("wake").operation("arm")) {
    code = [impl.file("sql/ripresa/620_wake.sql")]
    verified_by = [impl.file("e2e/tests/notify/listener.e2e.ts"), impl.file("e2e/tests/notify/waits.e2e.ts")]
}

ael.Operation(ref.component("wake"), "signal") {
    title = "Defer one decision per shard"
    description = "A constraint trigger marks the first event per shard and runs its decision at commit. SET CONSTRAINTS IMMEDIATE can lengthen the shared hold. PREPARE with a pending notification fails. A prepared transaction that took only the shared key may keep listeners retrying until it finishes. Disable applicable switches before using two-phase commit."
    statement = "A transition into ready or an unpause queues a deferred decision once per enabled shard per transaction. Never reroute a ready row in place. Try the arm shared, holding success until commit. Failure signals a listening sentinel."
    effects = ["io"]
    reads = [ref.component("wake").state("assignment"), ref.component("wake").state("keys")]
    preserves = [ref.invariant("armed_recheck")]
    post = [
        "Above half cluster notification capacity suppress NOTIFY but keep the lock protocol. Rollback sends nothing."
    ]
    errors = {
        "54000" = "The precheck cannot reserve capacity. A full queue at commit rolls back the transaction. Retry the entire operation."
    }
}

impl.Bind(ref.component("wake").operation("signal")) {
    code = [impl.file("sql/ripresa/600_notify.sql")]
    verified_by = [
        impl.file("e2e/tests/notify/producer.e2e.ts")
        impl.file("e2e/tests/notify/health.e2e.ts")
        impl.file("e2e/tests/notify/throughput.e2e.ts")
    ]
}

ael.Operation(ref.component("wake"), "release") {
    title = "Release and hand over"
    description = "Claim and release can overlap. Dispatch waits for release. On a lost answer remember the backend PID, check that the old session ended and retry owed handovers from the pool. Do not wait indefinitely on shutdown. Advisory keys are available to other sessions, so a false sentinel or stalled old backend can add latency through the next safety poll."
    statement = "Validate first, release keys and try cover exclusively. Notify handover where covers remain. A body error finishes unlocking but can lose the notification. Use wake_handover after a known release or dead backend."
    effects = ["io"]
    writes = [ref.component("wake").state("keys")]
    errors = {
        "22023" = "Bad arguments leave keys untouched."
        "unknown" = "Discard the session on an ambiguous answer. Never assume rollback freed a session key."
    }
}

impl.Bind(ref.component("wake").operation("release")) {
    code = [impl.file("sql/ripresa/620_wake.sql")]
    verified_by = [
        impl.file("e2e/tests/sdk-python/wake-notify-faults.e2e.ts")
        impl.file("e2e/tests/sdk-python/wake-faults.e2e.ts")
    ]
}

ael.Operation(ref.component("wake"), "result") {
    title = "Subscribe before testing completion"
    statement = "Commit LISTEN, then watch_result under task lock unless the new task already opted in. Use a fresh task read and re-read on a hint or poll. A repeated enqueue cannot set an existing flag."
    effects = ["io"]
    post = ["The flag follows retries, resume and continued runs. Never unwatch on behalf of another client."]
    errors = {
        "not_found" = "Stop waiting for a missing or deleted task."
    }
}

impl.Bind(ref.component("wake").operation("result")) {
    code = [impl.file("sql/ripresa/600_notify.sql"), impl.file("sql/ripresa/610_notify_api.sql")]
    verified_by = [impl.file("e2e/tests/notify/results.e2e.ts")]
}

ael.Flow("idle_listener") {
    title = "Arm idle shards independently"
    statement = "A notification frees and reclaims only its shard until dispatch. Ignore the listener's own server PID and handovers while sentinel. An empty result on one shard cannot suppress claims on another."
    mode = "loop"
    trigger = "Idle Python claim round"
    steps = [
        ael.Step(ref.component("python").operation("listen")) { action = "Subscribe before first claim, drain even while busy and respect arm_delay." }
        ael.Step(ref.component("wake").operation("arm")) { action = "Retry no-key after 5–20 ms jitter. Recheck locked after 10 ms, doubling both up to 1 s." }
        ael.Step(ref.component("python").operation("listen")) { action = "Wake on hints, free slots, due work, backoff or safety poll. Ping from another connection immediately and every 10 s while idle. Reconnect after 10 s without echo." }
        ael.Step(ref.component("wake").operation("release")) { action = "Finish releases before starting any handler, including keys for other shards." }
        ael.Step(ref.component("engine").operation("claim")) { action = "Claim the affected queues and periodically all queues. A give-up backs off that shard independently." }
    ]
    when = [ael.ConfigGate { config = ref.component("python").config("wake_ups"), any_of = ["on"] }]
    preserves = [ref.invariant("poll_backstop")]
}

impl.Bind(ref.flow("idle_listener")) {
    verified_by = [
        impl.file("e2e/tests/sdk-python/wake-delay.e2e.ts")
        impl.file("e2e/tests/sdk-python/wake-silent.e2e.ts")
        impl.file("specs/WakeArmingShards.tla")
    ]
}

ael.Decision("session_arms") {
    title = "Arm only on proven idleness"
    statement = "A listener holds a session-level sentinel or cover, the producer checks just before commit, and every worker keeps polling."
    rationale = "The advisory lock manager observes uncommitted participants without depending on the producer snapshot. Deferral shortens the window in which a long producer prevents arming."
    governs = [
        ref.component("wake").operation("signal")
        ref.component("wake").operation("arm")
        ref.component("wake").operation("release")
        ref.component("python").operation("listen")
    ]
    rejected_alternatives = {
        "always_notify" = "Busy producers contend on the cluster-wide NOTIFY commit lock."
        "table_flag" = "A stale producer snapshot can miss an armed worker. Crashes leave stale interest."
        "claim_then_sleep" = "An enqueue between the last empty read and acquiring the key can slip through."
        "notify_only" = "Session loss, suppressed hints and sentinel death require a poll."
        "per_queue_keys" = "Unbounded queue and worker combinations grow shared lock usage. A fixed 64-shard set accepts extra notifications from unrelated queues or versions sharing a shard."
    }
}
