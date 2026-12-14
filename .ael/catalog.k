import ext

# The sole protocol 1 observability inventory. Keep the catalog value valid JSON
# so tooling can also consume the literal directly without a KCL installation.
# A unit of "1" denotes an unscaled count or boolean. Each histogram adds le to
# its _bucket samples in seconds, then +Inf, _sum and _count.
ext.Telemetry("observability") {
    title = "Stable engine samples, Python telemetry and task explanations"
    statement = "Metric names, types, units, labels, meanings, span names, attribute keys, and explain codes and facts are compatibility commitments. Optional fields depend on context."
    mechanism = "api"
    compatibility = "Only additive changes in 1.x. Preserve existing bucket boundaries. Log and explain message wording is free to change."
    catalog = {
        "engine_metrics": [
            {"name": "ripresa_tasks", "type": "gauge", "unit": "tasks", "labels": ["queue", "state"], "meaning": "Live tasks by state. Ready is backlog.", "values": ["scheduled", "ready", "held", "running", "waiting", "quarantined"]},
            {"name": "ripresa_tasks_enqueued_total", "type": "counter", "unit": "1", "labels": ["queue"], "meaning": "Tasks created by enqueue, spawn or schedule."},
            {"name": "ripresa_tasks_finished_total", "type": "counter", "unit": "1", "labels": ["queue", "state"], "meaning": "Transitions into final states, unaffected by retention.", "values": ["succeeded", "failed", "cancelled"]},
            {"name": "ripresa_tasks_resumed_total", "type": "counter", "unit": "1", "labels": ["queue"], "meaning": "Administrative resumes."},
            {"name": "ripresa_attempts_total", "type": "counter", "unit": "1", "labels": ["queue", "outcome"], "meaning": "Ended attempts. Lost counts lease losses.", "values": ["succeeded", "failed", "lost", "released", "suspended", "waiting", "cancelled", "quarantined"]},
            {"name": "ripresa_task_retries_total", "type": "counter", "unit": "1", "labels": ["queue", "cause"], "meaning": "Handler retries and lease recoveries by bounded cause."},
            {"name": "ripresa_quarantines_total", "type": "counter", "unit": "1", "labels": ["queue", "cause"], "meaning": "Quarantines by bounded cause."},
            {"name": "ripresa_schedule_to_start_seconds", "type": "histogram", "unit": "s", "labels": ["queue"], "meaning": "Claim time minus previous run_at, clamped at zero. Includes time held by a limit and time in a released attempt."},
            {"name": "ripresa_attempt_duration_seconds", "type": "histogram", "unit": "s", "labels": ["queue", "outcome"], "meaning": "Attempt exit time minus claim time for the listed outcomes.", "values": ["succeeded", "failed", "suspended"]},
            {"name": "ripresa_ready_oldest_age_seconds", "type": "gauge", "unit": "s", "labels": ["queue"], "meaning": "Lower bound from the run_at of each claim head across up to 1000 routing keys. Includes time held before admission."},
            {"name": "ripresa_queue_paused", "type": "gauge", "unit": "1", "labels": ["queue"], "meaning": "One while the queue is paused."},
            {"name": "ripresa_flow_slots_in_use", "type": "gauge", "unit": "slots", "labels": ["queue"], "meaning": "Holders of the queue-wide concurrency limit."},
            {"name": "ripresa_flow_slots_limit", "type": "gauge", "unit": "slots", "labels": ["queue"], "meaning": "Configured queue-wide slots."},
            {"name": "ripresa_tick_lag_seconds", "type": "gauge", "unit": "s", "labels": ["job"], "meaning": "Due head lag where maintenance_lag returns a known duration."},
            {"name": "ripresa_maintenance_errors_total", "type": "counter", "unit": "1", "labels": ["job"], "meaning": "Maintenance errors recorded when a job cannot process or quarantine an item."},
            {"name": "ripresa_maintainer_missing", "type": "gauge", "unit": "1", "labels": [], "meaning": "One for overdue detach or a full cap with emptied buckets awaiting detach."},
            {"name": "ripresa_workers_live", "type": "gauge", "unit": "workers", "labels": [], "meaning": "Workers seen within 30 seconds."},
            {"name": "ripresa_notification_queue_usage_ratio", "type": "gauge", "unit": "ratio", "labels": [], "meaning": "Cluster notification queue fraction. Suppress hints above one half."},
            {"name": "ripresa_metrics_age_seconds", "type": "gauge", "unit": "s", "labels": [], "meaning": "Seconds since the published seal, zero for fresh exact counts."},
            {"name": "ripresa_metrics_exact", "type": "gauge", "unit": "1", "labels": [], "meaning": "One for exact snapshot counts, zero for the published cut."},
            {"name": "ripresa_metrics_unfolded", "type": "gauge", "unit": "deltas", "labels": [], "meaning": "Allocated delta ID span since low water, an upper bound on pending deltas."}
        ],
        "histogram_ms": [5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000, 60000, 300000, 900000, 3600000],
        "causes": ["lease_expired", "deadline_exceeded", "cancel_enforced", "maintenance_error", "missing_child", "corrupt_checkpoint", "cancelled", "nondeterminism", "undecodable_checkpoint", "value_profile", "step_timeout", "unknown_task", "recovery_budget_exhausted", "error"],
        "lag_jobs": ["promote", "running", "schedules", "deadlines", "waits", "cascade", "retention"],
        "error_jobs": ["promote", "running", "schedules", "deadlines", "waits", "cascade", "retention", "flow", "history", "buckets"],
        "sdk_metrics": [
            {"name": "ripresa.client.trace_context.dropped", "kind": "counter", "unit": "{header}", "attrs": ["ripresa.header"]},
            {"name": "ripresa.client.operation.duration", "kind": "histogram", "unit": "s", "attrs": ["ripresa.operation", "error.type"]},
            {"name": "ripresa.step.duration", "kind": "histogram", "unit": "s", "attrs": ["ripresa.task.name", "ripresa.step.kind", "ripresa.step.outcome"]},
            {"name": "ripresa.tick.duration", "kind": "histogram", "unit": "s", "attrs": ["ripresa.worker.id"]},
            {"name": "ripresa.worker.slots.used", "kind": "up down counter", "unit": "{slot}", "attrs": ["ripresa.worker.id"]},
            {"name": "ripresa.worker.slots.limit", "kind": "gauge", "unit": "{slot}", "attrs": ["ripresa.worker.id"]},
            {"name": "ripresa.worker.ready", "kind": "observable gauge", "unit": "1", "attrs": ["ripresa.worker.id"]}
        ],
        "spans": [
            {"name": "send {queue}", "ops": ["enqueue", "enqueue_many", "ctx.spawn"], "kind": "PRODUCER", "attrs": ["messaging.operation.type", "messaging.operation.name", "messaging.message.id", "messaging.batch.message_count", "ripresa.enqueue.outcome", "ripresa.enqueue.created", "ripresa.enqueue.existing"], "parent": "Calling span. Inject context into each new task. Use counts for batches and omit unshared fields.", "fallback": "send"},
            {"name": "process {queue}", "ops": ["attempt"], "kind": "CONSUMER", "attrs": ["messaging.operation.type", "messaging.operation.name", "messaging.message.id", "ripresa.task.epoch", "ripresa.task.run", "ripresa.task.failures", "ripresa.worker.id", "ripresa.attempt.outcome"], "parent": "Extracted producer span, or root without one. Continued runs link the producer from a new root."},
            {"name": "step {name}", "ops": ["step"], "kind": "INTERNAL", "attrs": ["ripresa.step.seq", "ripresa.step.replayed", "ripresa.step.retry"], "parent": "Current attempt or enclosing span."},
            {"name": "sleep {name}", "ops": ["sleep", "sleep_until"], "kind": "INTERNAL", "attrs": ["ripresa.step.seq", "ripresa.step.replayed", "ripresa.sleep.wake_at"], "parent": "Current attempt or enclosing span."},
            {"name": "receive {name}", "ops": ["receive"], "kind": "INTERNAL", "attrs": ["ripresa.step.seq", "ripresa.step.replayed", "ripresa.wait.topic", "ripresa.wait.deadline_at", "ripresa.wait.outcome"], "parent": "Current attempt or enclosing span.", "fallback": "receive"},
            {"name": "wait {name}", "ops": ["wait_tasks"], "kind": "INTERNAL", "attrs": ["ripresa.step.seq", "ripresa.step.replayed", "ripresa.wait.mode", "ripresa.wait.children", "ripresa.wait.deadline_at", "ripresa.wait.outcome"], "parent": "Current attempt or enclosing span."},
            {"name": "transaction {name}", "ops": ["transaction"], "kind": "INTERNAL", "attrs": ["ripresa.step.seq", "ripresa.step.replayed", "ripresa.transaction.isolation", "ripresa.transaction.outcome", "ripresa.step.retry"], "parent": "Current attempt or enclosing span."},
            {"name": "message {name}", "ops": ["send"], "kind": "INTERNAL", "attrs": ["ripresa.step.seq", "ripresa.step.replayed"], "parent": "Current attempt or enclosing span.", "fallback": "message"}
        ],
        "common_attrs": ["messaging.system", "messaging.destination.name", "ripresa.task.id", "ripresa.task.name", "ripresa.task.version"],
        "failure_attrs": ["error.type", "ripresa.error.code", "exception.type"],
        "attribute_keys": ["error.type", "exception.type", "messaging.batch.message_count", "messaging.destination.name", "messaging.message.id", "messaging.operation.name", "messaging.operation.type", "messaging.system", "ripresa.attempt.outcome", "ripresa.enqueue.created", "ripresa.enqueue.existing", "ripresa.enqueue.outcome", "ripresa.error.code", "ripresa.header", "ripresa.operation", "ripresa.sleep.wake_at", "ripresa.step.kind", "ripresa.step.outcome", "ripresa.step.replayed", "ripresa.step.retry", "ripresa.step.seq", "ripresa.task.epoch", "ripresa.task.failures", "ripresa.task.id", "ripresa.task.name", "ripresa.task.run", "ripresa.task.version", "ripresa.transaction.isolation", "ripresa.transaction.outcome", "ripresa.wait.children", "ripresa.wait.deadline_at", "ripresa.wait.mode", "ripresa.wait.outcome", "ripresa.wait.topic", "ripresa.worker.id"],
        "attribute_values": [
            {"key": "messaging.system", "values": ["ripresa"]},
            {"key": "messaging.operation.type", "values": ["send", "process"]},
            {"key": "messaging.operation.name", "values": ["send", "process"]},
            {"key": "ripresa.header", "values": ["tracestate", "traceparent"]},
            {"key": "ripresa.enqueue.outcome", "values": ["created", "exists"]},
            {"key": "ripresa.attempt.outcome", "values": ["completed", "failed", "aborted", "cancelled", "released", "lease_lost", "quarantined", "suspended"]},
            {"key": "ripresa.step.kind", "values": ["step", "sleep", "receive", "wait", "transaction", "message"]},
            {"key": "ripresa.step.outcome", "values": ["succeeded", "replayed", "failed", "suspended", "aborted"]},
            {"key": "ripresa.wait.outcome", "values": ["message", "children", "timeout", "cancelled"]},
            {"key": "ripresa.transaction.outcome", "values": ["committed", "rolled_back"]}
        ],
        "log_attrs": ["ripresa_task_id", "ripresa_epoch", "ripresa_queue", "ripresa_task", "ripresa_version", "ripresa_worker_id", "otelTraceID", "otelSpanID", "otelTraceSampled"],
        "log_contexts": [
            {"scope": "attempt", "attrs": ["ripresa_task_id", "ripresa_epoch", "ripresa_queue", "ripresa_task", "ripresa_version"]},
            {"scope": "worker", "attrs": ["ripresa_worker_id"]},
            {"scope": "logger", "attrs": ["otelTraceID", "otelSpanID", "otelTraceSampled"]}
        ],
        "explain_reasons": [
            {"reason": "scheduled.past_deadline", "facts": ["at", "deadline", "lag"], "actions": ["run_tick", "cancel"], "next": ["fail"]},
            {"reason": "scheduled.overdue", "facts": ["due_at", "lag"], "actions": ["run_tick"], "next": ["promote"]},
            {"reason": "scheduled.retry", "facts": ["attempt", "error_message", "error_type", "failures", "max_attempts", "outcome", "retry_at"], "actions": ["cancel"], "next": ["retry"]},
            {"reason": "scheduled.recovery", "facts": ["attempt", "losses", "max_losses", "outcome", "retry_at"], "actions": ["cancel"], "next": ["recover"]},
            {"reason": "scheduled.sleep", "facts": ["seq", "step", "wake_at"], "actions": ["cancel"], "next": ["promote"]},
            {"reason": "scheduled.continued", "facts": ["run", "run_at"], "actions": ["cancel"], "next": ["promote"]},
            {"reason": "scheduled.delayed", "facts": ["run_at", "start_deadline_at"], "actions": ["cancel"], "next": ["promote"]},
            {"reason": "scheduled.unknown", "facts": ["run_at"], "actions": ["cancel"], "next": ["promote"]},
            {"reason": "ready.past_deadline", "facts": ["at", "deadline"], "actions": ["run_tick", "cancel"], "next": ["fail"]},
            {"reason": "ready.queue_paused", "facts": ["queue"], "actions": ["resume_queue", "cancel"], "next": ["nothing"]},
            {"reason": "ready.limit_full", "facts": ["in_use", "key", "limit", "max_running"], "actions": ["raise_limit", "cancel"], "next": ["park"]},
            {"reason": "ready.worker_unknown", "facts": ["capped", "scanned"], "actions": ["start_worker"], "next": ["claim"]},
            {"reason": "ready.no_worker", "facts": ["live_workers", "task", "version", "versions"], "actions": ["start_worker", "cancel"], "next": ["nothing"]},
            {"reason": "ready.behind", "facts": ["ahead", "live_workers"], "actions": ["start_worker"], "next": ["claim"]},
            {"reason": "ready.next", "facts": ["entered_by", "live_workers", "waiting_ms"], "actions": [], "next": ["claim"]},
            {"reason": "held.past_deadline", "facts": ["at", "deadline", "lag"], "actions": ["run_tick", "cancel"], "next": ["fail"]},
            {"reason": "held.concurrency", "facts": ["held", "in_use", "key", "limit", "max_running", "owed"], "actions": ["raise_limit", "cancel"], "next": ["admit"]},
            {"reason": "held.rate_limit", "facts": ["held", "key", "limit", "next_token_at", "rate_burst", "rate_interval_ms", "rate_limit", "tokens"], "actions": ["raise_limit", "cancel"], "next": ["admit"]},
            {"reason": "held.rate_removed", "facts": ["key", "limit", "waiting_ms"], "actions": ["run_tick"], "next": ["admit"]},
            {"reason": "held.limit_removed", "facts": ["waiting_ms"], "actions": ["run_tick"], "next": ["admit"]},
            {"reason": "running.lease_expired", "facts": ["expired_at", "lag", "losses", "max_losses", "will", "worker_id"], "actions": ["run_tick"], "next": ["cancel", "fail", "quarantine", "recover"]},
            {"reason": "running.cancel_due", "facts": ["enforced_at", "requested_at"], "actions": ["run_tick"], "next": ["cancel"]},
            {"reason": "running.past_deadline", "facts": ["at", "deadline", "lag"], "actions": ["run_tick", "cancel"], "next": ["fail"]},
            {"reason": "running.cancel_requested", "facts": ["enforced_at", "requested_at"], "actions": [], "next": ["cancel"]},
            {"reason": "running.active", "facts": ["attempt", "deadline_at", "draining", "host", "lease_expires_at", "sdk", "seen_ms_ago", "started_at", "worker_id"], "actions": ["cancel"], "next": ["run"]},
            {"reason": "waiting.past_deadline", "facts": ["at", "deadline"], "actions": ["run_tick", "cancel"], "next": ["fail"]},
            {"reason": "waiting.unknown", "facts": [], "actions": ["cancel"], "next": ["nothing"]},
            {"reason": "waiting.overdue", "facts": ["deadline_at", "lag"], "actions": ["run_tick"], "next": ["timeout"]},
            {"reason": "waiting.message", "facts": ["deadline_at", "seq", "since", "step", "topic"], "actions": ["cancel"], "next": ["wake"]},
            {"reason": "waiting.children", "facts": ["child_ids", "children", "deadline_at", "mode", "open"], "actions": ["cancel"], "next": ["wake"]},
            {"reason": "quarantined.<type>", "facts": ["error_message", "job", "kind", "losses", "max_losses", "name", "seq", "sqlstate"], "actions": ["resume", "cancel"], "next": ["nothing"]},
            {"reason": "quarantined.other", "facts": ["error_message", "error_type"], "actions": ["resume", "cancel"], "next": ["nothing"]},
            {"reason": "succeeded", "facts": ["attempts", "expire_at", "finished_at", "run"], "actions": [], "next": ["expire"]},
            {"reason": "failed.deadline", "facts": ["deadline", "finished_at"], "actions": ["resume"], "next": ["expire"]},
            {"reason": "failed.exhausted", "facts": ["attempts", "error_message", "error_type", "failures", "max_attempts"], "actions": ["resume"], "next": ["expire"]},
            {"reason": "failed.not_retried", "facts": ["attempts", "error_message", "error_type", "max_attempts"], "actions": ["resume"], "next": ["expire"]},
            {"reason": "cancelled.requested", "facts": ["actor", "at", "on_behalf_of"], "actions": ["resume"], "next": ["expire"]},
            {"reason": "cancelled.cascade", "facts": ["parent_id", "reason"], "actions": ["resume"], "next": ["expire"]},
            {"reason": "cancelled.enforced", "facts": ["finished_at", "requested_at"], "actions": ["resume"], "next": ["expire"]},
            {"reason": "cancelled.acknowledged", "facts": ["finished_at", "request", "requested_at"], "actions": ["resume"], "next": ["expire"]},
            {"reason": "cancelled.at_end", "facts": ["outcome", "request", "requested_at"], "actions": ["resume"], "next": ["expire"]},
            {"reason": "cancelled.other", "facts": ["finished_at"], "actions": ["resume"], "next": ["expire"]}
        ],
        "quarantine_types": ["nondeterminism", "undecodable_checkpoint", "value_profile", "unknown_task", "maintenance_error", "recovery_budget_exhausted"],
        "common_facts": ["queue_paused", "resumed", "deleting"],
        "actions": ["cancel", "raise_limit", "resume", "resume_queue", "run_tick", "start_worker"],
        "next_values": ["admit", "cancel", "claim", "expire", "fail", "nothing", "park", "promote", "quarantine", "recover", "retry", "run", "timeout", "wake"]
    }
}
