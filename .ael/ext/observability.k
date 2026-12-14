import ael

schema EngineMetric:
    name: str
    type: "gauge" | "counter" | "histogram"
    unit: str
    labels: [str]
    meaning: str
    values?: [str]
    check:
        name.startswith("ripresa_") and len(meaning) > 0
        isunique(labels)
        all l in labels {l in ["queue", "state", "cause", "outcome", "job"]}
        "queue" not in labels if "job" in labels
        len(values) > 0 if "state" in labels or "outcome" in labels
        unit == "s" if type == "histogram"

schema Instrument:
    name: str
    kind: "counter" | "histogram" | "up down counter" | "gauge" | "observable gauge"
    unit: str
    attrs: [str]
    check:
        name.startswith("ripresa.") and len(unit) > 0
        isunique(attrs)

schema Span:
    name: str
    ops: [str]
    kind: "PRODUCER" | "CONSUMER" | "INTERNAL"
    attrs: [str]
    parent: str
    fallback?: str
    check:
        len(ops) > 0 and isunique(attrs)
        "{topic}" not in name
        fallback in ["send", "receive", "message"] if fallback

schema Vocabulary:
    key: str
    values: [str]
    check:
        len(values) > 0 and isunique(values)

schema LogContext:
    scope: "attempt" | "worker" | "logger"
    attrs: [str]
    check:
        len(attrs) > 0 and isunique(attrs)

schema Reason:
    reason: str
    facts: [str]
    actions: [str]
    next: [str]
    check:
        isunique(facts) and isunique(actions) and len(next) > 0

schema Catalog:
    engine_metrics: [EngineMetric]
    histogram_ms: [int]
    causes: [str]
    lag_jobs: [str]
    error_jobs: [str]
    sdk_metrics: [Instrument]
    spans: [Span]
    common_attrs: [str]
    failure_attrs: [str]
    attribute_keys: [str]
    attribute_values: [Vocabulary]
    log_attrs: [str]
    log_contexts: [LogContext]
    explain_reasons: [Reason]
    quarantine_types: [str]
    common_facts: [str]
    actions: [str]
    next_values: [str]
    check:
        len(engine_metrics) > 0 and isunique([m.name for m in engine_metrics])
        len(sdk_metrics) > 0 and isunique([m.name for m in sdk_metrics])
        len(spans) > 0 and isunique([s.name for s in spans])
        len(explain_reasons) > 0 and isunique([r.reason for r in explain_reasons])
        isunique(attribute_keys) and isunique(log_attrs) and isunique(actions) and isunique(next_values)
        isunique(causes) and "error" in causes and isunique(lag_jobs)
        isunique(error_jobs) and all j in lag_jobs {j in error_jobs}
        isunique(quarantine_types) and isunique(common_facts)
        isunique([v.key for v in attribute_values])
        all v in attribute_values {v.key in attribute_keys}
        isunique([g.scope for g in log_contexts])
        all g in log_contexts {all k in g.attrs {k in log_attrs}}
        all k in log_attrs {any g in log_contexts {k in g.attrs}}
        len(histogram_ms) > 0 and histogram_ms == sorted(histogram_ms) and isunique(histogram_ms)
        all m in sdk_metrics {all k in m.attrs {k in attribute_keys}}
        all s in spans {all k in s.attrs {k in attribute_keys}}
        all k in common_attrs {k in attribute_keys}
        all k in failure_attrs {k in attribute_keys}
        all k in attribute_keys {k in common_attrs or k in failure_attrs or any m in sdk_metrics {k in m.attrs} or any s in spans {k in s.attrs}}
        all r in explain_reasons {all a in r.actions {a in actions}}
        all r in explain_reasons {all n in r.next {n in next_values}}
        all a in actions {any r in explain_reasons {a in r.actions}}
        all n in next_values {any r in explain_reasons {n in r.next}}

schema Telemetry[slug: str](ael.Interface):
    id = slug
    subtype = "telemetry"
    catalog: Catalog
