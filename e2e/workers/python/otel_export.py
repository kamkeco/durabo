"""The tests' OpenTelemetry SDK (a test dependency only, never the package's): every span a process
ends, written as one JSON line to $SPANS (the file is the process's own), and its metrics read in
memory. The SDK under test only ever sees opentelemetry-api.

A span's line: name, kind, trace_id, span_id, parent_id (null for a root), links (trace and span ids,
attributes), attributes, events (name and attributes), status (code and description), the
instrumentation scope's name, version and schema URL, and the pid.
"""

from __future__ import annotations

import json
import os
from collections.abc import Sequence
from typing import Any

from opentelemetry import metrics, trace
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor, SpanExporter, SpanExportResult


def _hex(value: int, width: int) -> str:
    return format(value, f"0{width}x")


class JsonLines(SpanExporter):
    def __init__(self, path: str) -> None:
        self.path = path

    def export(self, spans: Sequence[ReadableSpan]) -> SpanExportResult:
        with open(self.path, "a", encoding="utf-8") as out:
            for span in spans:
                ctx = span.get_span_context()
                assert ctx is not None
                scope = span.instrumentation_scope
                line = {
                    "name": span.name,
                    "kind": span.kind.name,
                    "trace_id": _hex(ctx.trace_id, 32),
                    "span_id": _hex(ctx.span_id, 16),
                    "parent_id": _hex(span.parent.span_id, 16) if span.parent is not None else None,
                    "links": [
                        {
                            "trace_id": _hex(link.context.trace_id, 32),
                            "span_id": _hex(link.context.span_id, 16),
                            "attributes": dict(link.attributes or {}),
                        }
                        for link in span.links
                    ],
                    "attributes": dict(span.attributes or {}),
                    "events": [{"name": e.name, "attributes": dict(e.attributes or {})} for e in span.events],
                    "status": {"code": span.status.status_code.name, "description": span.status.description},
                    "scope": scope.name if scope else None,
                    "scope_version": scope.version if scope else None,
                    "schema_url": scope.schema_url if scope else None,
                    "pid": os.getpid(),
                }
                out.write(json.dumps(line, default=str) + "\n")
            out.flush()
        return SpanExportResult.SUCCESS


READER = InMemoryMetricReader()


def install() -> TracerProvider:
    """Sets the global tracer and meter providers: spans to $SPANS (when set), metrics in memory."""
    provider = TracerProvider()
    path = os.environ.get("SPANS")
    if path:
        provider.add_span_processor(SimpleSpanProcessor(JsonLines(path)))
    trace.set_tracer_provider(provider)
    metrics.set_meter_provider(MeterProvider(metric_readers=[READER]))
    return provider


def metric_points() -> dict[str, list[dict[str, Any]]]:
    """Every metric's points so far: its attributes and its value (a sum's) or count and sum (a
    histogram's)."""
    out: dict[str, list[dict[str, Any]]] = {}
    data = READER.get_metrics_data()
    for resource in data.resource_metrics if data else []:
        for scope in resource.scope_metrics:
            for metric in scope.metrics:
                for point in metric.data.data_points:
                    entry: dict[str, Any] = {"attributes": dict(point.attributes or {}), "unit": metric.unit}
                    if hasattr(point, "value"):
                        entry["value"] = point.value  # pyright: ignore[reportAttributeAccessIssue]
                    else:
                        entry["count"] = point.count  # pyright: ignore[reportAttributeAccessIssue]
                        entry["sum"] = point.sum  # pyright: ignore[reportAttributeAccessIssue]
                    out.setdefault(metric.name, []).append(entry)
    return out
