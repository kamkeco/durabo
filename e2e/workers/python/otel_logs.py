"""Structured logs (docs/design/observability.md, 2.7; S1; logs.e2e.ts), in one process with the tests'
OpenTelemetry SDK (otel_export.py; spans to $SPANS).

otel_logs.py QUEUE   records on every Ripresa logger inside a span, inside a valid non-recording span
                     context, outside any span, and with a record factory that sets the otel* fields
                     to values of its own; then, under OpenTelemetry's real logging instrumentation
                     (opentelemetry-instrumentation-logging, whose record factory sets the otel* fields
                     and otelServiceName), one record inside a span and a worker running one task of
                     QUEUE; then ripresa.enable_logging(json=True) and one record inside a span to
                     stderr. Prints {"span", "instrumented_span", "json_span", "worker_id", "task_id",
                     "records"}.

The hand-written factory stays beside the real one: the real one writes the current span's ids, the
same values the SDK's filter would write, so only a factory writing other values shows that the
filter keeps a factory's values instead of overwriting them.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import sys
from typing import Any

sys.path.insert(0, os.path.dirname(__file__))
import otel_export

otel_export.install()

import ripresa
from opentelemetry import trace
from opentelemetry.instrumentation.logging import LoggingInstrumentor
from opentelemetry.trace import NonRecordingSpan, SpanContext, TraceFlags

FIELDS = (
    "ripresa_task_id", "ripresa_epoch", "ripresa_queue", "ripresa_task", "ripresa_version", "ripresa_worker_id",
    "otelTraceID", "otelSpanID", "otelTraceSampled", "otelServiceName",
)  # fmt: skip
LOGGERS = ["ripresa", "ripresa.worker", "ripresa.client", "ripresa.listener", "ripresa.migrate"]
QUEUE = sys.argv[1]
records: list[dict[str, Any]] = []


class Keep(logging.Handler):
    def emit(self, record: logging.LogRecord) -> None:
        kept = {key: getattr(record, key) for key in FIELDS if hasattr(record, key)}
        records.append({"logger": record.name, "message": record.getMessage(), **kept})


def ids(span: Any) -> dict[str, str]:
    ctx = span.get_span_context()
    return {"trace_id": format(ctx.trace_id, "032x"), "span_id": format(ctx.span_id, "016x")}


async def main() -> dict[str, Any]:
    logging.getLogger("ripresa").addHandler(Keep())
    logging.getLogger("ripresa").setLevel(logging.INFO)
    tracer = trace.get_tracer("otel-e2e-logs")
    with tracer.start_as_current_span("outer") as span:
        for name in LOGGERS:
            logging.getLogger(name).info("in a span")
        out: dict[str, Any] = {"span": ids(span)}
    remote = SpanContext(
        0x11111111111111111111111111111111, 0x2222222222222222, is_remote=True, trace_flags=TraceFlags(0)
    )
    with trace.use_span(NonRecordingSpan(remote)):
        logging.getLogger("ripresa.worker").info("not recording")
    logging.getLogger("ripresa.client").info("no span")
    previous = logging.getLogRecordFactory()

    def factory(*args: Any, **kwargs: Any) -> logging.LogRecord:
        record = previous(*args, **kwargs)
        record.otelTraceID, record.otelSpanID, record.otelTraceSampled = "f" * 32, "e" * 16, True
        return record

    logging.setLogRecordFactory(factory)
    try:
        with tracer.start_as_current_span("factory"):
            logging.getLogger("ripresa.worker").info("factory")
    finally:
        logging.setLogRecordFactory(previous)

    # OpenTelemetry's own logging instrumentation: its record factory sets the otel* fields (the SDK's
    # filter keeps them) and otelServiceName (which the filter never sets: the factory ran); logging
    # raises KeyError if the SDK passed an otel* name as extra.
    instrumentor = LoggingInstrumentor()
    # inject_trace_context: the otel* fields without basicConfig's format; no LoggingHandler of its own
    # (enable_log_auto_instrumentation), which would ship the records to a logger provider.
    instrumentor.instrument(inject_trace_context=True, enable_log_auto_instrumentation=False)
    try:
        with tracer.start_as_current_span("instrumented") as span:
            logging.getLogger("ripresa.client").info("instrumented")
            out["instrumented_span"] = ids(span)

        app = ripresa.App(os.environ["RIPRESA_DSN"])

        @app.task("otel_logged", queue=QUEUE)
        async def logged(ctx: ripresa.Context, p: dict[str, Any]) -> dict[str, Any]:
            return {}

        worker = app.worker(queues=[QUEUE], poll_interval=0.1, lease=10)
        running = asyncio.ensure_future(worker.run())
        try:
            ref = await logged.enqueue({})
            await ref.result(timeout=60)
        finally:
            worker.stop()
            await running
            await app.close()
    finally:
        instrumentor.uninstrument()
    out.update({"worker_id": str(worker.worker_id), "task_id": str(ref.task_id), "records": records})

    ripresa.enable_logging(json=True)
    with tracer.start_as_current_span("json") as span:
        logging.getLogger("ripresa.client").warning("as JSON")
        out["json_span"] = ids(span)
    return out


if __name__ == "__main__":
    print(json.dumps(asyncio.run(main()), default=str), flush=True)
