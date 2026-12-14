"""OpenTelemetry in the SDK (.ael/telemetry.k): spans and metrics through
``opentelemetry-api`` only, the optional extra ``ripresa[otel]``.

Without the package nothing changes: ``ENABLED``, set once at import, is False, and no code path
imports or calls OpenTelemetry (every helper here checks it, and ``Telemetry`` then holds no tracer).
With the package and no SDK configured, the API's tracer and meter are no-ops; attributes are
computed only when a span records (``Span.recording``).

No values, ever (round 1's B5): no payload, header value, result, checkpoint, message body, error
message or traceback reaches a span name, attribute, event, link or status. A failure sets the
status to error with no description, ``error.type`` (the exception class's qualified name) and, for
Ripresa's own errors, ``ripresa.error.code``, plus one ``exception`` event with ``exception.type``
alone. Spans start with OpenTelemetry's automatic exception recording off, which would attach the
message and the stack trace; ``record_exception`` is never called.

Trace context crosses processes in the task's headers, W3C's ``traceparent`` and ``tracestate``,
written and read with W3C's own propagator (never the global one, never ``baggage``). It never fails
an enqueue and is never cut (round 1's S3): over the engine's 16,384 bytes, ``tracestate`` is dropped
whole, then ``traceparent``, with a warning on ``ripresa.client`` and a count in
``ripresa.client.trace_context.dropped``; the caller's own headers are never touched.
"""

from __future__ import annotations

import contextlib
import contextvars
import functools
import logging
import re
import time
from collections.abc import Callable, Generator, Iterator, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, cast

import psycopg

from ._conn import SDK_VERSION, log
from ._errors import (
    NONDETERMINISM,
    SDK_ERROR_TYPES,
    UNDECODABLE_CHECKPOINT,
    Abandoned,
    Cancelled,
    LeaseLost,
    Nondeterminism,
    Quarantined,
    StepError,
    Suspended,
    WorkerStopping,
)
from ._profile import MAX_HEADERS_BYTES, json_size

if TYPE_CHECKING:  # the type checkers run with the dev group, which has the API
    from opentelemetry import context as otel_context
    from opentelemetry import metrics as otel_metrics
    from opentelemetry import trace as otel_trace
    from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

    _found = True
else:
    try:  # the one place OpenTelemetry is imported; ENABLED says whether it was
        from opentelemetry import context as otel_context
        from opentelemetry import metrics as otel_metrics
        from opentelemetry import trace as otel_trace
        from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

        _found = True
    except ImportError:  # the extra is absent
        _found = False
ENABLED: Final[bool] = _found

SEMCONV_VERSION = "1.45.0"
"""The semantic-conventions release Ripresa follows (.ael/telemetry.k, config.python::tracing): every ``messaging.*``
name used here, ``error.type`` and ``exception.type`` checked against its published registry
(model/messaging/registry.yaml, model/error/registry.yaml and model/exceptions/registry.yaml at tag
v1.45.0, 2026-11-02). The messaging conventions are at "development" status there, hence the pin."""
SCHEMA_URL = f"https://opentelemetry.io/schemas/{SEMCONV_VERSION}"
SCOPE = "ripresa"
"""The instrumentation scope of every tracer and meter: the package's name."""
TRACEPARENT = "traceparent"
TRACESTATE = "tracestate"
DROPPED = "ripresa.client.trace_context.dropped"

BUCKETS = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300, 900, 3600]
"""The engine's histogram boundaries in seconds, fixed for 1.x (.ael/catalog.k, histogram_ms): the SDK's histograms advise them."""

Value = str | bool | int | float
Attrs = Mapping[str, Value]
clog = log.getChild("client")


class Span:
    """A span Ripresa started (or the current one), or none: attributes are set only while it
    records, so a sampled-out or no-op span costs a check."""

    __slots__ = ("_span",)

    def __init__(self, span: Any) -> None:
        self._span = span

    @property
    def recording(self) -> bool:
        return self._span is not None and bool(self._span.is_recording())

    def set(self, key: str, value: Value | None) -> None:
        if value is not None and self.recording:
            self._span.set_attribute(key, value)

    def update(self, attributes: Callable[[], Attrs]) -> None:
        if self.recording:
            self._span.set_attributes(attributes())

    def failed(self, exc: BaseException, code: str | None = None) -> None:
        """Marks the span failed by ``exc``: its type and Ripresa's code, never its message."""
        if self._span is None or not ENABLED:
            return
        self._span.set_status(otel_trace.StatusCode.ERROR)  # no description: it could hold a value
        if self.recording:
            kind = error_type(exc)
            self._span.set_attribute("error.type", kind)
            code = code if code is not None else error_code(exc)
            if code is not None:
                self._span.set_attribute("ripresa.error.code", code)
            self._span.add_event("exception", {"exception.type": kind})


NOSPAN = Span(None)


def error_type(exc: BaseException) -> str:
    """``error.type``: the exception class's qualified name (never its message)."""
    return type(exc).__qualname__


def error_code(exc: BaseException) -> str | None:
    """``ripresa.error.code`` for Ripresa's own errors, and a database error's SQLSTATE; None else."""
    if isinstance(exc, LeaseLost):
        return "lease_lost"
    if isinstance(exc, Nondeterminism):
        return NONDETERMINISM
    if isinstance(exc, Quarantined):
        return UNDECODABLE_CHECKPOINT
    for cls, code in SDK_ERROR_TYPES.items():
        if isinstance(exc, cls):
            return code
    if isinstance(exc, (psycopg.Error, StepError)):
        sqlstate = exc.sqlstate
        return sqlstate if isinstance(sqlstate, str) else None
    return None


def _ignored(exc: BaseException) -> bool:
    """Control flow that isn't a failure: a suspension (a sleep, a wait, continue-as-new), a
    cancellation, a worker's release, a piece of an ending attempt aborted, asyncio's cancellation. A
    lost lease and a quarantine are failures."""
    if isinstance(exc, (Suspended, Cancelled, WorkerStopping, Abandoned)):
        return True
    if isinstance(exc, (LeaseLost, Quarantined)):
        return False
    return not isinstance(exc, Exception)


def current() -> Span:
    """The current span, to annotate from inside one Ripresa started; ``NOSPAN`` without the package."""
    if not ENABLED:
        return NOSPAN
    return Span(otel_trace.get_current_span())


class Telemetry:
    """The tracer and the meter of an App or a worker: the given providers', else the global ones
    (proxies until the application sets them). Nothing without the package."""

    def __init__(self, tracer_provider: Any = None, meter_provider: Any = None) -> None:
        self.tracer: Any = None
        self.meter: Any = None
        self.dropped: Any = None
        if not ENABLED:
            return
        self.tracer = otel_trace.get_tracer(SCOPE, SDK_VERSION, tracer_provider, schema_url=SCHEMA_URL)
        self.meter = otel_metrics.get_meter(SCOPE, SDK_VERSION, meter_provider, schema_url=SCHEMA_URL)
        meter = self.meter
        self.dropped = meter.create_counter(
            DROPPED, unit="{header}", description="Trace context headers left out of an enqueue to fit its limit"
        )
        # SDK metrics, with the engine's bucket boundaries as the API's advice (.ael/catalog.k, histogram_ms).
        self.operation = meter.create_histogram(
            "ripresa.client.operation.duration", unit="s", description="Engine calls, as the client times them",
            explicit_bucket_boundaries_advisory=BUCKETS,
        )  # fmt: skip
        self.step = meter.create_histogram(
            "ripresa.step.duration", unit="s", description="Durable calls of attempts, replays included",
            explicit_bucket_boundaries_advisory=BUCKETS,
        )  # fmt: skip
        self.tick = meter.create_histogram(
            "ripresa.tick.duration", unit="s", description="A worker's ticks",
            explicit_bucket_boundaries_advisory=BUCKETS,
        )  # fmt: skip
        self.slots_used = meter.create_up_down_counter(
            "ripresa.worker.slots.used", unit="{slot}", description="Slots running an attempt"
        )
        self.slots_limit = meter.create_gauge(
            "ripresa.worker.slots.limit", unit="{slot}", description="A worker's slots"
        )

    def worker_started(self, limit: int, ready: Callable[[], bool], worker_id: str) -> None:
        """A worker's ``ripresa.worker.slots.limit``, and its ``ripresa.worker.ready``: 1 while its
        ``health().ready``, read at each collection."""
        if self.meter is None or not ENABLED:
            return
        attributes = {"ripresa.worker.id": worker_id}
        self.slots_limit.set(limit, attributes)

        def observe(_: Any) -> Iterator[Any]:
            try:
                value = 1 if ready() else 0
            except Exception:  # noqa: BLE001 - a collection never fails for it
                return
            yield otel_metrics.Observation(value, attributes)

        self.meter.create_observable_gauge(
            "ripresa.worker.ready", callbacks=[observe], unit="1", description="1 while the worker is ready"
        )

    def timed(self, instrument: str, seconds: float, attributes: Attrs) -> None:
        """Records ``seconds`` on a histogram of this telemetry's (``operation``, ``step``, ``tick``)."""
        if self.meter is not None:
            getattr(self, instrument).record(seconds, attributes)

    @contextlib.contextmanager
    def span(
        self,
        name: str,
        kind: str,
        attributes: Callable[[], Attrs],
        *,
        parent: Any = None,
        root: bool = False,
        links: Sequence[Any] = (),
    ) -> Generator[Span]:
        """A span, current while the block runs and ended when it leaves. ``kind``: ``producer``,
        ``consumer`` or ``internal``. ``parent``: a context (``attempt_parent``'s) instead of the
        current one; ``root``: none. An exception leaving the block marks it failed (``Span.failed``),
        unless it is control flow."""
        if self.tracer is None or not ENABLED:
            yield NOSPAN
            return
        context = otel_context.Context() if root else parent
        with self.tracer.start_as_current_span(
            name,
            context=context,
            kind=_kind(kind),
            links=list(links) or None,
            record_exception=False,
            set_status_on_exception=False,
        ) as raw:
            handle = Span(raw)
            handle.update(attributes)
            try:
                yield handle
            except BaseException as exc:
                if not _ignored(exc):
                    handle.failed(exc)
                raise

    def attempt_parent(self, headers: object, run: int) -> tuple[Any, bool, list[Any]]:
        """An attempt's parent, from its task's ``traceparent`` and ``tracestate`` read with W3C's
        propagator: ``(context, root, links)``. Without a valid one, a root. A run after
        ``continue_as_new`` is a root too, linked to that context, so one long-lived workflow doesn't
        grow one endless trace."""
        if self.tracer is None or not ENABLED or not isinstance(headers, dict):
            return None, True, []
        carrier: dict[str, str] = {}
        for key in (TRACEPARENT, TRACESTATE):
            value = cast("dict[str, object]", headers).get(key)
            if isinstance(value, str):
                carrier[key] = value
        if TRACEPARENT not in carrier:
            return None, True, []
        extracted = TraceContextTextMapPropagator().extract(carrier)
        found = otel_trace.get_current_span(extracted).get_span_context()
        if not found.is_valid:  # an invalid traceparent is ignored
            return None, True, []
        if run > 1:
            return None, True, [otel_trace.Link(found)]
        return extracted, False, []

    def inject(self, headers: Mapping[str, str] | None, queue: str, task: str) -> dict[str, str] | None:
        """The headers to enqueue with: the caller's, plus ``traceparent`` and ``tracestate`` from the
        current context unless the caller set either (then the caller's are kept, as given). Dropped
        whole, ``tracestate`` first, when they would take the headers over the engine's limit,
        measured as the engine does (the JSON text of the headers object); the caller's are never
        touched, and headers over the limit on their own are left for the engine to refuse. None
        when there are none."""
        given = dict(headers) if headers else {}
        if self.tracer is None or not ENABLED or TRACEPARENT in given or TRACESTATE in given:
            return given or None
        carrier: dict[str, str] = {}
        TraceContextTextMapPropagator().inject(carrier)
        if TRACEPARENT not in carrier:  # no valid current context: nothing to carry
            return given or None
        own = json_size(given) if given else 0
        if own > MAX_HEADERS_BYTES:
            return given
        merged = {**given, **carrier}
        full = json_size(merged)
        dropped: list[str] = []
        for header in (TRACESTATE, TRACEPARENT):
            if json_size(merged) <= MAX_HEADERS_BYTES:
                break
            if header in merged:
                del merged[header]
                dropped.append(header)
        if dropped:
            clog.warning(
                "task %r on queue %r: its trace context doesn't fit its headers (%d bytes given, %d with the"
                " trace context, at most %d): dropped %s",
                task, queue, own, full, MAX_HEADERS_BYTES, " and ".join(dropped),
            )  # fmt: skip
            for header in dropped:
                self.dropped.add(1, {"ripresa.header": header})
        return merged or None


def _kind(kind: str) -> Any:
    return {
        "producer": otel_trace.SpanKind.PRODUCER,
        "consumer": otel_trace.SpanKind.CONSUMER,
    }.get(kind, otel_trace.SpanKind.INTERNAL)


def task_attrs(queue: str | None, task: str | None, version: int | None, task_id: object = None) -> dict[str, Value]:
    """The attributes every span carries: the system, the queue, and the task's id, name and version
    (each left out when unknown or, for a batch, not shared by every task)."""
    out: dict[str, Value] = {"messaging.system": "ripresa"}
    if queue is not None:
        out["messaging.destination.name"] = queue
    if task_id is not None:
        out["ripresa.task.id"] = str(task_id)
    if task is not None:
        out["ripresa.task.name"] = task
    if version is not None:
        out["ripresa.task.version"] = version
    return out


def send_attrs(items: Sequence[tuple[str, str, int]]) -> dict[str, Value]:
    """A ``send`` span's attributes for an enqueue of ``(queue, task, version)`` items: the values
    every item shares, and the batch's size when it holds more than one."""
    queues = {q for q, _, _ in items}
    tasks = {t for _, t, _ in items}
    versions = {v for _, _, v in items}
    out = task_attrs(
        next(iter(queues)) if len(queues) == 1 else None,
        next(iter(tasks)) if len(tasks) == 1 else None,
        next(iter(versions)) if len(versions) == 1 else None,
    )
    out["messaging.operation.type"] = "send"
    out["messaging.operation.name"] = "send"
    if len(items) > 1:
        out["messaging.batch.message_count"] = len(items)
    return out


def send_name(items: Sequence[tuple[str, str, int]]) -> str:
    """``send {queue}`` when every item shares one queue, else ``send``."""
    queues = {q for q, _, _ in items}
    return f"send {next(iter(queues))}" if len(queues) == 1 else "send"


def sent(span: Span, rows: Sequence[Mapping[str, Any]]) -> None:
    """What an enqueue did, on its ``send`` span: one task's id and outcome, or a batch's counts
    (never a batch's ids: each is on its own attempts' spans)."""
    if not span.recording:
        return
    if len(rows) == 1:
        span.set("messaging.message.id", str(rows[0].get("task_id")))
        span.set("ripresa.task.id", str(rows[0].get("task_id")))
        span.set("ripresa.enqueue.outcome", "created" if rows[0].get("created") else "exists")
        return
    created = sum(1 for row in rows if row.get("created"))
    span.set("ripresa.enqueue.created", created)
    span.set("ripresa.enqueue.existing", len(rows) - created)


_CALLED = re.compile(r"ripresa_v1\.(\w+)\(")


@functools.lru_cache(maxsize=128)
def operation(sql: str) -> str:
    """``ripresa.operation`` for an engine call's statement: the ``ripresa_v1`` function it calls
    (``enqueue_many`` is ``enqueue``)."""
    found = _CALLED.search(sql)
    name = found.group(1) if found else "other"
    return "enqueue" if name == "enqueue_many" else name


@contextlib.contextmanager
def timing(telemetry: Telemetry, sql: object) -> Generator[None]:
    """Times an engine call into ``ripresa.client.operation.duration``, with ``error.type`` when it
    fails."""
    if telemetry.meter is None:
        yield
        return
    started = time.monotonic()
    attributes: dict[str, Value] = {"ripresa.operation": operation(str(sql))}
    try:
        yield
    except Exception as exc:
        attributes["error.type"] = error_type(exc)
        raise
    finally:
        telemetry.timed("operation", time.monotonic() - started, attributes)


WORKER_ID: contextvars.ContextVar[str | None] = contextvars.ContextVar("ripresa_worker_id", default=None)
"""The worker whose code runs in this context (``Worker.run`` sets it): its records' ``ripresa_worker_id``."""
LOGGERS = ("ripresa", "ripresa.worker", "ripresa.client", "ripresa.listener", "ripresa.migrate")
"""Every logger the SDK emits on: each gets the ``Correlate`` filter, since ``logging`` runs a logger's
filters only for records created on it, never for those propagated from its children."""


def trace_ids() -> tuple[str, str, bool]:
    """The current span context's trace and span ids in hex and its sampled flag, as OpenTelemetry's
    logging instrumentation writes them; ``("0", "0", False)`` without a valid one. A valid context
    that isn't recording (sampled out, or a remote parent's) still gives its ids."""
    if ENABLED:
        found = otel_trace.get_current_span().get_span_context()
        if found.is_valid:
            return format(found.trace_id, "032x"), format(found.span_id, "016x"), bool(found.trace_flags.sampled)
    return "0", "0", False


class Correlate(logging.Filter):
    """Sets ``otelTraceID``, ``otelSpanID`` and ``otelTraceSampled``, and the worker's
    ``ripresa_worker_id``, on each record that lacks them: values OpenTelemetry's own record factory
    set are kept. Never through ``extra``, which raises ``KeyError`` for a name a factory has set."""

    def filter(self, record: logging.LogRecord) -> bool:
        if not all(hasattr(record, key) for key in ("otelTraceID", "otelSpanID", "otelTraceSampled")):
            trace_id, span_id, sampled = trace_ids()
            for key, value in (("otelTraceID", trace_id), ("otelSpanID", span_id), ("otelTraceSampled", sampled)):
                if not hasattr(record, key):
                    setattr(record, key, value)
        if not hasattr(record, "ripresa_worker_id"):
            worker = WORKER_ID.get()
            if worker is not None:
                record.ripresa_worker_id = worker
        return True


CORRELATE = Correlate()
for _name in LOGGERS:
    logging.getLogger(_name).addFilter(CORRELATE)


def op_name(kind: str, name: str, topic: str | None = None) -> str:
    """A durable call's span name, ``{kind} {name}``. A name that is the call's topic (a receive's
    or a durable send's default) stays out of it: a topic can carry business identifiers, so it is an
    attribute (``ripresa.wait.topic``), never a name."""
    return kind if topic is not None and name == topic else f"{kind} {name}"
