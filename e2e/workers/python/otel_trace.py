"""OpenTelemetry in the Python SDK (docs/design/observability.md, 2.6 and 2.9; otel.e2e.ts). Every
mode but noext installs the tests' SDK (otel_export.py): spans to $SPANS, metrics in memory.

otel_trace.py enqueue TASK QUEUE SECRET   enqueues TASK {"secret": SECRET} on QUEUE inside a span of the
                                          producer's own ("producer"): prints {"task_id", "trace_id",
                                          "span_id"} (the producer span's)
otel_trace.py work QUEUE[,QUEUE...]       a worker until SIGTERM ($DEBUG_VALUES=1: debug_values)
otel_trace.py headers QUEUE               S3's near-limit headers, each case enqueued on QUEUE: prints
                                          {"cases": {case: task id or the refusal}, "warnings",
                                          "dropped" (the counter's points), "sizes"}
otel_trace.py noext QUEUE                 with OpenTelemetry's import blocked before ripresa's: one task
                                          enqueued and run in-process; prints {"enabled", "tries"
                                          (blocked imports at ripresa's import, then after the run),
                                          "loaded" (opentelemetry modules), "result"}

RIPRESA_DSN names the database.
"""

from __future__ import annotations

import asyncio
import importlib.abc
import json
import logging
import os
import sys
from typing import Any

MODE = sys.argv[1]
ARGS = sys.argv[2:]
DSN = os.environ["RIPRESA_DSN"]


class _Blocked(importlib.abc.MetaPathFinder):
    """OpenTelemetry absent: every import of it fails, and is counted."""

    tries = 0

    def find_spec(self, name: str, path: Any, target: Any = None) -> Any:
        if name == "opentelemetry" or name.startswith("opentelemetry."):
            _Blocked.tries += 1
            raise ModuleNotFoundError(f"No module named {name!r} (blocked by the test)", name=name)
        return None


if MODE == "noext":
    sys.meta_path.insert(0, _Blocked())
    for loaded in [m for m in sys.modules if m == "opentelemetry" or m.startswith("opentelemetry.")]:
        del sys.modules[loaded]
else:
    sys.path.insert(0, os.path.dirname(__file__))
    import otel_export

    otel_export.install()

import psycopg
import pydantic
import ripresa
from ripresa import Context, RetryPolicy

AT_IMPORT = _Blocked.tries
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
app = ripresa.App(DSN)


# -- one connected trace ---------------------------------------------------------------------------


async def _record(conn: Any, secret: str) -> dict[str, str]:
    await conn.execute("select 1")
    return {"tx": secret}


@app.task("otel_child", queue="otel_child")
async def otel_child(ctx: Context, p: dict[str, Any]) -> dict[str, str]:
    await ctx.receive("nothing", timeout=0)  # answered at once: TimedOut
    await ctx.send(p["parent"], "note", {"secret": p["secret"]}, name="tell")
    return {"child": p["secret"]}


@app.task("otel_flow", queue="otel", max_attempts=3, retry=RetryPolicy.fixed(0))
async def otel_flow(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    secret = p["secret"]
    a = await ctx.step("a", lambda: {"a": secret})

    def flaky() -> dict[str, str]:
        if ctx.epoch == 1:
            raise RuntimeError(f"the first attempt fails: {secret}")
        return {"flaky": secret}

    f = await ctx.step("flaky", flaky)
    tx = await ctx.transaction("record", lambda conn: _record(conn, secret))
    await ctx.sleep(3600, name="nap")
    child = await ctx.spawn(otel_child, {"secret": secret, "parent": str(ctx.task_id)})
    done = await ctx.wait_all([child], name="children")
    note = await ctx.receive("note", name="inbox")
    first = done.children[0]
    return {"a": a, "flaky": f, "tx": tx, "child": getattr(first, "result", None), "note": note.value}


# -- roots: continue-as-new, an invalid traceparent ------------------------------------------------


@app.task("otel_again", queue="otel_roots")
async def otel_again(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    if p.get("round", 1) == 1:
        await ctx.continue_as_new({"secret": p["secret"], "round": 2})
    return {"round": p["round"]}


async def _plain(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    return {"plain": True}


otel_plain = app.task("otel_plain", queue="otel_roots")(_plain)


# -- no value in a span, whatever fails (B5) -------------------------------------------------------


@app.task("otel_raise", queue="otel_fail", max_attempts=1)
async def otel_raise(ctx: Context, p: dict[str, Any]) -> None:
    raise ValueError(p["secret"])


async def _twice(conn: Any, secret: str) -> None:
    await conn.execute("insert into public.otel_unique (v) values (%s)", (secret,))
    await conn.execute("insert into public.otel_unique (v) values (%s)", (secret,))  # DETAIL quotes it


@app.task("otel_dberror", queue="otel_fail", max_attempts=1)
async def otel_dberror(ctx: Context, p: dict[str, Any]) -> None:
    await ctx.transaction("twice", lambda conn: _twice(conn, p["secret"]))


class Strict(pydantic.BaseModel):
    secret: str

    @pydantic.field_validator("secret")
    @classmethod
    def refuse(cls, value: str) -> str:
        raise ValueError(f"the validator refuses {value}")


@app.task("otel_invalid", queue="otel_fail", max_attempts=1)
async def otel_invalid(ctx: Context, p: Strict) -> None:
    return None


# -- modes -----------------------------------------------------------------------------------------


async def enqueue(task: str, queue: str, secret: str) -> dict[str, Any]:
    from opentelemetry import trace

    tracer = trace.get_tracer("otel-e2e-producer")
    with tracer.start_as_current_span("producer") as span:
        ref = await app.enqueue(app.tasks[task], {"secret": secret}, queue=queue)
        ctx = span.get_span_context()
    return {
        "task_id": str(ref.task_id),
        "trace_id": format(ctx.trace_id, "032x"),
        "span_id": format(ctx.span_id, "016x"),
    }


async def work(queues: list[str]) -> dict[str, Any]:
    worker = app.worker(
        queues=queues, poll_interval=0.1, lease=10, concurrency=4, debug_values=os.environ.get("DEBUG_VALUES") == "1"
    )
    await worker.run()
    import otel_export

    return {"stopped": True, "metrics": otel_export.metric_points()}


async def headers(queue: str) -> dict[str, Any]:
    """S3: the trace context never fails an enqueue and is never cut. The producer's span carries a
    tracestate of 200 bytes; fillers make the caller's headers leave room for both W3C headers
    (exactly), for traceparent only, or for neither."""
    from opentelemetry import trace
    from opentelemetry.trace import NonRecordingSpan, SpanContext, TraceFlags, TraceState
    from ripresa._profile import MAX_HEADERS_BYTES, json_size

    import otel_export

    warnings: list[str] = []

    class Collect(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            if record.levelno >= logging.WARNING:
                warnings.append(record.getMessage())

    logging.getLogger("ripresa.client").addHandler(Collect())
    tracer = trace.get_tracer("otel-e2e-producer")
    upstream = SpanContext(
        0x0AF7651916CD43DD8448EB211C80319C, 0xB7AD6B7169203331, is_remote=True,
        trace_flags=TraceFlags(TraceFlags.SAMPLED), trace_state=TraceState([("vendor", "v" * 193)]),
    )  # fmt: skip
    parent = trace.set_span_in_context(NonRecordingSpan(upstream))
    parent_value = "00-" + "0" * 32 + "-" + "0" * 16 + "-01"  # any traceparent's length
    state_value = "vendor=" + "v" * 193

    def filler(total: int, extra: dict[str, str]) -> dict[str, str]:
        """Caller headers {"x-fill": ...} whose JSON text with ``extra`` is ``total`` bytes."""
        base = json_size({"x-fill": "", **extra})
        return {"x-fill": "f" * (total - base)}

    both = {"traceparent": parent_value, "tracestate": state_value}
    cases: dict[str, dict[str, str] | None] = {
        "both": filler(MAX_HEADERS_BYTES, both),  # the limit exactly, with both
        "parent_only": filler(MAX_HEADERS_BYTES, {"traceparent": parent_value}),  # one byte short of both
        "neither": filler(MAX_HEADERS_BYTES + 1, {"traceparent": parent_value}),
        "own_parent": {"traceparent": "00-11111111111111111111111111111111-2222222222222222-01", "x-mine": "kept"},
        "none": None,
    }
    out: dict[str, Any] = {}
    sizes = {case: json_size(given) if given else 0 for case, given in cases.items()}
    with tracer.start_as_current_span("producer", context=parent):
        for case, given in cases.items():
            options: dict[str, Any] = {"queue": queue}
            if given:
                options["headers"] = given
            ref = await app.enqueue(otel_plain, {}, **options)
            out[case] = str(ref.task_id)
        try:
            await app.enqueue(otel_plain, {}, queue=queue, headers=filler(MAX_HEADERS_BYTES + 1, {}))
            out["over"] = "accepted"
        except ripresa.ValueProfileError as exc:
            out["over"] = {"field": exc.field}
        batch = [otel_plain.item({}, queue=queue), otel_plain.item({}, queue=queue + "_other")]
        out["batch"] = [str(r.task_id) for r in await app.enqueue_many(batch)]
    # No current span: the send span is a root of its own, and its context is carried. With the API's
    # no-op tracer (no SDK) the current context is invalid there, and nothing is.
    out["outside"] = str((await app.enqueue(otel_plain, {}, queue=queue)).task_id)
    noop = ripresa.App(DSN, tracer_provider=trace.NoOpTracerProvider())
    try:
        plain = noop.task("otel_plain", queue=queue)(_plain)
        out["noop"] = str((await plain.enqueue({})).task_id)
    finally:
        await noop.close()
    return {"cases": out, "warnings": warnings, "dropped": otel_export.metric_points().get("ripresa.client.trace_context.dropped", []), "sizes": sizes}  # fmt: skip


async def noext(queue: str) -> dict[str, Any]:
    worker = app.worker(queues=[queue], poll_interval=0.1, lease=10)
    running = asyncio.ensure_future(worker.run())
    ref = await app.enqueue(otel_plain, {}, queue=queue)
    result = await ref.result(timeout=60)
    worker.stop()
    await running
    from ripresa import _otel

    loaded = sorted(m for m in sys.modules if m == "opentelemetry" or m.startswith("opentelemetry."))
    return {"enabled": _otel.ENABLED, "tries": [AT_IMPORT, _Blocked.tries], "loaded": loaded, "result": result}


async def main() -> dict[str, Any]:
    try:
        if MODE == "enqueue":
            return await enqueue(ARGS[0], ARGS[1], ARGS[2])
        if MODE == "work":
            return await work(ARGS[0].split(","))
        if MODE == "headers":
            return await headers(ARGS[0])
        if MODE == "noext":
            return await noext(ARGS[0])
        raise SystemExit(f"unknown mode {MODE}")
    finally:
        await app.close()


if __name__ == "__main__":
    print(json.dumps(asyncio.run(main()), default=str), flush=True)
    _ = psycopg  # the transactional steps' connections are psycopg's
