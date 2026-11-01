"""A workload whose every value carries a secret marker, for E20's encryption hook (encryption.e2e.ts)
and its canary test (canary.e2e.ts): Python round 13, Part 3 items 5 and 6.

secret_values.py KEYS CURRENT enqueue QUEUE TASK MARKER  enqueues TASK on QUEUE with {"secret": MARKER}
                                                          (enc_flow: and sends it a "hello" message);
                                                          prints {"task_id"}
secret_values.py KEYS CURRENT send TASK_ID TOPIC MARKER  sends {"secret": MARKER} on TOPIC
secret_values.py KEYS CURRENT result TASK_ID             prints {"value"} from app.result, or {"error", "message"}
secret_values.py KEYS CURRENT declare MARKER             declares enc_every (hourly, {"secret": MARKER}) and
                                                          reconciles; prints {"statuses"}
secret_values.py KEYS CURRENT migrate                    app.migrate(): prints {"ran", "statuses", "schema_version"}
secret_values.py KEYS CURRENT big SIZE                   enqueues enc_simple with a SIZE-character secret: prints
                                                          {"task_id"}, or the ValueProfileError's field and message
secret_values.py KEYS CURRENT sizes QUEUE TASK=SIZE ...   enqueues each TASK with {"size": SIZE} on QUEUE, awaits
                                                          each result: prints {"results": {"TASK=SIZE": value, or
                                                          {"failed": {"type", "message"}}}}
secret_values.py KEYS CURRENT work QUEUE                 a worker on QUEUE until SIGTERM. With $MARKER it also
                                                          declares enc_every, every second; with HEALTH=1 it
                                                          serves health and prints each body it reads there

KEYS is "-" for an application without encryption, else id=seed pairs ("k1=a,k2=b"), each key the
SHA-256 of its seed, and CURRENT the current key id. READ_PLAINTEXT=1: App(read_plaintext=True).
LOG_LEVEL=DEBUG logs every logger from DEBUG up (debug_values stays off). RIPRESA_DSN names the
database, FX_URL the ledger; no effect recorded there carries a value.

The workload, enc_flow: a step and a transactional step (replayed after its first attempt fails), a
sleep, a child (enc_child) that sends its parent a message, the producer's message, and a result
holding all of them. enc_again continues as new; enc_wait waits for "go" between two steps;
enc_simple returns its payload; enc_tick runs enc_every's occurrences. enc_big and enc_big_sync run
a step and a transactional step returning SIZE characters, each stored or refused, then a step;
enc_big_result returns SIZE characters.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import sys
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from typing import Any

import ripresa
from ripresa import Context, RetryPolicy
from ripresa.encryption import AesGcmSiv

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "support"))
import fx as ledger

KEYS, CURRENT, MODE = sys.argv[1], sys.argv[2], sys.argv[3]
ARGS = sys.argv[4:]
DSN = os.environ["RIPRESA_DSN"]
FX_URL = os.environ.get("FX_URL") or DSN


def encryption() -> AesGcmSiv | None:
    if KEYS == "-":
        return None
    pairs = dict(item.split("=", 1) for item in KEYS.split(","))
    return AesGcmSiv({kid: hashlib.sha256(seed.encode()).digest() for kid, seed in pairs.items()}, current=CURRENT)


app = ripresa.App(DSN, owner="secrets", encryption=encryption(), read_plaintext=os.environ.get("READ_PLAINTEXT") == "1")
if os.environ.get("LOG_LEVEL") == "DEBUG":
    logging.basicConfig(level=logging.DEBUG, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
else:
    ripresa.enable_logging()


def effect(ctx: Context, what: str) -> None:
    ledger.record(FX_URL, f"{ctx.task_id}/{what}", task_id=str(ctx.task_id), attempt=ctx.epoch)


async def _tx(conn: Any, secret: str) -> dict[str, str]:
    await conn.execute("select 1")  # writes nothing: the value is the step's checkpoint alone
    return {"tx": secret}


@app.task("enc_child", queue="enc")
async def enc_child(ctx: Context, p: dict[str, Any]) -> dict[str, str]:
    await ctx.send(p["parent"], "note", {"secret": p["secret"], "from": "child"})
    return {"child": p["secret"]}


@app.task("enc_flow", queue="enc", max_attempts=3, retry=RetryPolicy.fixed(0))
async def enc_flow(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    secret = p["secret"]
    effect(ctx, "run")
    step = await ctx.step("remember", lambda: {"step": secret})
    tx = await ctx.transaction("record", lambda conn: _tx(conn, secret))
    if ctx.epoch == 1:
        raise RuntimeError("the first attempt fails, and the task is retried")
    await ctx.sleep(0.2)
    child = await ctx.spawn(enc_child, {"secret": secret, "parent": str(ctx.task_id)})
    done = await ctx.wait_all([child])
    note = await ctx.receive("note")
    hello = await ctx.receive("hello")
    first = done.children[0]
    return {
        "secret": secret,
        "step": step,
        "tx": tx,
        "child": first.result if isinstance(first, ripresa.ChildSucceeded) else first.state,
        "note": note.value,
        "hello": hello.value,
    }


@app.task("enc_again", queue="enc")
async def enc_again(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    if p.get("round", 1) == 1:
        await ctx.continue_as_new({"secret": p["secret"], "round": 2})
    return {"again": p["secret"], "round": p["round"]}


@app.task("enc_wait", queue="enc")
async def enc_wait(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    effect(ctx, "run")
    before = await ctx.step("before", lambda: {"before": p["secret"]})
    go = await ctx.receive("go")
    after = await ctx.step("after", lambda: {"after": p["secret"]})
    return {"before": before, "go": go.value, "after": after}


@app.task("enc_simple", queue="enc")
async def enc_simple(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    effect(ctx, "run")
    return {"simple": p["secret"]}


def _refused(exc: ripresa.ValueProfileError) -> dict[str, str]:
    return {"field": exc.field, "message": str(exc)}


async def _big_tx(conn: Any, size: int) -> str:
    await conn.execute("select 1")
    return "x" * size


@app.task("enc_big", queue="enc", max_attempts=1)
async def enc_big(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    try:
        out["step"] = {"stored": len(await ctx.step("big", lambda: "x" * p["size"]))}
    except ripresa.ValueProfileError as exc:
        out["step"] = _refused(exc)
    try:
        out["transaction"] = {"stored": len(await ctx.transaction("big", lambda conn: _big_tx(conn, p["size"])))}
    except ripresa.ValueProfileError as exc:
        out["transaction"] = _refused(exc)
    out["after"] = await ctx.step("after", lambda: "goes on")  # a refusal leaves the attempt able to go on
    return out


@app.task("enc_big_sync", queue="enc", max_attempts=1)
def enc_big_sync(ctx: ripresa.SyncContext, p: dict[str, Any]) -> dict[str, Any]:
    def big_tx(conn: Any) -> str:
        conn.execute("select 1")
        return "x" * p["size"]

    out: dict[str, Any] = {}
    try:
        out["step"] = {"stored": len(ctx.step("big", lambda: "x" * p["size"]))}
    except ripresa.ValueProfileError as exc:
        out["step"] = _refused(exc)
    try:
        out["transaction"] = {"stored": len(ctx.transaction("big", big_tx))}
    except ripresa.ValueProfileError as exc:
        out["transaction"] = _refused(exc)
    out["after"] = ctx.step("after", lambda: "goes on")
    return out


@app.task("enc_big_result", queue="enc", max_attempts=2, retry=RetryPolicy.fixed(0))
async def enc_big_result(ctx: Context, p: dict[str, Any]) -> str:
    return "x" * p["size"]


@app.task("enc_tick", queue="enc")
async def enc_tick(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    effect(ctx, "tick")
    return {"tick": p["secret"]}


async def health(worker: ripresa.Worker, running: asyncio.Future[None]) -> None:
    """Reads the worker's health endpoints until it stops, and prints every body."""
    while not running.done():
        if worker.health_address is not None:
            host, port = worker.health_address
            for path in ("/livez", "/readyz"):
                body = await asyncio.to_thread(_get, f"http://{host}:{port}{path}")
                print(f"health: {path} {body}", flush=True)
        await asyncio.sleep(0.2)


def _get(url: str) -> str:
    try:
        with urllib.request.urlopen(url, timeout=2) as response:  # the worker's own endpoint
            return response.read().decode()
    except urllib.error.HTTPError as exc:  # 503: still a body
        return exc.read().decode()
    except OSError as exc:
        return f"<{type(exc).__name__}>"


async def main() -> dict[str, Any]:
    try:
        if MODE == "enqueue":
            queue, task, marker = ARGS
            ref = await app.enqueue(app.tasks[task], {"secret": marker}, queue=queue)
            if task == "enc_flow":
                await app.send(ref.task_id, "hello", {"secret": marker, "from": "producer"})
            return {"task_id": str(ref.task_id)}
        if MODE == "send":
            task_id, topic, marker = ARGS
            return {"delivery": (await app.send(uuid.UUID(task_id), topic, {"secret": marker})).delivery}
        if MODE == "result":
            try:
                return {"value": await app.result(ARGS[0], timeout=60)}
            except ripresa.CodecError as exc:
                return {"error": type(exc).__name__, "message": str(exc)}
        if MODE == "big":
            try:
                ref = await app.enqueue(enc_simple, {"secret": "x" * int(ARGS[0])}, queue="enc_big")
            except ripresa.ValueProfileError as exc:
                return {"error": "ValueProfileError", "field": exc.field, "message": str(exc)}
            return {"task_id": str(ref.task_id)}
        if MODE == "sizes":
            refs = {item: await app.enqueue(app.tasks[item.split("=")[0]], {"size": int(item.split("=")[1])}, queue=ARGS[0]) for item in ARGS[1:]}  # fmt: skip
            results: dict[str, Any] = {}
            for item, ref in refs.items():
                try:
                    results[item] = await app.result(ref.task_id, timeout=60)
                except ripresa.TaskFailed as exc:
                    results[item] = {"failed": {"type": exc.error.get("type"), "message": exc.error.get("message")}}
            return {"results": results}
        if MODE == "migrate":
            done = await app.migrate()
            statuses = {str(m.version): m.status for m in done.migrations}
            return {"ran": len(done.ran), "statuses": statuses, "schema_version": done.schema_version}
        if MODE == "declare":
            enc_tick.schedule("enc_every", every=3600, payload={"secret": ARGS[0]})
            return {"statuses": {r.name: r.status for r in await app.reconcile_schedules()}}
        if os.environ.get("MARKER"):
            enc_tick.schedule("enc_every", every=1, payload={"secret": os.environ["MARKER"]}, overlap="allow")
        worker = app.worker(
            queues=[ARGS[0]], poll_interval=0.1, lease=10, concurrency=8,
            health_port=0 if os.environ.get("HEALTH") == "1" else None,
        )  # fmt: skip
        running = asyncio.ensure_future(worker.run())
        reading = asyncio.ensure_future(health(worker, running))
        await running
        await reading
        return {"stopped": True}
    finally:
        await app.close()


if __name__ == "__main__":
    print(json.dumps(asyncio.run(main()), default=str), flush=True)
