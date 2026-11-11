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
secret_values.py KEYS CURRENT cross QUEUE MARKER         PY13-B1: hands app another App's handle, items and
                                                          references (the other App encrypts with key k-other
                                                          when app doesn't, and doesn't when app does), then
                                                          its own, and a Child to the other App's send: prints
                                                          what each call did (see cross)

KEYS is "-" for an application without encryption, else id=seed pairs ("k1=a,k2=b"), each key the
SHA-256 of its seed, and CURRENT the current key id. READ_PLAINTEXT=1: App(read_plaintext=True).
LOG_LEVEL=DEBUG logs every logger from DEBUG up (debug_values stays off). RIPRESA_DSN names the
database, FX_URL the ledger; no effect recorded there carries a value. SPANS=FILE: the tests'
OpenTelemetry SDK (otel_export.py) writes every span the process ends to FILE.

The workload, enc_flow: a step and a transactional step (replayed after its first attempt fails), a
sleep, a child (enc_child) that sends its parent a message, the producer's message, and a result
holding all of them. enc_control writes the SDK's other control records: a race between two steps
and a step with a reconcile function. enc_again continues as new; enc_wait waits for "go" between two steps;
enc_simple returns its payload; enc_tick runs enc_every's occurrences. enc_big and enc_big_sync run
a step and a transactional step returning SIZE characters, each stored or refused, then a step;
enc_big_result returns SIZE characters.
"""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import json
import logging
import os
import sys
import urllib.error
import urllib.request
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

import psycopg
import ripresa
from ripresa import Context, RetryPolicy
from ripresa.encryption import AesGcmSiv

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "support"))
import fx as ledger

if os.environ.get("SPANS"):  # canary.e2e.ts: every span this process ends, one JSON line each
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import otel_export

    otel_export.install()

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


async def _second(secret: str) -> dict[str, str]:
    await asyncio.sleep(0.05)
    return {"second": secret}


@app.task("enc_control", queue="enc")
async def enc_control(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    secret = p["secret"]
    won = await ctx.race(ctx.step("first", lambda: {"first": secret}), ctx.step("second", lambda: _second(secret)))
    charged = await ctx.step("charge", lambda: {"charge": secret}, reconcile=lambda: {"charge": secret})
    return {"race": won, "charge": charged}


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


OTHER: list[ripresa.App] = []  # cross: the App with the other encryption policy


@app.task("enc_cross", queue="enc")
async def enc_cross(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """Spawns a child no worker runs, then sends it a message from the other App's send, and from app's."""
    child = await ctx.spawn(enc_simple, {"secret": p["secret"]}, queue=p["queue"] + "_child")
    out: dict[str, Any] = {"child": str(child.task_id)}
    try:
        out["other"] = (await OTHER[0].send(child, "note", {"secret": p["secret"]})).delivery
    except ripresa.ValueProfileError as exc:
        out["other"] = _refused(exc)
    out["own"] = (await app.send(child, "note", {"secret": p["secret"]})).delivery
    return out


async def _other_simple(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    return p


async def cross(queue: str, marker: str) -> dict[str, Any]:
    """PY13-B1: app enqueues only its own tasks. Another App's handle, items (alone, and in a batch with
    app's own) and references are refused, on both facades and in the caller's transaction, before any
    database call (app's pools are still unopened, the caller's transaction never began); a hand-built
    item too. Then app's own handle and items (the positive control), and an attempt of enc_cross on
    QUEUE_parent, whose Child (on QUEUE_child) the other App's send refuses. No worker runs QUEUE."""
    other = ripresa.App(DSN) if KEYS != "-" else ripresa.App(DSN, encryption=AesGcmSiv({"k-other": hashlib.sha256(b"other").digest()}, current="k-other"))  # fmt: skip
    OTHER.append(other)
    foreign = other.task("enc_simple", queue=queue)(_other_simple)
    payload = {"secret": marker}
    out: dict[str, Any] = {}

    async def call(case: str, make: Callable[[], Any]) -> None:
        try:
            done = make()
            out[case] = "accepted: " + json.dumps(await done if inspect.isawaitable(done) else done, default=str)
        except ripresa.ValueProfileError as exc:
            out[case] = _refused(exc)

    def mixed() -> list[Any]:
        return [enc_simple.item(payload, queue=queue), foreign.item(payload)]

    try:
        await call("enqueue", lambda: app.enqueue(foreign, payload))
        await call("enqueue_many", lambda: app.enqueue_many([foreign.item(payload)]))
        await call("sync enqueue_many", lambda: app.sync.enqueue_many([foreign.item(payload)]))
        await call("mixed", lambda: app.enqueue_many(mixed()))
        await call("sync mixed", lambda: app.sync.enqueue_many(mixed()))
        built = ripresa.EnqueueItem(enc_simple, queue, payload, {"handler_version": 1})
        await call("by hand", lambda: app.enqueue_many([built]))
        async with await psycopg.AsyncConnection.connect(DSN) as conn:
            await call("mixed in a transaction", lambda: app.enqueue_many(mixed(), conn=conn))
            transaction = conn.info.transaction_status.name
        unopened = [app._pool is None, app.sync._pool is None]  # pyright: ignore[reportPrivateUsage]

        # The other App's own references, then handed to app.
        ref = await foreign.enqueue({"other": "own"})
        sync_ref = foreign.sync.enqueue({"other": "own"})
        await call("send", lambda: app.send(ref, "note", payload))
        await call("sync send", lambda: app.sync.send(sync_ref, "note", payload))
        await call("result", lambda: app.result(ref, timeout=1))  # type: ignore[arg-type]
        await call("info", lambda: app.info(ref))  # type: ignore[arg-type]
        await call("cancel", lambda: app.cancel(ref))  # type: ignore[arg-type]
        await call("sync result", lambda: app.sync.result(sync_ref, timeout=1))  # type: ignore[arg-type]
        foreign_state = [info.state for info in (await ref.info(), sync_ref.info()) if info is not None]

        # The positive control: app's own handle and items, through every entry point.
        own = [
            (await enc_simple.enqueue(payload, queue=queue)).task_id,
            (await app.enqueue(enc_simple, payload, queue=queue)).task_id,
            (await app.enqueue_many([enc_simple.item(payload, queue=queue)]))[0].task_id,
            app.sync.enqueue_many([enc_simple.item(payload, queue=queue)])[0].task_id,
        ]

        # A Child belongs to the App whose worker spawned it.
        worker = app.worker(queues=[queue + "_parent"], poll_interval=0.1, lease=10, concurrency=2)
        running = asyncio.ensure_future(worker.run())
        parent = await enc_cross.enqueue({"secret": marker, "queue": queue}, queue=queue + "_parent")
        spawned = await parent.result(timeout=60)
        worker.stop()
        await running
        return {
            "refused": out,
            "transaction": transaction,
            "unopened": unopened,
            "foreign": [str(ref.task_id), str(sync_ref.task_id)],
            "foreign_state": foreign_state,
            "own": [str(i) for i in own],
            "parent": str(parent.task_id),
            "spawned": spawned,
        }
    finally:
        app.sync.close()
        await other.close()
        other.sync.close()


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
        if MODE == "cross":
            return await cross(ARGS[0], ARGS[1])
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
