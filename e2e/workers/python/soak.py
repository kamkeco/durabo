"""The randomised soak's Python side (E15, Done-when line 2; e2e/tests/soak/).

soak.py worker [--lease S] [--concurrency N] [--poll S]
    A worker of the soak's Python queues (soak_py, soak_py_keyed, soak_py_kids) until SIGTERM.
    SOAK_DEPLOY=k is the deploy: its code has the patches soak-1 to soak-k (a roll forward starts the
    next deploy's workers once the last one's are gone). RIPRESA_FAULTS arms the SDK's fault points
    (testing.arm_from_env), the kill points of E15. Prints "soak worker ready" before it starts.
soak.py produce
    A producer: one JSON request a line on stdin, one JSON answer a line on stdout, each with the
    request's "n". {"n", "op": "enqueue", "version", "queue", "payload", "key", "priority",
    "delay_ms"} answers {"n", "id", "created"}; {"n", "op": "send", "queue", "key", "topic",
    "payload"} answers {"n", "delivery"}; an error answers {"n", "error": its class, "message"}.

Every task runs the program in its payload, {"ops": [...], "keys": [...], "tx": [...]}, the same
interpreter as e2e/workers/typescript/soak.ts (e2e/tests/soak/plan.ts documents the operations).
Each effect is recorded in the e2e ledger (e2e.fx) inside its step, as `<task>/r<run>/<i>/<name>`
in phase `done` with the epoch that ran it, and once the step returns, in phase `ack` with the epoch
whose checkpoint the step returned (detail.by): the soak's ledger check reads both. A transactional
step inserts its key into soak.tx in its own transaction. The task returns every key it made, kids'
included, so the soak checks a succeeded task's effects are all there.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import sys
import threading
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
import ripresa
from ripresa import Context, NonRetryable, VersionDrained

FX_URL = os.environ.get("FX_URL") or os.environ["RIPRESA_DSN"]
DEPLOY = int(os.environ.get("SOAK_DEPLOY", "1"))
Q, KEYED, KIDS = "soak_py", "soak_py_keyed", "soak_py_kids"
SCHEDULE_EVERY = float(os.environ.get("SOAK_SCHEDULE_EVERY", "10"))

app = ripresa.App(owner="soak-py")

# -- the ledger: one direct connection, never through the worker's fault proxy -----------------------

_FX_SQL = "select e2e.fx_record(%s::text, %s::text, %s::text, %s::bigint, %s::int, %s::jsonb)"
_fx_lock = threading.Lock()
_fx_conn: psycopg.Connection[Any] | None = None


def _ledger(sql: str, params: tuple[Any, ...]) -> Any:
    """Runs one statement on the ledger's connection. Never retried: a record whose answer was lost
    may be in the ledger, and a second try would record it twice. The error fails the step, so the
    task's retry runs it again at a later epoch, which the ledger check allows."""
    global _fx_conn
    with _fx_lock:
        try:
            if _fx_conn is None or _fx_conn.closed:
                _fx_conn = psycopg.connect(FX_URL, autocommit=True, connect_timeout=10, application_name="soak-fx")
            row = _fx_conn.execute(sql, params).fetchone()
            return row[0] if row else None
        except psycopg.Error:
            if _fx_conn is not None:
                _fx_conn.close()
            _fx_conn = None
            raise


def record(ctx: Context, effect: str, phase: str, detail: Any = None) -> None:
    _ledger(
        _FX_SQL,
        (effect, phase, str(ctx.task_id), ctx.epoch, os.getpid(), None if detail is None else json.dumps(detail)),
    )


async def effect(ctx: Context, name: str, key: str, ms: int = 0) -> str:
    """A step whose function makes an external effect, guarded by the lease (ctx.ensure_lease()),
    and returns the epoch that ran it; then the ack of what the step returned."""

    async def body() -> int:
        if ms > 0:
            await asyncio.sleep(ms / 1000)
        ctx.ensure_lease()
        record(ctx, key, "done")
        return ctx.epoch

    by = await ctx.step(name, body)
    record(ctx, key, "ack", {"by": by})
    return key


def flaky(ctx: Context, key: str, k: int) -> int:
    """Fails the first k tries of the task (counted in the ledger, phase `try`), then succeeds."""
    tried = int(_ledger("select count(*) from e2e.fx where effect = %s and phase = 'try'", (key,)))
    record(ctx, key, "try")
    if tried < k:
        raise RuntimeError(f"flaky: try {tried + 1} of {k + 1}")
    return tried


async def program(ctx: Context, p: dict[str, Any], version: int) -> dict[str, Any]:
    keys: list[str] = list(p.get("keys", []))
    tx: list[str] = list(p.get("tx", []))
    run = ctx.run
    for i, op in enumerate(p["ops"]):
        o = op["o"]
        tag = f"{ctx.task_id}/r{run}/{i}"
        if o == "step":
            keys.append(await effect(ctx, f"s{i}", f"{tag}/s", int(op.get("ms", 0))))
        elif o == "tx":
            key = f"{tag}/tx"

            async def write(conn: psycopg.AsyncConnection[Any], key: str = key) -> str:
                await conn.execute(
                    "insert into soak.tx (key, task_id, epoch) values (%s, %s, %s)", (key, ctx.task_id, ctx.epoch)
                )
                return key

            tx.append(await ctx.transaction(f"tx{i}", write, max_attempts=5))
        elif o == "sleep":
            await ctx.sleep(op["ms"] / 1000, name=f"z{i}")
        elif o == "until":
            ms = int(op["ms"])
            wake = await ctx.step(f"w{i}", lambda ms=ms: (datetime.now(UTC) + timedelta(milliseconds=ms)).isoformat())
            await ctx.sleep_until(datetime.fromisoformat(wake), name=f"u{i}")
        elif o == "flaky":
            await ctx.step(f"f{i}", lambda key=f"{tag}/flaky", k=int(op["k"]): flaky(ctx, key, k))
        elif o == "send":
            await ctx.send(ctx.task_id, op["topic"], {"i": i}, name=f"x{i}")
        elif o == "recv":
            await ctx.receive(op["topic"], name=f"r{i}", timeout=op["ms"] / 1000)
        elif o == "kids":
            fails = set(op.get("fail", []))
            children = []
            for j in range(int(op["n"])):
                ops: list[dict[str, Any]] = [{"o": "step"}] + ([{"o": "fail"}] if j in fails else [])
                children.append(await ctx.spawn(kid, {"ops": ops}, name=f"k{i}.{j}"))
            timeout = None if op.get("ms") is None else op["ms"] / 1000
            if op["mode"] == "first":
                done: Any = await ctx.wait_first(children, name=f"w{i}", timeout=timeout)
                outcomes = [] if done.outcome == "timeout" else [done.child]
            else:
                done = await ctx.wait_all(children, name=f"w{i}", timeout=timeout)
                outcomes = [] if done.outcome == "timeout" else list(done.children)
            for child in outcomes:
                if child.state == "succeeded":
                    keys.extend(child.result["keys"])
        elif o == "patch":
            for j in range(1, DEPLOY + 1):
                if ctx.patched(f"soak-{j}"):
                    keys.append(await effect(ctx, f"p{i}.{j}", f"{tag}/p{j}"))
        elif o == "can":
            nxt = {"ops": op["rest"], "keys": keys, "tx": tx}
            try:
                await ctx.continue_as_new(nxt, handler_version=op.get("v", version))
            except VersionDrained:
                # A drained version takes no new run: go on in version 2 (README, "Drains").
                await ctx.continue_as_new(nxt, handler_version=2)
        elif o == "fail":
            raise NonRetryable("the program fails here")
        else:
            raise NonRetryable(f"unknown operation {o!r}")
    return {"keys": keys, "tx": tx, "run": run, "v": version}


@app.task("flow", queue=Q)
async def flow(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    return await program(ctx, p, 1)


@app.task("flow", queue=Q, version=2)
async def flow2(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    return await program(ctx, p, 2)


@app.task("kid", queue=KIDS)
async def kid(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    return await program(ctx, p, 1)


flow2.schedule(
    "soak-py-every", every=SCHEDULE_EVERY, payload={"ops": [{"o": "step"}]}, overlap="allow", missed="latest"
)


def worker(args: argparse.Namespace) -> None:
    ripresa.enable_logging(logging.WARNING, json=True)
    settings: dict[str, Any] = {}
    if os.environ.get("RIPRESA_FAULTS"):
        from ripresa import testing

        armed = testing.arm_from_env()
        settings["boundary"] = testing.fault_boundary
        print(f"soak faults armed: {os.environ['RIPRESA_FAULTS']} ({len(armed)})", flush=True)
    w = app.worker(
        queues=[Q, KEYED, KIDS],
        concurrency=args.concurrency,
        lease=args.lease,
        poll_interval=args.poll,
        shutdown_grace=5.0,
        **settings,
    )
    print(f"soak worker ready deploy={DEPLOY} pid={os.getpid()}", flush=True)
    w.run_sync()


def answer(out: dict[str, Any]) -> None:
    sys.stdout.write(json.dumps(out) + "\n")
    sys.stdout.flush()


def produce() -> None:
    ripresa.enable_logging(logging.WARNING, json=True)
    print("soak producer ready", flush=True)
    with app.sync:
        for line in sys.stdin:
            if not line.strip():
                continue
            req = json.loads(line)
            n = req["n"]
            try:
                if req["op"] == "enqueue":
                    handle = app.task_versions[("flow", int(req["version"]))]
                    options: dict[str, Any] = {"queue": req["queue"], "idempotency_key": req["key"]}
                    if req.get("priority"):
                        options["priority"] = int(req["priority"])
                    if req.get("delay_ms"):
                        options["delay"] = int(req["delay_ms"]) / 1000
                    ref = handle.sync.enqueue(req["payload"], **options)
                    answer({"n": n, "id": str(ref.task_id), "created": ref.created})
                elif req["op"] == "send":
                    sent = app.sync.send(
                        {"queue": req["queue"], "idempotency_key": req["key"]}, req["topic"], req["payload"]
                    )
                    answer({"n": n, "delivery": sent.delivery})
                else:
                    answer({"n": n, "error": "Unknown", "message": f"unknown op {req['op']!r}"})
            except Exception as exc:  # noqa: BLE001 - every failure is the soak's to judge
                answer({"n": n, "error": type(exc).__name__, "message": str(exc)[:500]})


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["worker", "produce"])
    parser.add_argument("--lease", type=float, default=10.0)
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--poll", type=float, default=0.5)
    args = parser.parse_args()
    if args.mode == "worker":
        worker(args)
    else:
        produce()


if __name__ == "__main__":
    main()
