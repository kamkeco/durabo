"""Schedules declared in code (core contract, "Schedules (E10)"), as e2e/tests/sdk-python/schedules.e2e.ts
drives it.

schedules.py declare OWNER VARIANT [sync]   reconciles VARIANT's schedules (app.reconcile_schedules,
                                             or app.sync's) and prints what happened to each
schedules.py worker OWNER VARIANT            runs a worker of VARIANT's app, which reconciles at startup,
                                             until its first effect is recorded (VARIANT fires)
schedules.py invalid OWNER                   the ways a declaration is refused, each by name

Variants: v1 declares sch_a (cron, Paris), sch_b (every hour) and sch_c (cron); v2 changes sch_a's
payload and overlap, keeps sch_b, drops sch_c and adds sch_d; fires declares sch_fast, every second,
whose task records an effect; none declares nothing. RIPRESA_DSN names the database, FX_URL the ledger.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
from datetime import timedelta
from pathlib import Path
from typing import Any

import psycopg
import ripresa
from ripresa import Context

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "support"))
import fx as ledger

MODE, OWNER = sys.argv[1], sys.argv[2]
VARIANT = sys.argv[3] if len(sys.argv) > 3 else ""
DSN = os.environ["RIPRESA_DSN"]
FX_URL = os.environ.get("FX_URL") or DSN
app = ripresa.App(DSN, owner=OWNER)
ripresa.enable_logging()


@app.task("sch_report", queue="sch")
async def report(ctx: Context, p: dict[str, Any]) -> int:
    ledger.record(FX_URL, f"{ctx.task_id}/report", task_id=str(ctx.task_id), attempt=ctx.epoch, detail=p)
    return int(p.get("n", 0))


def declare(variant: str) -> None:
    if variant in ("v1", "v2"):
        payload = {"n": 1} if variant == "v1" else {"n": 2}
        overlap = None if variant == "v1" else "skip"
        report.schedule("sch_a", cron="*/5 * * * *", time_zone="Europe/Paris", payload=payload, overlap=overlap)
        report.schedule("sch_b", every=3600, payload={"n": 0}, missed="catch_up", catch_up_max=3)
        if variant == "v1":
            report.schedule("sch_c", cron="0 3 * * *", grace=timedelta(minutes=5))
        else:
            report.schedule("sch_d", every=timedelta(minutes=30), priority=5, max_attempts=2)
    elif variant == "fires":
        report.schedule("sch_fast", every=1, payload={"n": 7}, overlap="allow")


def results(found: list[ripresa.Reconciled]) -> dict[str, str]:
    return {r.name: r.status for r in found}


def invalid() -> dict[str, str]:
    """Each refusal: the error's type and the field it names."""
    out: dict[str, str] = {}

    def refused(case: str, call: Any) -> None:
        try:
            call()
            out[case] = "accepted"
        except ripresa.ValueProfileError as exc:
            out[case] = f"ValueProfileError:{exc.field}"
        except ripresa.RipresaError as exc:
            out[case] = f"{type(exc).__name__}: {exc}"

    other = ripresa.App(DSN)
    other_task = other.task("sch_other", queue="sch")(report.fn)
    refused("no_owner", lambda: other.schedule("x", other_task, cron="* * * * *"))
    refused("both", lambda: report.schedule("x1", cron="* * * * *", every=60))
    refused("neither", lambda: report.schedule("x2"))
    refused("bad_name", lambda: report.schedule("bad name", cron="* * * * *"))
    refused("missed", lambda: report.schedule("x3", cron="* * * * *", missed="sometimes"))
    refused("catch_up_max", lambda: report.schedule("x4", cron="* * * * *", catch_up_max=5))
    refused("every_negative", lambda: report.schedule("x5", every=-1))
    refused("priority", lambda: report.schedule("x6", cron="* * * * *", priority=10**1000))
    refused("payload", lambda: report.schedule("x7", cron="* * * * *", payload={"n": 2**60}))
    refused("foreign_task", lambda: app.schedule("x8", other_task, cron="* * * * *"))
    report.schedule("x9", cron="* * * * *")
    refused("twice", lambda: report.schedule("x9", cron="0 * * * *"))
    # What only the engine knows: a cron expression it refuses (22023), named by its place.
    report.schedule("x10", cron="61 * * * *")
    refused("engine_cron", lambda: app.sync.reconcile_schedules())
    return out


async def main() -> dict[str, Any]:
    if MODE == "invalid":
        out = invalid()
        app.sync.close()
        return {"refused": out}
    declare(VARIANT)
    if MODE == "declare":
        if len(sys.argv) > 4 and sys.argv[4] == "sync":
            found = await asyncio.get_running_loop().run_in_executor(None, app.sync.reconcile_schedules)
            app.sync.close()
        else:
            found = await app.reconcile_schedules()
        await app.close()
        return {"statuses": results(found)}
    ready = asyncio.Event()

    async def observer(point: str, info: Any, signal: Any) -> None:
        if point == "worker_ready":  # registered, schedules reconciled, before the first claim
            ready.set()

    worker = app.worker(queues=["sch"], poll_interval=0.1, lease=5, handle_signals=False, boundary=observer)
    running = asyncio.ensure_future(worker.run())
    try:
        for _ in range(400):
            if running.done():
                break
            if ready.is_set() and (VARIANT != "fires" or ledger_entries()):
                break
            await asyncio.sleep(0.1)
    finally:
        if not running.done():
            worker.stop()
        try:
            await running
        except Exception as exc:  # noqa: BLE001 - the test reads it
            return {"error": f"{type(exc).__name__}", "field": getattr(exc, "field", None), "message": str(exc)}
        await app.close()
    return {"fired": len(ledger_entries())}


def ledger_entries() -> list[str]:
    with psycopg.connect(FX_URL, autocommit=True) as conn:
        rows = conn.execute("select effect from e2e.fx where effect like %s", ("%/report",)).fetchall()
    return [str(row[0]) for row in rows]


if __name__ == "__main__":
    print(json.dumps(asyncio.run(main()), default=str), flush=True)
