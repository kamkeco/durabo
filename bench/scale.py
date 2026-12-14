"""Reference backlog shapes, idle maintenance and scrape latencies (E04/05/11/16/17/18).

The large fixtures mirror e2e/tests/claims/helpers.ts. They are built directly in bounded
transactions. The measured calls all use ripresa_v1. No mock clock and no sleeps in the samples.
"""

from __future__ import annotations

import argparse
import time
import uuid

from psycopg.types.json import Jsonb

from claims import CLAIM, drain, sizes_of
from common import (
    Run,
    bench_database,
    bench_lock,
    call_buffers,
    connect,
    enqueue_backlog,
    exit_on_sigterm,
    time_calls,
)
from gate import fold_all

TICK = "select * from ripresa_v1.tick()"
SCRAPE = "select * from ripresa_v1.metrics()"
CAPS = [{"task": "job", "version": 2}]


def grow(conn, n, shape):
    """10M rows via the same bounded fixture as the plan tests, with retention's due index."""
    for start in range(0, n, 25_000):
        count = min(n - start, 25_000)
        if shape == "history":
            conn.execute(
                """with moved as (
                   insert into ripresa.finished_overflow
                       (id,queue,task,state,run_at,payload,max_attempts,retry,enqueued_at,root_id,
                        epoch,finished_at,expire_at,result,bucket_at,row_delete)
                   select id,'bench','job','succeeded',now(),'{}',1,'{"kind":"none"}',now(),id,
                          1,now(),now()+interval '7 days','{}',now()+interval '7 days',true
                   from (select gen_random_uuid() as id from generate_series(1,%s::int)) as ids
                   returning id,expire_at)
                   insert into ripresa.retention_due(expire_at,task_id) select expire_at,id from moved""",
                (count,),
            )
        else:
            future = shape == "tomorrow"
            conn.execute(
                """insert into ripresa.tasks
                       (id,queue,task,state,handler_version,run_at,payload,max_attempts,retry,enqueued_at,root_id)
                   select id,'bench','job',%s,%s,now()+%s::interval,'{}',1,'{"kind":"none"}',now()-interval '1h',id
                   from (select gen_random_uuid() as id from generate_series(1,%s::int)) as ids""",
                (
                    "scheduled" if future else "ready",
                    1 if shape == "stranded" else 2,
                    "1 day" if future else ("0s" if shape == "priority" else "-1h"),
                    count,
                ),
            )


def claims(run, conn, args, shape):
    worker = uuid.uuid4()
    n = 0 if shape == "empty" else args.pending
    if n:
        opts = {"handler_version": 2, "priority": 10 if shape == "priority" else 0}
        target = conn.execute(
            "select task_id from ripresa_v1.enqueue('bench','job','{}',%s)", (Jsonb(opts),)
        ).fetchone()[0]
    grow(conn, n, shape)
    conn.execute("vacuum analyze ripresa.tasks")
    labels = {"shape": shape, "backlog": n, "limit": 1}
    params = (worker, "bench", Jsonb(CAPS), 1, 30000)
    with conn.transaction(force_rollback=True):
        ids = [r[0] for r in conn.execute(CLAIM, params) if r[0]]
        if ids != ([target] if n else []):
            raise RuntimeError(f"{shape}: claim chose the wrong head")
    if shape == "stranded":
        registration = {"queues": ["bench"], "capabilities": CAPS}
        conn.execute("select ripresa_v1.register_worker(%s,%s)", (worker, Jsonb(registration)))
        versions = conn.execute("select ripresa_v1.version_inventory('bench')").fetchone()[0]["versions"]
        if {v["version"]: v["stranded"] for v in versions} != {1: True, 2: False}:
            raise RuntimeError(f"unexpected inventory {versions}")
    samples, _ = time_calls(conn, CLAIM, params, args.reps)
    run.record("claim", labels, samples_ms=samples, buffers=call_buffers(conn, CLAIM, params))


def history(run, conn, args):
    grow(conn, args.pending, "ready")
    grow(conn, args.pending, "history")
    conn.execute("vacuum analyze ripresa.tasks")
    fold_all(conn)
    labels = {"pending": args.pending, "finished": args.pending}
    samples, _ = time_calls(conn, TICK, None, args.reps, rollback=False)
    run.record("idle_tick", labels, samples_ms=samples, buffers=call_buffers(conn, TICK, None, rollback=False))
    grow(conn, args.finished - args.pending, "history")
    conn.execute("vacuum analyze ripresa.finished_overflow")
    conn.execute("vacuum analyze ripresa.retention_due")
    labels = {"pending": args.pending, "finished": args.finished}
    durations = {"retention": [], "buckets": []}
    for _ in range(args.reps + 10):
        report = conn.execute(TICK).fetchone()[1]
        for job, values in durations.items():
            r = report[job]
            if r["processed"] or r["errors"] or r["more"]:
                raise RuntimeError(f"{job} did work during idle measurement: {r}")
            values.append(r["duration_ms"])
    for job, values in durations.items():
        run.record("empty_" + job, labels, samples_ms=values[10:])
    run.record(
        "empty_history_pass", labels, samples_ms=[sum(row) for row in zip(*durations.values(), strict=True)][10:]
    )
    samples, _ = time_calls(conn, SCRAPE, None, args.reps, rollback=False)
    run.record("scrape", labels, samples_ms=samples, buffers=call_buffers(conn, SCRAPE, None))


def sensitivity(run, conn, args):
    """Payload and queue count sweeps, then equal drains under pinned and ordinary snapshots."""
    for size in (64, 4096, 65536):
        samples, _ = time_calls(
            conn, "select * from ripresa_v1.enqueue('bench','job',%s)", (Jsonb("x" * size),), args.reps
        )
        run.record("enqueue_payload", {"bytes": size}, samples_ms=samples)
    for queues in (1, 100 if args.smoke else 1000):
        for i in range(1, queues):
            conn.execute("select ripresa_v1.put_queue(%s,'{}')", (f"other{i}",))
        fold_all(conn)
        samples, _ = time_calls(conn, SCRAPE, None, args.reps, rollback=False)
        run.record("scrape_queues", {"queues": queues}, samples_ms=samples)
    # Each drain runs on a fresh database to keep dead tuples out of the next baseline.
    n = 100 if args.smoke else 20000
    for pinned in (False, True):
        with bench_database("snapshot") as target, connect(target) as db, connect(target) as reader:
            enqueue_backlog(target, "bench", n)
            db.execute("vacuum analyze ripresa.tasks")
            before = sizes_of(db)
            if pinned:
                reader.execute("begin isolation level repeatable read")
                reader.execute("select id from ripresa.tasks limit 1")
            started = time.monotonic()
            drain(db, n)
            seconds = time.monotonic() - started
            db.execute("vacuum analyze ripresa.tasks")
            after = sizes_of(db)
            if pinned:
                reader.execute("commit")
            db.execute("vacuum analyze ripresa.tasks")
            run.record(
                "snapshot_drain",
                {"pinned": pinned, "tasks": n},
                value=n / seconds,
                unit="tasks/s",
                before=before,
                after_vacuum=after,
                after_release=sizes_of(db),
            )


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--pending", type=int, default=1_000_000)
    parser.add_argument("--finished", type=int, default=10_000_000)
    parser.add_argument("--reps", type=int, default=300)
    parser.add_argument("--smoke", action="store_true")
    args = parser.parse_args()
    if args.smoke:
        args.pending, args.finished, args.reps = 100, 1000, 5
    if args.finished < args.pending or min(args.pending, args.reps) < 1:
        parser.error("need finished >= pending >= 1 and positive reps")
    exit_on_sigterm()
    with bench_lock():
        run = Run("scale", vars(args))
        for shape in ("empty", "tomorrow", "stranded", "priority", "history", "sensitivity"):
            with bench_database(shape) as url, connect(url) as conn:
                run.server(conn)
                conn.execute("select ripresa_v1.put_queue('bench','{}')")
                if shape == "history":
                    history(run, conn, args)
                elif shape == "sensitivity":
                    sensitivity(run, conn, args)
                else:
                    claims(run, conn, args, shape)
        run.finish()


if __name__ == "__main__":
    main()
