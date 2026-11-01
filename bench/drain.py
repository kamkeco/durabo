"""Drain throughput, with and without checkpoints, by batch size and worker count.

  uv run --project bench python bench/drain.py [--tasks 5000] [--shapes 0:1:1,0:8:1,...]

Each shape C:K:Q drains a backlog of --tasks ready tasks with K worker processes, one connection
each, every one looping

  claim(limit Q) -> for each task: [checkpoints(task), put_checkpoint x C] -> complete

until the queue is empty: the raw-SQL loop research/pgtask/p2_throughput.py and
research/opus/bench/e5_throughput.py ran against pgtask and Absurd, with checkpoints() standing in
for the replay read an SDK makes before a task's first step. Every call commits on its own, as an
SDK's would. Each shape gets a queue of its own, enqueued with enqueue_many and vacuumed before it
starts; autovacuum stays on, as in production. Throughput is tasks over the time from the start
signal to the last completion; latencies are each call's client-side time under that contention
(claims that found nothing are left out).
"""

from __future__ import annotations

import argparse
import json
import time
import uuid

from common import connect, enqueue_backlog, log, parallel, run_benchmark

CAPS = json.dumps([{"task": "job", "version": 1}])
CLAIM = "select * from ripresa_v1.claim(%s, %s, %s::jsonb, %s, %s)"
CHECKPOINTS = "select count(*) from ripresa_v1.checkpoints(%s)"
PUT = "select status from ripresa_v1.put_checkpoint(%s, %s, %s, %s, 'step', %s, '{\"ok\": {\"v\": 1}}')"
COMPLETE = "select ripresa_v1.complete(%s, %s, %s, '{\"ok\": true}')"
# research/pgtask/p2_throughput.py's shapes, plus batches of 10 and 100.
DEFAULT_SHAPES = "0:1:1,0:8:1,0:32:1,0:1:10,0:8:10,0:32:10,0:8:100,3:8:1,3:32:1,3:8:10"


def worker(url: str, queue: str, qty: int, ckpts: int, barrier, out) -> None:
    conn = connect(url)
    worker_id = str(uuid.uuid4())
    claim_ms: list[float] = []
    put_ms: list[float] = []
    complete_ms: list[float] = []
    done = errors = empty = 0
    last = None
    barrier.wait()
    while True:
        t = time.perf_counter()
        rows = conn.execute(CLAIM, (worker_id, queue, CAPS, qty, 60000)).fetchall()
        if not rows:
            empty += 1
            if empty >= 3:
                break
            time.sleep(0.01)
            continue
        claim_ms.append((time.perf_counter() - t) * 1000)
        empty = 0
        for row in rows:
            task_id, epoch, token = row[0], row[1], row[2]
            if task_id is None:
                # A give-up row (flow control): the claim gave up a head it couldn't take, and has no task to run.
                continue
            if ckpts:
                conn.execute(CHECKPOINTS, (task_id,)).fetchall()
                for seq in range(ckpts):
                    t = time.perf_counter()
                    status = conn.execute(PUT, (task_id, epoch, token, seq, f"s{seq}")).fetchone()[0]
                    put_ms.append((time.perf_counter() - t) * 1000)
                    errors += status != "stored"
            t = time.perf_counter()
            status = conn.execute(COMPLETE, (task_id, epoch, token)).fetchone()[0]
            complete_ms.append((time.perf_counter() - t) * 1000)
            errors += status != "ok"
            done += 1
        last = time.time()
    conn.close()
    out.put(
        {
            "done": done,
            "errors": errors,
            "last": last,
            "claim_ms": claim_ms,
            "put_ms": put_ms,
            "complete_ms": complete_ms,
        }
    )


TABLES = ("tasks", "leases", "attempts", "checkpoints")
STATS = """select relname, n_tup_ins, n_tup_upd, n_tup_hot_upd, n_tup_del from pg_stat_user_tables
           where schemaname = 'ripresa' and relname = any(%s)"""


def table_stats(conn) -> dict:
    conn.execute("select pg_stat_clear_snapshot()")
    return {r[0]: r[1:] for r in conn.execute(STATS, (list(TABLES),)).fetchall()}


def per_task(before: dict, after: dict, done: int) -> dict:
    """Row versions each task wrote, by table: inserts, updates (HOT ones apart) and deletes."""
    out = {}
    for table, now in after.items():
        ins, upd, hot, dele = (b - a for a, b in zip(before.get(table, (0, 0, 0, 0)), now, strict=True))
        if ins or upd or dele:
            out[table] = {
                "ins": round(ins / done, 2),
                "upd": round(upd / done, 2),
                "hot": round(hot / done, 2),
                "del": round(dele / done, 2),
            }
    return out


def body(run, url: str, shapes: list[tuple[int, int, int]], tasks: int) -> None:
    conn = connect(url)
    for i, (ckpts, workers, qty) in enumerate(shapes):
        queue = f"drain{i}"
        conn.execute("select ripresa_v1.put_queue(%s, '{}')", (queue,))
        enqueue_backlog(url, queue, tasks)
        for table in TABLES:
            conn.execute(f"vacuum (analyze) ripresa.{table}")
        time.sleep(0.5)
        stats0 = table_stats(conn)
        lsn0 = conn.execute("select pg_current_wal_lsn()").fetchone()[0]
        t0, results = parallel(worker, [(url, queue, qty, ckpts)] * workers)
        done = sum(r["done"] for r in results)
        last = max(r["last"] for r in results if r["last"] is not None)
        wal = conn.execute("select pg_wal_lsn_diff(pg_current_wal_lsn(), %s)", (lsn0,)).fetchone()[0]
        # The workers' statistics reach the shared counters as their backends exit.
        time.sleep(1.0)
        labels = {"checkpoints": ckpts, "workers": workers, "batch": qty, "tasks": tasks}
        run.record(
            "drain",
            labels,
            value=done / (last - t0),
            unit="tasks/s",
            done=done,
            errors=sum(r["errors"] for r in results),
            elapsed_s=round(last - t0, 3),
            wal_bytes_per_task=round(float(wal) / max(done, 1)),
            row_versions_per_task=per_task(stats0, table_stats(conn), max(done, 1)),
        )
        for call in ("claim", "put", "complete"):
            samples = [x for r in results for x in r[f"{call}_ms"]]
            if samples:
                run.record(f"drain_{call}_latency", labels, samples_ms=samples)
        if done != tasks:
            log(f"warning: drained {done} of {tasks} tasks")
    conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--tasks", type=int, default=5000, help="backlog per shape")
    parser.add_argument("--shapes", default=DEFAULT_SHAPES, help="checkpoints:workers:batch, comma-separated")
    args = parser.parse_args()
    shapes = [tuple(int(x) for x in s.split(":")) for s in args.shapes.split(",")]
    params = {"tasks": args.tasks, "shapes": [list(s) for s in shapes], "lease_ms": 60000}
    run_benchmark("drain", params, lambda run, url: body(run, url, shapes, args.tasks))


if __name__ == "__main__":
    main()
