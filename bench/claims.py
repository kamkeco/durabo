"""Claim cost by backlog shape and size.

  uv run --project bench python bench/claims.py [--sizes 10000,100000,1000000] [--reps 300]

One database for the run. The backlog (ready tasks of one queue and one capability) grows through
the sizes, enqueued with enqueue_many, and at each size N every shape is measured:

  fresh       N ready tasks, vacuumed.
  locked-K    the same backlog while another session has claimed its first K heads in a transaction
              it keeps open, so a claim steps over K locked heads first (K = 1, 10, 50, 100; a claim
              gives up after 100 heads it couldn't take, so K = 100 returns nothing).
  drained     D more tasks are enqueued and a worker claims and completes the oldest D (D = N/10, at
              most 20,000), which leaves N pending behind D dead entries at the head of the ready
              index: measured before VACUUM (drained-unvacuumed, whose first call also gets its own
              number) and after it (drained-vacuumed).

Each measured claim runs in a transaction that's rolled back, so every repetition sees the same
backlog (as research/pgtask/p1_claims.py and e2e/tests/claims do). Latency is client-side wall time
over TCP after warm-up calls; buffers are the shared buffers (hit + read) the whole call touches,
nested statements included. Autovacuum is off on ripresa.tasks for the run, which vacuums where a
shape says so, so a shape is what it says whatever autovacuum's timing.
"""

from __future__ import annotations

import argparse
import json
import time
import uuid

from common import call_buffers, connect, enqueue_backlog, log, run_benchmark, time_calls

QUEUE = "bench"
CAPS = json.dumps([{"task": "job", "version": 1}])
WORKER = str(uuid.uuid4())
CLAIM = "select * from ripresa_v1.claim(%s, %s, %s::jsonb, %s, %s)"
COMPLETE = "select ripresa_v1.complete(%s, %s, %s, '{}'::jsonb)"
LOCK_DEPTHS = (1, 10, 50, 100)


def claim_params(limit: int, worker: str = WORKER) -> tuple:
    return (worker, QUEUE, CAPS, limit, 30000)


def measure(run, conn, labels: dict, reps: int, limits=(1, 10), warmup: int = 10) -> None:
    for limit in limits:
        samples, rows = time_calls(conn, CLAIM, claim_params(limit), reps, warmup=warmup)
        buffers = call_buffers(conn, CLAIM, claim_params(limit))
        run.record("claim", {**labels, "limit": limit}, samples_ms=samples, rows=rows, buffers=buffers)


def drain(conn, n: int) -> float:
    """Claims and completes the oldest n tasks, 100 a transaction. Returns the elapsed seconds."""
    worker = str(uuid.uuid4())
    t = time.perf_counter()
    done = 0
    while done < n:
        with conn.transaction():
            rows = conn.execute(CLAIM, claim_params(min(100, n - done), worker)).fetchall()
            for row in rows:
                conn.execute(COMPLETE, (row[0], row[1], row[2]))
        if not rows:
            raise RuntimeError(f"the backlog ran out after {done} of {n} tasks")
        done += len(rows)
    return time.perf_counter() - t


def sizes_of(conn) -> dict:
    row = conn.execute(
        """select pg_relation_size('ripresa.tasks'), pg_total_relation_size('ripresa.tasks'),
                  coalesce(pg_relation_size(to_regclass('ripresa.tasks_ready')), 0)"""
    ).fetchone()
    return {
        "tasks_heap_mib": round(row[0] / 2**20, 1),
        "tasks_total_mib": round(row[1] / 2**20, 1),
        "tasks_ready_index_mib": round(row[2] / 2**20, 1),
    }


def body(run, url: str, sizes: list[int], reps: int) -> None:
    conn = connect(url)
    conn.execute("select ripresa_v1.put_queue(%s, '{}')", (QUEUE,))
    conn.execute("alter table ripresa.tasks set (autovacuum_enabled = off)")
    pending = 0
    for n in sizes:
        added = n - pending
        elapsed = enqueue_backlog(url, QUEUE, added)
        run.record(
            "backlog_build",
            {"pending": n, "added": added, "connections": 4, "batch": 1000},
            value=added / elapsed,
            unit="tasks/s",
        )
        pending = n
        conn.execute("vacuum (analyze) ripresa.tasks")
        run.record("table_size", {"pending": n}, **sizes_of(conn))

        measure(run, conn, {"shape": "fresh", "pending": n}, reps)

        blocker = connect(url)
        for k in LOCK_DEPTHS:
            with blocker.transaction(force_rollback=True):
                held = len(blocker.execute(CLAIM, claim_params(k, str(uuid.uuid4()))).fetchall())
                measure(run, conn, {"shape": f"locked-{k}", "pending": n, "locked": held}, reps, limits=(1,))
        blocker.close()

        d = min(n // 10, 20_000)
        enqueue_backlog(url, QUEUE, d)
        conn.execute("vacuum (analyze) ripresa.tasks")
        elapsed = drain(conn, d)
        run.record("drain_for_shape", {"pending": n, "drained": d}, value=d / elapsed, unit="tasks/s")
        first, rows = time_calls(conn, CLAIM, claim_params(1), 1, warmup=0)
        run.record(
            "claim_first_after_drain",
            {"shape": "drained-unvacuumed", "pending": n, "dead": d, "limit": 1},
            samples_ms=first,
            rows=rows,
        )
        measure(run, conn, {"shape": "drained-unvacuumed", "pending": n, "dead": d}, reps)
        t = time.perf_counter()
        conn.execute("vacuum ripresa.tasks")
        run.record("vacuum_after_drain", {"pending": n, "dead": d}, value=(time.perf_counter() - t) * 1000, unit="ms")
        measure(run, conn, {"shape": "drained-vacuumed", "pending": n, "dead": d}, reps)
        log(f"done with {n} pending")
    conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--sizes", default="10000,100000,1000000", help="backlog sizes, ascending")
    parser.add_argument("--reps", type=int, default=300, help="measured calls per point")
    args = parser.parse_args()
    sizes = sorted(int(s) for s in args.sizes.split(","))
    params = {"sizes": sizes, "reps": args.reps, "lock_depths": list(LOCK_DEPTHS), "lease_ms": 30000}
    run_benchmark("claims", params, lambda run, url: body(run, url, sizes, args.reps))


if __name__ == "__main__":
    main()
