"""tick's cost: idle, and over a backlog of due work.

  uv run --project bench python bench/tick.py [--backlog 100000] [--reps 300]

  idle-empty     tick on a database with nothing in it.
  idle-backlog   tick with nothing due over --backlog ready tasks, --backlog scheduled tasks due
                 later and --backlog/5 finished tasks within retention.
  promote        the --backlog scheduled tasks fall due at once; tick runs until it has promoted
                 them all.
  reap           --backlog/5 running tasks whose 1 s leases have expired; tick runs until it has
                 reaped them all (the queue retries at once, so they go back to ready).
  retention      the --backlog/5 finished tasks pass their retention (set to 0); tick runs until it
                 has deleted them all.

Every tick is ripresa_v1.tick(null, 100), autocommit, timed on the client, as an SDK's ticker calls
it. For the idle shapes, buffers are the shared buffers one tick touches, nested statements
included; for the backlog shapes, rows per tick and per second come from tick's own report.
"""

from __future__ import annotations

import argparse
import json
import time
import uuid

from common import call_buffers, connect, enqueue_backlog, log, run_benchmark, time_calls

TICK = "select next_due_at, report from ripresa_v1.tick(null, 100)"
CAPS = json.dumps([{"task": "job", "version": 1}])


def idle(run, conn, shape: str, reps: int, labels: dict) -> None:
    samples, _ = time_calls(conn, TICK, None, reps, rollback=False)
    buffers = call_buffers(conn, TICK, None, rollback=False)
    run.record("tick", {"shape": shape, **labels}, samples_ms=samples, buffers=buffers)


def until_done(run, conn, shape: str, job: str, expected: int, labels: dict) -> None:
    """Ticks until `job` reports nothing processed and nothing more; records per-tick costs."""
    samples, job_ms, rows = [], [], []
    t0 = time.perf_counter()
    while True:
        t = time.perf_counter()
        report = conn.execute(TICK).fetchone()[1]
        samples.append((time.perf_counter() - t) * 1000)
        done = report[job]["processed"]
        if done == 0 and not report[job]["more"]:
            samples.pop()
            break
        job_ms.append(report[job]["duration_ms"])
        rows.append(done)
    elapsed = time.perf_counter() - t0
    total = sum(rows)
    run.record(
        "tick",
        {"shape": shape, **labels},
        samples_ms=samples,
        value=total / elapsed,
        unit="rows/s",
        ticks=len(rows),
        rows=total,
        expected=expected,
        rows_per_tick_max=max(rows, default=0),
        job_duration_ms_max=max(job_ms, default=0),
        elapsed_s=round(elapsed, 3),
    )
    if total < expected:
        log(f"warning: {shape} processed {total} of {expected}")


def body(run, url: str, backlog: int, reps: int) -> None:
    conn = connect(url)
    small = backlog // 5
    labels = {"ready": backlog, "scheduled": backlog, "finished": small}
    idle(run, conn, "idle-empty", reps, {})

    elapsed = enqueue_backlog(url, "ready", backlog)
    enqueue_backlog(url, "ret", small)
    ids = [r[0] for r in conn.execute("select id from ripresa.tasks where queue = 'ret'").fetchall()]
    for i in range(0, len(ids), 1000):
        conn.execute("select count(ripresa_v1.cancel(x)) from unnest(%s::uuid[]) as x", (ids[i : i + 1000],))
    # The scheduled tasks fall due once they're all enqueued and the idle shape is measured: half as
    # long again as the ready tasks took, and 15 s more.
    delay_s = 1.5 * elapsed + 15
    due_at = conn.execute("select clock_timestamp() + %s * interval '1 second'", (delay_s,)).fetchone()[0]
    enqueue_backlog(url, "sched", backlog, options={"run_at": due_at.isoformat()})
    conn.execute("vacuum (analyze) ripresa.tasks")
    if conn.execute("select clock_timestamp() + interval '5 seconds' >= %s", (due_at,)).fetchone()[0]:
        raise RuntimeError("the backlog took longer to build than the scheduled tasks' delay")
    idle(run, conn, "idle-backlog", reps, labels)
    if conn.execute("select clock_timestamp() >= %s", (due_at,)).fetchone()[0]:
        raise RuntimeError("the scheduled tasks fell due while the idle tick was measured")

    wait = conn.execute("select extract(epoch from %s - clock_timestamp())", (due_at,)).fetchone()[0]
    log(f"waiting {float(wait):.1f} s for the scheduled tasks to fall due")
    time.sleep(max(0.0, float(wait)) + 0.2)
    until_done(run, conn, "promote", "promote", backlog, {"rows": backlog})

    conn.execute("""select ripresa_v1.put_queue('reap', '{"default_retry": {"kind": "fixed", "delay_ms": 0}}')""")
    enqueue_backlog(url, "reap", small)
    worker = str(uuid.uuid4())
    expires = None
    for _ in range(0, small, 1000):
        rows = conn.execute(
            "select lease_expires_at from ripresa_v1.claim(%s, 'reap', %s::jsonb, 1000, 1000)", (worker, CAPS)
        ).fetchall()
        expires = rows[-1][0]
    wait = conn.execute("select extract(epoch from %s - clock_timestamp())", (expires,)).fetchone()[0]
    time.sleep(max(0.0, float(wait)) + 0.2)
    until_done(run, conn, "reap", "running", small, {"rows": small})

    conn.execute("""select ripresa_v1.put_queue('ret', '{"retention_ms": 0}')""")
    until_done(run, conn, "retention", "retention", small, {"rows": small})
    conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--backlog", type=int, default=100_000)
    parser.add_argument("--reps", type=int, default=300, help="idle ticks measured per shape")
    args = parser.parse_args()
    params = {"backlog": args.backlog, "reps": args.reps, "max_ms": 100}
    run_benchmark("tick", params, lambda run, url: body(run, url, args.backlog, args.reps))


if __name__ == "__main__":
    main()
