"""tick's cost: idle, and over a backlog of due work.

  uv run --project bench python bench/tick.py [--backlog 100000] [--reps 300]

  idle-empty     tick on a database with nothing in it.
  idle-backlog   tick with nothing due over --backlog ready tasks, --backlog/5 scheduled tasks due
                 tomorrow and --backlog/5 finished tasks within retention.
  promote        --backlog scheduled tasks fall due at once; tick runs until it has promoted them
                 all. Nothing promotes them before the first tick, so they're enqueued due a little
                 after the build is expected to end.
  reap           --backlog/5 running tasks whose 1 s leases have expired; tick runs until it has
                 reaped them all (the queue retries at once, so they go back to ready).
  retention      the --backlog/5 finished tasks pass their retention (their expire_at moved back
                 to their finished_at, then vacuumed); tick runs until it has deleted them all.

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
FINISHED = ["succeeded", "failed", "cancelled"]


def idle(run, conn, shape: str, reps: int, labels: dict) -> None:
    samples, _ = time_calls(conn, TICK, None, reps, rollback=False)
    buffers = call_buffers(conn, TICK, None, rollback=False)
    run.record("tick", {"shape": shape, **labels}, samples_ms=samples, buffers=buffers)


def until_done(run, conn, shape: str, job: str, expected: int, labels: dict, queue: str, states: list[str]) -> None:
    """Ticks as an SDK's ticker would, at once while there's work and at next_due_at otherwise,
    until `queue` has no tasks left in `states`. The time to clear the backlog includes the
    engine's own waits: a batch the tick's budget cut short leaves its rest deferred, and
    retention's sweep reports what its budget left behind as due now. Records the ticks that did work
    and, apart, how many did none."""
    samples, job_ms, rows = [], [], []
    idle_ticks = 0
    left_sql = "select count(*) from ripresa.tasks where queue = %s and state = any(%s)"
    t0 = time.perf_counter()
    while True:
        t = time.perf_counter()
        report = conn.execute(TICK).fetchone()[1]
        elapsed_ms = (time.perf_counter() - t) * 1000
        done = report[job]["processed"]
        if done:
            samples.append(elapsed_ms)
            job_ms.append(report[job]["duration_ms"])
            rows.append(done)
            continue
        if report[job]["more"]:
            continue
        if conn.execute(left_sql, (queue, states)).fetchone()[0] == 0:
            break
        if time.perf_counter() - t0 > 120:
            raise RuntimeError(f"{shape}: the backlog wasn't cleared in 120 s; last report {report[job]}")
        idle_ticks += 1
        due = report.get("due_in_ms")
        time.sleep(min(1.0, (due or 0) / 1000))
    elapsed = time.perf_counter() - t0
    total = sum(rows)
    run.record(
        "tick",
        {"shape": shape, **labels},
        samples_ms=samples,
        value=total / elapsed,
        unit="rows/s",
        ticks=len(rows),
        ticks_without_work=idle_ticks,
        rows=total,
        expected=expected,
        rows_per_tick_max=max(rows, default=0),
        job_duration_ms_max=max(job_ms, default=0),
        elapsed_s=round(elapsed, 3),
        left=dict(
            conn.execute("select state, count(*) from ripresa.tasks where queue = %s group by 1", (queue,)).fetchall()
        ),
        last_report=report[job],
    )
    if total < expected:
        log(f"warning: {shape} processed {total} of {expected}")


def body(run, url: str, backlog: int, reps: int) -> None:
    conn = connect(url)
    small = backlog // 5
    labels = {"ready": backlog, "scheduled": small, "finished": small}
    idle(run, conn, "idle-empty", reps, {})

    elapsed = enqueue_backlog(url, "ready", backlog)
    enqueue_backlog(url, "later", small, options={"delay_ms": 86_400_000})
    enqueue_backlog(url, "ret", small)
    ids = [r[0] for r in conn.execute("select id from ripresa.tasks where queue = 'ret'").fetchall()]
    for i in range(0, len(ids), 1000):
        conn.execute("select count(ripresa_v1.cancel(x)) from unnest(%s::uuid[]) as x", (ids[i : i + 1000],))
    conn.execute("vacuum (analyze) ripresa.tasks")
    idle(run, conn, "idle-backlog", reps, labels)

    # Due half as long again as the ready tasks took to enqueue, and 5 s more. A task whose time
    # has come by the time it's enqueued would go straight to ready, so those are left out.
    due_at = conn.execute("select clock_timestamp() + %s * interval '1 second'", (1.5 * elapsed + 5,)).fetchone()[0]
    enqueue_backlog(url, "sched", backlog, options={"run_at": due_at.isoformat()})
    scheduled = conn.execute(
        "select count(*) from ripresa.tasks where queue = 'sched' and state = 'scheduled'"
    ).fetchone()[0]
    wait = conn.execute("select extract(epoch from %s - clock_timestamp())", (due_at,)).fetchone()[0]
    log(f"{scheduled} scheduled; waiting {max(0.0, float(wait)):.1f} s for them to fall due")
    time.sleep(max(0.0, float(wait)) + 0.2)
    until_done(run, conn, "promote", "promote", scheduled, {"rows": scheduled}, "sched", ["scheduled"])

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
    until_done(run, conn, "reap", "running", small, {"rows": small}, "reap", ["running"])

    # A task's retention is fixed when it finishes (E17): a put_queue now would only change the
    # tasks that finish afterwards. So the finished tasks get the expire_at a retention of 0 would
    # have given them, and a vacuum clears the dead entries that leaves.
    conn.execute("update ripresa.tasks set expire_at = finished_at where queue = 'ret'")
    conn.execute("vacuum (analyze) ripresa.tasks")
    until_done(run, conn, "retention", "retention", small, {"rows": small}, "ret", FINISHED)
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
