"""Reads of finished tasks by id at 16 and 32 clients: the history layout's acceptance (E17, B6).

  uv run --project bench python bench/reads.py [--finished 200000] [--active 20000] [--clients 16,32]
  RIPRESA_BENCH_SQL_DIR=<an older engine's sql/ripresa> uv run --project bench python bench/reads.py

docs/design/upgrades-and-history.md, B, "Partitions and reads": the review's read benchmark, in the
bench suite, so L2 (the history layout: finished tasks in ripresa.finished, partitioned by expiry
bucket, at the install's partition cap) can be measured beside L1 (main's last pre-layout engine,
finished tasks left in ripresa.tasks) with RIPRESA_BENCH_SQL_DIR. It passes when lock-manager waits
(LWLock:LockManager and Lock:* samples) stay under about 10% of active backend time at 16 and 32
clients on 17 and 18, and reads of finished tasks aren't halved against L1 on 17.

The database holds `finished` succeeded tasks (claimed and completed through the API, then moved
by tick's bucket job where the engine has one) and `active` pending ones on another queue. Each
shape runs pgbench -M prepared for `seconds` with `clients` clients, each transaction reading one
random finished task through ripresa_v1.task(id), the public read; a sampler reads
pg_stat_activity every 10 ms and counts the active pgbench backends' samples by wait event. Before
that, one session counts the relation locks a read takes, and how many miss the fast path, on its
first call (a custom plan) and after ten (the cached one).
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import tempfile
import threading
import time
import uuid
from pathlib import Path

from common import connect, enqueue_backlog, log, run_benchmark

CAPS = json.dumps([{"task": "job", "version": 1}])
APP = "ripresa-bench-reads"
FINAL = "('succeeded', 'failed', 'cancelled')"
READ = "select * from ripresa_v1.task(%s)"
SCRIPT = """\\set n random(1, {count})
select t.* from bench_reads.ids as i cross join lateral ripresa_v1.task(i.id) as t where i.n = :n;
"""
LOCKS = """select count(*) filter (where locktype = 'relation')::int,
                  count(*) filter (where locktype = 'relation' and not fastpath)::int
             from pg_locks where pid = pg_backend_pid()"""


def pgbench() -> str:
    found = os.environ.get("RIPRESA_BENCH_PGBENCH") or shutil.which("pgbench")
    if not found:
        raise SystemExit("pgbench not found: put it on PATH or set RIPRESA_BENCH_PGBENCH")
    return found


def finish_tasks(url: str, queue: str, n: int, conns: int = 4) -> float:
    """Claims and completes the n tasks of `queue`, up to 1,000 a claim, on `conns` connections, each
    a worker of its own, until all n are done. Returns seconds."""
    errors: list[BaseException] = []
    done = [0]
    guard = threading.Lock()

    def work() -> None:
        worker = str(uuid.uuid4())
        empty = 0
        try:
            with connect(url) as conn:
                while True:
                    with guard:
                        left = n - done[0]
                    if left <= 0:
                        return
                    rows = conn.execute(
                        "select task_id, epoch, lease_token from ripresa_v1.claim(%s, %s, %s::jsonb, %s, 3600000)",
                        (worker, queue, CAPS, min(left, 1000)),
                    ).fetchall()
                    # An empty claim answers one row without a task; others' claims may hold the rest.
                    rows = [r for r in rows if r[0] is not None]
                    if not rows:
                        empty += 1
                        if empty > 600:
                            raise RuntimeError(f"claims came back empty for 30 s with {left} tasks left")
                        time.sleep(0.05)
                        continue
                    empty = 0
                    for task_id, epoch, token in rows:
                        conn.execute(
                            "select ripresa_v1.complete(%s, %s, %s, '{\"ok\": true}')", (task_id, epoch, token)
                        )
                    with guard:
                        done[0] += len(rows)
        except BaseException as error:  # noqa: BLE001 - re-raised in the caller's thread
            errors.append(error)

    threads = [threading.Thread(target=work) for _ in range(conns)]
    t = time.perf_counter()
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    if errors:
        raise errors[0]
    return time.perf_counter() - t


def settle(conn) -> dict:
    """Where the finished tasks are: with a history layout, tick until none is left in the live
    table (the bucket job moves them). Returns the counts by place and the finished table's partitions."""
    layout = conn.execute("select to_regclass('ripresa.finished') is not null").fetchone()[0]
    ticks = 0
    if layout:
        while conn.execute(f"select exists (select 1 from ripresa.tasks where state in {FINAL})").fetchone()[0]:
            conn.execute("select ripresa_v1.tick(null, 1000)")
            ticks += 1
            if ticks > 2000:
                raise RuntimeError("tick left finished tasks in ripresa.tasks after 2,000 ticks")
    live = conn.execute(f"select count(*) from ripresa.tasks where state in {FINAL}").fetchone()[0]
    where = {"live_finished": live, "ticks": ticks, "layout": "L2" if layout else "L1"}
    if layout:
        where["moved"] = conn.execute("select count(*) from ripresa.finished").fetchone()[0]
        where["partitions"] = conn.execute(
            "select count(*) from pg_inherits where inhparent = 'ripresa.finished'::regclass"
        ).fetchone()[0]
    return where


def read_locks(url: str, task_id) -> dict:
    """Relation locks one read takes, and those outside the fast path: cold, then after ten reads."""
    with connect(url, autocommit=False) as conn:
        out = {}
        for label, warm in (("cold", 0), ("warm", 10)):
            for _ in range(warm):
                conn.execute(READ, (task_id,)).fetchall()
                conn.rollback()
            conn.execute(READ, (task_id,)).fetchall()
            locks, slow = conn.execute(LOCKS).fetchone()
            conn.rollback()
            out[label] = {"relation_locks": locks, "outside_fast_path": slow}
        return out


def sample_waits(url: str, database: str, stop: threading.Event, counts: dict) -> None:
    with connect(url, application_name="ripresa-bench-sampler") as conn:
        while not stop.is_set():
            for event_type, event in conn.execute(
                """select wait_event_type, wait_event from pg_stat_activity
                    where datname = %s and application_name = %s and state = 'active'""",
                (database, APP),
            ).fetchall():
                counts["active"] += 1
                if event_type == "LWLock" and event == "LockManager":
                    counts["lockmanager"] += 1
                elif event_type == "Lock":
                    counts["lock"] += 1
                elif event_type is None:
                    counts["cpu"] += 1
                else:
                    key = f"{event_type}:{event}"
                    counts["other"][key] = counts["other"].get(key, 0) + 1
            time.sleep(0.01)


def run_pgbench(url: str, script: Path, clients: int, seconds: int) -> dict:
    threads = max(1, min(clients, os.cpu_count() or 1))
    cmd = [
        pgbench(),
        "-n",
        "-M",
        "prepared",
        "-c",
        str(clients),
        "-j",
        str(threads),
        "-T",
        str(seconds),
        "-f",
        str(script),
        url,
    ]
    out = subprocess.run(cmd, capture_output=True, text=True, env={**os.environ, "PGAPPNAME": APP}, check=False)
    if out.returncode != 0:
        raise RuntimeError(f"pgbench exited {out.returncode}: {out.stderr.strip()[-2000:]}")
    tps = re.search(r"tps = ([\d.]+) \(without initial connection time\)", out.stdout)
    lat = re.search(r"latency average = ([\d.]+) ms", out.stdout)
    failed = re.search(r"number of failed transactions: (\d+)", out.stdout)
    done = re.search(r"number of transactions actually processed: (\d+)", out.stdout)
    if tps is None:
        raise RuntimeError(f"no tps in pgbench's output:\n{out.stdout}")
    return {
        "tps": float(tps.group(1)),
        "latency_avg_ms": float(lat.group(1)) if lat else None,
        "transactions": int(done.group(1)) if done else None,
        "failed": int(failed.group(1)) if failed else 0,
    }


def body(run, url: str, args) -> None:
    database = url.rsplit("/", 1)[1]
    with connect(url) as conn:
        conn.execute("select ripresa_v1.put_queue('reads', '{}')")
        conn.execute("select ripresa_v1.put_queue('active', '{}')")
        run.data["params"]["max_locks_per_transaction"] = conn.execute("show max_locks_per_transaction").fetchone()[0]
    built = enqueue_backlog(url, "reads", args.finished)
    log(f"enqueued {args.finished} tasks in {built:.1f} s")
    log(f"finished them in {finish_tasks(url, 'reads', args.finished):.1f} s")
    enqueue_backlog(url, "active", args.active)
    with connect(url) as conn:
        where = settle(conn)
        conn.execute("create schema bench_reads")
        conn.execute("create table bench_reads.ids (n int primary key, id uuid not null)")
        source = "ripresa.finished" if where["layout"] == "L2" else "ripresa.tasks"
        conn.execute(
            f"""insert into bench_reads.ids select row_number() over (order by random())::int, t.id
                  from {source} as t where t.queue = 'reads' and t.state in {FINAL}"""
        )
        count = conn.execute("select count(*) from bench_reads.ids").fetchone()[0]
        if count != args.finished:
            raise RuntimeError(f"{count} finished tasks found, {args.finished} expected")
        conn.execute("vacuum analyze")
        sample = conn.execute("select id from bench_reads.ids where n = 1").fetchone()[0]
    locks = read_locks(url, sample)
    run.record(
        "read_locks",
        {"layout": where["layout"]},
        value=locks["warm"]["relation_locks"],
        unit="locks",
        **locks,
        place=where,
    )
    with tempfile.TemporaryDirectory() as tmp:
        script = Path(tmp) / "read.sql"
        script.write_text(SCRIPT.format(count=count))
        run_pgbench(url, script, 4, 3)  # warm-up: caches and plans
        for clients in args.clients:
            counts = {"active": 0, "lockmanager": 0, "lock": 0, "cpu": 0, "other": {}}
            stop = threading.Event()
            sampler = threading.Thread(target=sample_waits, args=(url, database, stop, counts))
            sampler.start()
            try:
                result = run_pgbench(url, script, clients, args.seconds)
            finally:
                stop.set()
                sampler.join()
            active = max(counts["active"], 1)
            run.record(
                "reads_by_id",
                {"layout": where["layout"], "clients": clients},
                value=result["tps"],
                unit="reads/s",
                **result,
                lockmanager_pct=round(100 * counts["lockmanager"] / active, 1),
                lock_wait_pct=round(100 * counts["lock"] / active, 1),
                lock_manager_and_lock_pct=round(100 * (counts["lockmanager"] + counts["lock"]) / active, 1),
                cpu_pct=round(100 * counts["cpu"] / active, 1),
                samples=counts["active"],
                other_waits=dict(sorted(counts["other"].items(), key=lambda kv: -kv[1])[:8]),
            )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--finished", type=int, default=200_000, help="finished tasks to read (default 200,000)")
    parser.add_argument("--active", type=int, default=20_000, help="pending tasks beside them (default 20,000)")
    parser.add_argument("--clients", default="16,32", help="pgbench client counts (default 16,32)")
    parser.add_argument("--seconds", type=int, default=20, help="seconds per shape (default 20)")
    args = parser.parse_args()
    args.clients = [int(c) for c in args.clients.split(",")]
    params = {"finished": args.finished, "active": args.active, "clients": args.clients, "seconds": args.seconds}
    run_benchmark("reads", params, lambda run, url: body(run, url, args))


if __name__ == "__main__":
    main()
