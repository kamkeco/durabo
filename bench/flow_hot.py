"""Contention on a single hot concurrency key (E09's "done when", for E16's envelope).

  uv run --project bench python bench/flow_hot.py [--tasks 20000] [--clients 8,32]

One database. For each client count C and each shape, C threads, each on its own READ COMMITTED
connection, claim one task at a time and complete it at once, until the shape's tasks are done:

  hot      every task has key k0, max_running_per_key 8: every claim competes for one key's 8 tokens;
  spread   tasks over 8 keys k0..k7, max_running_per_key 8 each;
  none     no concurrency key, no limit: the claim path without flow control.

Recorded: tasks/s, claim latency percentiles (client-side, every call, empty ones included), the
share of claims that came back empty, and the most tasks of one key seen running at once (sampled).
"""

from __future__ import annotations

import argparse
import json
import threading
import time
import uuid

from common import connect, enqueue_backlog, log, pct, run_benchmark

CAPS = json.dumps([{"task": "job", "version": 1}])
CLAIM = "select task_id, epoch, lease_token from ripresa_v1.claim(%s, %s, %s::jsonb, 1, 30000)"
COMPLETE = "select ripresa_v1.complete(%s, %s, %s, 'null'::jsonb)"


def shape(run, url: str, name: str, clients: int, tasks: int) -> None:
    queue = f"{name}{clients}"
    admin = connect(url)
    settings = {} if name == "none" else {"max_running_per_key": 8}
    admin.execute("select ripresa_v1.put_queue(%s, %s::jsonb)", (queue, json.dumps(settings)))
    keys = {"hot": 1, "spread": 8, "none": 0}[name]
    for k in range(max(keys, 1)):
        options = {} if keys == 0 else {"concurrency_key": f"k{k}"}
        enqueue_backlog(url, queue, tasks // max(keys, 1), options=options)
    admin.execute("vacuum (analyze) ripresa.tasks")
    done = 0
    lock = threading.Lock()
    times: list[float] = []
    empty = 0
    stop = False
    peak = 0

    def sampler() -> None:
        nonlocal peak
        c = connect(url)
        while not stop:
            r = c.execute(
                """select coalesce(max(n), 0) from (select count(*) as n from ripresa.tasks
                   where queue = %s and state = 'running' group by flow_key) as x""",
                (queue,),
            ).fetchone()[0]
            peak = max(peak, r)
            time.sleep(0.01)
        c.close()

    def worker() -> None:
        nonlocal done, empty
        c = connect(url)
        c.execute("set default_transaction_isolation = 'read committed'")
        me = str(uuid.uuid4())
        mine: list[float] = []
        idle = 0
        while True:
            with lock:
                if done >= tasks:
                    break
            t = time.perf_counter()
            row = c.execute(CLAIM, (me, queue, CAPS)).fetchone()
            mine.append((time.perf_counter() - t) * 1000)
            if row is None or row[0] is None:
                idle += 1
                with lock:
                    empty += 1
                if idle % 50 == 0:
                    c.execute("select ripresa_v1.tick(null, 100)")
                continue
            idle = 0
            c.execute(COMPLETE, row)
            with lock:
                done += 1
        with lock:
            times.extend(mine)
        c.close()

    s = threading.Thread(target=sampler)
    s.start()
    threads = [threading.Thread(target=worker) for _ in range(clients)]
    t0 = time.perf_counter()
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    elapsed = time.perf_counter() - t0
    stop = True
    s.join()
    admin.close()
    labels = {"shape": name, "clients": clients, "limit_per_key": None if name == "none" else 8, "keys": keys}
    run.record(
        "flow_hot_key",
        labels,
        samples_ms=times,
        tasks=tasks,
        tasks_per_s=round(tasks / elapsed),
        empty_share=round(empty / max(len(times), 1), 4),
        peak_running_per_key=peak,
    )
    log(
        f"{name} x{clients}: {tasks / elapsed:.0f} tasks/s, claim p50 {pct(times, 50):.3f} ms, "
        f"p95 {pct(times, 95):.3f} ms, "
        f"p99 {pct(times, 99):.3f} ms, empty {empty / max(len(times), 1):.1%}, peak running per key {peak}"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--tasks", type=int, default=20_000)
    parser.add_argument("--clients", default="8,32")
    args = parser.parse_args()
    clients = [int(c) for c in args.clients.split(",")]

    def body(run, url):
        for c in clients:
            for name in ("hot", "spread", "none"):
                shape(run, url, name, c, args.tasks)

    run_benchmark("flow_hot", {"tasks": args.tasks, "clients": clients}, body)


if __name__ == "__main__":
    main()
