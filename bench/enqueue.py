"""Enqueue rate: one task a call with enqueue, and batches with enqueue_many, on one connection and
several.

  uv run --project bench python bench/enqueue.py [--scale 1.0]

Each shape runs `connections` processes, one connection each, making `calls` calls apiece, every
call committing on its own: enqueue (one commit per task), enqueue with an idempotency key (a
reservation row per task too), and enqueue_many with batches of 10, 100 and 1,000 built on the
client, as an SDK would send them. Rates are tasks over the time from the start signal to the last
call's end; latencies are per call, client-side, after unrecorded warm-up calls (20 per process,
2 for batches over 10).
--scale multiplies every shape's calls.
"""

from __future__ import annotations

import argparse
import json
import time
import uuid

from common import connect, parallel, run_benchmark

ENQUEUE = "select * from ripresa_v1.enqueue(%s, 'job', %s::jsonb, %s::jsonb)"
ENQUEUE_MANY = "select count(*) from ripresa_v1.enqueue_many(%s::jsonb)"
# mode, batch, connections, calls per connection
SHAPES = [
    ("enqueue", 1, 1, 2000),
    ("enqueue", 1, 8, 1000),
    ("enqueue+key", 1, 1, 2000),
    ("enqueue_many", 10, 1, 1000),
    ("enqueue_many", 100, 1, 300),
    ("enqueue_many", 1000, 1, 50),
    ("enqueue_many", 100, 8, 100),
    ("enqueue_many", 1000, 8, 20),
]


def worker(url: str, queue: str, mode: str, batch: int, calls: int, barrier, out) -> None:
    conn = connect(url)
    prefix = uuid.uuid4().hex
    items = json.dumps([{"queue": queue, "task": "job", "payload": {"i": i}} for i in range(batch)])

    def call(i: int) -> None:
        if mode == "enqueue":
            conn.execute(ENQUEUE, (queue, '{"i": 1}', "{}")).fetchall()
        elif mode == "enqueue+key":
            conn.execute(ENQUEUE, (queue, '{"i": 1}', json.dumps({"idempotency_key": f"{prefix}-{i}"}))).fetchall()
        else:
            conn.execute(ENQUEUE_MANY, (items,)).fetchall()

    for i in range(20 if batch <= 10 else 2):
        call(-1 - i)
    barrier.wait()
    samples = []
    for i in range(calls):
        t = time.perf_counter()
        call(i)
        samples.append((time.perf_counter() - t) * 1000)
    conn.close()
    out.put({"samples": samples, "end": time.time()})


def body(run, url: str, scale: float) -> None:
    with connect(url) as conn:
        conn.execute("select ripresa_v1.put_queue('enq', '{}')")
    for mode, batch, conns, calls in SHAPES:
        calls = max(1, int(calls * scale))
        t0, results = parallel(worker, [(url, "enq", mode, batch, calls)] * conns)
        elapsed = max(r["end"] for r in results) - t0
        tasks = conns * calls * batch
        samples = [x for r in results for x in r["samples"]]
        labels = {"call": mode, "batch": batch, "connections": conns}
        entry = run.record("enqueue", labels, samples_ms=samples, value=tasks / elapsed, unit="tasks/s", tasks=tasks)
        entry["per_task_us_p50"] = round(entry["latency_ms"]["p50"] * 1000 / batch, 2)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--scale", type=float, default=1.0, help="multiplies every shape's calls")
    args = parser.parse_args()
    params = {"scale": args.scale, "shapes": [list(s) for s in SHAPES]}
    run_benchmark("enqueue", params, lambda run, url: body(run, url, args.scale))


if __name__ == "__main__":
    main()
