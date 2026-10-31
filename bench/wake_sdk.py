"""Wake-up latency through the Python SDK (E07, E16): an enqueue's commit to its handler's start.

  sdk/python/.venv/bin/python bench/wake_sdk.py [--samples 200] [--workers 1,8]

wake.py measures the design's listener written out in the benchmark; this measures the SDK's own
(sdk/python, its Worker with wake_ups on, docs/design/wake-arming.md section 7). Each worker is a
ripresa Worker in a process of its own, concurrency 1, polling every 30 s, so a task that starts
sooner was woken. A producer enqueues one task at a time at random intervals (0 to 500 ms, as
wake.py's latency does) once the workers have armed; each sample is the enqueue's commit (its call
returning) to the handler's first line, both time.time() on this machine. With several workers, one
is the shard's sentinel and the others are covered: every sample also pays the sentinel's release
and handover before its claim. E07's 0.1 target: p99 under 20 ms.

It needs the SDK importable (run it with sdk/python's interpreter) and the durable server, under
the bench lock like every benchmark. Writes bench/results/<stamp>-wake_sdk.json.
"""

from __future__ import annotations

import argparse
import asyncio
import random
import time

from common import connect, log, parallel, run_benchmark

QUEUE = "wq"
ENQUEUE = "select task_id from ripresa_v1.enqueue(%s, 'job', '{}', '{}')"


def worker(url: str, queue: str, stop_at: float, barrier, out) -> None:
    """A ripresa Worker until stop_at; reports when each task's handler started."""
    import ripresa

    app = ripresa.App(url)
    starts: list[tuple[str, float]] = []

    @app.task("job", queue=queue)
    async def job(ctx: ripresa.Context, payload: object) -> None:
        starts.append((str(ctx.task_id), time.time()))

    async def main() -> None:
        w = app.worker(queues=[queue], concurrency=1, poll_interval=30.0, handle_signals=False)
        runner = asyncio.ensure_future(w.run())
        await asyncio.to_thread(barrier.wait)
        while time.time() < stop_at and not runner.done():
            await asyncio.sleep(0.2)
        w.stop()
        await runner
        await app.close()

    asyncio.run(main())
    out.put({"starts": starts})


def producer(url: str, queue: str, n: int, max_gap: float, barrier, out) -> None:
    """Enqueues n tasks one at a time, 0 to max_gap s apart, once the workers have armed."""
    conn = connect(url, application_name="ripresa-bench-producer")
    barrier.wait()
    time.sleep(3)  # the workers claim, listen and arm first: no sample pays for their start
    commits: list[tuple[str, float]] = []
    for _ in range(n):
        time.sleep(random.uniform(0, max_gap))
        task = conn.execute(ENQUEUE, (queue,)).fetchone()[0]
        commits.append((str(task), time.time()))
    time.sleep(1)
    out.put({"commits": commits})


def _dispatch(kind: str, args: tuple, barrier, out) -> None:
    (worker if kind == "worker" else producer)(*args, barrier, out)


def latency(url: str, workers: int, n: int, max_gap: float = 0.5) -> dict:
    stop_at = time.time() + 15 + n * max_gap / 2 * 1.5
    jobs = [("worker", (url, QUEUE, stop_at))] * workers + [("producer", (url, QUEUE, n, max_gap))]
    _, results = parallel(_dispatch, jobs)
    commits = dict(next(r["commits"] for r in results if "commits" in r))
    started: dict[str, float] = {}
    for r in results:
        started.update(dict(r.get("starts", [])))
    samples = [(started[t] - c) * 1000 for t, c in commits.items() if t in started]
    return {"samples": samples, "missed": len(commits) - len(samples)}


def body(run, url: str, n: int, counts: list[int]) -> None:
    with connect(url) as conn:
        conn.execute("select ripresa_v1.put_queue(%s, '{}')", (QUEUE,))
        channel = conn.execute("select channel from ripresa_v1.queue_channels(array[%s])", (QUEUE,)).fetchone()[0]
    for workers in counts:
        r = latency(url, workers, n)
        run.record(
            "wake_latency_sdk",
            {"workers": workers, "sdk": "python", "channel": channel},
            samples_ms=r["samples"],
            missed=r["missed"],
            target_p99_ms=20,
        )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--samples", type=int, default=200, help="wake-ups per worker count")
    parser.add_argument("--workers", default="1,8", help="idle worker counts, comma-separated")
    args = parser.parse_args()
    counts = [int(c) for c in args.workers.split(",")]
    params = {"samples": args.samples, "workers": counts}
    run_benchmark("wake_sdk", params, lambda run, url: body(run, url, args.samples, counts))
    log("done")


if __name__ == "__main__":
    main()
