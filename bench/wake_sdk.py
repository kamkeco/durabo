"""Python SDK wake latency from enqueue to start or from send to return from receive.

  sdk/python/.venv/bin/python bench/wake_sdk.py --mode all [--samples 200] [--workers 1,8]

The producer observes commit at the return of the autocommit call. All processes use the same
host's monotonic clock. Push uses a 30 s safety poll and the default arm delay. The send control
uses the SDK's 1 s poll without a listener. Only the push measurements have a 20 ms p99 target.
"""

from __future__ import annotations

import argparse
import asyncio
import multiprocessing
import random
import time

from common import connect, parallel, run_benchmark

ENQUEUE = "select task_id from ripresa_v1.enqueue(%s, 'job', '{}', '{}')"
SEND = "select status from ripresa_v1.send(jsonb_build_object('task_id', %s::uuid), 'go', '{}')"


def worker(url, queue, resume, push, stop, barrier, out):
    import ripresa

    app = ripresa.App(url)
    starts = []

    @app.task("job", queue=queue)
    async def job(ctx: ripresa.Context, payload: object) -> None:
        if resume:
            await ctx.receive("go")
        started = time.monotonic()
        starts.append((str(ctx.task_id), started))

    async def main() -> None:
        w = app.worker(
            queues=[queue], concurrency=1, wake_ups=push, poll_interval=30.0 if push else 1.0, handle_signals=False
        )
        runner = asyncio.ensure_future(w.run())
        await asyncio.to_thread(barrier.wait)
        while not stop.is_set() and not runner.done():
            await asyncio.sleep(0.1)
        w.stop()
        await runner
        await app.close()

    asyncio.run(main())
    out.put({"starts": starts})


def producer(url, queue, resume, n, max_gap, stop, barrier, out):
    commits = {}
    with connect(url, application_name="ripresa-bench-producer") as conn:
        barrier.wait()
        try:
            # Prepare all receivers up front. Sending the next message never depends on how
            # quickly the previous receiver resumed, even with a long poll interval.
            if resume:
                tasks = [conn.execute(ENQUEUE, (queue,)).fetchone()[0] for _ in range(n)]
                deadline = time.monotonic() + 60
                waiting = "select count(*) from ripresa.tasks where queue = %s and state = 'waiting'"
                while conn.execute(waiting, (queue,)).fetchone()[0] != n:
                    if time.monotonic() > deadline:
                        raise TimeoutError("receivers did not all suspend")
                    time.sleep(0.05)
            time.sleep(3)  # allow workers to arm after startup or the last suspension
            for i in range(n):
                time.sleep(random.uniform(0, max_gap))
                if resume:
                    task = tasks[i]
                    status = conn.execute(SEND, (task,)).fetchone()[0]
                    committed = time.monotonic()
                    if status != "delivered":
                        raise RuntimeError(f"send to {task} returned {status}")
                else:
                    task = conn.execute(ENQUEUE, (queue,)).fetchone()[0]
                    committed = time.monotonic()
                commits[str(task)] = committed
            time.sleep(2)  # includes a full jittered poll in the control fleet
        finally:
            stop.set()
    out.put({"commits": commits})


def dispatch(kind, args, barrier, out):
    (worker if kind == "worker" else producer)(*args, barrier, out)


def body(run, url, params):
    modes = {"enqueue": [(False, True)], "send": [(True, True), (True, False)]}
    shapes = modes["enqueue"] + modes["send"] if params["mode"] == "all" else modes[params["mode"]]
    n = params["samples"]
    for workers in params["workers"]:
        for resume, push in shapes:
            queue = f"wq_{workers}_{int(resume)}_{int(push)}"
            with connect(url) as conn:
                conn.execute("select ripresa_v1.put_queue(%s, '{}')", (queue,))
                channel = conn.execute("select channel from ripresa_v1.queue_channels(array[%s])", (queue,)).fetchone()[
                    0
                ]
            stop = multiprocessing.get_context("spawn").Event()
            jobs = [("worker", (url, queue, resume, push, stop))] * workers
            jobs.append(("producer", (url, queue, resume, n, params["max_gap_s"], stop)))
            _, results = parallel(dispatch, jobs, timeout_s=120 + n * params["max_gap_s"])
            commits = next(r["commits"] for r in results if "commits" in r)
            starts = {}
            for result in results:
                for task, started in result.get("starts", []):
                    if task in starts:
                        raise RuntimeError(f"duplicate start for {task}")
                    starts[task] = started
            samples = [(starts[t] - c) * 1000 for t, c in commits.items() if t in starts]
            run.record(
                "send_resume_sdk" if resume else "wake_latency_sdk",
                {
                    "workers": workers,
                    "sdk": "python",
                    "channel": channel,
                    "wake_ups": push,
                    "poll_s": 30 if push else 1,
                },
                samples_ms=samples,
                missed=n - len(samples),
                target_p99_ms=20 if push else None,
            )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--mode", choices=["enqueue", "send", "all"], default="enqueue")
    parser.add_argument("--samples", type=int, default=200, help="wake-ups per worker count")
    parser.add_argument("--workers", default="1,8", help="idle worker counts, comma-separated")
    parser.add_argument("--smoke", action="store_true", help="one worker, four samples per shape")
    args = parser.parse_args()
    counts = [1] if args.smoke else [int(c) for c in args.workers.split(",")]
    if min(counts) < 1 or args.samples < 1:
        parser.error("workers and samples must be positive")
    params = {
        "mode": args.mode,
        "samples": 4 if args.smoke else args.samples,
        "workers": counts,
        "max_gap_s": 0.05 if args.smoke else 0.5,
    }
    run_benchmark("wake_sdk", params, lambda run, url: body(run, url, params))


if __name__ == "__main__":
    main()
