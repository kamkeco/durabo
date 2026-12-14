"""A rate limit's achieved rate and its worst 1 s window under sustained demand (E09's third "done when").

  uv run --project bench python bench/flow_rates.py [--rate 200] [--burst 200] [--workers 8]
                                                    [--seconds 60] [--backlog held|ready]

This follows e2e/tests/flow/rates-heavy.e2e.ts (.ael/limits.k, invariant.admission_order).
In one database, queue `own` has --rate starts a second with --burst on its own limit. Queue `key`
has the same limit on one key (every task of key k). Each gets a backlog of 1.5 x seconds x rate.
The default `held` backlog is enqueued once setup claims have spent the burst and the bucket parked a
task, so every task is held at once; `ready` enqueues it first, the shape of a rate put on a queue
with a ready backlog, which claims park at most 100 a claim (what the bucket admits meanwhile keeps
its place in claim order, ahead of that backlog: G1b). Then --workers processes, each on its own
READ COMMITTED connection, claim up to 100 tasks from each queue in turn and complete them at once
(one statement), a thread runs tick every 20 ms and another enqueues 50 tasks a second to each
queue, until both queues' first starts are --seconds and 1.5 s ago. A start's time is the fence time
the bucket spent at: the claim's lease_expires_at less its lease.

Recorded for each queue: the starts in the --seconds from its first start and the achieved rate,
against the bounds 0.99 x seconds x rate and seconds x rate + burst; the worst 1 s window (at most
rate + burst); the held tasks without a due time at the end (0) and the tasks left (above 0: demand
above the rate throughout). Run the Done-when with --seconds 600, then --rate 1000 --burst 1000
(8 shards) and --workers 32.
"""

from __future__ import annotations

import argparse
import bisect
import datetime as dt
import json
import multiprocessing
import queue
import time
import uuid
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait

from common import ENQUEUE_MANY, connect, enqueue_backlog, log, run_benchmark

CAPS = json.dumps([{"task": "job", "version": 1}])
LEASE_MS = 600_000
BATCH = 100
ENQUEUED_PER_S = 50
QUEUES = {"own": None, "key": "k"}
CLAIM = (
    "select task_id, epoch, lease_token, lease_expires_at from ripresa_v1.claim(%s, %s, %s::jsonb, %s, %s)"
    " where task_id is not null"
)
COMPLETE = """select count(*) from unnest(%s::uuid[], %s::bigint[], %s::uuid[]) as c (id, epoch, token),
  lateral ripresa_v1.complete(c.id, c.epoch, c.token, 'null'::jsonb) as s"""


def options(queue: str) -> dict:
    key = QUEUES[queue]
    return {} if key is None else {"concurrency_key": key}


def settings(queue: str, rate: int, burst: int) -> dict:
    if QUEUES[queue] is None:
        return {"rate_limit": rate, "rate_burst": burst}
    return {"rate_limit_per_key": rate, "rate_burst_per_key": burst}


def claim_and_complete(conn, worker: str, queue: str) -> list[float]:
    """One claim of up to BATCH tasks, completed at once: the starts' times, µs since the epoch."""
    rows = conn.execute(CLAIM, (worker, queue, CAPS, BATCH, LEASE_MS)).fetchall()
    if rows:
        conn.execute(COMPLETE, ([r[0] for r in rows], [r[1] for r in rows], [r[2] for r in rows]))
    return [(r[3] - dt.timedelta(milliseconds=LEASE_MS)).timestamp() * 1e6 for r in rows]


def hold_from_the_start(url: str, queue: str, burst: int) -> None:
    """Spends the bucket's burst with setup claims, back to back (they outpace the refill), until
    the bucket holds tasks; completes what they started after. Tasks still ready then are ahead of
    the backlog in claim order and part of the demand (G1b: what the bucket admits keeps its place,
    so a claim that fills up with admitted tasks parks nothing, and at 1,000 a second waiting for no
    ready task left raced the refill)."""
    with connect(url) as conn:
        worker = str(uuid.uuid4())
        claimed: list[tuple] = []
        # Claims of 1,000 a round: 100 didn't outpace a refill of 1,000 a second on a loaded machine.
        setup_batch = 1_000
        enqueue_backlog(url, queue, 2 * burst + setup_batch, conns=1, options=options(queue))
        for _ in range(1_000):
            claimed.extend(conn.execute(CLAIM, (worker, queue, CAPS, setup_batch, LEASE_MS)).fetchall())
            held, ready = conn.execute(
                """select count(*) filter (where state = 'held'), count(*) filter (where state = 'ready')
                   from ripresa.tasks where queue = %s and state in ('held', 'ready')""",
                (queue,),
            ).fetchone()
            if held > 0:
                break
            if ready < setup_batch:
                enqueue_backlog(url, queue, 2 * burst + setup_batch, conns=1, options=options(queue))
        else:
            raise RuntimeError(f"{queue}: the setup claims left no task held")
        for i in range(0, len(claimed), 1_000):
            part = claimed[i : i + 1_000]
            conn.execute(COMPLETE, ([r[0] for r in part], [r[1] for r in part], [r[2] for r in part]))


def worker_main(url: str, stop, out) -> None:
    with connect(url, application_name="ripresa-bench-rates-worker") as conn:
        conn.execute("set default_transaction_isolation = 'read committed'")
        me = str(uuid.uuid4())
        starts: dict[str, list[float]] = {q: [] for q in QUEUES}
        while not stop.is_set():
            got = 0
            for q in QUEUES:
                mine = claim_and_complete(conn, me, q)
                if mine and not starts[q]:
                    out.put((q, mine[0]))
                starts[q].extend(mine)
                got += len(mine)
            if got == 0:
                time.sleep(0.002)
    out.put((None, starts))


def worst_window(starts: list[float]) -> int:
    """The most starts in any half-open 1 s window (two pointers over the sorted times)."""
    worst = 0
    j = 0
    for i, s in enumerate(starts):
        while starts[j] <= s - 1e6:
            j += 1
        worst = max(worst, i - j + 1)
    return worst


def measure(url, args, admin):
    """Watch both background loops and all workers until the last report is in."""
    ctx = multiprocessing.get_context("spawn")
    stop = ctx.Event()
    out = ctx.Queue()
    procs = [ctx.Process(target=worker_main, args=(url, stop, out)) for _ in range(args.workers)]

    def ticker() -> None:
        with connect(url, connect_timeout=10, options="-c statement_timeout=30000") as c:
            while not stop.is_set():
                c.execute("select ripresa_v1.tick(null, 250)")
                stop.wait(0.02)

    def producer() -> None:
        with connect(url, connect_timeout=10, options="-c statement_timeout=30000") as c:
            while not stop.is_set():
                for q in QUEUES:
                    c.execute(
                        ENQUEUE_MANY,
                        {"queue": q, "task": "job", "options": json.dumps(options(q)), "n": ENQUEUED_PER_S // 10},
                    )
                stop.wait(0.1)

    def check_workers(*, stopping=False):
        for p in procs:
            if p.exitcode is not None and not (stopping and p.exitcode == 0):
                raise RuntimeError(f"rates worker {p.pid} exited with code {p.exitcode}")

    try:
        deadline = time.monotonic() + 60
        for p in procs:
            p.start()
        with ThreadPoolExecutor(max_workers=2) as pool:
            try:
                loops = [pool.submit(ticker), pool.submit(producer)]
                firsts = {}
                while True:
                    for loop in loops:
                        if loop.done():
                            loop.result()  # propagate its exception
                            raise RuntimeError("rates background thread exited early")
                    check_workers()
                    # The first report from each queue suffices to bound the run.
                    # Compute the exact window from all workers' starts below.
                    if len(firsts) < len(QUEUES):
                        if time.monotonic() >= deadline:
                            raise TimeoutError("workers did not start both queues within 60 seconds")
                        try:
                            q, first = out.get(timeout=0.2)
                        except queue.Empty:
                            continue
                        firsts[q] = min(first, firsts.get(q, first))
                        continue
                    now = admin.execute("select extract(epoch from clock_timestamp())::float8 * 1e6").fetchone()[0]
                    if now >= max(firsts.values()) + (args.seconds + 1.5) * 1e6:
                        break
                    wait(loops, timeout=0.5, return_when=FIRST_COMPLETED)
            finally:
                stop.set()
        for loop in loops:
            loop.result()  # also catch a failure racing the last clock sample

        # Drain large replies before joining: the queue's feeder can block on a full pipe.
        starts: dict[str, list[float]] = {q: [] for q in QUEUES}
        deadline = time.monotonic() + 120
        reports = 0
        while reports < len(procs):
            check_workers(stopping=True)
            if time.monotonic() >= deadline:
                raise TimeoutError("missing rates worker report")
            try:
                label, data = out.get(timeout=0.2)
            except queue.Empty:
                continue
            if label is None:
                reports += 1
                for q, mine in data.items():
                    starts[q].extend(mine)
        for p in procs:
            p.join(timeout=max(0, deadline - time.monotonic()))
            if p.exitcode != 0:
                raise RuntimeError(f"rates worker {p.pid} failed to finish cleanly (exit code {p.exitcode})")
        return starts
    finally:
        stop.set()
        deadline = time.monotonic() + 2
        for p in procs:
            if p.pid is not None:
                p.join(timeout=max(0, deadline - time.monotonic()))
                if p.is_alive():
                    p.kill()
                    p.join()
        out.close()
        out.join_thread()


def shape(run, url: str, args, admin) -> None:
    backlog = int(1.5 * args.seconds * args.rate)
    for q in QUEUES:
        admin.execute("select ripresa_v1.put_queue(%s, %s::jsonb)", (q, json.dumps(settings(q, args.rate, args.burst))))
        if args.backlog == "held":
            hold_from_the_start(url, q, args.burst)
        took = enqueue_backlog(url, q, backlog, options=options(q))
        log(f"{q}: {backlog} tasks enqueued ({args.backlog}) in {took:.1f} s")
    admin.execute("vacuum (analyze) ripresa.tasks")
    after = admin.execute("select extract(epoch from clock_timestamp())::float8 * 1e6").fetchone()[0]

    starts = measure(url, args, admin)
    admin.execute("select ripresa_v1.tick(null, 1000)")

    for q in QUEUES:
        mine = sorted(s for s in starts[q] if s > after)
        t0 = mine[0]
        n = bisect.bisect_left(mine, t0 + args.seconds * 1e6)
        held_without_due, left = admin.execute(
            """select (select count(*) from ripresa.tasks as h
                       left join ripresa.flow_rates as b on b.id = h.held_by and b.shard = 0
                       where h.queue = %(q)s and h.state = 'held' and b.held_due is null),
                      (select count(*) from ripresa.tasks as h
                       where h.queue = %(q)s and h.state in ('ready', 'held'))""",
            {"q": q},
        ).fetchone()
        lower = 0.99 * args.seconds * args.rate
        upper = args.seconds * args.rate + args.burst
        worst = worst_window(mine)
        holds = lower <= n <= upper and worst <= args.rate + args.burst and held_without_due == 0 and left > 0
        labels = {
            "queue": q,
            "rate": args.rate,
            "burst": args.burst,
            "workers": args.workers,
            "seconds": args.seconds,
            "backlog": args.backlog,
        }
        run.record(
            "flow_rates",
            labels,
            value=n / args.seconds,
            unit="starts/s",
            starts=n,
            lower=lower,
            upper=upper,
            worst_1s=worst,
            window_bound=args.rate + args.burst,
            held_without_due=held_without_due,
            left=left,
            holds=holds,
        )
        log(
            f"{q}: {n} starts in {args.seconds} s ({n / args.seconds:.2f}/s; bounds {lower:.0f} to {upper}), worst 1 s "
            f"window {worst} (bound {args.rate + args.burst}), held without a due time {held_without_due}, "
            f"left {left}: {'holds' if holds else 'FAILS'}"
        )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--rate", type=int, default=200)
    parser.add_argument("--burst", type=int, default=200)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--backlog", choices=("held", "ready"), default="held")
    parser.add_argument("--smoke", action="store_true")
    args = parser.parse_args()
    if args.smoke:
        args.seconds, args.rate, args.burst, args.workers = 4, 20, 20, 2
    if min(args.seconds, args.rate, args.burst, args.workers) < 1:
        parser.error("seconds, rate, burst and workers must be positive")

    def body(run, url):
        with connect(url) as admin:
            shape(run, url, args, admin)

    run_benchmark("flow_rates", vars(args), body)


if __name__ == "__main__":
    main()
