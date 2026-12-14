"""Warmed SDK fleet comparison and wake fan-out sweep (E07, S5b/c). See bench/README.md."""

from __future__ import annotations

import argparse
import asyncio
import itertools
import logging
import multiprocessing as mp
import os
import re
import time
from bisect import bisect_left
from collections import Counter, defaultdict
from pathlib import Path
from statistics import median
from time import monotonic as now

from psycopg import sql
from psycopg.types.json import Jsonb

from common import connect, log, run_benchmark, summarize
from evidence import interval

PRODUCERS = 8
CTX = mp.get_context("spawn")
POINTS = "16:8,16:16,16:32,16:64,16:128,16:256,4:8,4:64"


def cpu(postmaster, processes):
    """Busy cores on the machine, in PostgreSQL (including reaped children) and outside the run."""
    fields = list(map(int, Path("/proc/stat").read_text().splitlines()[0].split()[1:]))
    busy = sum(fields[:3] + fields[5:8])
    server = clients = 0
    for path in Path("/proc").glob("[0-9]*/stat"):
        try:
            row = path.read_text().rsplit(")", 1)[1].split()
        except OSError:
            continue
        pid = int(path.parent.name)
        if pid == postmaster:
            server += sum(map(int, row[11:15]))
        elif int(row[1]) == postmaster:
            server += sum(map(int, row[11:13]))
        elif pid in processes:
            clients += sum(map(int, row[11:13]))
    return {"machine_cpu": busy, "server_cpu": server, "outside_cpu": busy - server - clients}


def worker(url, queue, push, ready, stop, out):
    """Instrument the unmodified SDK in this worker process only. Keep IPC out of the hot path."""
    import ripresa
    from ripresa import _lease, _listener, _worker

    events = defaultdict(list)
    starts, lost, renewals = {}, [], Counter()
    claim, report = _worker.Worker._claim, _worker.Worker._reported
    call, renew = _listener.Listener._call, _lease.Keeper._renew

    async def counted_claim(self, *args, **kwargs):
        got = await claim(self, *args, **kwargs)
        events["took" if got.slots else "empty_claims"].append(now())
        return got

    async def counted_call(self, stmt, *args, **kwargs):
        t = now()
        try:
            return await call(self, stmt, *args, **kwargs)
        finally:
            if stmt is _listener.WAKE_ARM:
                events["arms"].append(t)
                events["arm_ends"].append(now())
            elif stmt is _listener.WAKE_RELEASE:
                events["releases"].append(t)

    def counted_renew(self, leases):
        events["renews"].append(now())
        rows, sent = renew(self, leases)
        renewals.update(r["status"] for r in rows)
        return rows, sent

    def counted_report(self, lease, final):
        if final:
            events["completes"].append(now())
        return report(self, lease, final)

    class Lost(logging.Handler):
        def emit(self, record):
            if match := re.search(r"lost the lease of task ([0-9a-f-]+)", record.getMessage()):
                lost.append((now(), match[1]))

    logging.getLogger().addHandler(logging.StreamHandler())
    logging.getLogger().addHandler(Lost())
    _worker.Worker._claim, _worker.Worker._reported = counted_claim, counted_report
    _listener.Listener._call, _lease.Keeper._renew = counted_call, counted_renew
    app = ripresa.App(url)

    @app.task("job", queue=queue)
    async def job(ctx: ripresa.Context, payload: dict) -> None:
        starts.setdefault((payload["p"], payload["n"]), now())

    async def main():
        w = app.worker(queues=[queue], handle_signals=False, wake_ups=push)
        runner = asyncio.ensure_future(w.run())
        await asyncio.sleep(2)
        ready.release()
        while not stop.is_set() and not runner.done():
            await asyncio.sleep(0.05)
        w.stop()
        await runner
        await app.close()

    asyncio.run(main())
    out.put((starts, events, lost, renewals))


def producer(url, queues, p, control, ready, stop, out):
    calls = []
    rate = 0
    with connect(url) as conn:
        ready.release()
        while not stop.is_set():
            total, target, epoch = control[:]
            if not total:
                time.sleep(0.01)
                continue
            if rate != total:
                rate, due = total, epoch + p / total
            delay = due - now()
            if delay > 0:
                time.sleep(min(delay, 0.02))
                continue  # re-read target even at slow rates
            n = len(calls)
            t = now()
            conn.execute("select ripresa_v1.enqueue(%s, 'job', %s)", (queues[int(target)], Jsonb({"p": p, "n": n})))
            calls.append((t, now(), p, n, int(target)))
            due += PRODUCERS / total
    out.put(calls)


def listen(url, channels, ready, stop, out):
    events = defaultdict(list)
    with connect(url) as conn:
        for channel in channels:
            conn.execute(sql.SQL("listen {}").format(sql.Identifier(channel)))
        ready.release()
        while not stop.is_set():
            for msg in conn.notifies(timeout=0.1):
                events["handovers" if msg.payload == "handover" else "notifies"].append(now())
    out.put(events)


class Group:
    """Collect process reports before joining, including when a K=16 fleet is replaced."""

    def __init__(self, target, jobs, procs):
        self.stop, self.out, ready = CTX.Event(), CTX.Queue(), CTX.Semaphore(0)
        self.children = []
        for args in jobs:
            child = CTX.Process(target=target, args=(*args, ready, self.stop, self.out), daemon=True)
            child.start()
            self.children.append(child)
            procs.append(child)
        for _ in self.children:
            if not ready.acquire(timeout=60):
                raise RuntimeError(f"{target.__name__} failed to start")

    def close(self):
        self.stop.set()
        reports = [self.out.get(timeout=120) for _ in self.children]
        for child in self.children:
            child.join(timeout=10)
            if child.exitcode != 0:
                raise RuntimeError(f"{child.name} failed or timed out")
        return reports


def channels_for(conn, queues):
    channels = []
    for i, queue in enumerate(queues):
        while True:
            conn.execute("select ripresa_v1.put_queue(%s, '{}')", (queue,))
            ch = conn.execute("select channel from ripresa_v1.queue_channels(array[%s])", (queue,)).fetchone()[0]
            if ch not in channels:
                break
            queue += "x"
        queues[i] = queue
        channels.append(ch)
    return channels


def measure(conn, url, k, rates, args, procs):
    paired = rates is None
    queues = [f"ab{k}", f"control{k}"] if paired else [f"sweep{k}"]
    channels = channels_for(conn, queues)
    postmaster = int(Path(f"/proc/{conn.info.backend_pid}/stat").read_text().rsplit(")", 1)[1].split()[1])
    observer = Group(listen, [(url, channels)], procs)
    control = CTX.Array("d", 3)
    windows, reports = [], defaultdict(list)
    fleets = {0: Group(worker, [(url, queues[0], True)] * k, procs)}
    writers = Group(producer, [(url, queues, p, control) for p in range(PRODUCERS)], procs)

    def retire(index):
        # No more producers target this queue. Let in-flight tasks finish before stopping.
        deadline = now() + 60
        while conn.execute(
            "select exists(select from ripresa.tasks where queue=%s and state in ('ready','running'))",
            (queues[index],),
        ).fetchone()[0]:
            if now() > deadline:
                raise TimeoutError(f"{queues[index]} did not drain")
            time.sleep(0.05)
        reports[index].extend(fleets.pop(index).close())

    def switch(spec, total):
        index = int(spec == "C")
        conn.execute("select ripresa_v1.configure_notifications(null, %s)", (Jsonb({"wake": spec != "B"}),))
        # Where both fleets fit, leave producers on A/B until the poll-only workers are ready.
        if index and k < 16 and index not in fleets:
            fleets[index] = Group(worker, [(url, queues[index], False)] * k, procs)
        if control[0] != total:
            control[:] = [total, index, now() + 0.05]
        else:
            control[1] = index
        # K=16 cannot fit both fleets on the 200-connection server. Keep producers running.
        if 1 - index in fleets and (k >= 16 or not index):
            retire(1 - index)
        if index not in fleets:
            fleets[index] = Group(worker, [(url, queues[index], not index)] * k, procs)
        time.sleep(args.warm)

    def window(spec, total, r):
        if any(p.exitcode is not None for group in [writers, observer, *fleets.values()] for p in group.children):
            raise RuntimeError("benchmark child exited early")
        pids = {os.getpid(), *(p.pid for p in procs if p.is_alive())}
        before = cpu(postmaster, pids)
        t0 = now()
        time.sleep(args.phase)
        t1 = now()
        after = cpu(postmaster, pids)
        ticks = os.sysconf("SC_CLK_TCK") * (t1 - t0)
        power = [p.read_text().strip() for p in Path("/sys/class/power_supply").glob("*/online")]
        windows.append(
            dict(
                fleet=spec,
                total=total,
                round=r,
                start=t0,
                end=t1,
                power=power,
                **{key: (after[key] - before[key]) / ticks for key in before},
            )
        )
        log(f"K={k} {spec} {total:g}/s round {r} server {windows[-1]['server_cpu']:.2f} cores")

    if paired:
        for spec in "ABC":  # exercise each fleet once before the paired rounds
            switch(spec, args.pace * PRODUCERS)
            time.sleep(min(1, args.phase))
        orders = list(itertools.permutations("ABC"))
        for r in range(args.rounds or 16):
            for spec in orders[r % len(orders)]:
                switch(spec, args.pace * PRODUCERS)
                window(spec, args.pace * PRODUCERS, r)
    else:
        for total in rates:
            switch("A", total)
            for r in range(args.rounds or 3):
                window("A", total, r)

    calls = sorted(itertools.chain.from_iterable(writers.close()))
    for index in list(fleets):
        retire(index)
    return windows, reports, calls, observer.close()[0]


def analyse(run, conn, k, paired, windows, reports, calls, notifications):
    events = [defaultdict(list), defaultdict(list)]
    starts, lost, renewals = {}, [], Counter()
    for index, fleet in reports.items():
        for tasks, times, warnings, statuses in fleet:
            starts.update(tasks)
            renewals.update(statuses)
            for t, task in warnings:
                state = conn.execute("select state from ripresa_v1.task(%s)", (task,)).fetchone()
                lost.append({"time": t, "task": task, "state": state[0] if state else None})
            for key, ts in times.items():
                events[index][key].extend(ts)
        for ts in events[index].values():
            ts.sort()

    call_times = [c[0] for c in calls]
    commits = sorted(c[1] for c in calls)
    notices = sorted(notifications["notifies"] + notifications["handovers"])
    groups = defaultdict(list)
    for w in windows:
        a, b = w["start"], w["end"]
        index = int(w["fleet"] == "C")
        times = events[index]
        selected = calls[bisect_left(call_times, a) : bisect_left(call_times, b)]
        if not selected or any(c[-1] != index for c in selected):
            raise RuntimeError("empty window or producer still targeting a different fleet")
        records = []
        for t, end, p, n, _ in selected:
            handler = starts.get((p, n))
            # An arm overlaps if more arms have begun by end than have ended before t.
            overlap = bisect_left(times["arms"], end) > bisect_left(times["arm_ends"], t)
            # S5b allowed up to 20 ms for the plain listener to observe a notification.
            i = bisect_left(notices, t)
            near_notify = i < len(notices) and notices[i] <= end + 0.020
            latency = None if handler is None else (handler - end) * 1000
            records.append([p, n, t, (end - t) * 1000, latency, overlap, near_notify])
        w["calls"] = records
        w["call_ms"] = summarize([c[3] for c in records])
        w["latency_ms"] = summarize([c[4] for c in records if c[4] is not None])
        w["missed"] = len(records) - w["latency_ms"]["n"]
        # Attribute latency by call start, but throughput by observed commit in the window.
        w["commits"] = bisect_left(commits, b) - bisect_left(commits, a)
        w["enq_s"] = w["commits"] / (b - a)
        if not w["enq_s"]:
            raise RuntimeError("no commits in measurement window")
        for key in ("took", "empty_claims", "arms", "releases", "renews", "completes", "notifies", "handovers"):
            ts = notifications[key] if key in ("notifies", "handovers") else times[key]
            w[key + "_s"] = (bisect_left(ts, b) - bisect_left(ts, a)) / (b - a)
        w["claims_s"] = w["empty_claims_s"] + w["took_s"]
        w["overhead_s"] = w["arms_s"] + w["empty_claims_s"]
        w["work_s"] = w["took_s"] + w["completes_s"]
        w["notify_share"] = w["notifies_s"] / w["enq_s"]
        groups[w["fleet"], w["total"]].append(w)

    run.data.setdefault("traces", []).append(
        {
            "workers": k,
            "windows": windows,
            "lost": lost,
            "renewals": dict(renewals),
            "fields": [
                "producer",
                "sequence",
                "start_s",
                "duration_ms",
                "enqueue_to_start_ms",
                "overlaps_arm",
                "near_notify",
            ],
        }
    )
    for (spec, total), group in groups.items():
        metrics = {key: median(w[key] for w in group) for key in group[0] if key.endswith(("_s", "_cpu", "_share"))}
        latencies = [c[4] for w in group for c in w["calls"] if c[4] is not None]
        run.record(
            "wake_fleet" if paired else "wake_fanout",
            {"workers": k, "fleet": spec, "total": total},
            samples_ms=latencies,
            # Retained when the publication file drops the per-call traces. Calls are
            # selected by start time, throughput by commit time, so the counts may differ.
            rounds=[
                {
                    "round": w["round"],
                    "seconds": w["end"] - w["start"],
                    "calls": w["call_ms"]["n"],
                    "starts": w["latency_ms"]["n"],
                    "commits": w["commits"],
                    "call_mean_ms": w["call_ms"]["mean"],
                }
                for w in group
            ],
            missed=sum(w["missed"] for w in group),
            call_mean_ms=median(w["call_ms"]["mean"] for w in group),
            overhead_per_work=metrics["overhead_s"] / metrics["work_s"] if metrics["work_s"] else None,
            **metrics,
        )
    if paired:
        total = windows[0]["total"]
        for test, ref in (("A", "C"), ("A", "B"), ("B", "C")):
            costs, rates = [], []
            for a, b in zip(groups[test, total], groups[ref, total], strict=True):
                costs.append(1 - b["call_ms"]["mean"] / a["call_ms"]["mean"])
                rates.append(1 - a["enq_s"] / b["enq_s"])
            run.record(
                "wake_pair",
                {"workers": k, "pair": test + "-" + ref},
                call_cost=interval(costs),
                throughput_cost=interval(rates),
                paired_costs=costs,
                paired_throughput_costs=rates,
            )


def body(run, url, args):
    jobs = []
    if args.mode != "fanout":
        jobs.extend((int(k), None) for k in args.ks.split(","))
    if args.mode != "fleets":
        sweep = defaultdict(list)
        for point in args.points.split(","):
            k, rate = point.split(":")
            sweep[int(k)].append(float(rate))
        jobs.extend(sweep.items())
    with connect(url) as conn:
        for k, rates in jobs:
            if k < 1 or (rates and min(rates) <= 0):
                raise ValueError("worker counts and rates must be positive")
            procs = []
            try:
                analyse(run, conn, k, rates is None, *measure(conn, url, k, rates, args, procs))
            finally:
                for proc in procs:
                    if proc.is_alive():
                        proc.kill()
                    proc.join()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=["fleets", "fanout", "all"], default="all")
    parser.add_argument("--ks", default="16,4", help="fleet sizes for the paired comparison")
    parser.add_argument("--pace", type=float, default=50, help="each producer's tasks/s for the comparison")
    parser.add_argument("--points", default=POINTS, help="fan-out sweep as workers:total-tasks-per-second")
    parser.add_argument("--warm", type=float, default=3)
    parser.add_argument("--phase", type=float, default=4)
    parser.add_argument("--rounds", type=int, help="default 16 for fleets, 3 for fanout")
    parser.add_argument("--smoke", action="store_true")
    args = parser.parse_args()
    if args.smoke:
        args.ks, args.pace, args.points, args.rounds = "2", 4, "2:2,2:32", 1
        args.warm, args.phase = 1.5, 1
    if min(args.pace, args.phase, args.warm) <= 0 or (args.rounds is not None and args.rounds < 1):
        parser.error("pace, durations and rounds must be positive")
    run_benchmark("wake_cost", {"producers": PRODUCERS, **vars(args)}, lambda run, url: body(run, url, args))


if __name__ == "__main__":
    main()
