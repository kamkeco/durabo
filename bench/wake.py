"""Wake-ups by idle arming (E07, docs/design/wake-arming.md section 9): latency and cost.

  uv run --project bench python bench/wake.py [--scale 1.0] [--only latency,throughput,...]

Workers here are the design's listener (section 7) for one shard, in Python: a listener session
in autocommit and READ COMMITTED that LISTENs, calls wake_arm, sleeps on a notification or backs
off, releases its key around its claim on a notification (the --latency-cases modes) and before it
runs a task, and claims on a session of its own. Every part runs in its own process
(common.parallel's model). Times are wall-clock time.time() on one machine, so producer and worker
samples compare.

  latency     a worker idles on its listener over an empty queue, and a producer enqueues one task
              at a time at random intervals (0 to 500 ms, as research/pgtask/p6_latency.py did);
              each sample is the enqueue's commit (its call returning) to the moment a worker's
              handler could start: its claim has returned the task and its release has answered.
              200 wake-ups per mode (times --scale) with 1 and 8 idle workers, per case of
              --latency-cases. The wake-up's orders of section 7, step 5: 'arm' releases the woken
              shard's key, then claims; 'claimfirst' claims first, keeping the key, then
              releases; 'parallel' sends the release and the claim at once, on the listener and
              the pool, so the path costs the slower of the two; 'armsync' is 'arm' with the
              release committed as before item 6 (b) (bench_wake_release_sync, the old body). The
              modes of a case ('/'-separated) take turns in 2 s slots of wall-clock time, every
              process switching together, so they share the machine's load, which a run per mode
              on a shared machine doesn't; a sample counts for its slot's mode, and the few whose
              commit and wake-up fall in two slots are dropped (straddled). 'listen' is today's
              always-notify, a case of its own (a session holds every arm key, so every producer
              notifies; the workers only LISTEN and claim on every notification). E07: p99 < 20 ms.
  throughput  8 producer processes, one task per transaction (enqueue) and enqueue_many(1000), the
              rounds alternating three modes: wake-ups off (the switch), arming with no worker
              armed (a busy system: every decision takes the key shared and stays silent), and
              always-notify (a session holds the arm, so every decision notifies, as today plus
              the try). Rates over each phase's actual elapsed time; medians and paired per-round
              costs against off. E07: wake-ups cost at most 10%.
  single      one producer, one task per transaction, the three modes in alternating blocks of
              100 calls: what the decision adds to a commit without contention.
  contention  arming with 8 producers on one queue (one shard, one advisory key) against 8 queues
              on 8 shards, sampling pg_stat_activity's wait events of the producers every 20 ms
              (LWLock:LockManager, Lock:advisory).
  pertask     the deferred decision on enqueue_many(1000): per-task microseconds with wake-ups
              off, arming, and always-notify (one decision per shard, not per row).
  mixed       a busy queue beside an idle one (section 11.1): one busy (8 producers, no worker:
              its workers are saturated), the other with an idle armed worker that a producer
              wakes every 0 to 500 ms. Notifications per second the idle worker gets, and its wake
              latency. Two names the old hash put on one shard (before round 4 they shared it;
              since, shards are assigned and they get two; the record says which), against two
              names on different shards whatever the mapping.
  locked      N3: wake_check over 1 and 1,000 ready rows an open transaction locks; and the
              latency from that transaction's rollback to the armed worker's claim, which its
              back-off (10 ms doubling to 1 s) bounds.

Writes bench/results/<stamp>-wake.json and prints the summary on stderr.
"""

from __future__ import annotations

import argparse
import json
import random
import statistics
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

from common import connect, log, parallel, pct, run_benchmark

CAPS = [{"task": "job", "version": 1}]
RC = "-c default_transaction_isolation=read\\ committed"
CLAIM = "select task_id, epoch, lease_token from ripresa_v1.claim(%s, %s, %s::jsonb, 1, null)"
COMPLETE = "select ripresa_v1.complete(%s, %s, %s, 'null'::jsonb)"
ENQUEUE = "select task_id from ripresa_v1.enqueue(%s, 'job', '{}', '{}')"


def channel(conn, queue: str) -> tuple[str, int]:
    ch = conn.execute("select channel from ripresa_v1.queue_channels(%s)", ([queue],)).fetchone()[0]
    return ch, int(ch.removeprefix("ripresa_wake_"))


def queues_on_shards(conn, n: int, same: bool) -> list[str]:
    """n queue names: with same, names the old mapping (a hash of the name modulo 64, before round
    4) put on one shard, found without asking queue_channels, which would give each a shard; else
    names each on a shard of its own, as queue_channels maps them."""
    if same:
        rows = conn.execute(
            """select array_agg(name order by i) from (
                 select i, 'wq' || i as name,
                        (hashtextextended('wq' || i, 0) & 9223372036854775807) % 64 as old
                 from generate_series(0, 5000) as i) as n
               group by old order by min(i) limit 1"""
        ).fetchone()[0]
        return rows[:n]
    names, seen = [], set()
    i = 0
    while len(names) < n:
        q = f"wd{i}"
        i += 1
        s = channel(conn, q)[1]
        if s in seen:
            continue
        names.append(q)
        seen.add(s)
    return names


PERIOD = 2.0  # s: the modes of an interleaved case take turns in slots of wall-clock time this long


def mode_at(cycle: list[str], t: float) -> str:
    """The mode of an interleaved case at time t (time.time()): every process agrees on it."""
    return cycle[int(t // PERIOD) % len(cycle)]


def listener(url: str, queue: str, mode: str, stop_at: float, barrier, out) -> None:
    """A worker of `queue`, section 7 for one shard. `mode` is 'listen', today's worker, which only
    LISTENs and claims on every notification; or one or more of these, '/'-separated, which take
    turns by slots of wall-clock time (mode_at), so that they share the machine's load: 'arm'
    releases the woken shard's key, then claims; 'armsync' does the same with the release
    committed as before item 6 (b), as the session's synchronous_commit has it; 'claimfirst'
    claims first, keeping the key, then releases; 'parallel' sends the release and the claim at
    once, on the listener and the pool. Records when each claimed task's handler could start (its
    claim has returned it and no release is pending), and the mode of the wake-up that claimed it."""
    lconn = connect(url, options=RC, application_name="ripresa-bench-listener")
    pool = connect(url, application_name="ripresa-bench-worker")
    me = lconn.info.backend_pid
    ch, _ = channel(pool, queue)
    work = json.dumps([{"queue": queue, "capabilities": CAPS}])
    caps = json.dumps(CAPS)
    wid = str(uuid.uuid4())
    lconn.execute(f"listen {ch}")
    flags = {"work": False, "handover": False, "notes": 0, "handovers": 0}
    key: str | None = None

    def note(n) -> None:
        if n.pid == me:
            return
        flags["notes"] += 1
        if n.payload == "handover":
            flags["handovers"] += 1
            if key != "arm":
                flags["handover"] = True
        else:
            flags["work"] = True

    def wait(seconds: float) -> None:
        # psycopg queues what arrives during other calls for the next notifies(): take those first.
        for n in lconn.notifies(timeout=0):
            note(n)
        if flags["work"] or flags["handover"]:
            return
        for n in lconn.notifies(timeout=max(0.0, seconds), stop_after=1):
            note(n)

    def release(sync: bool = False) -> None:
        nonlocal key
        if key is not None:
            lconn.execute(
                f"select * from ripresa_v1.{'bench_wake_release_sync' if sync else 'wake_release'}(%s, %s)",
                ([ch] if key == "arm" else [], [ch] if key == "cover" else []),
            ).fetchall()
            key = None

    cycle = mode.split("/")
    claims: list[tuple[str, float]] = []
    tags: dict[str, str] = {}
    delay = 0.0
    after_work = False
    woken: str | None = None  # the mode of the wake-up whose claim comes next
    beside = ThreadPoolExecutor(max_workers=1) if "parallel" in cycle else None
    stats = {"retry": 0, "locked": 0, "slowest_claim_s": 0.0, "slowest_iteration_s": 0.0}
    barrier.wait()
    last = time.time()
    while time.time() < stop_at:
        now = time.time()
        stats["slowest_iteration_s"] = max(stats["slowest_iteration_s"], round(now - last, 3))
        last = now
        sent = beside.submit(release) if beside is not None and woken == "parallel" and key is not None else None
        row = pool.execute(CLAIM, (wid, queue, caps)).fetchone()
        if sent is not None:
            sent.result()
        stats["slowest_claim_s"] = max(stats["slowest_claim_s"], round(time.time() - now, 3))
        if row and row[0] is not None:
            release()  # before the handler: claimfirst's release, or step 3 after a recheck
            claims.append((str(row[0]), time.time()))
            tags[str(row[0])] = woken or mode_at(cycle, now)
            pool.execute(COMPLETE, row).fetchall()
            delay, after_work, woken = 0.0, False, None
            continue
        if woken:
            release()  # claimfirst: the claim took nothing, so release now, then arm
            woken = None
        if mode == "listen":
            wait(min(1.0, stop_at - time.time()))
            flags["work"] = flags["handover"] = False
            continue
        if after_work:
            state = "locked"
        elif key is None:
            k, state = lconn.execute("select key, state from ripresa_v1.wake_arm(%s, %s)", ([ch], work)).fetchone()
            key = k
            if k == "arm":
                flags["handover"] = False
        else:
            state = lconn.execute("select state from ripresa_v1.wake_check(%s, %s)", ([ch], work)).fetchone()[0]
        after_work = state == "work"
        if state == "work":
            continue
        if state in ("armed", "covered", "empty"):
            delay = 0.0
            wait(min(1.0, stop_at - time.time()))  # the safety poll: 1 s
        else:  # locked, retry: back off, ended early by a notification
            stats[state] += 1
            base = 0.010 if state == "locked" else random.uniform(0.005, 0.020)
            delay = min(1.0, delay * 2 if delay else base)
            wait(min(delay, stop_at - time.time()))
        if flags["work"] or flags["handover"]:
            flags["work"] = flags["handover"] = False
            after_work = False
            woken = mode_at(cycle, time.time())
            if woken in ("arm", "armsync"):
                release(sync=woken == "armsync")
    release()
    if beside is not None:
        beside.shutdown()
    out.put({"claims": claims, "tags": tags, "notes": flags["notes"], "handovers": flags["handovers"], "stats": stats})


def producer(url: str, queue: str, n: int, max_gap: float, barrier, out) -> None:
    """Enqueues n tasks one at a time, 0 to max_gap s apart; records each commit's time."""
    conn = connect(url, application_name="ripresa-bench-producer")
    barrier.wait()
    time.sleep(3)  # the listeners connect, claim and arm first: no sample pays for their start
    commits: list[tuple[str, float]] = []
    for _ in range(n):
        time.sleep(random.uniform(0, max_gap))
        task = conn.execute(ENQUEUE, (queue,)).fetchone()[0]
        commits.append((str(task), time.time()))
    out.put({"commits": commits})


def wake_latency(url: str, queue: str, workers: int, mode: str, n: int, max_gap: float = 0.5) -> dict:
    """n wake-ups of `workers` listeners in `mode`. Samples per mode: a sample counts for its
    commit's slot when the wake-up that claimed it ran in that slot's mode too; the few that
    straddle two slots are dropped and counted."""
    stop_at = time.time() + 33 + n * max_gap / 2 * 1.5
    procs = [(url, queue, mode, stop_at)] * workers
    _, results = parallel(_dispatch, [("listener", p) for p in procs] + [("producer", (url, queue, n, max_gap))])
    commits = dict(next(r["commits"] for r in results if "commits" in r))
    claimed: dict[str, float] = {}
    tags: dict[str, str] = {}
    notes = handovers = 0
    for r in results:
        if "claims" in r:
            claimed.update(dict(r["claims"]))
            tags.update(r["tags"])
            notes += r["notes"]
            handovers += r["handovers"]
    cycle = mode.split("/")
    samples: dict[str, list[float]] = {m: [] for m in cycle}
    straddled = 0
    for t, c in commits.items():
        if t in claimed:
            if tags[t] == mode_at(cycle, c):
                samples[tags[t]].append((claimed[t] - c) * 1000)
            else:
                straddled += 1
    missed = sum(1 for t in commits if t not in claimed)
    return {"samples": samples, "missed": missed, "straddled": straddled, "notes": notes, "handovers": handovers}


def hold_arms(url: str, shards: list[int]):
    """A session holding the arm keys of `shards`: every producer of them notifies (today's always)."""
    conn = connect(url, application_name="ripresa-bench-arm-holder")
    conn.execute("select pg_try_advisory_lock(ripresa.lock_space(), 1000 + s) from unnest(%s::int[]) as s", (shards,))
    return conn


def summary(samples: list[float]) -> dict:
    return {
        "n": len(samples),
        "p50": round(pct(samples, 50) or 0, 3),
        "p95": round(pct(samples, 95) or 0, 3),
        "p99": round(pct(samples, 99) or 0, 3),
        "max": round(max(samples), 3) if samples else None,
    }


def enqueuer(url: str, queue: str, batch: int, seconds: float, barrier, out) -> None:
    """Enqueues as fast as it can for `seconds` after the start signal: enqueue, or enqueue_many."""
    conn = connect(url, application_name="ripresa-bench-producer")
    items = json.dumps([{"queue": queue, "task": "job", "payload": {"i": i}} for i in range(batch)])

    def call() -> None:
        if batch == 1:
            conn.execute(ENQUEUE, (queue,)).fetchall()
        else:
            conn.execute("select count(*) from ripresa_v1.enqueue_many(%s::jsonb)", (items,)).fetchall()

    for _ in range(5 if batch == 1 else 1):
        call()
    barrier.wait()
    stop_at = time.time() + seconds
    tasks = 0
    while time.time() < stop_at:
        call()
        tasks += batch
    out.put({"tasks": tasks, "end": time.time()})


def _dispatch(kind: str, args: tuple, barrier, out) -> None:
    {"listener": listener, "producer": producer, "enqueuer": enqueuer}[kind](*args, barrier, out)


def set_wake(url: str, on: bool) -> None:
    with connect(url) as conn:
        conn.execute("select * from ripresa_v1.configure_notifications(null, %s)", (json.dumps({"wake": on}),))


class Sampler:
    """Samples the producers' wait events in pg_stat_activity every 20 ms while it runs."""

    def __init__(self, url: str):
        self.url, self.counts, self.samples, self._stop = url, {}, 0, threading.Event()

    def __enter__(self):
        def run() -> None:
            with connect(self.url, application_name="ripresa-bench-sampler") as conn:
                while not self._stop.wait(0.02):
                    for (event,) in conn.execute(
                        "select coalesce(wait_event_type || ':' || wait_event, 'cpu') from pg_stat_activity"
                        " where application_name = 'ripresa-bench-producer' and state = 'active'"
                    ):
                        self.counts[event] = self.counts.get(event, 0) + 1
                        self.samples += 1

        self._thread = threading.Thread(target=run, daemon=True)
        self._thread.start()
        return self

    def __exit__(self, *exc) -> None:
        self._stop.set()
        self._thread.join()

    def share(self, *events: str) -> float:
        return round(sum(self.counts.get(e, 0) for e in events) / max(1, self.samples), 4)


def phase(
    url: str, queues: list[str], batch: int, seconds: float, sampler_url: str | None = None
) -> tuple[float, dict]:
    args = [("enqueuer", (url, queues[i % len(queues)], batch, seconds)) for i in range(8)]
    if sampler_url:
        with Sampler(sampler_url) as sampler:
            t0, results = parallel(_dispatch, args)
        waits = {
            "lock_manager": sampler.share("LWLock:LockManager"),
            "advisory": sampler.share("Lock:advisory"),
            "notify": sampler.share("Lock:object", "LWLock:NotifyQueue", "LWLock:NotifyBuffer", "LWLock:NotifySLRU"),
        }
    else:
        t0, results = parallel(_dispatch, args)
        waits = {}
    return sum(r["tasks"] for r in results) / (max(r["end"] for r in results) - t0), waits


def modes_compared(run, url: str, queue: str, shard: int, batch: int, rounds: int, seconds: float) -> None:
    """Off, arming (no worker armed) and always-notify, in alternating order, `rounds` each."""
    rates: dict[str, list[float]] = {"off": [], "arming": [], "always": []}
    order = ["off", "arming", "always"]
    for r in range(rounds):
        for mode in order[r % 3 :] + order[: r % 3]:
            set_wake(url, mode != "off")
            holder = hold_arms(url, [shard]) if mode == "always" else None
            try:
                rates[mode].append(phase(url, [queue], batch, seconds)[0])
            finally:
                if holder is not None:
                    holder.close()
    set_wake(url, True)
    med = {m: statistics.median(v) for m, v in rates.items()}
    for mode in ("arming", "always"):
        paired = [1 - a / o for a, o in zip(rates[mode], rates["off"], strict=True)]
        run.record(
            "throughput",
            {"producers": 8, "batch": batch, "mode": mode},
            value=med[mode],
            unit="tasks/s",
            rates=[round(x) for x in rates[mode]],
            off_rates=[round(x) for x in rates["off"]],
            cost_vs_off=round(1 - med[mode] / med["off"], 4),
            paired_costs=[round(x, 4) for x in paired],
        )


def mixed(run, url: str, same: bool, n: int) -> None:
    """A busy queue and an idle one, on one shard or two: the idle worker's notifications and latency."""
    with connect(url) as conn:
        busy, idle = queues_on_shards(conn, 2, same)
        shards = [channel(conn, busy)[1], channel(conn, idle)[1]]
    stop_at = time.time() + 33 + n * 0.25 * 1.5
    seconds = stop_at - time.time() - 20
    args = [("enqueuer", (url, busy, 1, seconds))] * 8
    args += [("listener", (url, idle, "arm", stop_at)), ("producer", (url, idle, n, 0.5))]
    _, results = parallel(_dispatch, args)
    commits = dict(next(r["commits"] for r in results if "commits" in r))
    worker = next(r for r in results if "claims" in r)
    claimed = dict(worker["claims"])
    samples = [(claimed[t] - c) * 1000 for t, c in commits.items() if t in claimed]
    first = min(commits.values())
    slowest = sorted(((claimed[t] - c) * 1000, c - first) for t, c in commits.items() if t in claimed)[-5:]
    busy_rate = sum(r["tasks"] for r in results if "tasks" in r) / seconds
    run.record(
        "mixed",
        {"names": "old hash's pair" if same else "two shards"},
        shards=shards,
        same_shard=shards[0] == shards[1],
        slowest_ms_at_s=[[round(ms), round(at, 1)] for ms, at in slowest],
        worker=worker["stats"],
        samples_ms=samples,
        missed=len(commits) - len(samples),
        idle_worker_notifications_per_s=round(worker["notes"] / (n * 0.25 + 30), 1),
        busy_tasks_per_s=round(busy_rate),
    )


def locked(run, url: str, trials: int) -> None:
    """N3: wake_check over locked rows, and the rollback-to-claim latency behind the back-off."""
    with connect(url) as conn:
        conn.execute("select ripresa_v1.put_queue('lk', '{}')")
        ch, _ = channel(conn, "lk")
        work = json.dumps([{"queue": "lk", "capabilities": CAPS}])
        for rows in (1, 1000):
            conn.execute(
                "select count(*) from ripresa_v1.enqueue_many((select jsonb_agg(jsonb_build_object("
                "'queue', 'lk', 'task', 'job', 'payload', '{}'::jsonb)) from generate_series(1, %s)))",
                (rows,),
            )
            lockr = connect(url)
            lockr.execute("begin")
            lockr.execute(
                "select count(*) from (select 1 from ripresa.tasks"
                " where queue = 'lk' and state = 'ready' for no key update) as x"
            )
            w = connect(url, options=RC)
            assert w.execute("select state from ripresa_v1.wake_arm(%s, %s)", ([ch], work)).fetchone()[0] == "locked"
            samples = []
            for _ in range(50):
                t = time.perf_counter()
                w.execute("select state from ripresa_v1.wake_check(%s, %s)", ([ch], work)).fetchall()
                samples.append((time.perf_counter() - t) * 1000)
            run.record("locked_check", {"locked_rows": rows}, samples_ms=samples)
            lockr.execute("rollback")
            lockr.close()
            w.close()
            conn.execute("delete from ripresa.tasks where queue = 'lk'")
    # Rollback to claim: the queue is paused while the row is enqueued and locked, then unpaused, so
    # the armed worker wakes, finds the row locked and backs off until the rollback.
    stop_at = time.time() + 20 + trials * 3 * 5
    holds = [0.1, 1.0, 3.0]
    rollbacks: list[tuple[str, float, float]] = []

    def drive() -> None:
        with connect(url) as admin:
            time.sleep(3)
            for i in range(trials * len(holds)):
                hold = holds[i % len(holds)]
                admin.execute("select ripresa_v1.put_queue('lr', '{\"paused\": true}')")
                task = admin.execute(ENQUEUE, ("lr",)).fetchone()[0]
                lockr = connect(url)
                lockr.execute("begin")
                lockr.execute("select 1 from ripresa.tasks where id = %s for no key update", (task,))
                admin.execute("select ripresa_v1.put_queue('lr', '{\"paused\": false}')")
                time.sleep(hold)
                lockr.execute("rollback")
                rollbacks.append((str(task), hold, time.time()))
                lockr.close()
                time.sleep(1.5)

    with connect(url) as conn:
        conn.execute("select ripresa_v1.put_queue('lr', '{}')")
    driver = threading.Thread(target=drive)
    driver.start()
    _, results = parallel(_dispatch, [("listener", (url, "lr", "arm", stop_at))])
    driver.join()
    claimed = dict(results[0]["claims"])
    for hold in holds:
        samples = [(claimed[t] - at) * 1000 for t, h, at in rollbacks if h == hold and t in claimed]
        run.record("rollback_to_claim", {"held_s": hold}, samples_ms=samples)


LABELS = {
    "arm": "arming",
    "armsync": "arming",
    "claimfirst": "claim-first",
    "parallel": "parallel",
    "listen": "always-notify",
}
# wake_release as it was before item 6 (b): its commit takes the session's synchronous_commit.
SYNC_RELEASE = """
create or replace function ripresa_v1.bench_wake_release_sync(p_armed text[], p_covered text[])
returns setof text
language plpgsql volatile security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
begin
  return query select * from ripresa.wake_give_up(
    ripresa.wake_shards_of('armed', p_armed), ripresa.wake_shards_of('covered', p_covered), true);
end $$"""


def body(run, url: str, scale: float, only: set[str], cases: list[str]) -> None:
    with connect(url) as conn:
        for q in ("wq", "enq"):
            conn.execute("select ripresa_v1.put_queue(%s, '{}')", (q,))
        wq_shard = channel(conn, "wq")[1]
        enq_shard = channel(conn, "enq")[1]
        one = ["wone"]  # 8 producers on one queue: one shard, one advisory key
        eight = queues_on_shards(conn, 8, same=False)
    n = max(20, int(200 * scale))
    rounds = max(3, int(6 * scale))
    if "latency" in only:
        with connect(url) as conn:
            conn.execute(SYNC_RELEASE)
        for workers in (1, 8):
            for case in cases:
                holder = hold_arms(url, [wq_shard]) if case == "listen" else None
                try:
                    r = wake_latency(url, "wq", workers, case, n * len(case.split("/")))
                finally:
                    if holder is not None:
                        holder.close()
                for mode, samples in r["samples"].items():
                    run.record(
                        "wake_latency",
                        {
                            "workers": workers,
                            "mode": LABELS[mode],
                            "release_commit": "on" if mode == "armsync" else "off",
                            "case": case,
                        },
                        samples_ms=samples,
                        missed=r["missed"],
                        straddled=r["straddled"],
                        notifications=r["notes"],
                        handovers=r["handovers"],
                    )
    if "throughput" in only:
        modes_compared(run, url, "enq", enq_shard, 1, rounds, 3.0)
        modes_compared(run, url, "enq", enq_shard, 1000, rounds, 4.0)
    if "single" in only:
        # One producer, one task per transaction: what the decision adds to each commit, without
        # 8 producers' contention, in blocks of 100 calls alternating the three modes.
        per1: dict[str, list[float]] = {"off": [], "arming": [], "always": []}
        with connect(url) as conn:
            for _ in range(max(10, int(20 * scale))):
                for mode in ("off", "arming", "always"):
                    set_wake(url, mode != "off")
                    holder = hold_arms(url, [enq_shard]) if mode == "always" else None
                    for _ in range(100):
                        t = time.perf_counter()
                        conn.execute(ENQUEUE, ("enq",)).fetchall()
                        per1[mode].append((time.perf_counter() - t) * 1000)
                    if holder is not None:
                        holder.close()
        set_wake(url, True)
        for mode, samples in per1.items():
            run.record("enqueue_one_producer", {"mode": mode}, samples_ms=samples)
    if "contention" in only:
        for label, queues in (("one queue", one), ("eight shards", eight)):
            rate, waits = phase(url, queues, 1, 5.0, sampler_url=url)
            run.record("contention", {"producers": 8, "keys": label}, value=rate, unit="tasks/s", waits=waits)
    if "pertask" in only:
        with connect(url) as conn:
            items = json.dumps([{"queue": "enq", "task": "job", "payload": {"i": i}} for i in range(1000)])
            per: dict[str, list[float]] = {"off": [], "arming": [], "always": []}
            for _ in range(max(10, int(30 * scale))):
                for mode in ("off", "arming", "always"):
                    set_wake(url, mode != "off")
                    holder = hold_arms(url, [enq_shard]) if mode == "always" else None
                    t = time.perf_counter()
                    conn.execute("select count(*) from ripresa_v1.enqueue_many(%s::jsonb)", (items,)).fetchall()
                    per[mode].append((time.perf_counter() - t) * 1000)
                    if holder is not None:
                        holder.close()
            set_wake(url, True)
            for mode, samples in per.items():
                run.record(
                    "enqueue_many_1000",
                    {"mode": mode},
                    samples_ms=samples,
                    per_task_us_p50=round(statistics.median(samples), 3),
                )
    if "mixed" in only:
        mixed(run, url, True, n)
        mixed(run, url, False, n)
    if "locked" in only:
        locked(run, url, max(2, int(5 * scale)))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--scale", type=float, default=1.0, help="multiplies samples and rounds")
    parser.add_argument("--only", default="latency,throughput,single,contention,pertask,mixed,locked")
    parser.add_argument(
        "--latency-cases",
        default="arm/claimfirst/parallel/armsync,listen",
        help="latency's cases, in order, each run with 1 and 8 workers: listen, or modes taking turns, "
        "'/'-separated, of arm, armsync, claimfirst and parallel",
    )
    args = parser.parse_args()
    only = set(args.only.split(","))
    cases = args.latency_cases.split(",")
    for case in cases:
        modes = case.split("/")
        if case != "listen" and not all(m in LABELS and m != "listen" for m in modes):
            parser.error(f"--latency-cases: unknown case {case}")
    params = {"scale": args.scale, "parts": sorted(only), "latency_cases": cases}
    run_benchmark("wake", params, lambda run, url: body(run, url, args.scale, only, cases))
    log("done")


if __name__ == "__main__":
    main()
