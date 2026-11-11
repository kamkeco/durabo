"""The CI regression gate: a small, fast run of the steadiest numbers, checked against
bench/gate-baseline.json. bench/README.md explains the choice of numbers and thresholds.

  uv run --project bench python bench/gate.py                    measure and check
  uv run --project bench python bench/gate.py --write-baseline   measure and rewrite the baseline

Two databases: S with 2,000 ready tasks and L with 100,000, so each has an index of its own size.

  claim_buffers                  buffers of a claim (limit 1) on L
  claim_buffers_growth           that over the same on S: 1.0 is constant cost
  claim_locked10_buffers         buffers of a claim on L past 10 heads another transaction holds
  claim_p50_ratio                claim p50 on L over p50 on S, measured interleaved
  claim10_buffers_per_task       buffers of a claim of 10 on L, per task
  claim_park_buffers             buffers of a claim that meets a ready task in a queue whose one slot is
                                 taken (E09) and parks it: a transition into held (review B1)
  complete_buffers               buffers of one complete of a claimed task, in a queue that exists
  fail_retry_buffers             buffers of one fail that schedules a retry (backoff 60 s)
  fail_retry_now_buffers         the same with a zero backoff: the task is ready again at once
  fail_final_buffers             buffers of one fail that isn't retryable: the task fails
  enqueue_buffers                buffers of one enqueue into a queue that exists
  enqueue_delayed_buffers        buffers of one enqueue with delay_ms: a scheduled task
  enqueue_held_buffers           buffers of one enqueue that flow control holds, since its queue's one
                                 slot is taken (E09): a held task (review B1)
  enqueue_new_queue_buffers      buffers of the first enqueue under a new queue name: it also creates
                                 the queue and assigns its wake shard
  enqueue_many_buffers_per_task  buffers of enqueue_many(100), per task
  heartbeat_buffers              buffers of one heartbeat_worker among 500 registered workers
  sleep_buffers                  buffers of one durable sleep of a claimed task: a transition into
                                 scheduled, which takes a tasks_versions entry (E11) besides the others
  metrics_buffers                buffers of the scrape on L, metrics(), all queues, the default read
                                 (E18): the published cut, every queue's head probes, the tick-lag sample
  metrics_buffers_growth         that over the same on S: 1.0 is constant cost
  metrics_queue_buffers          the default read of one queue on L, metrics(queue)
  metrics_fresh_buffers          metrics(p_fresh => true), all queues, on L: newest cut, pending rows and
                                 the unfolded deltas (none: the gate folds every delta first)
  metrics_fresh_queue_buffers    the same for one queue
  demand_buffers                 buffers of demand(queue) on L, the autoscalers' read (E18)
  metric_key_now_buffers         buffers of ripresa.metric_key_now on L, E11's per-key read (E18)
  tick_idle_buffers              buffers of an idle tick on L, the metrics job's idle check included,
                                 every delta folded and the cut published within 10 s
  tick_idle_buffers_growth       that over an idle tick on S
  fold_buffers_per_delta         buffers of the tick whose metrics job folds exactly 1,000 committed
                                 deltas, its flush, apply and publication included, per delta (E18)
  tick_promote_buffers_per_task  buffers of the tick that promotes 5,000 due tasks, per task: their
                                 enqueues' deltas folded while they were in the future, and the metrics
                                 job held off (another session holds tick_lock(80)), so no fold work
  tick_promote_fold_buffers_per_task  the combined tick a busy install meets: 5,000 due tasks and their
                                 enqueues' 5,000 deltas unfolded, promoted and folded in one tick, per task
  log_append_buffers             buffers of a log_append of one 20 KB entry to a log of 500 (E22)
  log_window_buffers             buffers of a log_tail of 40 over a log of 500 entries of 20 KB, the
                                 values read (E22: a turn's window)
  stream_append_buffers          buffers of a stream_append of one 200-byte chunk, unwatched, to a
                                 stream of 400 whose ring keeps 500 (E22)
  stream_append_full_buffers     the same with the ring full: the append trims the oldest chunk
  stream_append_watched_buffers  the same, full and watched: the watch probe finds the watch and
                                 notifies
  budget_reserve_buffers         buffers of a budget_reserve of 100 tokens under a task's own budget
                                 and a key budget (E22: two rows locked in id order, two holds)
  budget_settle_buffers          buffers of the budget_settle of that reservation (E22)
  recovery_overshoot_ms          recovery past a 1 s lease after a killed worker, worst of 3 trials
  burst_fresh_keys_ratio         32 claimers taking 1,000 tasks of fresh concurrency keys one at a
                                 time at READ COMMITTED, with no back-off: claim calls per task, over
                                 the same for 1,000 tasks of keys whose limits exist; only calls made
                                 while more than 128 tasks were left count (review B7)

A number gated against the baseline fails more than 10% above it; a ceiling is a design limit
that holds whatever the baseline. Timing checks are re-measured once
before they fail. Baseline checks need the baseline's PostgreSQL major version; on another one
they are reported and skipped.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import sys
import threading
import time
import uuid
from pathlib import Path

import claims
import recovery
from common import (
    Run,
    bench_database,
    bench_lock,
    call_buffers,
    connect,
    enqueue_backlog,
    exit_on_sigterm,
    log,
    pct,
)

BASELINE = Path(__file__).resolve().parent / "gate-baseline.json"
SMALL, LARGE = 2_000, 100_000
WORKERS = 500
TOLERANCE = 0.10
# name: (checked against the baseline, ceiling)
GATES = {
    "claim_buffers": (True, None),
    "claim_buffers_growth": (True, 1.5),
    "claim_locked10_buffers": (True, None),
    "claim_p50_ratio": (False, 1.5),
    "claim10_buffers_per_task": (True, None),
    "claim_park_buffers": (True, None),
    "complete_buffers": (True, None),
    "fail_retry_buffers": (True, None),
    "fail_retry_now_buffers": (True, None),
    "fail_final_buffers": (True, None),
    "enqueue_buffers": (True, None),
    "enqueue_delayed_buffers": (True, None),
    "enqueue_held_buffers": (True, None),
    "enqueue_new_queue_buffers": (True, None),
    "enqueue_many_buffers_per_task": (True, None),
    "heartbeat_buffers": (True, None),
    "sleep_buffers": (True, None),
    "metrics_buffers": (True, None),
    "metrics_buffers_growth": (True, 1.5),
    "metrics_queue_buffers": (True, None),
    "metrics_fresh_buffers": (True, None),
    "metrics_fresh_queue_buffers": (True, None),
    "demand_buffers": (True, None),
    "metric_key_now_buffers": (True, None),
    "tick_idle_buffers": (True, None),
    "tick_idle_buffers_growth": (True, 1.5),
    "fold_buffers_per_delta": (True, None),
    "tick_promote_buffers_per_task": (True, None),
    "tick_promote_fold_buffers_per_task": (True, None),
    "log_append_buffers": (True, None),
    "log_window_buffers": (True, None),
    "stream_append_buffers": (True, None),
    "stream_append_full_buffers": (True, None),
    "stream_append_watched_buffers": (True, None),
    "budget_reserve_buffers": (True, None),
    "budget_settle_buffers": (True, None),
    "recovery_overshoot_ms": (False, 1000),
    "burst_fresh_keys_ratio": (True, 1.5),
}
TIMED = {"claim_p50_ratio", "recovery_overshoot_ms"}
BURST_TASKS, BURST_CLAIMERS = 1_000, 32
FOLD_DELTAS, PROMOTED = 1_000, 5_000
# How far ahead promotion's own tasks fall due: time to fold their enqueues' deltas first.
PROMOTE_LEAD_S = 20
LONG_TICK = "select * from ripresa_v1.tick(null, 60000)"


def claim_p50_ratio(conn_s, conn_l, reps: int = 300) -> float:
    """p50 on L over p50 on S, alternating calls so that both see the same moments of load."""
    times: dict[str, list[float]] = {"s": [], "l": []}
    for i in range(reps + 20):
        for key, conn in (("s", conn_s), ("l", conn_l)):
            with conn.transaction(force_rollback=True):
                t = time.perf_counter()
                conn.execute(claims.CLAIM, claims.claim_params(1)).fetchall()
                if i >= 20:
                    times[key].append(time.perf_counter() - t)
    return pct(times["l"], 50) / pct(times["s"], 50)


def tick_buffers(conn) -> float:
    return call_buffers(conn, "select * from ripresa_v1.tick(null, 100)", None, rollback=False)


METRIC_TABLES = (
    "ripresa.metric_deltas, ripresa.metric_pending, ripresa.metric_key_dir, ripresa.metric_key_cut, "
    "ripresa.metric_queue_cut, ripresa.metric_published, ripresa.metric_fold"
)


def fold_all(conn) -> int:
    """Ticks until the metrics job (E18) has folded every delta the backlog wrote and its round is
    published, then vacuums its tables, so that the scrape and the idle tick are measured in the
    steady state: nothing unfolded and no dead entries. Returns the ticks it took."""
    for ticks in range(1, 5001):
        report = conn.execute("select report from ripresa_v1.tick(null, 1000)").fetchone()[0]
        left = conn.execute(
            """select f.phase <> 's' or exists (select 1 from ripresa.metric_deltas as d where d.id >= coalesce(
                 (select pb.low from ripresa.metric_published as pb order by pb.gen desc limit 1), 0))
               from ripresa.metric_fold as f where f.id"""
        ).fetchone()[0]
        if not left and not (report.get("metrics") or {}).get("more"):
            conn.execute(f"vacuum (analyze) {METRIC_TABLES}")
            return ticks
    raise RuntimeError("the metrics job didn't fold the backlog's deltas in 5,000 ticks")


def unfolded_deltas(conn) -> int:
    """Deltas the published round hasn't folded: those from its low mark on."""
    return conn.execute(
        """select count(*)::int from ripresa.metric_deltas as d where d.id >= coalesce(
             (select pb.low from ripresa.metric_published as pb order by pb.gen desc limit 1), 0)"""
    ).fetchone()[0]


def long_tick_report(conn) -> dict:
    """The report of the measured tick, run once in a transaction that's rolled back."""
    with conn.transaction(force_rollback=True):
        return conn.execute(LONG_TICK.replace("*", "report", 1)).fetchone()[0]


def expect_tick(report: dict, what: str, promoted: int, folded: int | None) -> None:
    """Checks that the measured tick does the work its number is named after: `promoted` tasks
    promoted, and the metrics job folding `folded` deltas through to a published round, or (None)
    skipped, with no fold work at all."""
    m = report.get("metrics") or {}
    got = (report["promote"].get("promoted", 0), m.get("skipped", False), m.get("folded", 0), m.get("published"))
    if folded is None:
        ok = got[0] == promoted and got[1] is True and not any(m.get(k) for k in ("folded", "flushed", "applied"))
    else:
        ok = got[0] == promoted and not got[1] and got[2] == folded and got[3] is not None and not m.get("more")
    if not ok:
        raise RuntimeError(f"{what}: the tick promoted {got[0]}, metrics {m}; expected {promoted} and folded {folded}")


def sleep_until(conn, at) -> None:
    time.sleep(max(0.0, float(conn.execute("select extract(epoch from %s - clock_timestamp())", (at,)).fetchone()[0])))


def promote_all(conn, queue: str) -> None:
    """Ticks, committed, until no task of the queue is left scheduled."""
    for _ in range(100):
        if not conn.execute(
            "select exists (select 1 from ripresa.tasks where queue = %s and state = 'scheduled')", (queue,)
        ).fetchone()[0]:
            return
        conn.execute(LONG_TICK).fetchall()
    raise RuntimeError(f"{queue}'s tasks weren't promoted in 100 ticks")


def fold_and_promote(url_s: str, s) -> tuple[dict, dict]:
    """E18's fold and the promoting tick on S, each measured alone (review B1 of round 1c), and the
    tick that does both, named apart."""
    numbers: dict = {}
    # Folding alone: exactly FOLD_DELTAS committed deltas, one for each task enqueued (ready, so the
    # tick's other jobs have nothing to do), folded by one tick whose metrics job seals, folds,
    # flushes, applies and publishes. The rest of that tick is an idle tick's, about 0.1 a delta.
    s.execute("select ripresa_v1.put_queue('fold', '{}')")
    fold_all(s)
    enqueue_backlog(url_s, "fold", FOLD_DELTAS)
    if (n := unfolded_deltas(s)) != FOLD_DELTAS:
        raise RuntimeError(f"{n} deltas unfolded before the fold is measured, not {FOLD_DELTAS}")
    expect_tick(long_tick_report(s), "fold_buffers_per_delta", 0, FOLD_DELTAS)
    numbers["fold_buffers_per_delta"] = call_buffers(s, LONG_TICK, None, reps=3, warmup=1) / FOLD_DELTAS
    fold_all(s)

    # Both at once, as round 1c measured them: PROMOTED due tasks and their enqueues' deltas.
    due_at = s.execute("select clock_timestamp() + interval '3 seconds'").fetchone()[0]
    enqueue_backlog(url_s, "sched", PROMOTED, options={"run_at": due_at.isoformat()})
    s.execute("vacuum (analyze) ripresa.tasks")
    sleep_until(s, due_at)
    expect_tick(long_tick_report(s), "tick_promote_fold_buffers_per_task", PROMOTED, PROMOTED)
    numbers["tick_promote_fold_buffers_per_task"] = call_buffers(s, LONG_TICK, None, reps=3, warmup=1) / PROMOTED
    promote_all(s, "sched")
    fold_all(s)

    # Promotion alone: PROMOTED tasks due PROMOTE_LEAD_S ahead, their enqueues' deltas folded while
    # they're still in the future; then, once due, the promoting tick with the metrics job held off
    # by another session holding its lock, tick_lock(80), as no production path does.
    due_at = s.execute("select clock_timestamp() + make_interval(secs => %s)", (PROMOTE_LEAD_S,)).fetchone()[0]
    enqueue_backlog(url_s, "sched_alone", PROMOTED, options={"run_at": due_at.isoformat()})
    fold_all(s)
    waiting, future = s.execute(
        """select count(*)::int, clock_timestamp() < %s from ripresa.tasks
           where queue = 'sched_alone' and state = 'scheduled'""",
        (due_at,),
    ).fetchone()
    if waiting != PROMOTED or not future or unfolded_deltas(s) != 0:
        raise RuntimeError("promotion's tasks fell due before their deltas were folded: raise PROMOTE_LEAD_S")
    s.execute("vacuum (analyze) ripresa.tasks")
    sleep_until(s, due_at)
    with connect(url_s) as holder, holder.transaction(force_rollback=True):
        if not holder.execute("select ripresa.tick_lock(80)").fetchone()[0]:
            raise RuntimeError("couldn't take the metrics job's lock")
        expect_tick(long_tick_report(s), "tick_promote_buffers_per_task", PROMOTED, None)
        numbers["tick_promote_buffers_per_task"] = call_buffers(s, LONG_TICK, None, reps=3, warmup=1) / PROMOTED
    return numbers, {"promoted": PROMOTED, "folded": FOLD_DELTAS}


def scrape_buffers(conn) -> dict:
    """The counts' reads (E18) on one database, every delta folded."""
    version = conn.execute(
        "select k.version from ripresa.metric_key_dir as k where k.queue = %s and k.task = 'job'", (claims.QUEUE,)
    ).fetchone()[0]
    return {
        "metrics_buffers": call_buffers(conn, "select * from ripresa_v1.metrics()", None),
        "metrics_queue_buffers": call_buffers(conn, "select * from ripresa_v1.metrics(%s)", (claims.QUEUE,)),
        "metrics_fresh_buffers": call_buffers(conn, "select * from ripresa_v1.metrics(null, true, true)", None),
        "metrics_fresh_queue_buffers": call_buffers(
            conn, "select * from ripresa_v1.metrics(%s, true, true)", (claims.QUEUE,)
        ),
        "demand_buffers": call_buffers(conn, "select * from ripresa_v1.demand(%s)", (claims.QUEUE,)),
        "metric_key_now_buffers": call_buffers(
            conn, "select * from ripresa.metric_key_now(%s, 'job', %s)", (claims.QUEUE, version)
        ),
    }


def expect_states(conn, queue: str, query: str, params, expected: dict) -> None:
    """Runs one call in a transaction that's rolled back and checks the states it leaves the queue's
    tasks in, so that a number measures the path it's named after."""
    with conn.transaction(force_rollback=True):
        conn.execute(query, params).fetchall()
        rows = conn.execute(
            "select state::text, count(*)::int from ripresa.tasks where queue = %s group by state", (queue,)
        ).fetchall()
    if dict(rows) != expected:
        raise RuntimeError(f"{query} left {queue}'s tasks {dict(rows)}, not {expected}")


def burst_setup(conn) -> None:
    """Two queues with a per-key limit of 1: burst_existing, with BURST_TASKS tasks of keys whose
    limits exist (one claim of a task of each made them, and those tasks completed), and burst_fresh,
    with BURST_TASKS tasks of keys no claim has seen yet."""

    def enqueue(queue: str, prefix: str) -> None:
        items = [
            {"queue": queue, "task": "job", "payload": i, "options": {"concurrency_key": f"{prefix}{i}"}}
            for i in range(BURST_TASKS)
        ]
        conn.execute("select count(*) from ripresa_v1.enqueue_many(%s::jsonb)", (json.dumps(items),))

    for queue in ("burst_existing", "burst_fresh"):
        conn.execute("select ripresa_v1.put_queue(%s, '{\"max_running_per_key\": 1}')", (queue,))
    enqueue("burst_existing", "k")
    conn.execute(claims.CLAIM, (claims.WORKER, "burst_existing", claims.CAPS, BURST_TASKS, 3600000)).fetchall()
    conn.execute(
        """select count(ripresa_v1.complete(t.id, t.epoch, t.lease_token, 'null')) from ripresa.tasks as t
           where t.queue = 'burst_existing' and t.state = 'running'"""
    )
    enqueue("burst_existing", "k")
    enqueue("burst_fresh", "f")


def burst(url: str, queue: str) -> dict:
    """BURST_CLAIMERS threads claim one task at a time from `queue`, at READ COMMITTED and again at
    once whatever they got, until they have all BURST_TASKS. A claim made while more than twice the
    claimers' number of tasks are left always has a ready task no other claim holds, unless something
    serializes the claims; the tail, where claimers spin while the last tasks go, depends on
    scheduling, so only the calls before it count (`calls_per_task`). The count of tasks left lags
    the server's by the replies threads haven't counted yet, so the margin is four times the
    claimers' number."""
    claimed: set = set()
    mutex = threading.Lock()
    t = {"calls": 0, "empty": 0, "body_calls": 0, "body_claimed": 0}
    barrier = threading.Barrier(BURST_CLAIMERS + 1, timeout=120)
    done = threading.Event()
    errors: list = []
    deadline = time.monotonic() + 300

    def claimer() -> None:
        worker = str(uuid.uuid4())
        try:
            with connect(url) as conn:
                conn.execute("set default_transaction_isolation = 'read committed'")
                barrier.wait()
                while not done.is_set():
                    if time.monotonic() > deadline:
                        raise RuntimeError(f"{queue}: {len(claimed)} of {BURST_TASKS} claimed in 300 s")
                    with mutex:
                        body = BURST_TASKS - len(claimed) > 4 * BURST_CLAIMERS
                    rows = conn.execute(claims.CLAIM, (worker, queue, claims.CAPS, 1, 3600000)).fetchall()
                    ids = [r[0] for r in rows if r[0] is not None]
                    with mutex:
                        t["calls"] += 1
                        t["empty"] += not ids
                        t["body_calls"] += body
                        t["body_claimed"] += len(ids) if body else 0
                        claimed.update(ids)
                        if len(claimed) >= BURST_TASKS:
                            done.set()
        except BaseException as error:  # noqa: BLE001 - reported below
            errors.append(error)
            done.set()
            barrier.abort()

    threads = [threading.Thread(target=claimer, daemon=True) for _ in range(BURST_CLAIMERS)]
    for th in threads:
        th.start()
    try:
        barrier.wait()
    except threading.BrokenBarrierError:
        pass
    start = time.perf_counter()
    for th in threads:
        th.join()
    seconds = time.perf_counter() - start
    if errors:
        raise errors[0]
    return {**t, "seconds": round(seconds, 3), "calls_per_task": t["body_calls"] / max(t["body_claimed"], 1)}


def burst_fresh_keys(url: str) -> tuple[float, dict]:
    """burst_fresh_keys_ratio, and both bursts' counts."""
    with connect(url) as conn:
        burst_setup(conn)
    existing = burst(url, "burst_existing")
    fresh = burst(url, "burst_fresh")
    return fresh["calls_per_task"] / existing["calls_per_task"], {"existing": existing, "fresh": fresh}


def measure(url_s: str, url_l: str) -> tuple[dict, dict]:
    numbers: dict = {}
    s, l_ = connect(url_s), connect(url_l)
    empty_tick = tick_buffers(s)
    for url, conn, n in ((url_s, s, SMALL), (url_l, l_, LARGE)):
        conn.execute("select ripresa_v1.put_queue(%s, '{}')", (claims.QUEUE,))
        enqueue_backlog(url, claims.QUEUE, n)
        conn.execute("vacuum (analyze) ripresa.tasks")
        conn.execute("alter table ripresa.tasks set (autovacuum_enabled = off)")
    # The counts' reads (E18), before anything else writes: the backlog's deltas folded first.
    folds = {"s": fold_all(s), "l": fold_all(l_)}
    scrape_s = scrape_buffers(s)
    numbers.update(scrape_buffers(l_))
    numbers["metrics_buffers_growth"] = numbers["metrics_buffers"] / scrape_s["metrics_buffers"]
    claim_s = call_buffers(s, claims.CLAIM, claims.claim_params(1))
    numbers["claim_buffers"] = call_buffers(l_, claims.CLAIM, claims.claim_params(1))
    numbers["claim_buffers_growth"] = numbers["claim_buffers"] / claim_s
    numbers["claim10_buffers_per_task"] = call_buffers(l_, claims.CLAIM, claims.claim_params(10)) / 10
    with connect(url_l) as blocker, blocker.transaction(force_rollback=True):
        blocker.execute(claims.CLAIM, claims.claim_params(10, str(uuid.uuid4()))).fetchall()
        numbers["claim_locked10_buffers"] = call_buffers(l_, claims.CLAIM, claims.claim_params(1))
    numbers["claim_p50_ratio"] = claim_p50_ratio(s, l_)

    # Enqueues into a queue that exists, as in production: its row and its wake shard are there
    # already. Each measured call rolls back, so without this every call would also create the
    # queue and assign its shard (E07), which a name pays once. That first enqueue is measured apart,
    # under a name no call ever commits.
    s.execute("select ripresa_v1.put_queue('other', '{}')")
    numbers["enqueue_buffers"] = call_buffers(s, "select * from ripresa_v1.enqueue('other', 'job', '{}')", None)
    numbers["enqueue_new_queue_buffers"] = call_buffers(
        s, "select * from ripresa_v1.enqueue('first_of_its_name', 'job', '{}')", None
    )
    # A scheduled task: tasks_scheduled and the CLI's tasks_listed (E19) each take an entry.
    numbers["enqueue_delayed_buffers"] = call_buffers(
        s, "select * from ripresa_v1.enqueue('other', 'job', '{}', '{\"delay_ms\": 3600000}')", None
    )
    items = json.dumps([{"queue": "other", "task": "job", "payload": {"i": i}} for i in range(100)])
    numbers["enqueue_many_buffers_per_task"] = (
        call_buffers(s, "select count(*) from ripresa_v1.enqueue_many(%s::jsonb)", (items,)) / 100
    )
    # The CLI's workers_seen (E19) indexes last_seen_at, so a heartbeat is no longer HOT.
    workers = [str(uuid.uuid4()) for _ in range(WORKERS)]
    info = json.dumps({"queues": ["other"], "capabilities": [{"task": "job", "version": 1}]})
    for worker in workers:
        s.execute("select ripresa_v1.register_worker(%s::uuid, %s::jsonb)", (worker, info))
    s.execute("vacuum (analyze) ripresa.workers")
    numbers["heartbeat_buffers"] = call_buffers(
        s, "select ripresa_v1.heartbeat_worker(%s::uuid)", (workers[WORKERS // 2],)
    )
    numbers["tick_idle_buffers"] = tick_buffers(l_)
    numbers["tick_idle_buffers_growth"] = numbers["tick_idle_buffers"] / tick_buffers(s)

    fold_numbers, fold_extra = fold_and_promote(url_s, s)
    numbers.update(fold_numbers)
    # A final transition: one complete of a task claimed in a queue that exists, the same claim each
    # time, since each measured call rolls back; then completed for good, so no lease runs out under
    # what is measured next.
    s.execute("select * from ripresa_v1.enqueue('other', 'job', '{}')")
    claimed = s.execute(
        "select task_id, epoch, lease_token from ripresa_v1.claim(%s, 'other', %s::jsonb, 1, 600000)",
        (claims.WORKER, claims.CAPS),
    ).fetchone()
    numbers["complete_buffers"] = call_buffers(s, claims.COMPLETE, claimed)
    # A durable sleep of the same claim: the task becomes scheduled (tasks_scheduled, tasks_listed and
    # E11's tasks_versions each take an entry) and its attempt is suspended.
    numbers["sleep_buffers"] = call_buffers(
        s, "select * from ripresa_v1.sleep(%s, %s, %s, 0, 'nap', null, 3600000)", claimed
    )
    s.execute(claims.COMPLETE, claimed)
    # Failures (E18 rewrote them into one update of the task): each measured call rolls back.
    fail = 'select * from ripresa_v1.fail(%s, %s, %s, \'{"type": "Boom", "message": "x"}\'::jsonb, %s)'
    for name, delay_ms, retryable in (
        ("fail_retry_buffers", 60000, True),
        ("fail_retry_now_buffers", 0, True),
        ("fail_final_buffers", 60000, False),
    ):
        options = json.dumps({"retry": {"kind": "fixed", "delay_ms": delay_ms}, "max_attempts": 5})
        s.execute("select * from ripresa_v1.enqueue('other', 'job', '{}', %s::jsonb)", (options,))
        t = s.execute(
            "select task_id, epoch, lease_token from ripresa_v1.claim(%s, 'other', %s::jsonb, 1, 600000)",
            (claims.WORKER, claims.CAPS),
        ).fetchone()
        numbers[name] = call_buffers(s, fail, (*t, retryable))
        s.execute(claims.COMPLETE, t)
    numbers["log_append_buffers"], numbers["log_window_buffers"] = log_buffers(s)
    (
        numbers["stream_append_buffers"],
        numbers["stream_append_full_buffers"],
        numbers["stream_append_watched_buffers"],
    ) = stream_buffers(s)
    numbers["budget_reserve_buffers"], numbers["budget_settle_buffers"] = budget_buffers(s)
    # Flow control (E09) holding work (review B1): a queue whose one slot a claimed task takes, with a
    # ready task beside it. An enqueue there is held, and a claim parks the ready task: each is a
    # transition into held, which the CLI's tasks_listed (E19) and E11's tasks_versions each index.
    # Each measured call rolls back, so both meet the same state every time; the queue is emptied after.
    s.execute("select ripresa_v1.put_queue('limited', '{\"max_running\": 1}')")
    claim_one = "select task_id, epoch, lease_token from ripresa_v1.claim(%s, %s, %s::jsonb, %s, %s)"
    limited = (claims.WORKER, "limited", claims.CAPS, 1, 600000)
    held_enqueue = "select * from ripresa_v1.enqueue('limited', 'job', '{}')"
    s.execute(held_enqueue)
    s.execute(held_enqueue)
    taken = s.execute(claim_one, limited).fetchone()
    expect_states(s, "limited", held_enqueue, None, {"running": 1, "ready": 1, "held": 1})
    expect_states(s, "limited", claims.CLAIM, limited, {"running": 1, "held": 1})
    numbers["enqueue_held_buffers"] = call_buffers(s, held_enqueue, None)
    numbers["claim_park_buffers"] = call_buffers(s, claims.CLAIM, limited)
    s.execute(claims.COMPLETE, taken)
    s.execute(claims.COMPLETE, s.execute(claim_one, limited).fetchone())
    extra = {
        **fold_extra,
        "claim_buffers_small": claim_s,
        "tick_idle_buffers_empty": empty_tick,
        "fold_ticks": folds,
        "scrape_small": scrape_s,
    }

    numbers["recovery_overshoot_ms"] = recovery_overshoot(s, url_s)
    # Last, so its 3,000 tasks and 2,000 key limits weigh on no other number.
    numbers["burst_fresh_keys_ratio"], extra["burst"] = burst_fresh_keys(url_s)
    s.close()
    l_.close()
    return numbers, extra


def log_buffers(conn) -> tuple[float, float]:
    """E22's message log: a claimed task whose log holds 500 entries of 20 KB (incompressible text,
    so each is TOASTed out of line, as a conversation's messages are). An append of one more entry,
    and a turn's window, the last 40 read with their values, each rolled back."""
    conn.execute("select * from ripresa_v1.enqueue('other', 'job', '{}')")
    claimed = conn.execute(
        "select task_id, epoch, lease_token from ripresa_v1.claim(%s, 'other', %s::jsonb, 1, 600000)",
        (claims.WORKER, claims.CAPS),
    ).fetchone()
    append = "select status from ripresa_v1.log_append(%s, %s, %s, %s, 'chat', %s::jsonb)"

    def entry() -> dict:
        return {"role": "user", "text": os.urandom(10_000).hex()}

    for seq in range(5):
        batch = json.dumps([entry() for _ in range(100)])
        assert conn.execute(append, (*claimed, seq, batch)).fetchone()[0] == "stored"
    conn.execute("vacuum (analyze) ripresa.log_entries")
    appended = call_buffers(conn, append, (*claimed, 5, json.dumps([entry()])))
    window = call_buffers(
        conn,
        "select count(*), sum(octet_length(value::text)) from ripresa_v1.log_tail(%s, 'chat', 40)",
        (claimed[0],),
    )
    conn.execute(claims.COMPLETE, claimed)
    return appended, window


def stream_buffers(conn) -> tuple[float, float, float]:
    """E22's stream: a claimed task of a queue whose ring keeps 500 chunks. An append of one
    200-byte chunk (a model's text delta batch) to its stream of 400, unwatched; then with the ring
    full (600 appended, 500 kept), when the append also deletes the oldest chunk; then watched too.
    Each rolled back."""
    conn.execute("select ripresa_v1.put_queue('streams', '{}')")
    conn.execute("update ripresa.queues set stream_keep = 500 where name = 'streams'")
    conn.execute("select * from ripresa_v1.enqueue('streams', 'job', '{}')")
    claimed = conn.execute(
        "select task_id, epoch, lease_token from ripresa_v1.claim(%s, 'streams', %s::jsonb, 1, 600000)",
        (claims.WORKER, claims.CAPS),
    ).fetchone()
    append = "select status from ripresa_v1.stream_append(%s, %s, %s, 0, 1, %s::jsonb)"

    def chunks(n: int) -> str:
        return json.dumps([{"type": "text_delta", "text": os.urandom(80).hex()} for _ in range(n)])

    def fill(n: int) -> None:
        assert conn.execute(append, (*claimed, chunks(n))).fetchone()[0] == "stored"
        conn.execute("vacuum (analyze) ripresa.stream_chunks")
        conn.execute("vacuum (analyze) ripresa.stream_heads")

    fill(400)
    unwatched = call_buffers(conn, append, (*claimed, chunks(1)))
    fill(200)
    full = call_buffers(conn, append, (*claimed, chunks(1)))
    conn.execute("select ripresa_v1.watch_stream(%s, 600000)", (claimed[0],))
    watched = call_buffers(conn, append, (*claimed, chunks(1)))
    conn.execute(claims.COMPLETE, claimed)
    return unwatched, full, watched


def budget_buffers(conn) -> tuple[float, float]:
    """E22's budgets: a claimed task under its own tokens budget and the key budget 'gate'. A
    reservation of 100 tokens on both, rolled back; then the settle of one that committed, rolled
    back."""
    conn.execute("select * from ripresa_v1.put_budget('gate', 'tokens', '{\"limit\": 1000000000}')")
    budgets = json.dumps({"budgets": [{"scope": "task", "unit": "tokens", "limit": 1000000000}]})
    conn.execute("select * from ripresa_v1.enqueue('other', 'job', '{}', %s::jsonb)", (budgets,))
    claimed = conn.execute(
        "select task_id, epoch, lease_token from ripresa_v1.claim(%s, 'other', %s::jsonb, 1, 600000)",
        (claims.WORKER, claims.CAPS),
    ).fetchone()
    reserve = (
        "select status from ripresa_v1.budget_reserve(%s, %s, %s, %s, '{\"tokens\": 100}'::jsonb, array['gate'])"
    )
    reserved = call_buffers(conn, reserve, (*claimed, 0))
    assert conn.execute(reserve, (*claimed, 1)).fetchone()[0] == "reserved"
    settle = "select ripresa_v1.budget_settle(%s, %s, %s, 1, '{\"tokens\": 60}'::jsonb)"
    settled = call_buffers(conn, settle, claimed)
    conn.execute(claims.COMPLETE, claimed)
    return reserved, settled


def recovery_overshoot(conn, url: str, trials: int = 3) -> float:
    conn.execute(
        "select ripresa_v1.put_queue(%s, %s::jsonb)",
        (recovery.QUEUE, json.dumps({"default_lease_ms": 1000, "default_retry": {"kind": "fixed", "delay_ms": 0}})),
    )
    return max(recovery.trial(None, conn, url, 1000, 100, 1000)["overshoot_ms"] for _ in range(trials))


def check(numbers: dict, baseline: dict | None) -> list[dict]:
    verdicts = []
    for name, (against_baseline, ceiling) in GATES.items():
        value = numbers[name]
        base = (baseline or {}).get("numbers", {}).get(name)
        limits = []
        if against_baseline and base is not None:
            limits.append(("baseline", base * (1 + TOLERANCE)))
        if ceiling is not None:
            limits.append(("ceiling", ceiling))
        failed = [kind for kind, limit in limits if value > limit]
        verdicts.append(
            {
                "name": name,
                "value": round(value, 4),
                "baseline": base,
                "limit": round(min((lim for _, lim in limits), default=float("nan")), 4),
                "status": "fail" if failed else "pass",
                "improved": base is not None and value < base * (1 - TOLERANCE),
            }
        )
    return verdicts


def measured_on(data: dict) -> str:
    return f"{data['machine'].get('cpu')}, {data['postgres']['version'].split(' on ')[0]}"


def summary(verdicts: list[dict], note: str) -> str:
    lines = ["| number | value | baseline | limit | status |", "|---|---|---|---|---|"]
    for v in verdicts:
        status = v["status"] + (" (improved: update the baseline)" if v["improved"] else "")
        lines.append(f"| {v['name']} | {v['value']} | {v['baseline']} | {v['limit']} | {status} |")
    return "\n".join([f"Ripresa bench gate: {note}", "", *lines, ""])


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--write-baseline", action="store_true")
    args = parser.parse_args()
    baseline = json.loads(BASELINE.read_text()) if BASELINE.exists() else None
    exit_on_sigterm()
    with bench_lock():
        run = Run("gate", {"small": SMALL, "large": LARGE, "tolerance": TOLERANCE})
        with bench_database("gate_s") as url_s, bench_database("gate_l") as url_l:
            with connect(url_s) as conn:
                run.server(conn)
            major = run.data["postgres"]["version_num"] // 10000
            if baseline and baseline.get("postgres_major") != major:
                log(
                    f"the baseline is for PostgreSQL {baseline.get('postgres_major')}, not {major}: "
                    "checking ceilings only"
                )
                baseline = None if not args.write_baseline else baseline
            numbers, extra = measure(url_s, url_l)
            verdicts = check(numbers, baseline)
            if any(v["status"] == "fail" for v in verdicts if v["name"] in TIMED):
                log("a timing check failed: measuring it again")
                with contextlib.ExitStack() as stack:
                    s = stack.enter_context(connect(url_s))
                    l_ = stack.enter_context(connect(url_l))
                    numbers["claim_p50_ratio"] = min(numbers["claim_p50_ratio"], claim_p50_ratio(s, l_))
                    numbers["recovery_overshoot_ms"] = min(
                        numbers["recovery_overshoot_ms"], recovery_overshoot(s, url_s)
                    )
                verdicts = check(numbers, baseline)
        for v in verdicts:
            run.record(
                "gate",
                {"number": v["name"]},
                value=v["value"],
                unit=v["status"],
                baseline=v["baseline"],
                limit=v["limit"],
            )
        run.data["extra"] = extra
        run.finish()
    failed = [v["name"] for v in verdicts if v["status"] == "fail"]
    note = "failed: " + ", ".join(failed) if failed else "passed"
    text = summary(verdicts, note)
    print(text)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as f:
            f.write(text + "\n")
    if args.write_baseline:
        BASELINE.write_text(
            json.dumps(
                {
                    "postgres_major": major,
                    "engine_sql_hash": run.data["git"]["engine_sql_hash"],
                    "measured_on": measured_on(run.data),
                    "numbers": {k: round(v, 4) for k, v in numbers.items() if GATES[k][0]},
                },
                indent=2,
            )
            + "\n"
        )
        log(f"wrote {BASELINE}")
        return 0
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
