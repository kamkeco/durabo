"""Recovery after a killed worker: the lease running out, tick reaping the task, and another worker
claiming it again.

  uv run --project bench python bench/recovery.py [--leases 1000,3000] [--trials 8] [--poll-ms 100]

Each trial enqueues one task, which a victim process claims with the queue's lease and is killed
with SIGKILL as soon as its claim returns, so the whole lease is left to run out: the worst case
for HANDOFF's exit criterion, recovery within the lease plus 1 s. A survivor then does what an SDK
worker without notifications would: it ticks when tick's next_due_at says, at least every
--tick-cap-ms, starting at a random phase of that interval since its ticker is independent of the
victim; it claims every --poll-ms, and at once after a tick that reaped something. The queue
retries at once, so a reaped task goes straight back to ready.

Times are the database's: recovery runs from the victim's claim to the survivor's (the claims'
`now` column), and its overshoot is the part past the lease's expiry. Wake-ups (E07) would replace
the claim poll; this measures the engine on main, which has none.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import multiprocessing
import os
import random
import signal
import time
import uuid

from common import connect, log, run_benchmark

QUEUE = "rec"
CAPS = json.dumps([{"task": "job", "version": 1}])
CLAIM = "select task_id, now, lease_expires_at, epoch, lease_token from ripresa_v1.claim(%s, %s, %s::jsonb, 1, null)"
TICK = "select report from ripresa_v1.tick(null, 100)"


def victim(url: str, pipe) -> None:
    conn = connect(url)
    worker_id = str(uuid.uuid4())
    pipe.send("ready")
    while True:
        rows = conn.execute(CLAIM, (worker_id, QUEUE, CAPS)).fetchall()
        if rows:
            pipe.send((str(rows[0][0]), rows[0][1], rows[0][2], time.time()))
            time.sleep(3600)
        time.sleep(0.005)


def utc(t: dt.datetime) -> str:
    return t.astimezone(dt.UTC).isoformat()[11:23]


def trial(run, conn, url: str, lease_ms: int, poll_ms: int, tick_cap_ms: int) -> dict:
    ctx = multiprocessing.get_context("spawn")
    ours, theirs = ctx.Pipe()
    proc = ctx.Process(target=victim, args=(url, theirs), daemon=True)
    proc.start()
    assert ours.recv() == "ready"
    task_id = str(conn.execute("select task_id from ripresa_v1.enqueue(%s, 'job', '{}')", (QUEUE,)).fetchone()[0])
    claimed_id, claimed_at, expires_at, returned = ours.recv()
    os.kill(proc.pid, signal.SIGKILL)
    kill_delay_ms = (time.time() - returned) * 1000
    proc.join()
    assert claimed_id == task_id

    survivor = str(uuid.uuid4())
    next_tick = time.monotonic() + random.uniform(0, tick_cap_ms / 1000)
    next_claim = time.monotonic()
    reaped_at = None
    ticks = []
    while True:
        now = time.monotonic()
        claim_now = now >= next_claim
        if now >= next_tick:
            report = conn.execute(TICK).fetchone()[0]
            due = report.get("due_in_ms")
            ticks.append((report["now"][11:23], due, report["running"].get("reaped", 0)))
            if report["running"].get("reaped"):
                reaped_at = report["now"]
                claim_now = True
            next_tick = time.monotonic() + min(tick_cap_ms if due is None else due, tick_cap_ms) / 1000
        if claim_now:
            rows = conn.execute(CLAIM, (survivor, QUEUE, CAPS)).fetchall()
            next_claim = time.monotonic() + poll_ms / 1000
            if rows:
                break
        time.sleep(max(0.0, min(next_tick, next_claim) - time.monotonic()))
    reclaimed_id, reclaimed_at, _, epoch, token = rows[0]
    assert str(reclaimed_id) == task_id
    conn.execute("select ripresa_v1.complete(%s, %s, %s, '{}')", (task_id, epoch, token))
    return {
        "recovery_ms": round((reclaimed_at - claimed_at).total_seconds() * 1000, 2),
        "overshoot_ms": round((reclaimed_at - expires_at).total_seconds() * 1000, 2),
        # Times of day in UTC, like tick's report.
        "claimed_at": utc(claimed_at),
        "expires_at": utc(expires_at),
        "reaped_at": reaped_at[11:23] if reaped_at else None,
        "reclaimed_at": utc(reclaimed_at),
        "kill_delay_ms": round(kill_delay_ms, 2),
        "ticks": ticks,
    }


def body(run, url: str, leases: list[int], trials: int, poll_ms: int, tick_cap_ms: int) -> None:
    conn = connect(url)
    for lease_ms in leases:
        conn.execute(
            "select ripresa_v1.put_queue(%s, %s::jsonb)",
            (QUEUE, json.dumps({"default_lease_ms": lease_ms, "default_retry": {"kind": "fixed", "delay_ms": 0}})),
        )
        results = [trial(run, conn, url, lease_ms, poll_ms, tick_cap_ms) for _ in range(trials)]
        labels = {"lease_ms": lease_ms, "poll_ms": poll_ms, "tick_cap_ms": tick_cap_ms}
        within = sum(r["recovery_ms"] <= lease_ms + 1000 for r in results)
        run.record(
            "recovery",
            labels,
            samples_ms=[r["recovery_ms"] for r in results],
            within_lease_plus_1s=f"{within}/{trials}",
            kill_delay_ms_max=round(max(r["kill_delay_ms"] for r in results), 1),
        )
        run.record("recovery_overshoot", labels, samples_ms=[r["overshoot_ms"] for r in results], trials=results)
        log(f"lease {lease_ms} ms: {within}/{trials} trials recovered within the lease plus 1 s")
    conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--leases", default="1000,3000", help="lease lengths in ms, comma-separated")
    parser.add_argument("--trials", type=int, default=8, help="trials per lease")
    parser.add_argument("--poll-ms", type=int, default=100, help="the survivor's claim poll")
    parser.add_argument("--tick-cap-ms", type=int, default=1000, help="the longest the survivor waits between ticks")
    args = parser.parse_args()
    leases = [int(x) for x in args.leases.split(",")]
    params = {"leases": leases, "trials": args.trials, "poll_ms": args.poll_ms, "tick_cap_ms": args.tick_cap_ms}
    run_benchmark(
        "recovery", params, lambda run, url: body(run, url, leases, args.trials, args.poll_ms, args.tick_cap_ms)
    )


if __name__ == "__main__":
    main()
