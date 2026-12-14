"""Run the S9 publication matrix or verify committed evidence before signing a release.

Only --run needs the SDK interpreter and PostgreSQL. --check runs offline using the standard library.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from statistics import median

from evidence import interval, rate_bounds
from sql_image import sql_hash

ROOT = Path(__file__).resolve().parents[1]
RESULTS = Path("docs/performance/results")
POINTS = "16:8,16:16,16:32,16:64,16:128,16:256,4:8,4:64"
DRAINS = "0:1:1,0:8:1,0:32:1,0:1:10,0:8:10,0:32:10,0:8:100,3:8:1,3:32:1,3:8:10"
READS = "bench/reads.py --finished 200000 --active 20000 --clients 16,32 --seconds 20"
COMMANDS = {
    "claims": "bench/claims.py --sizes 10000,100000,1000000,10000000 --reps 300",
    "scale": "bench/scale.py --pending 1000000 --finished 10000000 --reps 300",
    "recovery": "bench/recovery.py --leases 1000,3000 --trials 8 --poll-ms 100 --tick-cap-ms 1000",
    "wake_sdk": "bench/wake_sdk.py --mode all --workers 1,8 --samples 200",
    "wake": "bench/wake.py --only throughput,contention --scale 1",
    "fleets": "bench/wake_cost.py --mode fleets --ks 16,4 --pace 50 --rounds 16 --warm 3 --phase 4",
    "fanout": f"bench/wake_cost.py --mode fanout --points {POINTS} --rounds 3 --warm 3 --phase 4",
    "peak": "bench/wake_cost.py --mode fleets --ks 16 --pace 8 --rounds 16 --warm 3 --phase 4",
    "held": "bench/flow_held.py --held 1000000 --reps 500",
    "hot": "bench/flow_hot.py --tasks 20000 --clients 8,32",
    "rates": "bench/flow_rates.py --seconds 600 --rate 200 --burst 200 --workers 8 --backlog held",
    "rates32": "bench/flow_rates.py --seconds 600 --rate 200 --burst 200 --workers 32 --backlog held",
    "rates1000": "bench/flow_rates.py --seconds 600 --rate 1000 --burst 1000 --workers 8 --backlog held",
    "enqueue": "bench/enqueue.py --scale 1",
    "drain": f"bench/drain.py --tasks 5000 --shapes {DRAINS}",
    "compare": "bench/compare/drain.py --tasks 5000 --require-all",
    "reads": READS,
    "reads18": READS,
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def number(value):
    require(type(value) in (float, int) and math.isfinite(value), f"invalid number {value!r}")
    return value


def count(value, minimum=0):
    require(type(value) is int and value >= minimum, f"invalid count {value!r}, expected at least {minimum}")
    return value


def numbers(values, length):
    require(isinstance(values, list) and len(values) == length, f"expected {length} observations")
    return [number(x) for x in values]


def matches(actual, expected):
    # JSON true and 1 must not stand in for one another. The CLIs use floats for some integer rates.
    if isinstance(expected, list):
        return (
            isinstance(actual, list)
            and len(actual) == len(expected)
            and all(matches(a, b) for a, b in zip(actual, expected, strict=True))
        )
    return actual == expected and isinstance(actual, bool) == isinstance(expected, bool)


def fields(obj, **expected):
    return isinstance(obj, dict) and all(k in obj and matches(obj[k], v) for k, v in expected.items())


def positive(row, unit="tasks/s"):
    require(row["unit"] == unit and number(row["value"]) > 0, f"{row['name']}: expected positive {unit}")


def nonnegative(row, *keys):
    for key in keys:
        require(number(row[key]) >= 0, f"invalid {key}")


class Matrix:
    """Consume each expected measurement exactly once, including diagnostic controls."""

    def __init__(self, runs, engine):
        self.pending = {}
        self.runs = runs
        self.failures = []
        for key, command in COMMANDS.items():
            require(key in runs, f"missing run: {key}")
            run = runs[key]
            expected = "compare" if key == "compare" else Path(command.split()[0]).stem
            require(fields(run, schema=1, benchmark=expected), f"wrong benchmark or schema: {key}")
            require(run["environment"] == "reference" and run["git"]["dirty"] is False, f"unverified run: {key}")
            require(run["git"]["engine_sql_hash"] == engine, f"{key}: wrong engine hash")
            pg = run["postgres"]
            require(
                count(pg["version_num"]) // 10000 == (18 if key == "reads18" else 17), f"{key}: wrong server version"
            )
            for setting in ("fsync", "synchronous_commit", "full_page_writes"):
                require(pg["settings"][setting] == "on", f"{key}: {setting} must be on")
            rows = run["results"]
            nonnegative(run, "duration_s")
            require(isinstance(rows, list) and rows and all(isinstance(r, dict) for r in rows), f"{key}: invalid rows")
            self.pending[key] = rows.copy()
        require(runs.keys() == COMMANDS.keys(), "unexpected runs")
        json.dumps(runs, allow_nan=False)  # including diagnostic values outside the thresholds

    def params(self, key, **expected):
        require(fields(self.runs[key]["params"], **expected), f"{key}: wrong run parameters")

    def row(self, key, name, **labels):
        rows = self.pending[key]
        found = [r for r in rows if r["name"] == name and fields(r["labels"], **labels)]
        require(len(found) == 1, f"{key}: missing or duplicate {name} {labels}")
        rows.remove(found[0])
        return found[0]

    def timing(self, r, samples, p50=None, p99=None, maximum=None, *, minimum=1):
        label = f"{r['name']} {r['labels']}"
        xs = r["latency_ms"]
        n = count(xs["n"], minimum)
        require(samples is None or n == samples, f"{label}: wrong sample count")
        ordered = [number(xs[k]) for k in ("min", "p50", "p90", "p95", "p99", "max")]
        require(xs["unit"] == "ms" and ordered == sorted(ordered), f"{label}: invalid percentiles")
        require(xs["min"] <= number(xs["mean"]) <= xs["max"] and xs["p50"] >= 0, f"{label}: invalid times")
        for field, limit in (("p50", p50), ("p99", p99), ("max", maximum)):
            if limit is not None and (xs[field] > limit if field == "max" else xs[field] >= limit):
                self.failures.append(f"{label} {field} {xs[field]} ms (limit {limit} ms)")


def check_claims(m):
    sizes = [10000, 100000, 1000000, 10000000]
    depths = [1, 10, 50, 100]
    m.params("claims", sizes=sizes, lock_depths=depths, reps=300, lease_ms=30000)
    previous = 0
    for n in sizes:
        positive(m.row("claims", "backlog_build", pending=n, added=n - previous, connections=4, batch=1000))
        previous = n
        check_size(m.row("claims", "table_size", pending=n))
        dead = min(n // 10, 20000)
        for limit in (1, 10):
            for shape in ("fresh", "drained-unvacuumed", "drained-vacuumed"):
                extra = {} if shape == "fresh" else {"dead": dead}
                r = m.row("claims", "claim", shape=shape, pending=n, limit=limit, **extra)
                require(count(r["rows"]) == limit, "incomplete claim")
                nonnegative(r, "buffers")
                gated = shape == "fresh" and limit == 1 and n in (10000, 1000000)
                m.timing(r, 300, 2 if gated else None, 10 if gated else None)
        for depth in depths:
            r = m.row("claims", "claim", shape=f"locked-{depth}", pending=n, locked=depth, limit=1)
            require(count(r["rows"]) == 1, "missing locked-head claim result")
            nonnegative(r, "buffers")
            m.timing(r, 300)
        positive(m.row("claims", "drain_for_shape", pending=n, drained=dead))
        r = m.row("claims", "claim_first_after_drain", shape="drained-unvacuumed", pending=n, dead=dead, limit=1)
        require(count(r["rows"]) == 1, "empty first claim after drain")
        m.timing(r, 1)
        positive(m.row("claims", "vacuum_after_drain", pending=n, dead=dead), "ms")


def check_size(r):
    nonnegative(r, "tasks_heap_mib", "tasks_total_mib", "tasks_ready_index_mib")


def check_scale(m):
    m.params("scale", pending=1000000, finished=10000000, reps=300, smoke=False)
    for shape in ("empty", "tomorrow", "priority", "stranded"):
        r = m.row("scale", "claim", shape=shape, backlog=0 if shape == "empty" else 1000000, limit=1)
        nonnegative(r, "buffers")
        m.timing(r, 300, 2, 10)
    for name, bound in (
        ("idle_tick", 1),
        ("empty_history_pass", 1),
        ("empty_buckets", None),
        ("empty_retention", None),
        ("scrape", 5),
    ):
        finished = 1000000 if name == "idle_tick" else 10000000
        r = m.row("scale", name, pending=1000000, finished=finished)
        if name in ("idle_tick", "scrape"):
            nonnegative(r, "buffers")
        m.timing(r, 300, bound)
    for size in (64, 4096, 65536):
        m.timing(m.row("scale", "enqueue_payload", bytes=size), 300)
    for queues in (1, 1000):
        m.timing(m.row("scale", "scrape_queues", queues=queues), 300)
    for pinned in (True, False):
        r = m.row("scale", "snapshot_drain", pinned=pinned, tasks=20000)
        positive(r)
        for stage in ("before", "after_vacuum", "after_release"):
            check_size(r[stage])


def check_recovery(m):
    m.params("recovery", leases=[1000, 3000], trials=8, poll_ms=100, tick_cap_ms=1000)
    for lease in (1000, 3000):
        labels = dict(lease_ms=lease, poll_ms=100, tick_cap_ms=1000)
        recovery = m.row("recovery", "recovery", **labels)
        m.timing(recovery, 8, maximum=lease + 1000)
        nonnegative(recovery, "kill_delay_ms_max")
        overshoot = m.row("recovery", "recovery_overshoot", **labels)
        m.timing(overshoot, 8)
        trials = overshoot["trials"]
        require(isinstance(trials, list) and len(trials) == 8, "missing recovery trials")
        for trial in trials:
            nonnegative(trial, "recovery_ms", "overshoot_ms", "kill_delay_ms")
        worst = max(t["recovery_ms"] for t in trials)
        reported = recovery["latency_ms"]["max"]
        require(reported == worst, f"recovery max {reported} ms disagrees with trials")
        if recovery["within_lease_plus_1s"] != "8/8" or worst > lease + 1000:
            m.failures.append(f"{lease} ms lease: recovery exceeded the deadline")


def check_wake(m):
    m.params("wake_sdk", mode="all", samples=200, workers=[1, 8], max_gap_s=0.5)
    for k in (1, 8):
        for name, push in (("wake_latency_sdk", True), ("send_resume_sdk", True), ("send_resume_sdk", False)):
            r = m.row("wake_sdk", name, sdk="python", workers=k, wake_ups=push, poll_s=30 if push else 1)
            require(count(r["missed"]) == 0, "missed wake samples")
            m.timing(r, 200, p99=20 if push else None)
    m.params("wake", scale=1, parts=["contention", "throughput"])
    for batch in (1, 1000):
        for mode in ("arming", "always"):
            r = m.row("wake", "throughput", batch=batch, producers=8, mode=mode)
            positive(r)
            for field in ("rates", "off_rates"):
                require(min(numbers(r[field], 6)) > 0, "invalid wake rates")
            numbers(r["paired_costs"], 6)
            number(r["cost_vs_off"])
    for label in ("one queue", "eight shards"):
        r = m.row("wake", "contention", producers=8, keys=label)
        positive(r)
        nonnegative(r["waits"], "lock_manager", "advisory", "notify")


def fleet(m, key, workers, spec, total):
    fanout = key == "fanout"
    r = m.row(key, "wake_fanout" if fanout else "wake_fleet", workers=workers, fleet=spec, total=total)
    rounds = r["rounds"]
    require(isinstance(rounds, list) and len(rounds) == (3 if fanout else 16), "incomplete fleet rounds")
    means, rates = [], []
    calls = starts = 0
    for i, w in enumerate(rounds):
        require(count(w["round"]) == i and number(w["seconds"]) >= 4, "wrong fleet window")
        require(count(w["calls"], 1) >= count(w["starts"]), "impossible start count")
        calls += w["calls"]
        starts += w["starts"]
        means.append(number(w["call_mean_ms"]))
        rates.append(count(w["commits"], 1) / w["seconds"])
    require(min(means) > 0 and min(rates) > 0, "empty fleet window")
    require(count(r["missed"]) == calls - starts, "inconsistent fleet counts")
    require(fields(r, call_mean_ms=median(means), enq_s=median(rates)), "inconsistent fleet medians")
    nonnegative(
        r,
        "server_cpu",
        "machine_cpu",
        "arms_s",
        "releases_s",
        "empty_claims_s",
        "took_s",
        "claims_s",
        "notifies_s",
        "handovers_s",
        "renews_s",
        "completes_s",
        "notify_share",
        "overhead_s",
        "work_s",
        "overhead_per_work",
    )
    number(r["outside_cpu"])
    if key == "fleets":
        require(r["missed"] == 0, "missing fleet starts")
    gated = key == "fleets" and workers == 16 and spec == "A"
    m.timing(r, starts, p99=20 if gated else None)
    return means, rates


def check_fleets(m):
    common = dict(producers=8, warm=3, phase=4, smoke=False)
    m.params("fanout", mode="fanout", points=POINTS, rounds=3, **common)
    for point in POINTS.split(","):
        workers, total = map(int, point.split(":"))
        fleet(m, "fanout", workers, "A", total)
    for key, ks, pace in (("fleets", [16, 4], 50), ("peak", [16], 8)):
        m.params(key, mode="fleets", ks=",".join(map(str, ks)), pace=pace, rounds=16, **common)
        for k in ks:
            observations = {s: fleet(m, key, k, s, pace * 8) for s in "ABC"}
            for test, ref in ("AC", "AB", "BC"):
                pair = m.row(key, "wake_pair", workers=k, pair=f"{test}-{ref}")
                means, rates = observations[test]
                ref_means, ref_rates = observations[ref]
                for field, raw, numerators, denominators in (
                    ("call_cost", "paired_costs", ref_means, means),
                    ("throughput_cost", "paired_throughput_costs", rates, ref_rates),
                ):
                    costs = numbers(pair[raw], 16)
                    expected = [1 - a / b for a, b in zip(numerators, denominators, strict=True)]
                    require(costs == expected, f"{key}: {field} disagrees with paired windows")
                    summary = interval(costs)
                    require(numbers(pair[field], 3) == summary, f"{key}: inconsistent {field} interval")
                    if key == "fleets" and test == "A" and ref == "C" and summary[0] >= 0.10:
                        m.failures.append(f"{k} workers: {field} at least 10%")


def check_flow(m):
    m.params("held", held=1000000, reps=500)
    for held in (0, 1000000):
        r = m.row("held", "claim_behind_held", held=held, limit=1)
        nonnegative(r, "buffers")
        m.timing(r, 500, 2 if held else None)
    m.params("hot", tasks=20000, clients=[8, 32])
    for clients in (8, 32):
        for shape, keys in (("none", 0), ("hot", 1), ("spread", 8)):
            r = m.row("hot", "flow_hot_key", clients=clients, shape=shape, keys=keys, limit_per_key=8 if keys else None)
            require(count(r["tasks"]) == 20000 and number(r["tasks_per_s"]) > 0, "incomplete hot-key run")
            count(r["peak_running_per_key"])
            m.timing(r, None, minimum=20000)
            n = r["latency_ms"]["n"]
            require(number(r["empty_share"]) == round((n - 20000) / n, 4), "inconsistent empty share")
    for key, rate, workers in (("rates", 200, 8), ("rates32", 200, 32), ("rates1000", 1000, 8)):
        params = dict(rate=rate, burst=rate, workers=workers, seconds=600, backlog="held")
        m.params(key, **params, smoke=False)
        require(m.runs[key]["duration_s"] >= 600, f"{key}: short measurement")
        for queue in ("own", "key"):
            r = m.row(key, "flow_rates", queue=queue, **params)
            starts = count(r["starts"])
            worst = count(r["worst_1s"], 1)
            bounds = rate_bounds(600, rate, rate, starts, worst, count(r["held_without_due"]), count(r["left"]))
            require(
                fields(r, **bounds, value=round(starts / 600, 4), unit="starts/s"), f"{key}: contradictory rate row"
            )
            if key == "rates" and not bounds["holds"]:
                m.failures.append(f"{queue}: 200/s outside bounds")


def check_enqueue(m):
    shapes = [
        ["enqueue", 1, 1, 2000],
        ["enqueue", 1, 8, 1000],
        ["enqueue+key", 1, 1, 2000],
        ["enqueue_many", 10, 1, 1000],
        ["enqueue_many", 100, 1, 300],
        ["enqueue_many", 1000, 1, 50],
        ["enqueue_many", 100, 8, 100],
        ["enqueue_many", 1000, 8, 20],
    ]
    m.params("enqueue", scale=1, shapes=shapes)
    for call, batch, connections, calls in shapes:
        r = m.row("enqueue", "enqueue", call=call, batch=batch, connections=connections)
        positive(r)
        require(count(r["tasks"]) == calls * batch * connections, "incomplete enqueue")
        m.timing(r, calls * connections)
        nonnegative(r, "per_task_us_p50")


def check_reads(m):
    for key in ("reads", "reads18"):
        m.params(key, finished=200000, active=20000, clients=[16, 32], seconds=20)
        require(m.runs[key]["duration_s"] >= 40, f"{key}: short reads run")
        locks = m.row(key, "read_locks", layout="L2")
        positive(locks, "locks")
        require(fields(locks["place"], layout="L2", moved=200000, live_finished=0), "wrong reads population")
        for stage in ("warm", "cold"):
            group = locks[stage]
            require(count(group["outside_fast_path"]) <= count(group["relation_locks"], 1), "invalid lock sample")
        require(locks["value"] == locks["warm"]["relation_locks"], "wrong warm lock count")
        for clients in (16, 32):
            r = m.row(key, "reads_by_id", clients=clients, layout="L2")
            positive(r, "reads/s")
            require(count(r["failed"]) == 0 and r["value"] == round(number(r["tps"]), 4), "invalid reads throughput")
            # pgbench excludes connection setup from TPS. Allow for that and in-flight transactions.
            require(count(r["transactions"], 1) / r["tps"] >= 19, "short pgbench run")
            count(r["samples"], 1)
            nonnegative(r, "latency_avg_ms", "lockmanager_pct", "lock_wait_pct", "lock_manager_and_lock_pct", "cpu_pct")


def check_drains(m):
    shapes = [list(map(int, s.split(":"))) for s in DRAINS.split(",")]
    comparisons = [s for s in shapes if s[2] == 1 or s == [0, 8, 10]]
    m.params("drain", tasks=5000, shapes=shapes, lease_ms=60000)
    m.params(
        "compare",
        tasks=5000,
        shapes=comparisons,
        absurd="3cfc64f10b0bef7ff159ec4e01a4ae76424c8d05",
        pgtask="4de9289baf620b995650d2713374edc6c7265079",
    )
    for steps, workers, batch in shapes:
        labels = dict(checkpoints=steps, workers=workers, batch=batch)
        r = m.row("drain", "drain", **labels, tasks=5000)
        require(count(r["done"]) == 5000 and count(r["errors"]) == 0, "incomplete drain")
        positive(r)
        require(number(r["elapsed_s"]) > 0, "missing drain duration")
        nonnegative(r, "wal_bytes_per_task")
        tables = ["tasks", "leases", "attempts"] + (["checkpoints"] if steps else [])
        for table in tables:
            nonnegative(r["row_versions_per_task"][table], "ins", "upd", "hot", "del")
        m.timing(m.row("drain", "drain_claim_latency", **labels, tasks=5000), None, minimum=5000 // batch)
        m.timing(m.row("drain", "drain_complete_latency", **labels, tasks=5000), 5000)
        if steps:
            m.timing(m.row("drain", "drain_put_latency", **labels, tasks=5000), 5000 * steps)
        if [steps, workers, batch] in comparisons:
            for engine in ("ripresa", "pgtask", "absurd"):
                r = m.row("compare", "drain", engine=engine, **labels)
                positive(r)
                require(count(r["done"]) == 5000 and number(r["elapsed_s"]) > 0, "incomplete comparison")


def evaluate(runs, engine):
    """Recompute thresholds separately from checking the publication matrix."""
    m = Matrix(runs, engine)
    check_claims(m)
    check_scale(m)
    check_recovery(m)
    check_wake(m)
    check_fleets(m)
    check_flow(m)
    check_enqueue(m)
    check_reads(m)
    check_drains(m)
    for key, rows in m.pending.items():
        require(not rows, f"{key}: unexpected measurements")
    return m.failures


def check(result, engine):
    require(type(result["runs"]) is dict, "invalid runs")
    require(fields(result, schema=1, environment="reference"), "expected reference environment")
    require(result["engine_sql_hash"] == engine, "wrong engine hash")
    require(result["passed"] is True, "reference run did not pass")
    require(result["commands"] == COMMANDS, "reference plan changed")
    failures = evaluate(result["runs"], engine)
    require(not failures and result["failures"] == [], f"failed criteria: {failures}")


def measure(plan):
    require(os.environ.get("RIPRESA_BENCH_ENV") == "reference", "use the reference environment")
    require(not os.environ.get("RIPRESA_BENCH_SQL_DIR"), "reference runs use the checked-out engine")
    pg18 = os.environ.get("RIPRESA_BENCH_PG18_URL")
    require(pg18 and os.environ.get("RIPRESA_BENCH_ADMIN_URL"), "set both reference server URLs")
    engine = plan["engine_sql_hash"]
    runs = {}
    raw = ROOT / "bench/results"
    raw.mkdir(exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix="reference-", dir=raw))
    if "GITHUB_OUTPUT" in os.environ:
        with open(os.environ["GITHUB_OUTPUT"], "a") as stream:
            print(f"raw={output.relative_to(ROOT)}", file=stream)
    for key, command in COMMANDS.items():
        print(f"Running {key}: {command}", flush=True)
        directory = output / key
        env = {**os.environ, "RIPRESA_BENCH_OUT": str(directory)}
        if key == "reads18":
            env["RIPRESA_BENCH_ADMIN_URL"] = pg18
        subprocess.run([sys.executable, *command.split()], cwd=ROOT, env=env, check=True)
        (path,) = directory.glob("*.json")
        run = json.loads(path.read_text())
        # Keep large per-call traces in the uploaded raw files, outside Git.
        run.pop("traces", None)
        runs[key] = run
    try:
        failures = evaluate(runs, engine)
    except (ValueError, KeyError, IndexError, TypeError, OverflowError) as exc:
        # Retain evidence of incomplete samples, too. The release checker rejects this file.
        failures = [str(exc)]
    result = {
        **plan,
        "schema": 1,
        "environment": "reference",
        "passed": not failures,
        "failures": failures,
        "runs": runs,
    }
    path = ROOT / RESULTS / f"{engine}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
    print(path)
    if "GITHUB_OUTPUT" in os.environ:
        with open(os.environ["GITHUB_OUTPUT"], "a") as stream:
            print(f"engine={engine}", file=stream)
    require(not failures, "\n".join(failures))


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--plan", action="store_true", help="print the engine hash and S9 commands")
    mode.add_argument("--run", action="store_true", help="measure on the reference host")
    mode.add_argument("--check", action="store_true", help="require passing results in HEAD")
    mode.add_argument("--check-stdin", action="store_true", help="check a downloaded JSON file before committing")
    args = parser.parse_args()
    engine = sql_hash(ROOT / "sql/ripresa")
    plan = {"engine_sql_hash": engine, "commands": COMMANDS}
    if args.plan:
        print(json.dumps(plan, indent=2))
    elif args.run:
        measure(plan)
    else:
        path = RESULTS / f"{engine}.json"
        if args.check:
            committed = subprocess.run(["git", "show", f"HEAD:{path}"], cwd=ROOT, capture_output=True)
            require(committed.returncode == 0, f"missing committed reference result {path}")
            result = json.loads(committed.stdout)
        else:
            result = json.load(sys.stdin)
        check(result, engine)
        print(f"Reference criteria passed for {engine}")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, KeyError, IndexError, TypeError, OverflowError) as exc:
        sys.exit(f"Reference check failed: {exc}")
