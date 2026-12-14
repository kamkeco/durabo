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


def evaluate(runs, engine):
    """Use actual rows and counts, including the control groups. Fail closed on partial runs."""
    failures = []
    for key, command in COMMANDS.items():
        require(key in runs, f"missing run: {key}")
        run = runs[key]
        expected = Path(command.split()[0]).stem
        require(run["benchmark"] == ("compare" if key == "compare" else expected), f"wrong benchmark: {key}")
        require(run["environment"] == "reference" and run["git"]["dirty"] is False, f"unverified run: {key}")
        require(run["git"]["engine_sql_hash"] == engine, f"{key}: wrong engine hash")
        pg = run["postgres"]
        require(pg["version_num"] // 10000 == (18 if key == "reads18" else 17), f"{key}: wrong server version")
        for setting in ("fsync", "synchronous_commit", "full_page_writes"):
            require(pg["settings"][setting] == "on", f"{key}: {setting} must be on")
        require(run["results"], f"{key}: missing measurements")

    def row(key, name, **labels):
        found = [
            r
            for r in runs[key]["results"]
            if r["name"] == name and all(r["labels"].get(k) == v for k, v in labels.items())
        ]
        require(len(found) == 1, f"{key}: missing or duplicate {name} {labels}")
        return found[0]

    def timing(r, count, p50=None, p99=None, maximum=None):
        label = f"{r['name']} {r['labels']}"
        xs = r["latency_ms"]
        require(xs["n"] == count and count > 0, f"{label}: wrong sample count")
        require(0 <= number(xs["p50"]) <= number(xs["p99"]) <= number(xs["max"]), f"{label}: invalid percentiles")
        for field, limit in (("p50", p50), ("p99", p99), ("max", maximum)):
            if limit is not None and (xs[field] > limit if field == "max" else xs[field] >= limit):
                failures.append(f"{label} {field} {xs[field]} ms (limit {limit} ms)")

    for n in (10000, 100000, 1000000, 10000000):
        r = row("claims", "claim", shape="fresh", pending=n, limit=1)
        require(r["rows"] == 1, "empty claim benchmark")
        if n in (10000, 1000000):
            timing(r, 300, 2, 10)
        else:
            timing(r, 300)
    for shape in ("empty", "tomorrow", "priority", "stranded"):
        timing(row("scale", "claim", shape=shape, backlog=0 if shape == "empty" else 1000000, limit=1), 300, 2, 10)
    for name, bound in (("idle_tick", 1), ("empty_history_pass", 1), ("scrape", 5)):
        finished = 1000000 if name == "idle_tick" else 10000000
        timing(row("scale", name, pending=1000000, finished=finished), 300, bound)
    for size in (64, 4096, 65536):
        row("scale", "enqueue_payload", bytes=size)
    for queues in (1, 1000):
        row("scale", "scrape_queues", queues=queues)
    for pinned in (True, False):
        row("scale", "snapshot_drain", pinned=pinned, tasks=20000)
    for lease in (1000, 3000):
        recovery = row("recovery", "recovery", lease_ms=lease, poll_ms=100, tick_cap_ms=1000)
        timing(recovery, 8, maximum=lease + 1000)
        if recovery["within_lease_plus_1s"] != "8/8":
            failures.append(f"{lease} ms lease: recovery exceeded the deadline")
    for k in (1, 8):
        for name, push in (("wake_latency_sdk", True), ("send_resume_sdk", True), ("send_resume_sdk", False)):
            r = row("wake_sdk", name, sdk="python", workers=k, wake_ups=push)
            require(r["missed"] == 0, "missed wake samples")
            timing(r, 200, p99=20 if push else None)
    timing(row("held", "claim_behind_held", held=1000000, limit=1), 500, 2)
    for k in (16, 4):
        for fleet in "ABC":
            r = row("fleets", "wake_fleet", workers=k, fleet=fleet, total=400)
            require(r["missed"] == 0, "missing fleet starts")
            timing(r, r["latency_ms"]["n"], p99=20 if k == 16 and fleet == "A" else None)
        pair = row("fleets", "wake_pair", workers=k, pair="A-C")
        require(len(pair["paired_costs"]) == 16, "incomplete fleet pairs")
        for field in ("call_cost", "throughput_cost"):
            if number(pair[field][0]) >= 0.10:
                failures.append(f"{k} workers: {field} at least 10%")
    for key, rate, workers in (("rates", 200, 8), ("rates32", 200, 32), ("rates1000", 1000, 8)):
        for queue in ("own", "key"):
            r = row(key, "flow_rates", rate=rate, burst=rate, workers=workers, seconds=600, queue=queue, backlog="held")
            if key == "rates" and r["holds"] is not True:
                failures.append(f"{queue}: 200/s outside bounds")
    for workers in (8, 32):
        for shape in ("none", "hot", "spread"):
            row("hot", "flow_hot_key", clients=workers, shape=shape)
    for point in POINTS.split(","):
        workers, total = map(int, point.split(":"))
        row("fanout", "wake_fanout", workers=workers, total=total)
    row("peak", "wake_pair", workers=16, pair="A-C")
    for batch in (1, 1000):
        for mode in ("arming", "always"):
            row("wake", "throughput", batch=batch, producers=8, mode=mode)
    for label in ("one queue", "eight shards"):
        row("wake", "contention", producers=8, keys=label)
    require(len(runs["enqueue"]["results"]) == 8, "incomplete enqueue matrix")
    for key in ("reads", "reads18"):
        for clients in (16, 32):
            row(key, "reads_by_id", clients=clients)
    for shape in DRAINS.split(","):
        steps, workers, batch = map(int, shape.split(":"))
        labels = dict(checkpoints=steps, workers=workers, batch=batch)
        r = row("drain", "drain", **labels)
        require(r["done"] == 5000 and r["errors"] == 0, "incomplete drain")
        if batch == 1 or shape == "0:8:10":
            for engine_name in ("ripresa", "pgtask", "absurd"):
                r = row("compare", "drain", engine=engine_name, **labels)
                require(r["done"] == 5000 and number(r["value"]) > 0, "incomplete comparison")
    return failures


def check(result, engine):
    require(result["schema"] == 1 and result["environment"] == "reference", "expected reference environment")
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
    except (ValueError, KeyError, IndexError, TypeError) as exc:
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
    except (ValueError, KeyError, IndexError, TypeError) as exc:
        sys.exit(f"Reference check failed: {exc}")
