"""Renders benchmark result files as markdown.

  uv run --project bench python bench/render.py [FILE_OR_DIR ...] [--out FILE]

With no arguments, renders the newest file of each benchmark in bench/results. Each file becomes a
section: where its numbers come from (environment, machine, server and the settings timings depend
on, load average, commit) and a table of every measurement, with latency percentiles in
milliseconds, the measurement's value (a rate or a duration), buffers per call and the 1-minute
load average when it was taken.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

RESULTS = Path(__file__).resolve().parent / "results"
TIMING_SETTINGS = ("fsync", "synchronous_commit", "full_page_writes", "shared_buffers", "max_connections")
EXTRA_KEYS = ("rows", "done", "errors", "ticks", "within_lease_plus_1s", "per_task_us_p50", "elapsed_s")
SKIP_KEYS = {"name", "labels", "latency_ms", "value", "unit", "buffers", "load_avg_1m", *EXTRA_KEYS}


def fmt(x) -> str:
    if x is None:
        return ""
    if isinstance(x, list):
        return f"({len(x)} items in the file)"
    if isinstance(x, dict):
        return "{" + ", ".join(f"{k} {fmt(v)}" for k, v in x.items()) + "}"
    if isinstance(x, float):
        if abs(x) >= 100:
            return f"{x:,.0f}"
        if abs(x) >= 10:
            return f"{x:.1f}"
        return f"{x:.2f}"
    return str(x)


def newest(directory: Path) -> list[Path]:
    latest: dict[str, Path] = {}
    for path in sorted(directory.glob("*.json")):
        latest[path.stem.split("-", 1)[-1]] = path
    return sorted(latest.values())


def provenance(data: dict) -> list[str]:
    machine = data.get("machine", {})
    pg = data.get("postgres", {})
    settings = pg.get("settings", {})
    git = data.get("git", {})
    load = data.get("load_avg", {})
    env = data.get("environment")
    lines = [
        f"- **Environment:** {env}" + ("" if env == "reference" else " (indicative only, never certified)"),
        f"- **Machine:** {machine.get('cpu')}, {machine.get('logical_cpus')} logical CPUs, "
        f"{machine.get('memory_gib')} GiB, {machine.get('os')} {machine.get('arch')}",
        f"- **PostgreSQL:** {pg.get('version', '?').split(' on ')[0]} at {pg.get('server')}; "
        + ", ".join(f"{k} {settings[k]}" for k in TIMING_SETTINGS if k in settings),
        f"- **Load average (1, 5, 15 min):** {load.get('start')} at the start, {load.get('end')} at the end",
        f"- **Commit:** {(git.get('commit') or '?')[:12]}{' (with uncommitted changes)' if git.get('dirty') else ''}"
        f" on {git.get('branch')}, engine SQL {git.get('engine_sql_hash')}",
        f"- **Run:** {data.get('started_at')}, {data.get('duration_s')} s, "
        f"parameters `{json.dumps(data.get('params'))}`",
    ]
    return lines


def table(results: list[dict]) -> list[str]:
    head = "| measurement | labels | n | p50 ms | p90 ms | p99 ms | max ms | value | buffers | other | load |"
    lines = [head, "|" + "---|" * (head.count("|") - 1)]
    for r in results:
        lat = r.get("latency_ms", {})
        labels = ", ".join(f"{k}={v}" for k, v in r.get("labels", {}).items())
        value = f"{fmt(r['value'])} {r.get('unit', '')}".strip() if "value" in r else ""
        other = [f"{k} {fmt(r[k])}" for k in EXTRA_KEYS if k in r]
        other += [f"{k} {fmt(v)}" for k, v in r.items() if k not in SKIP_KEYS and k != "last_report"]
        cells = [
            r["name"],
            labels,
            fmt(lat.get("n")),
            fmt(lat.get("p50")),
            fmt(lat.get("p90")),
            fmt(lat.get("p99")),
            fmt(lat.get("max")),
            value,
            fmt(r.get("buffers")),
            "; ".join(other),
            fmt(r.get("load_avg_1m")),
        ]
        lines.append("| " + " | ".join(cells) + " |")
    return lines


def render(path: Path) -> str:
    data = json.loads(path.read_text())
    out = [f"### {data['benchmark']} ({path.name})", "", *provenance(data), "", *table(data["results"]), ""]
    return "\n".join(out)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("paths", nargs="*", type=Path)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    files: list[Path] = []
    for p in args.paths or [RESULTS]:
        files += newest(p) if p.is_dir() else [p]
    if not files:
        print("no result files", file=sys.stderr)
        return 1
    text = "\n".join(render(f) for f in files)
    if args.out:
        args.out.write_text(text)
    else:
        print(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
