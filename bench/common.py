"""Shared helpers for the Ripresa benchmarks.

Every benchmark runs in a database of its own, created for the run and dropped after it, with the
engine installed from sql/ripresa, and drives the engine through its SQL API (ripresa_v1.*). Setup
the API can't express (VACUUM, reading plans and results) uses plain SQL.

A run holds the bench lock, an advisory lock taken in a dedicated session to the server's
`postgres` database, from before it creates its database until after it drops it, so timing runs on
a shared server never overlap. It writes one JSON file: the machine, the server's version and
settings, the load average, the git commit and every measurement with its percentiles.
render.py turns those files into markdown tables.
"""

from __future__ import annotations

import contextlib
import datetime as dt
import hashlib
import json
import multiprocessing
import os
import platform
import queue
import signal
import statistics
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import psycopg

ROOT = Path(__file__).resolve().parents[1]
# Another engine to measure, for before-and-after runs: a directory of NNN_area.sql files.
SQL_DIR = Path(os.environ.get("RIPRESA_BENCH_SQL_DIR", str(ROOT / "sql" / "ripresa")))
RESULTS_DIR = Path(os.environ.get("RIPRESA_BENCH_OUT", str(ROOT / "bench" / "results")))

# The durable server, which is for timings only. CI points this at its own service.
ADMIN_URL = os.environ.get("RIPRESA_BENCH_ADMIN_URL", "postgresql://ripresa:ripresa@127.0.0.1:55442/postgres")
# Where the numbers come from: "dev" (a shared machine: indicative only), "ci" or "reference".
ENVIRONMENT = os.environ.get("RIPRESA_BENCH_ENV", "dev")
# The bench lock (epics/STATUS.md, "Where numbers come from").
BENCH_LOCK_SQL = "select pg_advisory_lock(20261028, 1)"
BENCH_UNLOCK_SQL = "select pg_advisory_unlock(20261028, 1)"

SETTINGS = (
    "fsync",
    "synchronous_commit",
    "full_page_writes",
    "wal_level",
    "wal_sync_method",
    "wal_buffers",
    "commit_delay",
    "shared_buffers",
    "effective_cache_size",
    "work_mem",
    "maintenance_work_mem",
    "max_connections",
    "max_wal_size",
    "checkpoint_timeout",
    "autovacuum",
    "autovacuum_naptime",
    "random_page_cost",
    "effective_io_concurrency",
    "jit",
    "huge_pages",
    "max_worker_processes",
)


def log(message: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {message}", file=sys.stderr, flush=True)


def url_for(database: str) -> str:
    """ADMIN_URL with its database replaced."""
    return urlunsplit(urlsplit(ADMIN_URL)._replace(path="/" + database))


def server_label() -> str:
    parts = urlsplit(ADMIN_URL)
    return f"{parts.hostname}:{parts.port or 5432}"


def connect(url: str, **kwargs) -> psycopg.Connection:
    kwargs.setdefault("autocommit", True)
    kwargs.setdefault("application_name", "ripresa-bench")
    return psycopg.connect(url, **kwargs)


# --- the engine -------------------------------------------------------------------------------


def engine_files() -> list[Path]:
    return sorted(SQL_DIR.glob("*.sql"))


def engine_hash() -> str:
    """The same key as e2e/fixtures/db.ts's template: every engine file's name and text."""
    digest = hashlib.sha256()
    for f in engine_files():
        digest.update(f"{f.name}\0{f.read_text(encoding='utf-8')}\0".encode())
    return digest.hexdigest()[:16]


def install_engine(url: str) -> None:
    """Installs every file of sql/ripresa, in lexical order, in one transaction."""
    with psycopg.connect(url) as conn:
        for f in engine_files():
            try:
                conn.execute(f.read_text(encoding="utf-8"))
            except psycopg.Error as error:
                raise RuntimeError(f"sql/ripresa/{f.name}: {error}") from error


# --- the bench lock and the database ----------------------------------------------------------


@contextlib.contextmanager
def bench_lock(wait_s: float = 1800.0):
    """Holds the bench lock in a dedicated session to `postgres`, waiting up to wait_s for it."""
    conn = connect(url_for("postgres"), application_name="ripresa-bench-lock")
    try:
        if not conn.execute("select pg_try_advisory_lock(20261028, 1)").fetchone()[0]:
            holder = conn.execute(
                """select a.pid, a.application_name, a.datname from pg_locks as l
                   join pg_stat_activity as a on a.pid = l.pid
                   where l.locktype = 'advisory' and l.classid = 20261028 and l.objid = 1
                     and l.objsubid = 2 and l.granted"""
            ).fetchone()
            log(f"waiting for the bench lock, held by {holder}")
            conn.execute(f"set statement_timeout = {int(wait_s * 1000)}")
            conn.execute(BENCH_LOCK_SQL)
            conn.execute("set statement_timeout = 0")
        log("holding the bench lock")
        yield
    finally:
        with contextlib.suppress(psycopg.Error):
            conn.execute(BENCH_UNLOCK_SQL)
            log("released the bench lock")
        conn.close()


@contextlib.contextmanager
def bench_database(tag: str, *, install=install_engine):
    """A new database with the engine installed, dropped afterwards whatever happens."""
    name = f"ripresa_bench_{tag}_{os.getpid()}_{uuid.uuid4().hex[:6]}"
    with connect(url_for("postgres")) as admin:
        admin.execute(f'create database "{name}"')
    log(f"created database {name}")
    try:
        install(url_for(name))
        yield url_for(name)
    finally:
        try:
            with connect(url_for("postgres")) as admin:
                admin.execute(f'drop database if exists "{name}" with (force)')
            log(f"dropped database {name}")
        except BaseException:
            log(f"could not drop database {name}: drop it by hand")
            raise


# --- what a run records -----------------------------------------------------------------------


def _out(*cmd: str) -> str | None:
    try:
        out = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, timeout=10, check=False)
    except (OSError, subprocess.SubprocessError):
        return None
    return out.stdout.strip() or None


def machine_info() -> dict:
    info = {
        "os": f"{platform.system()} {platform.release()}",
        "arch": platform.machine(),
        "logical_cpus": os.cpu_count(),
        "python": platform.python_version(),
        "psycopg": psycopg.__version__,
        "libpq": psycopg.pq.version(),
    }
    if sys.platform == "darwin":
        info["cpu"] = _out("sysctl", "-n", "machdep.cpu.brand_string")
        memory = _out("sysctl", "-n", "hw.memsize")
        info["memory_gib"] = round(int(memory) / 2**30, 1) if memory else None
    elif Path("/proc/cpuinfo").exists():
        text = Path("/proc/cpuinfo").read_text()
        info["cpu"] = next(
            (ln.split(":", 1)[1].strip() for ln in text.splitlines() if ln.startswith("model name")), None
        )
        mem = next(
            (ln.split()[1] for ln in Path("/proc/meminfo").read_text().splitlines() if ln.startswith("MemTotal:")), None
        )
        info["memory_gib"] = round(int(mem) / 2**20, 1) if mem else None
    return info


def server_info(conn: psycopg.Connection) -> dict:
    rows = conn.execute(
        "select name, current_setting(name) from pg_settings where name = any(%s) order by name", (list(SETTINGS),)
    ).fetchall()
    return {
        "server": server_label(),
        "version": conn.execute("select version()").fetchone()[0],
        "version_num": int(conn.execute("select current_setting('server_version_num')").fetchone()[0]),
        "settings": dict(rows),
    }


def git_info() -> dict:
    return {
        "commit": _out("git", "rev-parse", "HEAD"),
        "branch": _out("git", "rev-parse", "--abbrev-ref", "HEAD"),
        "dirty": bool(_out("git", "status", "--porcelain", "--", "sql", "bench")),
        "engine_sql_hash": engine_hash(),
    }


def load_avg() -> list[float]:
    return [round(x, 2) for x in os.getloadavg()]


def pct(xs: list[float], p: float) -> float | None:
    """The p-th percentile, interpolated linearly (as research/opus/bench/common.py)."""
    xs = sorted(xs)
    if not xs:
        return None
    k = (len(xs) - 1) * p / 100
    f = int(k)
    c = min(f + 1, len(xs) - 1)
    return xs[f] + (xs[c] - xs[f]) * (k - f)


def summarize(samples_ms: list[float]) -> dict:
    xs = sorted(samples_ms)
    out = {"n": len(xs), "unit": "ms"}
    if xs:
        out.update(
            mean=statistics.fmean(xs),
            min=xs[0],
            p50=pct(xs, 50),
            p90=pct(xs, 90),
            p95=pct(xs, 95),
            p99=pct(xs, 99),
            max=xs[-1],
        )
    return {k: round(v, 4) if isinstance(v, float) else v for k, v in out.items()}


# --- measuring --------------------------------------------------------------------------------

WARMUP = 10

ENQUEUE_MANY = """select count(*) from ripresa_v1.enqueue_many(
  (select jsonb_agg(jsonb_build_object('queue', %(queue)s::text, 'task', %(task)s::text,
                                       'payload', jsonb_build_object('i', g), 'options', %(options)s::jsonb))
   from generate_series(1, %(n)s) as g))"""


def enqueue_backlog(
    url: str, queue: str, n: int, *, conns: int = 4, batch: int = 1000, task: str = "job", options: dict | None = None
) -> float:
    """Enqueues n tasks through enqueue_many, `batch` a call, on `conns` connections at once.
    Returns the elapsed seconds."""
    chunks = [batch] * (n // batch) + ([n % batch] if n % batch else [])
    opts = json.dumps(options or {})
    errors: list[BaseException] = []

    def work(mine: list[int]) -> None:
        try:
            with connect(url) as conn:
                for size in mine:
                    conn.execute(ENQUEUE_MANY, {"queue": queue, "task": task, "options": opts, "n": size})
        except BaseException as error:  # noqa: BLE001 - re-raised in the caller's thread
            errors.append(error)

    threads = [threading.Thread(target=work, args=(chunks[i::conns],)) for i in range(conns)]
    t = time.perf_counter()
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    if errors:
        raise errors[0]
    return time.perf_counter() - t


def time_calls(
    conn: psycopg.Connection, query: str, params, reps: int, *, rollback: bool = True, warmup: int = WARMUP
) -> tuple[list[float], int]:
    """Client-side milliseconds of each of `reps` calls, after `warmup` unrecorded ones, each in a
    transaction that is rolled back (rollback) or on its own (autocommit); and the last call's rows."""
    samples: list[float] = []
    rows = 0
    for i in range(warmup + reps):
        if rollback:
            with conn.transaction(force_rollback=True):
                t = time.perf_counter()
                rows = len(conn.execute(query, params).fetchall())
                elapsed = time.perf_counter() - t
        else:
            t = time.perf_counter()
            rows = len(conn.execute(query, params).fetchall())
            elapsed = time.perf_counter() - t
        if i >= warmup:
            samples.append(elapsed * 1000)
    return samples, rows


def call_buffers(
    conn: psycopg.Connection, query: str, params, reps: int = 5, warmup: int = 10, rollback: bool = True
) -> float:
    """The median of the shared buffers (hit + read) one call touches, nested statements included,
    from EXPLAIN (ANALYZE, BUFFERS) (as e2e/tests/claims/helpers.ts), after `warmup` calls that pay
    for planning the session's statements: PL/pgSQL plans a statement afresh for its first five
    calls before it settles on a generic plan, unless the function forces one. Each call runs in a
    transaction that's rolled back, or with rollback=False commits on its own, as a call with
    nothing to change (an idle tick) does in production."""
    text = psycopg.ClientCursor(conn).mogrify(query, params)
    for _ in range(warmup):
        with conn.transaction(force_rollback=rollback):
            conn.execute(query, params).fetchall()
    counts = []
    for _ in range(reps):
        with conn.transaction(force_rollback=rollback):
            plan = conn.execute("explain (analyze, buffers, timing off, format json) " + text).fetchone()[0]
        node = plan[0]["Plan"]
        counts.append(node.get("Shared Hit Blocks", 0) + node.get("Shared Read Blocks", 0))
    return statistics.median(counts)


def parallel(target, arglists: list[tuple], timeout_s: float = 600.0) -> tuple[float, list]:
    """Runs target(*args, barrier, out) in one process per arglist. Each process connects and gets
    ready, waits on the barrier, works, and puts its result on out. Returns the wall-clock time
    (time.time()) the barrier released them all at, and their results."""
    ctx = multiprocessing.get_context("spawn")
    barrier = ctx.Barrier(len(arglists) + 1)
    out = ctx.Queue()
    procs = [ctx.Process(target=target, args=(*args, barrier, out), daemon=True) for args in arglists]
    for p in procs:
        p.start()
    try:
        barrier.wait(timeout=120)
        t0 = time.time()
        results: list = []
        deadline = time.monotonic() + timeout_s
        while len(results) < len(procs):
            try:
                results.append(out.get(timeout=1))
            except queue.Empty:
                dead = [p.exitcode for p in procs if p.exitcode not in (None, 0)]
                if dead or time.monotonic() > deadline:
                    raise RuntimeError(f"a worker process failed (exit codes {dead}) or timed out") from None
        return t0, results
    finally:
        for p in procs:
            p.join(timeout=10)
            if p.is_alive():
                p.kill()


class Run:
    """One benchmark run: its metadata and measurements, written as one JSON file."""

    def __init__(self, benchmark: str, params: dict):
        self.t0 = time.monotonic()
        self.data = {
            "schema": 1,
            "benchmark": benchmark,
            "params": params,
            "environment": ENVIRONMENT,
            "certified": False,
            "note": "Indicative only unless environment is 'reference'; never certified.",
            "started_at": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
            "machine": machine_info(),
            "git": git_info(),
            "load_avg": {"start": load_avg()},
            "results": [],
        }

    def server(self, conn: psycopg.Connection) -> None:
        self.data["postgres"] = server_info(conn)

    def record(
        self,
        name: str,
        labels: dict | None = None,
        *,
        samples_ms: list[float] | None = None,
        value: float | None = None,
        unit: str | None = None,
        **extra,
    ) -> dict:
        entry: dict = {"name": name, "labels": labels or {}}
        if samples_ms is not None:
            entry["latency_ms"] = summarize(samples_ms)
        if value is not None:
            entry["value"] = round(value, 4)
            entry["unit"] = unit
        entry.update(extra)
        entry["load_avg_1m"] = load_avg()[0]
        self.data["results"].append(entry)
        if samples_ms is not None:
            shown = f"p50 {entry['latency_ms'].get('p50')} ms, p99 {entry['latency_ms'].get('p99')} ms"
        elif value is not None:
            shown = f"{entry['value']} {unit}"
        else:
            shown = ""
        log(f"{name} {labels or ''}: {shown} {extra or ''}")
        return entry

    def finish(self) -> Path:
        self.data["load_avg"]["end"] = load_avg()
        self.data["duration_s"] = round(time.monotonic() - self.t0, 1)
        RESULTS_DIR.mkdir(parents=True, exist_ok=True)
        stamp = time.strftime("%Y%m%dT%H%M%S")
        path = RESULTS_DIR / f"{stamp}-{self.data['benchmark']}.json"
        path.write_text(json.dumps(self.data, indent=2, default=str) + "\n")
        log(f"wrote {path}")
        return path


def _terminated(*_) -> None:
    # Later SIGTERMs are ignored, so they can't cut the cleanup short: `uv run` forwards the signal
    # its process group already got, so the first one often comes twice.
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    sys.exit(143)


def exit_on_sigterm() -> None:
    """Turns SIGTERM into an exit, so the database is dropped and the lock released."""
    signal.signal(signal.SIGTERM, _terminated)


def run_benchmark(benchmark: str, params: dict, body) -> Path:
    """Runs body(run, url) under the bench lock in a database of its own; writes the JSON file."""
    exit_on_sigterm()
    with bench_lock():
        run = Run(benchmark, params)
        with bench_database(benchmark) as url:
            with connect(url) as conn:
                run.server(conn)
            body(run, url)
        return run.finish()
