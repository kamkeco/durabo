"""A worker process for the e2e tests: ``worker.py --queues fencing --lease 2 --concurrency 1``.

Logs go to stderr at INFO (DEBUG with --debug); the fixture keeps them, and tests wait for the
"started" line before enqueueing.
"""

from __future__ import annotations

import argparse
import asyncio
import decimal
import logging
import re
import signal
import sys
import threading
import time
from types import FrameType
from typing import Any

import psycopg
import ripresa

import tasks_diag  # noqa: F401 - registers its tasks on the app
import tasks_faults
import tasks_replay  # noqa: F401 - registers its tasks on the app
import tasks_tx  # noqa: F401 - registers its tasks on the app
import tasks_waits  # noqa: F401 - registers its tasks on the app
import tasks_wake  # noqa: F401 - registers its tasks on the app
import tasks_work  # noqa: F401 - registers its tasks on the app
from tasks import app


class _Hostile(logging.Handler):
    """A log handler that raises on the messages it is told to, as a broken one would."""

    def __init__(self, pattern: str) -> None:
        super().__init__()
        self.pattern = re.compile(pattern)

    def emit(self, record: logging.LogRecord) -> None:
        if self.pattern.search(record.getMessage()):
            raise RuntimeError(f"hostile log handler: {self.pattern.pattern}")


class _Slow(logging.Handler):
    """A log handler that blocks on the first message it is told to, as one writing to a stalled
    destination would. It blocks before it takes its own lock, so only the thread that logged that
    message waits: the worker's other records, from its logging thread say, still pass through it,
    so none of them holds the process up in this handler's lock instead (as an attempt's event that
    the worker tracks would, which would end the process whether the blocked one is tracked or not)."""

    def __init__(self, pattern: str, secs: float) -> None:
        super().__init__()
        self.pattern = re.compile(pattern)
        self.secs = secs
        self.done = False

    def handle(self, record: logging.LogRecord) -> Any:
        if not self.done and self.pattern.search(record.getMessage()):
            self.done = True
            print(
                f"slow log handler: blocking {self.secs:g} s on a record of {record.funcName}",
                file=sys.stderr,
                flush=True,
            )
            time.sleep(self.secs)
            print("slow log handler: returned", file=sys.stderr, flush=True)
        return super().handle(record)

    def emit(self, record: logging.LogRecord) -> None:
        pass


def _report_cpu(signum: int, frame: FrameType | None) -> None:
    """SIGUSR1: the process's CPU time so far, for tests that bound what an idle or failing loop costs."""
    print(f"cpu seconds {time.process_time():.3f}", file=sys.stderr, flush=True)


def _slow_stop_lookup(secs: float) -> None:
    """Every lookup of an old listener backend from the pool fails, so it stays recorded, and once
    the worker is stopping each first takes ``secs``."""
    from ripresa import _sql, _worker

    fetch = _worker.Worker.fetch

    async def slow(self: Any, query: Any, *args: Any, **kwargs: Any) -> Any:
        if query is _sql.END_BACKEND:
            if self._stopping:
                await asyncio.sleep(secs)
            raise RuntimeError("the test fails this lookup")
        return await fetch(self, query, *args, **kwargs)

    _worker.Worker.fetch = slow  # type: ignore[method-assign]


def _name_renewal(name: str) -> None:
    """The keeper's renewal connection, opened in its ripresa-renewer thread, gets application_name
    ``name``: a test's database can then tell it from the pool's, which shares its DSN."""
    connect = psycopg.connect

    def named(*args: Any, **kwargs: Any) -> Any:
        if threading.current_thread().name == "ripresa-renewer":
            kwargs["application_name"] = name
        return connect(*args, **kwargs)

    psycopg.connect = named  # type: ignore[assignment]


def _name_transactions(name: str) -> None:
    """The transaction pools' connections (transactional steps without a connection of their own,
    and every probe) get application_name ``name``."""
    from psycopg_pool import AsyncConnectionPool, ConnectionPool
    from ripresa import _worker

    def named(kwargs: dict[str, Any]) -> dict[str, Any]:
        if str(kwargs.get("name", "")).startswith("ripresa-transactions"):
            kwargs["kwargs"] = {**kwargs.get("kwargs", {}), "application_name": name}
        return kwargs

    class _Async(AsyncConnectionPool):  # type: ignore[type-arg]
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **named(kwargs))

    class _Sync(ConnectionPool):  # type: ignore[type-arg]
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **named(kwargs))

    _worker.AsyncConnectionPool = _Async  # type: ignore[misc]
    _worker.ConnectionPool = _Sync  # type: ignore[misc]


def _stuck_claims(after: int) -> None:
    """The claim loop's claims after the first ``after`` never answer, as a claim stuck for good
    would hang it: ``health()`` must then say the worker isn't live (Python round 12, item 9)."""
    from ripresa import _worker

    claim = _worker.Worker._claim
    made = 0

    async def stuck(self: Any, free: int, queues: Any) -> Any:
        nonlocal made
        made += 1
        if made > after:
            logging.getLogger("e2e").warning("the claim loop is stuck now")
            await asyncio.Event().wait()
        return await claim(self, free, queues)

    _worker.Worker._claim = stuck  # type: ignore[method-assign]


def main() -> None:
    signal.signal(signal.SIGUSR1, _report_cpu)
    parser = argparse.ArgumentParser()
    parser.add_argument("--queues", default="fencing", help="comma-separated")
    parser.add_argument("--concurrency", type=int, default=1)
    parser.add_argument("--lease", type=float, default=10.0, help="tests about lease timing pass a shorter one")
    parser.add_argument("--poll", type=float, default=0.2)
    parser.add_argument("--grace", type=float, default=5.0)
    parser.add_argument("--pool", type=int, default=None)
    parser.add_argument("--page", type=int, default=500, help="checkpoints per prefetch page")
    parser.add_argument("--debug", action="store_true")
    parser.add_argument("--debug-values", action="store_true", help="the worker's debug_values option")
    parser.add_argument("--stuck-handler", default="exit", choices=["exit", "warn"])
    parser.add_argument("--hostile-log", default=None, help="a log handler raises on messages matching this")
    parser.add_argument("--slow-log", default=None, help="a log handler blocks on the first message matching this")
    parser.add_argument("--slow-log-secs", type=float, default=30.0)
    parser.add_argument("--faults", action="store_true", help="the faults tasks_faults.py's tasks arm")
    parser.add_argument("--no-wake-ups", action="store_true", help="the worker's wake_ups option off: it only polls")
    parser.add_argument("--listener-dsn", default=None, help="the worker's listener_dsn option")
    parser.add_argument("--arm-delay", type=float, default=None, help="the worker's arm_delay option (default: SDK's)")
    parser.add_argument("--pooled-pid", type=int, default=None, help="every connection reports this backend PID")
    parser.add_argument(
        "--slow-stop-lookup", type=float, default=None, help="old backends' lookups fail, at stop slowly"
    )
    parser.add_argument("--renewal-name", default=None, help="the renewal connection's application_name")
    parser.add_argument("--transactions-name", default=None, help="the transaction pools' application_name")
    parser.add_argument("--health-port", type=int, default=None, help="the worker's health_port option (0: any)")
    parser.add_argument("--liveness-bound", type=float, default=None, help="the worker's liveness_bound option")
    parser.add_argument("--stuck-claims-after", type=int, default=None, help="claims after the first N never answer")
    parser.add_argument(
        "--default-logging", action="store_true", help="no logging configured: what Python's last resort shows"
    )
    parser.add_argument(
        "--decimal-context",
        default=None,
        choices=["prec2", "floor"],
        help="the worker runs inside decimal.localcontext() with precision 2, or with ROUND_FLOOR",
    )
    args = parser.parse_args()
    if args.default_logging:
        # Nothing configured, as in an application that never touches logging: records reach
        # Python's last-resort handler, WARNING and above. Its format only gains the level and the
        # logger, so a test can tell each record's level (Python round 12, item 14).
        resort = logging.StreamHandler(sys.stderr)
        resort.setLevel(logging.WARNING)
        resort.setFormatter(logging.Formatter("%(levelname)s %(name)s: %(message)s"))
        logging.lastResort = resort
    else:
        ripresa.enable_logging(logging.DEBUG if args.debug else logging.INFO)
    if args.renewal_name is not None:
        _name_renewal(args.renewal_name)
    if args.transactions_name is not None:
        _name_transactions(args.transactions_name)
    if args.slow_stop_lookup is not None:
        _slow_stop_lookup(args.slow_stop_lookup)
    if args.pooled_pid is not None:
        # As behind a session pooler (PgBouncer in session mode), which sends the client its own
        # BackendKeyData: the PID the driver reports for a connection isn't the server's.
        pooled: int = args.pooled_pid
        psycopg.ConnectionInfo.backend_pid = property(lambda _info: pooled)  # type: ignore[assignment,method-assign]
    if args.stuck_claims_after is not None:
        _stuck_claims(args.stuck_claims_after)
    if args.faults:
        tasks_faults.install()
    if args.hostile_log:
        logging.getLogger("ripresa").addHandler(_Hostile(args.hostile_log))
    if args.slow_log:
        logging.getLogger("ripresa").addHandler(_Slow(args.slow_log, args.slow_log_secs))
    worker = app.worker(
        queues=args.queues.split(","),
        concurrency=args.concurrency,
        lease=args.lease,
        poll_interval=args.poll,
        shutdown_grace=args.grace,
        pool_size=args.pool,
        checkpoint_page=args.page,
        debug_values=args.debug_values,
        stuck_handler=args.stuck_handler,
        wake_ups=not args.no_wake_ups,
        listener_dsn=args.listener_dsn,
        health_port=args.health_port,
        liveness_bound=args.liveness_bound,
        **({} if args.arm_delay is None else {"arm_delay": args.arm_delay}),
    )
    if args.decimal_context is None:
        worker.run_sync()
        return
    # As an application that changed its decimal context would: every task of the worker's loop
    # starts from it, the claim loop's and the handlers' (PY12-B2).
    with decimal.localcontext() as context:
        if args.decimal_context == "prec2":
            context.prec = 2
        else:
            context.rounding = decimal.ROUND_FLOOR
        worker.run_sync()


if __name__ == "__main__":
    main()
