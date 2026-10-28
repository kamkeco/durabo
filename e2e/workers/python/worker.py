"""A worker process for the e2e tests: ``worker.py --queues fencing --lease 2 --concurrency 1``.

Logs go to stderr at INFO (DEBUG with --debug); the fixture keeps them, and tests wait for the
"started" line before enqueueing.
"""

from __future__ import annotations

import argparse
import logging
import re

import ripresa

import tasks_diag  # noqa: F401 - registers its tasks on the app
import tasks_replay  # noqa: F401 - registers its tasks on the app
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


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--queues", default="fencing", help="comma-separated")
    parser.add_argument("--concurrency", type=int, default=1)
    parser.add_argument("--lease", type=float, default=2.0)
    parser.add_argument("--poll", type=float, default=0.2)
    parser.add_argument("--grace", type=float, default=5.0)
    parser.add_argument("--pool", type=int, default=None)
    parser.add_argument("--page", type=int, default=500, help="checkpoints per prefetch page")
    parser.add_argument("--debug", action="store_true")
    parser.add_argument("--debug-values", action="store_true", help="the worker's debug_values option")
    parser.add_argument("--stuck-handler", default="exit", choices=["exit", "warn"])
    parser.add_argument("--hostile-log", default=None, help="a log handler raises on messages matching this")
    args = parser.parse_args()
    ripresa.enable_logging(logging.DEBUG if args.debug else logging.INFO)
    if args.hostile_log:
        logging.getLogger("ripresa").addHandler(_Hostile(args.hostile_log))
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
    )
    worker.run_sync()


if __name__ == "__main__":
    main()
