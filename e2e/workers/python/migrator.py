"""migrate(), the E17 migration client, as e2e/tests/sdk-python/migrate.e2e.ts drives it. Prints one
JSON object: the result, or the error with its SQLSTATE, call and advice.

migrator.py [--options JSON] [--async] [--fast-backoff] [--cancel-after S] [--cli ARG...]

--options        migrate()'s keyword arguments, as a JSON object
--virtual-clock  enable the test-install preflight
--async          App.migrate() instead of app.sync.migrate()
--fast-backoff   call 6's pauses 10 ms (a streak of 20 errors waits about a minute otherwise)
--cancel-after   App.migrate(), cancelled after S seconds: prints {"outcome": "cancelled" or "finished"}
--cli            python -m ripresa with the arguments that follow, as the README documents it
--packaged DIR   import ripresa from DIR (a wheel's contents) instead of the SDK's source tree
--time-lock      adds "lock_s": how long call 2's loop (_Loop.lock, which sets the deadline first) ran

RIPRESA_DSN names the database, as the owner (or a member of it, with "role").
"""

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import json
import os
import runpy
import sys
import time
from typing import Any


def _error(exc: BaseException) -> dict[str, Any]:
    return {
        "error": type(exc).__name__,
        "message": str(exc),
        **{key: getattr(exc, key, None) for key in ("sqlstate", "call", "advice", "pid", "version", "step")},
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--options", default="{}")
    parser.add_argument("--virtual-clock", action="store_true")
    parser.add_argument("--async", dest="use_async", action="store_true")
    parser.add_argument("--fast-backoff", action="store_true")
    parser.add_argument("--cancel-after", type=float, default=None)
    parser.add_argument("--packaged", default=None)
    parser.add_argument("--time-lock", action="store_true")
    parser.add_argument("--cli", nargs=argparse.REMAINDER, default=None)
    args = parser.parse_args()
    if args.packaged:
        sys.path.insert(0, args.packaged)
    import ripresa
    import ripresa._migrate as migrate_module

    ripresa.enable_logging()
    if args.cli is not None:
        sys.argv = ["python -m ripresa", *args.cli]
        try:
            runpy.run_module("ripresa", run_name="__main__", alter_sys=True)
        except SystemExit as exit_:
            return int(exit_.code or 0)
        return 0
    if args.fast_backoff:
        migrate_module._pause = lambda errors: 0.01  # type: ignore[assignment]
    timed: dict[str, float] = {}
    if args.time_lock:
        lock = migrate_module._Loop.lock

        def timed_lock(loop: Any) -> None:
            start = time.monotonic()  # lock() sets its deadline first: start + lock_wait
            try:
                lock(loop)
            finally:
                timed["lock_s"] = time.monotonic() - start

        migrate_module._Loop.lock = timed_lock  # type: ignore[method-assign]
    app = ripresa.App(os.environ["RIPRESA_DSN"])
    if args.virtual_clock:
        from ripresa import testing

        testing.install_clock(app, testing.VirtualClock())
    options = json.loads(args.options)
    if args.cancel_after is not None:
        cancel_after: float = args.cancel_after

        async def cancelled() -> str:
            task = asyncio.ensure_future(app.migrate(**options))
            await asyncio.sleep(cancel_after)
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                return "cancelled"
            return "finished"

        print(json.dumps({"outcome": asyncio.run(cancelled()), "module": migrate_module.__file__}))
        return 0
    try:
        result = asyncio.run(app.migrate(**options)) if args.use_async else app.sync.migrate(**options)
    except ripresa.RipresaError as exc:
        print(json.dumps({**_error(exc), **timed}))
        return 1
    print(json.dumps({**dataclasses.asdict(result), "module": migrate_module.__file__, **timed}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
