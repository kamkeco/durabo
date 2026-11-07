"""Runs a sample of the Python SDK's README (sdk/python/README.md) as the page has it, for
e2e/tests/docs/python-sdk.e2e.ts.

    python python_readme.py <sample file> <what> [argument]

The sample, written to a file by the test, runs as a module of its own, ``readme``. Its namespace
holds beforehand only what the page leaves to its reader:

- overview: ``call_payment_api`` and ``send_receipt``, the reader's own services. Each prints a line
  saying it was called, so the test counts the calls, and the payment returns the order's cents.
- schedules, encryption: ``ripresa`` and ``dsn`` (the README's first sample imports one, and the
  reader has the other), and for encryption a ``key``, 32 random bytes.

What then runs is the page's, too: ``main()`` for overview-main; for overview-worker, the command
the sample's comment gives a worker process (the argument). Schedules reconciles what the sample
declared, as every worker does at startup; encryption enqueues a task on the sample's App, with
the argument in its payload, and prints its id.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import sys
import types
from typing import Any


def call_payment_api(order: Any, key: str) -> int:
    print(f"call_payment_api {order.order_id} {order.cents} {key}", flush=True)
    return int(order.cents)


def send_receipt(order: Any) -> None:
    print(f"send_receipt {order.order_id}", flush=True)


def load(path: str, given: dict[str, Any]) -> types.ModuleType:
    module = types.ModuleType("readme")
    module.__dict__.update(given)
    sys.modules["readme"] = module
    with open(path, encoding="utf-8") as f:
        code = f.read()
    exec(compile(code, "sdk/python/README.md", "exec"), module.__dict__)  # noqa: S102 (running the page's code is the point)
    return module


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(name)s: %(message)s", stream=sys.stderr)
    sample, what, *argument = sys.argv[1:]
    if what in ("overview-main", "overview-worker"):
        readme = load(sample, {"call_payment_api": call_payment_api, "send_receipt": send_receipt})
        if what == "overview-main":
            asyncio.run(readme.main())
        else:
            exec(argument[0], readme.__dict__)  # noqa: S102 (the sample's own worker command)
        return

    import ripresa

    dsn = os.environ["README_DSN"]
    if what == "schedules":
        readme = load(sample, {"ripresa": ripresa, "dsn": dsn})

        async def reconcile() -> None:
            async with readme.app:
                for r in await readme.app.reconcile_schedules():
                    print(json.dumps({"name": r.name, "status": r.status}), flush=True)

        asyncio.run(reconcile())
    elif what == "encryption":
        readme = load(sample, {"ripresa": ripresa, "dsn": dsn, "key": os.urandom(32)})

        @readme.app.task("readme_secret", queue="readme")
        async def secret(ctx: ripresa.Context, payload: dict[str, str]) -> None: ...

        async def enqueue() -> None:
            async with readme.app:
                ref = await secret.enqueue({"marker": argument[0]})
                print(json.dumps({"task_id": str(ref.task_id)}), flush=True)

        asyncio.run(enqueue())
    else:
        raise SystemExit(f"unknown sample {what}")


if __name__ == "__main__":
    main()
