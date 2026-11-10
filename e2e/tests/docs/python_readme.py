"""Runs a sample of the Python SDK's README (sdk/python/README.md) as the page has it, for
e2e/tests/docs/python-sdk.e2e.ts.

    python python_readme.py <sample file> <what> [argument]

The sample, written to a file by the test, runs as a module of its own, ``readme``. Its namespace
holds beforehand only what the page leaves to its reader:

- overview: ``call_payment_api`` and ``send_receipt``, the reader's own services. Each prints a line
  saying it was called, so the test counts the calls, and the payment returns the order's cents.
  The synchronous facade's sample (sync) runs after the overview's code, in the same module: it
  uses the overview's ``app``, ``charge`` and ``Order``.
- schedules, encryption: ``ripresa`` and ``dsn`` (the README's first sample imports one, and the
  reader has the other), and for encryption a ``key``, 32 random bytes.

What then runs is the page's, too: ``main()`` for overview-main; for overview-worker, the command
the sample's comment gives a worker process (the argument); for sync, nothing more (its block is at
the module's top level). Schedules reconciles what the sample declared, as every worker does at
startup; encryption enqueues a task on the sample's App, with the argument in its payload, and
prints its id.

The testing kit's sample (testing) is a test module, run by pytest with the SDK's plugin, ``-p
ripresa.testing.pytest``, as its section says, on ``RIPRESA_TEST_DSN``. The driver supplies only
``myproject.tasks``, the reader's own module (``MYPROJECT_TASKS``), beside it; with the argument
``charges-twice`` its handler charges twice, a mistake the sample's assertions must catch. It prints
each test's outcome and pytest's exit code as JSON lines.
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


# The reader's own module for the testing sample: an app, and a handler that charges once, in a
# step named "charge", then sleeps a day durably. The plugin points the app at each test's database.
MYPROJECT_TASKS = '''\
from typing import Any

import ripresa

app = ripresa.App("postgresql://user:pass@host/db")  # production's: the plugin moves it to the test's


def charge_card(order: dict[str, Any]) -> str:
    return f"receipt-{order['id']}"


@app.task("place_order", queue="orders")
async def place_order(ctx: ripresa.Context, order: dict[str, Any]) -> str:
    receipt = await ctx.step("charge", lambda: charge_card(order))
    await ctx.sleep(86_400)  # a day before shipping
    return receipt
'''
CHARGE = '    receipt = await ctx.step("charge", lambda: charge_card(order))\n'


class Outcomes:
    """A pytest plugin recording each test's outcome (its call, and any phase that didn't pass)."""

    def __init__(self) -> None:
        self.seen: list[dict[str, Any]] = []

    def pytest_runtest_logreport(self, report: Any) -> None:
        if report.when == "call" or report.outcome != "passed":
            self.seen.append({"test": report.nodeid.split("::")[-1], "when": report.when, "outcome": report.outcome})


def run_testing(sample: str, *, mistake: bool) -> int:
    import pytest

    here = os.path.dirname(os.path.abspath(sample))
    tasks = MYPROJECT_TASKS
    if mistake:
        if CHARGE not in tasks:
            raise SystemExit("the mistake's anchor is gone from MYPROJECT_TASKS")
        tasks = tasks.replace(CHARGE, CHARGE + CHARGE)
    package = os.path.join(here, "myproject")
    os.makedirs(package, exist_ok=True)
    with open(os.path.join(package, "__init__.py"), "w", encoding="utf-8"):
        pass
    with open(os.path.join(package, "tasks.py"), "w", encoding="utf-8") as f:
        f.write(tasks)
    sys.path.insert(0, here)
    outcomes = Outcomes()
    code = pytest.main(
        ["-p", "ripresa.testing.pytest", "-q", "-o", "ripresa_app=myproject.tasks:app", "-o", "asyncio_mode=strict",
         "--rootdir", here, "-p", "no:cacheprovider", sample],
        plugins=[outcomes],
    )  # fmt: skip
    for seen in outcomes.seen:
        print(json.dumps(seen), flush=True)
    print(json.dumps({"exit": int(code)}), flush=True)
    return int(code)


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
    if what == "testing":
        raise SystemExit(run_testing(sample, mistake=argument == ["charges-twice"]))
    if what in ("overview-main", "overview-worker", "sync"):
        readme = load(sample, {"call_payment_api": call_payment_api, "send_receipt": send_receipt})
        if what == "sync":
            return  # the facade's block ran at the module's top level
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
