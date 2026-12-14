"""Runs a sample project's tests with the opt-in plugin ripresa.testing.pytest
(Python round 15, item 4), the way a project would: ``pytest -p ripresa.testing.pytest``. Prints
pytest's exit code and the outcome of each test as JSON lines.

pytest_sample.py [crash]    with RIPRESA_TEST_DSN (a server and a login that may create databases)
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import pytest

HERE = Path(__file__).parent / ("pytest_crash" if sys.argv[1:] == ["crash"] else "pytest_sample")


class Outcomes:
    def __init__(self) -> None:
        self.seen: list[dict[str, Any]] = []

    def pytest_runtest_logreport(self, report: pytest.TestReport) -> None:
        if report.when == "call" or report.outcome != "passed":
            self.seen.append({"test": report.nodeid.split("::")[-1], "when": report.when, "outcome": report.outcome})


if __name__ == "__main__":
    sys.path.insert(0, str(HERE))
    outcomes = Outcomes()
    code = pytest.main(
        ["-p", "ripresa.testing.pytest", "-q", "-o", "ripresa_app=sample_app:app", "-o", "asyncio_mode=strict",
         "--rootdir", str(HERE), "-p", "no:cacheprovider", str(HERE / "test_sample.py")],
        plugins=[outcomes],
    )  # fmt: skip
    for seen in outcomes.seen:
        print(json.dumps(seen), flush=True)
    print(json.dumps({"exit": int(code)}), flush=True)
    raise SystemExit(code)
