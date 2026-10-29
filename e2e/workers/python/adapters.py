"""Runs one of the SDK's adapter examples (sdk/python/examples) as an application would:
``adapters.py sqlalchemy_orders commit|rollback [sync|async]``, ``adapters.py django_orders ...``.
It prints the example's JSON line: the task id, the orders and the task's state (null: no task)."""

from __future__ import annotations

import runpy
import sys
from pathlib import Path

EXAMPLES = Path(__file__).resolve().parents[3] / "sdk" / "python" / "examples"

if __name__ == "__main__":
    example = sys.argv[1]
    sys.argv = [str(EXAMPLES / f"{example}.py"), *sys.argv[2:]]
    runpy.run_path(sys.argv[0], run_name="__main__")
