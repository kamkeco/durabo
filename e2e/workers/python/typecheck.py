"""Type-checks application code as its CI would (Python round 12, item 13): ``typecheck.py DIR``
writes two files into DIR, each enqueueing a task whose payload is a dataclass, ``wrong.py`` with a
str where the payload goes and ``right.py`` with the dataclass, then runs ``mypy --strict`` and
pyright in strict mode on each, with this interpreter's packages (the SDK included). Prints one JSON
object: for each file and checker, the exit code and the output, and the line of the wrong call.
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

HEAD = """\
# pyright: strict
from __future__ import annotations

from dataclasses import dataclass

import ripresa

app = ripresa.App("postgresql://127.0.0.1:1/unused")


@dataclass
class Charge:
    order_id: str
    cents: int


@app.task("charge", queue="orders")
async def charge(ctx: ripresa.Context, payload: Charge) -> int:
    return payload.cents


@app.task("report", queue="orders")
def report(ctx: ripresa.SyncContext, day: str) -> int:
    return len(day)


async def produce() -> None:
"""
CALLS = {
    "wrong": ['    await charge.enqueue("not a charge")\n', '    report.sync.enqueue(Charge("o-1", 5))\n'],
    "right": ['    await charge.enqueue(Charge("o-1", 5))\n', '    report.sync.enqueue("2026-11-01")\n'],
}


def run(command: list[str], cwd: Path) -> dict[str, object]:
    done = subprocess.run(command, cwd=cwd, capture_output=True, text=True, timeout=300, check=False)
    return {"code": done.returncode, "output": done.stdout + done.stderr}


def main() -> None:
    directory = Path(sys.argv[1])
    lines = HEAD.count("\n")
    out: dict[str, object] = {"lines": [lines + 1, lines + 2]}  # the two calls, 1-based
    for name, calls in CALLS.items():
        path = directory / f"{name}.py"
        path.write_text(HEAD + "".join(calls), encoding="utf-8")
        mypy = [sys.executable, "-m", "mypy", "--strict", "--no-incremental", "--cache-dir", str(directory / ".mypy")]
        pyright = [sys.executable, "-m", "pyright", "--pythonpath", sys.executable]
        out[name] = {"mypy": run([*mypy, path.name], directory), "pyright": run([*pyright, path.name], directory)}
    print(json.dumps(out))


if __name__ == "__main__":
    main()
