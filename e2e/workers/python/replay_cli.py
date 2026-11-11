"""``python -m ripresa replay ARGS`` for the tests, run from this directory so ``--app versioning:app``
imports the tests' application. Exits with the command's status."""

from __future__ import annotations

import sys

from ripresa.__main__ import main

if __name__ == "__main__":
    sys.exit(main(["replay", *sys.argv[1:]]))
