"""Runs a page's program as ``__main__`` with the SDK's fault points armed from ``RIPRESA_FAULTS``
(``testing.arm_from_env()``, as E15's runner scripts call it), for the migration guides' tests:

    python faulted.py <program> [argument...]

A moved application's process is ended at a point of the SDK's own (``transaction.before_commit``,
``transaction.commit_unanswered``) with the ``kill`` action, ``os._exit(137)`` as a SIGKILL would,
at the moment no signal from outside could hit reliably. The program runs as the page has it: its
directory first on ``sys.path``, as ``python <program>`` puts it, and its arguments in ``sys.argv``.
"""

from __future__ import annotations

import os
import runpy
import sys

from ripresa import testing

if __name__ == "__main__":
    testing.arm_from_env()
    program = os.path.abspath(sys.argv[1])
    sys.argv = [program, *sys.argv[2:]]
    sys.path[0] = os.path.dirname(program)
    runpy.run_path(program, run_name="__main__")
