"""Wake-up latency: a stub until the notification branch (E07) merges.

  uv run --project bench python bench/wake.py

main has no LISTEN/NOTIFY wake-ups: a worker learns of new work only from its claim poll, so the
latency is the poll interval and there is nothing of the engine's to measure yet. Once E07 merges,
this measures, against HANDOFF's exit criterion of a wake-up p99 under 20 ms:

  - enqueue to claim: a worker idles on its listener over an empty queue, and the bench enqueues one
    task at a time at random intervals (0 to 500 ms, as research/pgtask/p6_latency.py did) and
    records, by the database clock, the enqueue's commit to the worker's claim; p50, p95 and p99
    over 200 wake-ups, with 1 and 8 idle workers;
  - the same with the listener's connection silenced through a proxy (research/pgtask/tcpproxy.py),
    which leaves only the safety poll;
  - wake arming's cost (epics/STATUS.md, "Wake arming"): the per-row cost of its deferred trigger on
    enqueue_many(1000) against enqueue.py's numbers without it, and advisory-lock contention when
    every producer arms the same shard.

It exits with status 0 and writes nothing, so scripts/bench.sh reports it as skipped.
"""

import sys


def main() -> int:
    print("wake.py: skipped; wake-up latency needs the notification branch (E07)", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
