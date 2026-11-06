"""Claim latency with a million tasks held behind one full concurrency key (E09's "done when").

  uv run --project bench python bench/flow_held.py [--held 1000000] [--reps 500]

One database. Queue fq has max_running_per_key 1. Key hot is full: one task of it runs, in a
transaction committed before the measurement. Behind it, N tasks are held by hot's limit (inserted
directly, as e2e/tests/flow/costs.e2e.ts grows them, 25,000 a statement). Ready work of key cold
(its limit made by a first claim) is what a claim finds. Each measured claim(1) runs in a
transaction that's rolled back, so every repetition takes cold's token and head again; the shapes
are 0 held tasks and N, after VACUUM ANALYZE. Latency is client-side wall time over TCP after
warm-up calls; buffers are the shared buffers the whole call touches.
"""

from __future__ import annotations

import argparse
import json
import uuid

from common import call_buffers, connect, log, pct, run_benchmark, time_calls

CAPS = json.dumps([{"task": "job", "version": 1}])
WORKER = str(uuid.uuid4())
CLAIM = "select * from ripresa_v1.claim(%s, 'fq', %s::jsonb, %s, 30000)"


def grow_held(conn, key_id: int, start: int, stop: int) -> None:
    for lo in range(start, stop, 25_000):
        hi = min(stop, lo + 25_000)
        conn.execute(
            """insert into ripresa.tasks (id, queue, task, state, run_at, payload, max_attempts, retry,
                                          enqueued_at, root_id, flow_key, held_by)
               select x.id, 'fq', 'job', 'held', now() - interval '1 hour' + g * interval '1 ms', '{}', 1,
                      '{"kind": "none"}', now() - interval '1 hour', x.id, 'hot', %s
               from generate_series(%s::bigint, %s::bigint) as g
               cross join lateral (select ('00000000-0000-7000-00f1-' || lpad(to_hex(g), 12, '0'))::uuid as id) as x""",
            (key_id, lo + 1, hi),
        )


def body(run, url: str, held: int, reps: int) -> None:
    conn = connect(url)
    conn.execute("""select ripresa_v1.put_queue('fq', '{"max_running_per_key": 1}')""")
    conn.execute("select ripresa_v1.enqueue('fq', 'job', '{}', '{\"concurrency_key\": \"hot\"}')")
    assert conn.execute(CLAIM, (WORKER, CAPS, 1)).fetchone()[0] is not None
    # cold's limit, made by a first claim; then its ready work.
    conn.execute("select ripresa_v1.enqueue('fq', 'job', '{}', '{\"concurrency_key\": \"cold\"}')")
    row = conn.execute(CLAIM, (WORKER, CAPS, 1)).fetchone()
    conn.execute("select ripresa_v1.complete(%s, %s, %s, 'null'::jsonb)", (row[0], row[1], row[2]))
    for i in range(1000):
        conn.execute(
            "select ripresa_v1.enqueue('fq', 'job', %s::jsonb, '{\"concurrency_key\": \"cold\"}')", (json.dumps(i),)
        )
    key_id = conn.execute("select id from ripresa.flow_keys where key = 'hot'").fetchone()[0]
    for n in (0, held):
        if n:
            grow_held(conn, key_id, 0, n)
        conn.execute("vacuum (analyze) ripresa.tasks")
        held_now = conn.execute("select count(*) from ripresa.tasks where state = 'held'").fetchone()[0]
        samples, rows = time_calls(conn, CLAIM, (WORKER, CAPS, 1), reps)
        assert rows == 1, rows
        buffers = call_buffers(conn, CLAIM, (WORKER, CAPS, 1))
        run.record("claim_behind_held", {"held": held_now, "limit": 1}, samples_ms=samples, buffers=buffers)
        log(f"held {held_now}: claim p50 {pct(samples, 50):.3f} ms, p95 {pct(samples, 95):.3f} ms, buffers {buffers}")
    conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--held", type=int, default=1_000_000, help="tasks held behind the full key")
    parser.add_argument("--reps", type=int, default=500, help="measured calls per shape")
    args = parser.parse_args()
    run_benchmark(
        "flow_held", {"held": args.held, "reps": args.reps}, lambda run, url: body(run, url, args.held, args.reps)
    )


if __name__ == "__main__":
    main()
