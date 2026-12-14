"""The six p2 raw SQL drains in fresh databases on one server. See bench/compare/README.md."""

from __future__ import annotations

import argparse
import hashlib
import re
import subprocess
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common import (  # noqa: E402
    ROOT,
    Run,
    bench_database,
    bench_lock,
    connect,
    exit_on_sigterm,
    install_engine,
    log,
    parallel,
)

ABSURD = "3cfc64f10b0bef7ff159ec4e01a4ae76424c8d05"
PGTASK = "4de9289baf620b995650d2713374edc6c7265079"
DUMP = ROOT / "research/pgtask/schema/pgtask-0.4.0-schema.sql"
DUMP_SHA256 = "57332a8d8ff48bdb4488ea34a62f64368fddbad45025b4087643d3485f69d843"
SHAPES = [(0, 1, 1), (0, 8, 1), (0, 32, 1), (0, 8, 10), (3, 8, 1), (3, 32, 1)]


def install_pgtask(url):
    dump = DUMP.read_bytes()
    if hashlib.sha256(dump).hexdigest() != DUMP_SHA256:
        raise RuntimeError("pgtask schema differs from the pinned research dump")
    # pg_dump's psql-only guard and the original owner's name are local to the capture.
    ddl = re.sub(r"^(?:\\(?:un)?restrict .*|ALTER .* OWNER TO ripresa;)$", "", dump.decode(), flags=re.M)
    with connect(url) as db:
        db.execute(ddl)
        db.execute("insert into pgtask.queues(name) values ('tp')")


def install_absurd(url):
    source = ROOT / "research/src/absurd"
    # Read the pinned blob, independent of changes in the research checkout.
    ddl = subprocess.check_output(["git", "-C", str(source), "show", f"{ABSURD}:sql/absurd.sql"])
    with connect(url) as db:
        db.execute(ddl.decode())
        db.execute("select absurd.create_queue('tp')")


ENQUEUE = {
    "ripresa": "select * from ripresa_v1.enqueue('tp','job',%s::jsonb,'{}')",
    "pgtask": "select * from pgtask.enqueue('job',%s::jsonb,'tp')",
    "absurd": "select * from absurd.spawn_task('tp','job',%s::jsonb,'{}')",
}

CLAIM = {
    "ripresa": """select task_id,epoch,lease_token,handler_version from ripresa_v1.claim(
                   %s,'tp','[{"task":"job","version":1}]',%s,60000) where task_id is not null""",
    "pgtask": """select id,attempt,lease_token,handler_version from
                 pgtask.claim('tp',%s,array['job'],array[1],%s,60000)""",
    "absurd": "select task_id,run_id from absurd.claim_task('tp',%s,60,%s)",
}

SUCCEEDED = {
    "ripresa": """select sum(n) from (
                   select count(*) from ripresa.tasks where state='succeeded' union all
                   select count(*) from ripresa.finished where state='succeeded' union all
                   select count(*) from ripresa.finished_overflow where state='succeeded') as f(n)""",
    "pgtask": "select count(*) from pgtask.tasks where state='succeeded'",
    "absurd": "select count(*) from absurd.t_tp where state='completed'",
}


def ripresa(db, steps, task, epoch, token, version):
    if steps:
        db.execute("select * from ripresa_v1.checkpoints(%s)", (task,)).fetchall()
    for i in range(steps):
        row = db.execute(
            """select status from ripresa_v1.put_checkpoint(%s,%s,%s,%s,'step',%s,'{"ok":{"v":1}}')""",
            (task, epoch, token, i, f"s{i}"),
        ).fetchone()
        if row != ("stored",):
            raise RuntimeError(f"checkpoint failed: {row}")
    if db.execute("""select ripresa_v1.complete(%s,%s,%s,'{"ok":true}')""", (task, epoch, token)).fetchone() != ("ok",):
        raise RuntimeError("completion failed")


def pgtask(db, steps, task, attempt, token, version):
    for i in range(steps):
        db.execute("select * from pgtask.get_checkpoint(%s,%s,%s,0)", (task, version, f"s{i}")).fetchall()
        if not db.execute(
            """select * from pgtask.commit_checkpoint(%s,%s,%s,%s,0,'{"v":1}')""",
            (task, attempt, token, f"s{i}"),
        ).fetchone():
            raise RuntimeError("checkpoint failed")
    row = db.execute("""select pgtask.complete_task(%s,%s,%s,'{"ok":true}')""", (task, attempt, token)).fetchone()
    if row != (True,):
        raise RuntimeError("completion failed")


def absurd(db, steps, task, run):
    if steps:
        db.execute("select * from absurd.get_task_checkpoint_states('tp',%s,%s)", (task, run)).fetchall()
    for i in range(steps):
        db.execute("""select absurd.set_task_checkpoint_state('tp',%s,%s,'{"v":1}',%s,60)""", (task, f"s{i}", run))
    db.execute("""select absurd.complete_run('tp',%s,'{"ok":true}')""", (run,))


def worker(url, engine, batch, steps, barrier, out):
    finish = {"ripresa": ripresa, "absurd": absurd, "pgtask": pgtask}[engine]
    params = (str(uuid.uuid4()), batch)
    done = empty = 0
    with connect(url) as db:
        barrier.wait()
        start = time.monotonic()
        while True:
            rows = db.execute(CLAIM[engine], params).fetchall()
            if not rows:
                empty += 1
                if empty >= 3:
                    break
                time.sleep(0.01)
                continue
            empty = 0
            for row in rows:
                finish(db, steps, *row)
                done += 1
        out.put((done, start, time.monotonic()))


def measure(run, engine, install, tasks, steps, workers, batch):
    with bench_database(engine, install=install) as url, connect(url) as db:
        run.server(db)

        def enqueue(p):
            with connect(url) as producer:
                for i in range(p, tasks, 8):
                    producer.execute(ENQUEUE[engine], (f'{{"i":{i}}}',)).fetchall()

        with ThreadPoolExecutor(8) as pool:
            list(pool.map(enqueue, range(8)))
        _, results = parallel(worker, [(url, engine, batch, steps)] * workers)
        done = sum(r[0] for r in results)
        succeeded = db.execute(SUCCEEDED[engine]).fetchone()[0]
        if done != tasks or succeeded != tasks:
            raise RuntimeError(f"{engine}: expected {tasks}, workers reported {done}, database has {succeeded}")
        elapsed = max(r[2] for r in results) - min(r[1] for r in results)
        labels = {"engine": engine, "checkpoints": steps, "workers": workers, "batch": batch}
        run.record("drain", labels, value=done / elapsed, unit="tasks/s", done=done, elapsed_s=round(elapsed, 4))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tasks", type=int, default=5000)
    parser.add_argument("--require-all", action="store_true", help="fail if the pinned Absurd checkout is missing")
    parser.add_argument("--smoke", action="store_true", help="40 tasks in each shape")
    args = parser.parse_args()
    tasks = 40 if args.smoke else args.tasks
    if tasks <= 0:
        parser.error("--tasks must be positive")
    engines = {"ripresa": install_engine, "pgtask": install_pgtask, "absurd": install_absurd}
    missing = not (ROOT / "research/src/absurd/.git").exists()
    reason = f"Missing research/src/absurd at {ABSURD}. Run research/fetch-sources.sh before the comparison."
    if missing and args.require_all:
        parser.error(reason)
    exit_on_sigterm()
    with bench_lock():
        run = Run("compare", {"tasks": tasks, "shapes": SHAPES, "absurd": ABSURD, "pgtask": PGTASK})
        if missing:
            del engines["absurd"]
            log(reason)
            run.record("unavailable", {"engine": "absurd"}, reason=reason)
        for shape in SHAPES:
            for engine, install in engines.items():
                measure(run, engine, install, tasks, *shape)
        run.finish()


if __name__ == "__main__":
    main()
