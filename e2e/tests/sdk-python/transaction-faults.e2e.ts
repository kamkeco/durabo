// E08's fault test, on E15's process fixture (core contract, "Transactional steps (E08)"): Python
// workers running transactional steps are killed (SIGKILL) at random moments and replaced, until
// enough attempts have been killed before a step's commit (inside its transaction), at its commit
// (the checkpoint call or the COMMIT in flight) and after it. Every step's rows then exist exactly
// once, written by the attempt whose checkpoint they committed with; each killed attempt's write of
// its step and its checkpoint of it are both there or both absent; and each task completed exactly
// once (Python round 13, Part 3 item 3). 200 killed attempts in the default suite, 10,000 with
// RIPRESA_E2E_HEAVY=1.
//
// Where each killed attempt was comes from public.tx_trace, which the workload writes on a
// connection of its own: `start` (inside a step's transaction), `end` (its function returned: the
// checkpoint call or the commit is in flight; the database adds a random pause at each commit) and
// `after` (it committed). An attempt counts once, by its last record, if it didn't succeed.

import type { TestDb } from '../../fixtures/index.ts';
import { expect, test } from '../../fixtures/index.ts';
import type { ManagedProcess } from '../../support/processes.ts';
import { sleep } from './support.ts';

const HEAVY = process.env.RIPRESA_E2E_HEAVY === '1';
const RUNS = HEAVY ? 10_000 : 200;
const STEPS = 3;
// Not a test of lease timing: a killed attempt is reaped once its lease runs out, so the lease only
// delays the last retries, and a shorter one would be lost to the shared machine's load.
const ARGS = ['--queues', 'txcrash', '--lease', '10', '--concurrency', '16', '--poll', '0.05'];
const OPTIONS = { max_attempts: 1000, retry: { kind: 'fixed', delay_ms: 0 } };

interface Killed {
  readonly phase: string;
  /** The attempt's own commit of the step it was at went through (its checkpoint has its epoch). */
  readonly committed: boolean;
  /** The attempt's own write of that step is there (its ledger row has its epoch). */
  readonly wrote: boolean;
  /** That step's checkpoint exists, from whichever attempt committed it (or was replayed). */
  readonly stored: boolean;
  readonly outcome: string | null;
  readonly n: number;
}

/** The attempts of the killed processes that didn't succeed, by their last trace record. */
function killedAttempts(db: TestDb, pids: number[]): Promise<Killed[]> {
  return db.query<Killed>(
    `with last as (
       select distinct on (task_id, epoch) task_id, epoch, step, phase
       from public.tx_trace where pid = any($1::int[]) order by task_id, epoch, id desc)
     select l.phase, a.outcome,
       exists (select 1 from ripresa_test.checkpoints c where c.task_id = l.task_id and c.seq = l.step and c.epoch = l.epoch) as committed,
       exists (select 1 from public.tx_ledger w where w.task_id = l.task_id and w.n = l.step and w.epoch = l.epoch) as wrote,
       exists (select 1 from ripresa_test.checkpoints c where c.task_id = l.task_id and c.seq = l.step) as stored,
       count(*)::int as n
     from last l left join ripresa_test.attempts a on a.task_id = l.task_id and a.epoch = l.epoch
     where a.outcome is distinct from 'succeeded'
     group by 1, 2, 3, 4, 5 order by 1, 2, 3, 4, 5`,
    [pids],
  );
}

const total = (rows: Killed[]) => rows.reduce((sum, r) => sum + r.n, 0);
const phase = (rows: Killed[], name: string) => total(rows.filter((r) => r.phase === name));

test.describe('python sdk: transactional steps under kills', () => {
  test(`workers killed before, at and after a transactional step's commit: every step's rows exist exactly once, with its checkpoint (${RUNS} killed attempts)`, { timeout: HEAVY ? 3_600_000 : 300_000 }, async ({ db, python }) => {
    await db.query('create table public.tx_ledger (task_id uuid not null, epoch bigint not null, n int not null)');
    // killedAttempts looks up each attempt's own write: without the index, every count scans the
    // ledger once per attempt, and the heavy run's counts slowed until it stalled (round 13).
    await db.query('create index tx_ledger_write on public.tx_ledger (task_id, n, epoch)');
    await db.query(
      'create table public.tx_trace (id bigserial primary key, task_id uuid not null, epoch bigint not null, step int not null, phase text not null, pid int not null, at timestamptz not null default clock_timestamp())',
    );
    await db.query('create function public.slow_commit() returns trigger language plpgsql as $$ begin perform pg_sleep(random() * 0.06); return null; end $$');
    await db.query('create constraint trigger slow_commit after insert on public.tx_ledger deferrable initially deferred for each row execute function public.slow_commit()');
    const ids: string[] = [];
    const feed = async (n: number) => {
      const items = Array.from({ length: n }, () => ({ queue: 'txcrash', task: 'tx_crash', payload: { steps: STEPS }, options: OPTIONS }));
      const rows = await db.query<{ task_id: string }>('select task_id from ripresa_v1.enqueue_many($1::jsonb)', [JSON.stringify(items)]);
      ids.push(...rows.map((r) => r.task_id));
    };
    let started = 0;
    const start = (): Promise<ManagedProcess> => python.worker(ARGS, { name: `w${++started}` });
    await feed(64);
    const workers = [await start(), await start()];
    const killed: number[] = [];
    let counted = 0;
    while (counted < RUNS) {
      await sleep(200 + Math.random() * 500);
      const waiting = await db.one<{ n: number }>("select count(*)::int as n from ripresa.tasks where state in ('ready', 'scheduled')");
      if (waiting.n < 32) await feed(64);
      const i = Math.floor(Math.random() * workers.length);
      const victim = workers[i] as ManagedProcess;
      killed.push(victim.pid);
      await victim.kill();
      workers[i] = await start();
      if (killed.length % 3 === 0) counted = total(await killedAttempts(db, killed));
    }
    // No more kills: every task finishes, its killed attempts reaped and retried.
    await expect
      .poll(async () => (await db.one<{ n: number }>("select count(*)::int as n from ripresa_test.tasks where state <> 'succeeded'")).n, { timeout: 180_000, interval: 500 })
      .toBe(0);
    const rows = await killedAttempts(db, killed);
    console.log(`transactional steps under kills: ${killed.length} kills, ${ids.length} tasks, killed attempts ${JSON.stringify(rows)}`);

    // Exactly once: one row for each step of each task, from the attempt that committed its checkpoint.
    expect(await db.query("select count(*)::int as n from ripresa_test.tasks where result <> '{\"steps\": [0, 1, 2]}'::jsonb")).toEqual([{ n: 0 }]);
    expect(await db.query('select task_id, n, count(*)::int as copies from public.tx_ledger group by 1, 2 having count(*) <> 1')).toEqual([]);
    expect(await db.one('select count(*)::int as n from public.tx_ledger')).toEqual({ n: ids.length * STEPS });
    expect(await db.one("select count(*)::int as n from ripresa_test.checkpoints where kind = 'transaction'")).toEqual({ n: ids.length * STEPS });
    expect(
      await db.one(
        `select count(*)::int as n from public.tx_ledger l join ripresa_test.checkpoints c
           on c.task_id = l.task_id and c.seq = l.n and c.kind = 'transaction' and c.name = 'write ' || l.n and c.epoch = l.epoch`,
      ),
    ).toEqual({ n: ids.length * STEPS });

    // The kills covered each moment, and every killed attempt was reaped as lost. Killed inside a
    // step's transaction, the attempt never committed it; killed after a step (committed, found
    // committed by an earlier attempt, or replayed), its checkpoint is there.
    const killedTotal = total(rows);
    expect(killedTotal).toBeGreaterThanOrEqual(RUNS);
    for (const name of ['start', 'end', 'after']) expect(phase(rows, name)).toBeGreaterThanOrEqual(Math.floor(killedTotal * 0.05));
    expect(rows.filter((r) => r.outcome !== 'lost')).toEqual([]);
    expect(rows.filter((r) => (r.phase === 'start' && r.committed) || (r.phase === 'after' && !r.stored))).toEqual([]);
    // Each killed attempt's write of the step it was at and its checkpoint of that step are both there
    // or both absent, wherever the kill landed: the commit is the transaction's, all or nothing.
    expect(rows.filter((r) => r.wrote !== r.committed)).toEqual([]);
    // Each task completed exactly once: one succeeded attempt, its last, and no outcome after it.
    expect(
      await db.query(
        `select t.id, count(a.*) filter (where a.outcome = 'succeeded')::int as succeeded, max(a.epoch) as last, t.epoch
           from ripresa_test.tasks t left join ripresa_test.attempts a on a.task_id = t.id
          group by t.id, t.epoch
         having count(a.*) filter (where a.outcome = 'succeeded') <> 1
             or max(a.epoch) filter (where a.outcome = 'succeeded') is distinct from t.epoch`,
      ),
    ).toEqual([]);
  });
});
