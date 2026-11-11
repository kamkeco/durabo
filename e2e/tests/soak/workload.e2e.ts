// The soak's workload (E15, Done-when line 2; plan.ts, fleet.ts, workload.ts): seeded plans, and a
// short run of both SDKs' workers and producers, without faults, in which every task ends as its
// program says, every effect of a committed step is recorded once, a succeeded task's effects and
// transactional writes are all there, and retention deletes what finished.

import { expect, test } from '../../fixtures/index.ts';
import { Fleet } from './fleet.ts';
import { Journal } from './journal.ts';
import { PLAN_FEATURES, taskPlan } from './plan.ts';
import { DEFAULT_WORKLOAD, setUp, Workload } from './workload.ts';

/** Effects run again after their step committed, or twice by the committing epoch, or acks that disagree. */
export const AT_MOST_ONCE = `
  with acks as (
    select effect, min((detail ->> 'by')::bigint) as lo, max((detail ->> 'by')::bigint) as hi
      from e2e.fx where phase = 'ack' group by effect),
  dones as (select effect, attempt, count(*) as n from e2e.fx where phase = 'done' group by effect, attempt)
  select a.effect, a.lo, a.hi, (select jsonb_object_agg(d.attempt, d.n) from dones d where d.effect = a.effect) as dones
    from acks a
   where a.lo <> a.hi
      or exists (select 1 from dones d where d.effect = a.effect and (d.attempt > a.hi or (d.attempt = a.hi and d.n <> 1)))
      or not exists (select 1 from dones d where d.effect = a.effect and d.attempt = a.hi)`;

test('the soak plans its tasks from the seed alone, and its plans use every feature', () => {
  const plans = (seed: number) => Array.from({ length: 2_000 }, (_, n) => taskPlan(seed, n));
  const a = plans(1234);
  expect(plans(1234)).toEqual(a);
  expect(plans(1235)).not.toEqual(a);
  expect(a[7]?.key).toBe('soak-1234-7');

  const seen = new Set(a.flatMap((p) => p.features));
  expect(PLAN_FEATURES.filter((f) => !seen.has(f))).toEqual([]);
  const ts = a.filter((p) => p.sdk === 'ts');
  expect(ts.length).toBeGreaterThan(500);
  // The TypeScript SDK has no transactional steps, patches or versions beside each other yet.
  expect(ts.flatMap((p) => p.features).filter((f) => ['tx', 'patch', 'version-2'].includes(f))).toEqual([]);
  const ops = (o: unknown): string[] => JSON.stringify(o).match(/"o":"\w+"/g) ?? [];
  expect(ts.flatMap((p) => ops(p.payload)).filter((o) => o === '"o":"tx"' || o === '"o":"patch"')).toEqual([]);
  // Keyed tasks are the soak's own enqueues, on the keyed queues, with a concurrency key.
  for (const p of a.filter((x) => x.via === 'sql')) {
    expect(p.queue).toBe(`soak_${p.sdk}_keyed`);
    expect(p.concurrencyKey).toMatch(/^k[0-3]$/);
  }
});

test('a short soak workload without faults: both SDKs run every feature, each task ends as planned, each effect once', { timeout: 240_000 }, async ({
  db,
  fx,
  network,
  python,
  typescript,
}) => {
  const seed = 20261111;
  const journal = new Journal((line) => console.log(line));
  const retentionMs = 3_000;
  await setUp(db, retentionMs);
  const fleet = new Fleet(
    { db, network, python, typescript, journal, seed },
    { python: 1, typescript: 1, leaseMs: 10_000, concurrency: 8, restartMaxMs: 1_000 },
  );
  const workload = new Workload(
    { db, fleet, journal, seed },
    {
      ...DEFAULT_WORKLOAD,
      plan: { maxWaitMs: 1_500 },
      ratePerSec: 6,
      maxInFlight: 40,
      retentionMs,
      stuckSlackMs: 90_000,
      deleteSlackMs: 90_000, // retention's recheck of kept tasks (60 s), and a margin
      cancelShare: 0.1,
      repeatShare: 0.15,
      sendEveryMs: 500,
      drainEveryMs: 6_000,
      drainForMs: 3_000,
      deployEveryMs: 10_000,
      pollMs: 500,
    },
  );
  try {
    await fleet.start();
    workload.start();
    await new Promise((resolve) => setTimeout(resolve, 20_000));
    await workload.quiet();
    expect(await workload.settle(90_000), JSON.stringify(workload.unfinishedTasks())).toBe(0);
    await workload.stop();
    await workload.finalCheck(10_000);
  } finally {
    await workload.stop();
    await fleet.stop();
  }
  expect(journal.violations).toEqual([]);

  const counts = journal.counts();
  console.log(JSON.stringify(counts));
  expect(workload.enqueued).toBeGreaterThan(60);
  for (const feature of ['step', 'tx', 'sleep', 'sleep-until', 'retry', 'send', 'receive', 'kids-all', 'kids-first', 'continue-as-new', 'non-retryable', 'patch', 'version-2', 'keyed']) {
    expect(journal.get(`feature:${feature}`), feature).toBeGreaterThan(0);
  }
  expect(journal.get('outcome:succeeded')).toBeGreaterThan(30);
  expect(journal.get('outcome:failed')).toBeGreaterThan(0);
  expect(journal.get('feature:idempotent-repeat')).toBeGreaterThan(0);
  expect(journal.get('fleet:deploy')).toBeGreaterThan(0);
  expect(journal.get('drain:drained')).toBeGreaterThan(0);
  expect(journal.get('feature:retention-deleted')).toBeGreaterThan(30);
  expect(journal.get('effects:checked')).toBeGreaterThan(50);
  expect(journal.get('effects:tx-checked')).toBeGreaterThan(0);

  // Each committed step's effect once; every effect a committed step returned.
  expect(await db.query(AT_MOST_ONCE)).toEqual([]);
  expect(await db.query('select key, count(*)::int as n from soak.tx group by key having count(*) > 1')).toEqual([]);
  expect(Number((await db.one<{ n: string }>("select count(*) as n from e2e.fx where phase = 'ack'")).n)).toBeGreaterThan(50);
  // Both SDKs' schedules fired, and their occurrences ran.
  const fired = await db.query<{ name: string; fired: number }>("select name, (to_jsonb(s) ->> 'fired')::int as fired from ripresa_v1.schedules() s order by name");
  expect(fired.map((s) => s.name)).toEqual(['soak-py-every', 'soak-ts-every']);
  for (const s of fired) expect(s.fired, s.name).toBeGreaterThan(0);
  void fx;
});
