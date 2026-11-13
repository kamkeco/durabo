// The soak's fault scheduler (E15, Done-when line 2; faults.ts): a seeded schedule, and a short
// run of the workload under every kind of fault, kill points and notification faults included,
// after which every task still ends as its program says and every committed step's effect is once.

import { expect, test } from '../../fixtures/index.ts';
import { DEFAULT_RATES, FAULT_KINDS, faultPlan, FaultScheduler } from './faults.ts';
import { Fleet } from './fleet.ts';
import { Journal } from './journal.ts';
import { AT_MOST_ONCE, DEFAULT_WORKLOAD, setUp, Workload } from './workload.ts';

test('the fault schedule is the seed\'s: the same seed injects the same kinds at the same times', () => {
  const plan = (seed: number) => Array.from({ length: 500 }, (_, i) => faultPlan(seed, i, { rates: DEFAULT_RATES }));
  expect(plan(77)).toEqual(plan(77));
  expect(plan(78)).not.toEqual(plan(77));
  const kinds = new Set(plan(77).map((f) => f.kind));
  expect([...kinds].sort()).toEqual(FAULT_KINDS.filter((k) => DEFAULT_RATES[k] > 0).sort());
  // A Poisson process: the mean gap is a minute over the total rate, within a fifth.
  const total = Object.values(DEFAULT_RATES).reduce((a, b) => a + b, 0);
  const mean = plan(77).reduce((sum, f) => sum + f.waitMs, 0) / 500;
  expect(Math.abs(mean - 60_000 / total) / (60_000 / total)).toBeLessThan(0.2);
  // everyKindFirst: the first faults are each kind once.
  const first = Array.from({ length: 7 }, (_, i) => faultPlan(77, i, { rates: DEFAULT_RATES, everyKindFirst: true }).kind);
  expect([...first].sort()).toEqual(FAULT_KINDS.filter((k) => DEFAULT_RATES[k] > 0).sort());
});

test('a short soak under every fault: workers killed, stopped, partitioned and reset, kill points, locks, racing ticks; every task still ends as planned', { timeout: 300_000 }, async ({
  db,
  network,
  python,
  typescript,
}) => {
  const seed = 4242;
  const leaseMs = 6_000;
  const journal = new Journal((line) => console.log(line));
  await setUp(db, 3_000);
  const fleet = new Fleet(
    { db, network, python, typescript, journal, seed },
    { python: 2, typescript: 1, leaseMs, concurrency: 6, restartMaxMs: 1_500, notifications: { drop: 0.3, duplicate: 0.2, reorder: 0.2, seed } },
  );
  const faults = new FaultScheduler(
    { db, fleet, journal, seed },
    { rates: { ...DEFAULT_RATES, kill: 6, stop: 4, blackhole: 4, reset: 4, locks: 6, 'tick-race': 6, 'producer-kill': 3 }, killPointShare: 0.8, killPointMaxAt: 6, leaseMs, everyKindFirst: true },
  );
  const workload = new Workload(
    { db, fleet, journal, seed },
    {
      ...DEFAULT_WORKLOAD,
      plan: { maxWaitMs: 1_500 },
      ratePerSec: 4,
      maxInFlight: 40,
      retentionMs: 3_000,
      stuckSlackMs: 120_000,
      deleteSlackMs: 90_000,
      sendEveryMs: 700,
      drainEveryMs: 0,
      deployEveryMs: 0,
      pollMs: 500,
    },
  );
  try {
    await fleet.start();
    workload.start();
    faults.start();
    // Until every kind has struck once (the first seven faults are one of each), 15 s at least.
    const kinds = FAULT_KINDS.filter((k) => k !== 'clock-jump');
    const started = Date.now();
    while (Date.now() - started < 15_000 || (kinds.some((k) => journal.get(`fault:${k}`) === 0) && Date.now() - started < 90_000)) {
      await new Promise((resolve) => setTimeout(resolve, 500));
    }
    await faults.stop();
    await workload.quiet();
    expect(await workload.settle(120_000), JSON.stringify(workload.unfinishedTasks())).toBe(0);
    await workload.stop();
    await workload.finalCheck(5_000);
  } finally {
    await faults.stop();
    await workload.stop();
    await fleet.stop();
  }
  expect(journal.violations).toEqual([]);
  console.log(JSON.stringify(journal.counts()));

  for (const kind of FAULT_KINDS.filter((k) => k !== 'clock-jump')) expect(journal.get(`fault:${kind}`), kind).toBeGreaterThan(0);
  expect(Object.keys(journal.counts('killpoint:')).length).toBeGreaterThan(0);
  expect(journal.get('fleet:exit:py:SIGKILL') + journal.get('fleet:exit:ts:SIGKILL')).toBeGreaterThan(0);
  // Workers came back after every exit.
  expect(journal.get('fleet:started:py')).toBeGreaterThan(2);
  const shaped = network.all.reduce((sum, p) => sum + p.notificationStats.dropped + p.notificationStats.duplicated + p.notificationStats.reordered, 0);
  expect(shaped).toBeGreaterThan(0);
  expect(journal.get('outcome:succeeded')).toBeGreaterThan(20);
  expect(await db.query(AT_MOST_ONCE)).toEqual([]);
  expect(await db.query('select key, count(*)::int as n from soak.tx group by key having count(*) > 1')).toEqual([]);
});
