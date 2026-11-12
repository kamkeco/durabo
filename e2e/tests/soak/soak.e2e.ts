// The randomised soak (E15, Done-when line 2; release gate 3; soak.ts). The soak itself is heavy:
//
//   RIPRESA_E2E_HEAVY=1 RIPRESA_SOAK_SECONDS=86400 scripts/e2e.sh --workers 1 tests/soak/soak.e2e.ts
//
// (RIPRESA_SOAK_SECONDS defaults to 300; the seed is printed and in the report, and
// RIPRESA_E2E_SEED replays it). By default the runner's own tests run: a short soak writes its
// whole report, and a violation stops a soak at once and keeps its database.

import { existsSync, readFileSync } from 'node:fs';
import { join } from 'node:path';

import { expect, test, type TestDb } from '../../fixtures/index.ts';
import { DEFAULT_CHECKS } from './checks.ts';
import { runSoak, type SoakOptions, soakOptionsFromEnv } from './soak.ts';
import { DEFAULT_WORKLOAD } from './workload.ts';

const HEAVY = process.env.RIPRESA_E2E_HEAVY === '1';
const FROM_ENV = soakOptionsFromEnv();

/** A soak short enough for the default suite: one worker of each SDK, quick cadences, retention of 3 s. */
function shortSoak(seed: number, seconds: number, quietSeconds: number, outDir: string): SoakOptions {
  const base = soakOptionsFromEnv({ RIPRESA_E2E_SEED: String(seed), RIPRESA_SOAK_OUT: outDir });
  return {
    ...base,
    seconds,
    quietSeconds,
    fleet: { ...base.fleet, python: 1, typescript: 1, leaseMs: 6_000, restartMaxMs: 1_500 },
    // Four times the default rates, so that each kind strikes within the run.
    faults: {
      ...base.faults,
      rates: Object.fromEntries(Object.entries(base.faults.rates).map(([k, r]) => [k, r * 4])) as unknown as typeof base.faults.rates,
      leaseMs: 6_000,
      killPointMaxAt: 8,
      everyKindFirst: true,
    },
    workload: {
      ...DEFAULT_WORKLOAD,
      plan: { maxWaitMs: 1_000 },
      ratePerSec: 4,
      maxInFlight: 30,
      retentionMs: 3_000,
      stuckSlackMs: 60_000,
      deleteSlackMs: 90_000,
      sendEveryMs: 700,
      drainEveryMs: 6_000,
      drainForMs: 3_000,
      deployEveryMs: 9_000,
      pollMs: 500,
    },
    checks: { ...DEFAULT_CHECKS, leaseMs: 6_000, catalogEveryMs: 4_000, ledgerEveryMs: 2_000, metricsEveryMs: 6_000, boundsEveryMs: 3_000, sizesEveryMs: 2_000, logsEveryMs: 1_000 },
    progressEveryMs: 5_000,
  };
}

test('the randomised soak: RIPRESA_SOAK_SECONDS of mixed workflows under random faults finds no invariant violation', { timeout: (FROM_ENV.seconds + FROM_ENV.quietSeconds + 600) * 1_000 }, async ({
  db,
  invariants,
  network,
  python,
  typescript,
}) => {
  test.skip(!HEAVY, 'the soak is heavy: RIPRESA_E2E_HEAVY=1 runs it (RIPRESA_SOAK_SECONDS, default 300)');
  const report = await runSoak({ db, invariants, network, python, typescript }, FROM_ENV);
  console.log(`soak report: ${join(FROM_ENV.outDir, 'report.md')}`);
  expect(report.violations, `seed ${report.seed}; ${report.replay}`).toEqual([]);
  expect(report.ok).toBe(true);
});

test('a short soak writes its report: the seed, counts by feature, fault and outcome, every check over time, the sizes', { timeout: 240_000 }, async ({
  db,
  invariants,
  network,
  python,
  typescript,
}) => {
  const outDir = join(import.meta.dirname, '..', '..', '.e2e', 'soak', `short-${Date.now()}`);
  const report = await runSoak({ db, invariants, network, python, typescript }, shortSoak(918273, 15, 40, outDir));
  expect(report.violations).toEqual([]);
  expect(report).toMatchObject({ ok: true, phase: 'done', seed: 918273, unfinished: 0 });
  expect(report.replay).toContain('RIPRESA_E2E_SEED=918273');
  expect(report.enqueued).toBeGreaterThan(30);
  expect(Object.keys(report.counts.features).length).toBeGreaterThan(15);
  expect(Object.values(report.counts.faults).reduce((a, b) => a + b, 0)).toBeGreaterThan(3);
  expect(report.counts.outcomes.succeeded).toBeGreaterThan(10);
  for (const check of ['catalog', 'ledger', 'metrics', 'bounds', 'sizes', 'logs']) {
    expect(report.checks[check]?.runs, check).toBeGreaterThan(1);
    expect(report.checks[check]?.failed, check).toBe(0);
  }
  expect(report.sizes.length).toBeGreaterThan(5);
  expect(report.maxPopulation).toBeGreaterThan(0);
  // E17's layout: live and finished tasks over both places, the live ones among them.
  expect(report.maxLive).toBeGreaterThan(0);
  expect(report.maxPopulation).toBeGreaterThanOrEqual(report.maxLive);
  expect(report.sizes.at(-1)?.history?.cap).toBeGreaterThan(0);
  const json = JSON.parse(readFileSync(join(outDir, 'report.json'), 'utf8')) as { seed: number; ok: boolean };
  expect(json).toMatchObject({ seed: 918273, ok: true });
  const md = readFileSync(join(outDir, 'report.md'), 'utf8');
  for (const heading of ['# Soak passed: seed 918273', '## Violations', '## Checks', '## Features', '## Outcomes', '## Faults', '## Sizes']) expect(md).toContain(heading);
});

test('a violation stops the soak at once, with its evidence and seed in the report, and keeps the database', { timeout: 240_000 }, async ({
  db,
  invariants,
  network,
  python,
  typescript,
}) => {
  const outDir = join(import.meta.dirname, '..', '..', '.e2e', 'soak', `stopped-${Date.now()}`);
  const kept: string[] = [];
  // The database is kept by the fixture at teardown; here the call is what is checked.
  const spy: TestDb = { ...db, keep: (as: string) => void kept.push(as) };
  // An effect run again after its step committed, planted once the ledger has some.
  let planted = 0;
  const plant = (async () => {
    for (let i = 0; i < 120 && planted === 0; i += 1) {
      await new Promise((resolve) => setTimeout(resolve, 500));
      const rows = await db.query(
        `insert into e2e.fx (effect, phase, attempt) select effect, 'done', (detail ->> 'by')::bigint + 1 from e2e.fx where phase = 'ack' limit 1 returning effect`,
      );
      if (rows.length > 0) planted = Date.now();
    }
  })();
  const report = await runSoak({ db: spy, invariants, network, python, typescript }, shortSoak(5150, 120, 40, outDir));
  await plant;
  expect(planted).toBeGreaterThan(0);
  expect(report.ok).toBe(false);
  expect(report.phase).toBe('stopped');
  expect(report.violations).toHaveLength(1);
  expect(report.violations[0]).toMatchObject({ check: 'ledger', message: '1 effect(s) not once per committed step' });
  // At once: within a ledger check's cadence and the stop, nowhere near the 120 s asked for.
  expect(Date.parse(report.endedAt) - planted).toBeLessThan(30_000);
  expect(kept).toHaveLength(1);
  expect(kept[0]).toMatch(/^soak_5150_\d{12}$/);
  expect(report.kept?.database).toBe(kept[0]);
  const md = readFileSync(join(outDir, 'report.md'), 'utf8');
  expect(md).toContain('# Soak FAILED: seed 5150');
  expect(md).toContain(`database kept for inspection: ${kept[0]}`);
  expect(md).toContain('RIPRESA_E2E_SEED=5150');
  expect(existsSync(join(outDir, 'report.json'))).toBe(true);
  // A planted violation stays in this database: the teardown's catalog doesn't read the ledger.
});
