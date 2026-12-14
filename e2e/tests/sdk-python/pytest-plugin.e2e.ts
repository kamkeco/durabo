// The opt-in pytest plugin, ripresa.testing.pytest (E12's testing kit; Python round 15, item 4): a
// sample project's tests (e2e/workers/python/pytest_sample/) run by pytest with `-p
// ripresa.testing.pytest`, using every fixture: ripresa_db (a test install per test, copied from a
// template the SDK's own migrate() installed), ripresa_app, ripresa_clock, ripresa_worker (in
// process) and ripresa_faults (disarmed at teardown), with the history helpers. Each test's database
// is dropped at teardown; the template stays for later runs and is named by the engine's hash.

import { expect, test } from '../../fixtures/index.ts';

test.describe('python sdk: the pytest plugin', () => {
  test('a sample project\'s tests use every fixture and pass under pytest -p ripresa.testing.pytest', { timeout: 180_000 }, async ({ python, db }) => {
    const run = await python.run('pytest_sample.py', [], { timeoutMs: 170_000, env: { RIPRESA_TEST_DSN: db.directUrl } });
    const lines = run.stdout.split('\n').filter((l) => l.startsWith('{')).map((l) => JSON.parse(l) as Record<string, unknown>);
    expect(lines.at(-1), run.process.output()).toEqual({ exit: 0 });
    expect(lines.slice(0, -1)).toEqual([
      { test: 'test_an_order_ships_a_day_later', when: 'call', outcome: 'passed' },
      { test: 'test_a_lost_checkpoint_answer_charges_once', when: 'call', outcome: 'passed' },
      { test: 'test_the_database_is_a_test_install', when: 'call', outcome: 'passed' },
    ]);
    const left = await db.query<{ n: number }>("select count(*)::int as n from pg_database where datname like 'ripresa\\_pytest\\_%' and datname not like 'ripresa\\_pytest\\_tpl\\_%'");
    expect(left).toEqual([{ n: 0 }]);
  });

  test('a crash before completion exposes a duplicate charge outside a step', { timeout: 180_000 }, async ({ python, db }) => {
    const run = await python.run('pytest_sample.py', ['crash'], { timeoutMs: 170_000, env: { RIPRESA_TEST_DSN: db.directUrl } });
    expect(run.code, run.process.output()).toBe(1);
    const lines = run.stdout.split('\n').filter((l) => l.startsWith('{')).map((l) => JSON.parse(l) as Record<string, unknown>);
    expect(lines, run.process.output()).toEqual([
      { test: 'test_charge_once[uninterrupted]', when: 'call', outcome: 'passed' },
      { test: 'test_charge_once[safe]', when: 'call', outcome: 'passed' },
      { test: 'test_charge_once[unsafe]', when: 'call', outcome: 'failed' },
      { exit: 1 },
    ]);
    expect(run.stdout).toContain('AssertionError: charge effect ran 2 times for unsafe, expected once');
  });
});
