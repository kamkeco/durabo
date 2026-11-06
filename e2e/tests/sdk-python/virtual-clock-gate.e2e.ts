// A virtual clock never runs against a production install (PY15-B1, Python round 16;
// e2e/workers/python/virtual_clock_gate.py). The engine honours ripresa.fake_now on a test install
// only, while an App on testing.VirtualClock freezes its own lease renewal and watchdog time: on a
// production install the engine reclaimed a lease whose handler still ran, and the handler's effect
// ran in epochs 1 and 2 (Astra's rv_py15_clock_probe.py). Now such an App asks the installation once,
// and its producer calls, migrate (both facades), testing.history and a worker's start raise
// RipresaError naming the reason, before any claim. On a test install it works as before. Before the
// fix, the production run enqueued, claimed, and ran the handler.

import { expect, test } from '../../fixtures/index.ts';

const REASON = "the installation isn't a test install (ripresa.installation.test_install is false)";

test.describe('python sdk: a virtual clock against a production install', () => {
  test('every call of an App on a virtual clock raises RipresaError naming the reason, and its worker claims nothing', { timeout: 120_000 }, async ({ db, python }) => {
    await db.query('update ripresa.installation set test_install = false');
    const run = await python.run('virtual_clock_gate.py', ['production'], { timeoutMs: 100_000 });
    expect(run.code, run.process.output()).toBe(0);
    const out = JSON.parse(run.stdout.trim().split('\n').at(-1) ?? '{}') as Record<string, unknown>;
    for (const call of ['enqueue', 'sync_enqueue', 'info', 'migrate', 'sync_migrate', 'history', 'worker']) {
      expect(out[call], `${call} raises RipresaError`).toEqual(expect.stringContaining(REASON));
      expect(out[call]).toContain('virtual clock');
    }
    expect(out.task).toEqual(['ready', 0]); // the real-clock App's task, never claimed
    expect(out.epochs).toEqual([]);
    expect(await db.one("select count(*)::int as n from ripresa.tasks")).toEqual({ n: 1 });
  });

  test('on a test install the same App enqueues, runs its worker and reads results as before', { timeout: 120_000 }, async ({ python }) => {
    const run = await python.run('virtual_clock_gate.py', ['test'], { timeoutMs: 100_000 });
    expect(run.code, run.process.output()).toBe(0);
    const out = JSON.parse(run.stdout.trim().split('\n').at(-1) ?? '{}') as Record<string, unknown>;
    expect(out).toEqual({ result: 1, epochs: [1], sync_info: true });
  });
});
