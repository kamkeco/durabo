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
    // PY16-S1 (Python round 17): stop() twice after the refused start logs no exception.
    expect(out.stop_errors).toEqual([]);
    expect(run.process.output()).not.toContain('Exception in callback');
    expect(out.task).toEqual(['ready', 0]); // the real-clock App's task, never claimed
    expect(out.epochs).toEqual([]);
    expect(await db.one("select count(*)::int as n from ripresa.tasks")).toEqual({ n: 1 });
  });

  // PY16-B2 (Python round 17): Astra's rv_py16_probe.py `replacement`. Round 16 cached the App's
  // verified answer, so after a normal reinstall of the same database the same App set fake_now on a
  // production install and its worker's timers froze while the engine's ran: the handler acted in
  // epochs 1 and 2. Now every SDK-owned connection asks in the statement that sets fake_now, and a
  // worker asks before its first claim: nothing is cached across connections.
  test('after a normal reinstall of the same database the same App refuses: a new connection at once, a kept one at its next sync, and a worker before any claim', { timeout: 120_000 }, async ({ db, python }) => {
    const run = await python.run('virtual_clock_gate.py', ['replacement'], { timeoutMs: 100_000 });
    expect(run.code, run.process.output()).toBe(0);
    const out = JSON.parse(run.stdout.trim().split('\n').at(-1) ?? '{}') as Record<string, unknown>;
    expect(out.before).toEqual({ info: null, sync_info: null }); // verified on the test install
    for (const call of ['enqueue', 'sync_enqueue', 'history', 'worker']) {
      expect(out[call], `${call} raises RipresaError`).toEqual(expect.stringContaining(REASON));
    }
    expect(out.task).toEqual(['ready', 0, false]); // never claimed, on the production reinstall
    expect(out.epochs).toEqual([]);
    expect(await db.one("select count(*)::int as n from ripresa.tasks")).toEqual({ n: 1 });
  });

  test('an App on the real clock costs nothing per statement: no checkout check, no fake_now set', { timeout: 60_000 }, async ({ python }) => {
    const run = await python.run('virtual_clock_gate.py', ['real'], { timeoutMs: 50_000 });
    expect(run.code, run.process.output()).toBe(0);
    const out = JSON.parse(run.stdout.trim().split('\n').at(-1) ?? '{}') as Record<string, unknown>;
    expect(out).toEqual({ check: false, fake_now: null });
  });

  test('on a test install the same App enqueues, runs its worker and reads results as before', { timeout: 120_000 }, async ({ python }) => {
    const run = await python.run('virtual_clock_gate.py', ['test'], { timeoutMs: 100_000 });
    expect(run.code, run.process.output()).toBe(0);
    const out = JSON.parse(run.stdout.trim().split('\n').at(-1) ?? '{}') as Record<string, unknown>;
    expect(out).toEqual({ result: 1, epochs: [1], sync_info: true });
  });
});
