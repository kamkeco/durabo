// Virtual time for the Python SDK (E12's testing kit, E15; Python rounds 15 and 18):
// ripresa.testing.VirtualClock on one App, in the test's own process (e2e/workers/python/virtual_time.py).
// The engine follows it through ripresa.fake_now on each of the app's connections (this is a test
// install). A durable sleep of a day, a receive's hour-long timeout, a start deadline and a schedule's
// next hourly occurrence each come in under a second of wall time once the clock moves, and none of
// them before. Round 15's lease-expiry and renewal-cadence scenarios are gone: since round 18 the SDK's
// lease timers are real and the clock never moves while a lease is held (virtual-clock-leases.e2e.ts);
// lease expiry is tested with short real leases (work.e2e.ts, fencing.e2e.ts).

import { expect, test } from '../../fixtures/index.ts';

type Scenario = Record<string, unknown> & { scenario: string };

test.describe('python sdk: virtual time (testing kit)', () => {
  test('a day of durable sleep, a receive timeout, a deadline and a schedule each pass in under a second of wall time', { timeout: 120_000 }, async ({ python }) => {
    const run = await python.run('virtual_time.py', [], { timeoutMs: 100_000 });
    expect(run.code, run.process.output()).toBe(0);
    const out = Object.fromEntries(
      run.stdout.split('\n').filter((line) => line.startsWith('{')).map((line) => {
        const s = JSON.parse(line) as Scenario;
        return [s.scenario, s];
      }),
    ) as Record<string, Scenario>;
    expect(out.sleep_day).toMatchObject({ parked: 'scheduled', still: 'scheduled', state: 'succeeded', result: 'woke' });
    expect(out.receive_timeout).toMatchObject({ parked: 'waiting', still: 'waiting', state: 'succeeded', result: "timed out: TimedOut(outcome='timeout')" });
    expect(out.deadline).toMatchObject({ parked: 'ready', still: 'ready', state: 'failed' });
    expect(out.schedule!.after).toBe((out.schedule!.before as number) + 1);
    // Each measures well under a second on an idle machine (the report's numbers); the bound is loose
    // because the default suite never asserts tight wall-clock timing, and real time would take a day.
    for (const name of ['sleep_day', 'receive_timeout', 'deadline', 'schedule']) {
      expect(out[name]!.wall as number, `${name}'s wall time once the clock moved`).toBeLessThan(5);
    }
    console.log(Object.values(out).map((s) => `${s.scenario}: ${typeof s.wall === 'number' ? s.wall.toFixed(3) : '-'} s`).join('; '));
  });
});
