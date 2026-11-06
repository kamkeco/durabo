// Virtual time for the Python SDK (E12's testing kit, E15; Python round 15, item 1):
// ripresa.testing.VirtualClock on one App, in the test's own process (e2e/workers/python/virtual_time.py).
// The engine follows it through ripresa.fake_now on each of the app's connections (this is a test
// install), and the SDK's lease times through its one clock. A durable sleep of a day, a receive's
// hour-long timeout, a start deadline, a lease's expiry and a schedule's next hourly occurrence each
// come in under a second of wall time once the clock moves, and none of them before. The renewal
// cadence and the local lease deadline follow the clock: 4.5 s of real time with the clock stopped
// renews nothing and aborts nothing on a 6 s lease; 2.1 s of the clock renews it at once.

import { expect, test } from '../../fixtures/index.ts';

type Scenario = Record<string, unknown> & { scenario: string };

test.describe('python sdk: virtual time (testing kit)', () => {
  test('a day of durable sleep, a receive timeout, a deadline, lease expiry and a schedule each pass in under a second of wall time; renewals and the local deadline follow the clock', { timeout: 120_000 }, async ({ python }) => {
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
    expect(out.cadence).toMatchObject({ aborted: 0 });
    expect(out.cadence!.unmoved).toBe(out.cadence!.first);
    expect(Date.parse(out.cadence!.renewed as string)).toBe(Date.parse(out.cadence!.expected as string));
    expect(out.lease_expiry).toMatchObject({ state: 'succeeded', aborted: 1, result: 'epoch 2' });
    expect(out.schedule!.after).toBe((out.schedule!.before as number) + 1);
    // Each measures well under a second on an idle machine (the report's numbers); the bound is loose
    // because the default suite never asserts tight wall-clock timing, and real time would take a day.
    for (const name of ['sleep_day', 'receive_timeout', 'deadline', 'lease_expiry', 'schedule']) {
      expect(out[name]!.wall as number, `${name}'s wall time once the clock moved`).toBeLessThan(5);
    }
    console.log(Object.values(out).map((s) => `${s.scenario}: ${typeof s.wall === 'number' ? s.wall.toFixed(3) : '-'} s`).join('; '));
  });
});
