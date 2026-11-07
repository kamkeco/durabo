// A stop asked for while a call of the claim loop is in flight (PY11-S1, Astra's focused review of
// Python round 11; wake arming's section 7, step 7, S8): once that call returns, no new listener call
// starts but step 7's own (the owed handovers, then the final release), and no claim either. The stop
// is checked after every awaited call, before the next, and connect checks it between its own.
// e2e/workers/python/listener_stop.py holds one engine function on an advisory lock, stops the
// worker while a backend waits there, and records every listener call. At f9ba44e the loop checked
// the stop once before the tick, ping, payment, check and arm, so a stop during the ping or a payment
// was followed by a wake_arm, and one during startup by the listener's whole connect.

import { expect, test } from '../../fixtures/index.ts';

const MODES = [
  ['startup', 'during startup, before the claim loop began'],
  ['ping', 'during the fresh session\'s health ping'],
  ['check', 'during a wake_check after a safety poll'],
  ['pay', 'during the payment of an owed handover, after the listener was lost'],
] as const;

test.describe('python sdk: a stop while a call of the claim loop is in flight (PY11-S1)', () => {
  for (const [mode, title] of MODES) {
    test(`${title}: no listener call starts after it but the final release`, { timeout: 90_000 }, async ({ python }) => {
      const run = await python.run('listener_stop.py', [mode], { timeoutMs: 80_000 });
      expect(run.code, run.process.output()).toBe(0);
      const out = JSON.parse(run.stdout.trim().split('\n').at(-1) ?? '{}') as { after: string[]; calls: number };
      expect(out.after.filter((query) => !query.includes('wake_release')), run.process.output()).toEqual([]);
      if (mode !== 'startup') expect(out.calls, 'the listener connected').toBeGreaterThan(2);
    });
  }
});
