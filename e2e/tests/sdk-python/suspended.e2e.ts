// After a suspension the handler caught, every durable call raises and makes no call and no effect
// (PY11-S2, Astra's focused review of Python round 11: the "Python 1.0" table claimed it from one
// async ctx.step). e2e/workers/python/suspended.py runs a task per durable call, in each facade:
// the handler catches BaseException around a durable sleep, then makes the call, while every
// statement carrying the task's id is recorded, and any effect of its function.

import { expect, test } from '../../fixtures/index.ts';

const CALLS = ['step', 'transaction', 'sleep', 'sleep_until', 'send', 'receive', 'spawn', 'wait_all', 'wait_first', 'continue_as_new'];

interface Seen {
  readonly raised: string | null;
  readonly statements: string[];
  readonly effects: string[];
  readonly state: string | null;
  readonly control: string[]; // what the sleep before it sent, traced the same way
}

test.describe('python sdk: durable calls after a caught suspension (PY11-S2)', () => {
  for (const facade of ['async', 'sync'] as const) {
    test(`every durable call raises the suspension, sending nothing and running nothing, and the task completes in its next attempt (${facade} handlers)`, { timeout: 120_000 }, async ({ python }) => {
      const run = await python.run('suspended.py', [facade], { timeoutMs: 100_000 });
      expect(run.code, run.process.output()).toBe(0);
      const out = JSON.parse(run.stdout.trim().split('\n').at(-1) ?? '{}') as Record<string, Seen>;
      expect(Object.keys(out)).toEqual(CALLS);
      for (const call of CALLS) {
        expect(out[call], call).toMatchObject({ raised: 'Suspended', statements: [], effects: [], state: 'succeeded' });
        expect(out[call]?.control.some((sent) => sent.includes('ripresa_v1.sleep(')), `${call}: the trace sees the task's own calls`).toBe(true);
      }
    });
  }
});
