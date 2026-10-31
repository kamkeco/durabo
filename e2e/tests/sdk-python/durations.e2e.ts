// Fractions of a millisecond (STATUS, conformance round 8's questions: an API in seconds rounds a
// fraction of a millisecond up to whole milliseconds; Python round 12, item 6). Every duration the
// Python SDK takes in seconds goes on the wire as whole milliseconds, rounded up on the decimal the
// caller wrote: an enqueue delay, a sleep, a lease, a receive timeout, a spawn's delay and retry
// delay; a step's timeout, which runs in the process, too. e2e/workers/python/durations.py records the
// engine calls' arguments. At f9ba44e the rounding ran on the binary product, so 2.007 s went as 2008
// ms, 16.1 s as 16101 and 32.2 s as 32201, and a step's timeout of 0.0015 s stayed 0.0015.

import { expect, test } from '../../fixtures/index.ts';

test.describe('python sdk: durations in seconds go on the wire as whole milliseconds, rounded up', () => {
  test('a delay, a sleep, a lease, a receive timeout, a spawn\'s delay and retry, and a step timeout', { timeout: 120_000 }, async ({ python }) => {
    const run = await python.run('durations.py', [], { timeoutMs: 100_000 });
    expect(run.code, run.process.output()).toBe(0);
    const out = JSON.parse(run.stdout.trim().split('\n').at(-1) ?? '{}') as Record<string, unknown>;
    expect(out).toEqual({
      lease_ms: [2007],
      enqueue: [16_100, 2, null],
      sleeps: { tiny: 2, odd: 2007 },
      receive_ms: 2011,
      spawn: expect.objectContaining({ delay_ms: 16_100, retry: { kind: 'fixed', delay_ms: 32_200 } }) as unknown,
      step: 'step timed out after 0.002 s',
    });
  });
});
