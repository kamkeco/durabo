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

  // Astra's PY12-S3: at da65435 the rounding multiplied a Decimal by 1000 in the application's decimal
  // context, so at precision 2 a 16.1 s delay went as 16000 ms and a 2.007 s deadline as 2000 ms,
  // earlier than asked. durations.py's contexts mode converts every public duration under precision 2
  // with each rounding mode and each rounding mode at the default precision (the producer's options, a
  // real enqueue, a worker's lease), and runs a handler under each precision-2 context (its sleeps,
  // receive timeout, spawn delay and retry, step timeout).
  test("the same milliseconds whatever the application's decimal context: precision 2 and each rounding mode", { timeout: 120_000 }, async ({ python }) => {
    const run = await python.run('durations.py', ['contexts'], { timeoutMs: 100_000 });
    expect(run.code, run.process.output()).toBe(0);
    const out = JSON.parse(run.stdout.trim().split('\n').at(-1) ?? '{}') as { local: Record<string, unknown>; handlers: Record<string, unknown> };
    expect(out.local.default).toEqual({
      item: {
        handler_version: 1,
        delay_ms: 16_100,
        retry: { kind: 'exponential', base_ms: 2007, factor: 2, max_ms: 16_100, jitter: 0.2 },
        deadlines: { start_ms: 2007, run_ms: 2011, total_ms: 16_100, progress_ms: 32_200 },
      },
      fixed: { kind: 'fixed', delay_ms: 32_200 },
      lease_ms: 2007,
      enqueued: [16_100],
    });
    expect(Object.keys(out.local)).toHaveLength(17);
    for (const [name, seen] of Object.entries(out.local)) expect(seen, name).toEqual(out.local.default);
    expect(out.handlers.default).toEqual({
      sleeps: { tiny: 2, odd: 2007 },
      receive_ms: 2011,
      spawn: expect.objectContaining({ delay_ms: 16_100, retry: { kind: 'fixed', delay_ms: 32_200 } }) as unknown,
      step: 'step timed out after 0.013 s',
    });
    expect(Object.keys(out.handlers)).toHaveLength(9);
    for (const [name, seen] of Object.entries(out.handlers)) expect(seen, name).toEqual(out.handlers.default);
  });
});
