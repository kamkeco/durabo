// Python 3.10, the oldest Python the SDK supports: a worker and a producer both run on it (uv
// downloads it if it must). Timestamps as other SDKs and PostgreSQL write them ('Z', fractions of
// any length, '+00') must decode there too: 3.10's datetime.fromisoformat refuses all three, which
// quarantined the task.

import { expect, test } from '../../fixtures/index.ts';

function parse(stdout: string): Record<string, unknown> {
  return JSON.parse(stdout.trim().split('\n').at(-1) ?? '{}') as Record<string, unknown>;
}

test.describe('python sdk: python versions', () => {
  test('python 3.10: a worker and a producer, with timestamps from other SDKs', { timeout: 240_000 }, async ({ python }) => {
    const worker = await python.worker(['--queues', 'basic,flow', '--lease', '10', '--poll', '0.1'], { python: '3.10' });
    const run = await python.run('producer.py', ['versions'], { python: '3.10', timeoutMs: 120_000 });
    expect(run.code).toBe(0);
    const on310 = (at: string) => ({ at, python: [3, 10] });
    expect(parse(run.stdout)).toEqual({
      python: [3, 10],
      z: on310('2030-01-01T00:00:00+00:00'),
      fraction: on310('2030-01-01T00:00:00.500000+01:00'),
      postgres: on310('2030-01-01T00:00:00+00:00'),
      sum: 5,
      until: 'woke',
      typed: 10,
    });
    expect(worker.output()).not.toMatch(/quarantined|Traceback/);
  });
});
