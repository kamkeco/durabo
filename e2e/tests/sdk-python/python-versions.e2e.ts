// CPython versions (STATUS: CPython 3.11 is the floor for 1.0; Python round 13, Part 2). 3.11, the
// oldest the SDK supports: a worker and a producer both run on it (uv downloads it if it must), and
// timestamps as other SDKs and PostgreSQL write them ('Z', fractions of any length, '+00') decode
// there. 3.10 is refused at install: sdk/python/pyproject.toml requires 3.11 or later. Until round 13
// this file ran the same workload on 3.10.

import { expect, test } from '../../fixtures/index.ts';

function parse(stdout: string): Record<string, unknown> {
  return JSON.parse(stdout.trim().split('\n').at(-1) ?? '{}') as Record<string, unknown>;
}

test.describe('python sdk: python versions', () => {
  test('python 3.11, the oldest supported: a worker and a producer, with timestamps from other SDKs', { timeout: 240_000 }, async ({ python }) => {
    const worker = await python.worker(['--queues', 'basic,flow', '--lease', '10', '--poll', '0.1'], { python: '3.11' });
    const run = await python.run('producer.py', ['versions'], { python: '3.11', timeoutMs: 120_000 });
    expect(run.code).toBe(0);
    const on311 = (at: string) => ({ at, python: [3, 11] });
    expect(parse(run.stdout)).toEqual({
      python: [3, 11],
      z: on311('2030-01-01T00:00:00+00:00'),
      fraction: on311('2030-01-01T00:00:00.500000+01:00'),
      postgres: on311('2030-01-01T00:00:00+00:00'),
      sum: 5,
      until: 'woke',
      typed: 10,
    });
    expect(worker.output()).not.toMatch(/quarantined|Traceback/);
  });

  test('python 3.10 is refused at install: the package requires 3.11 or later', { timeout: 240_000 }, async ({ python }) => {
    let refusal = '';
    try {
      await python.spawn('producer.py', ['versions'], { python: '3.10' });
    } catch (error) {
      refusal = String((error as Error).message);
    }
    expect(refusal).toMatch(/Python requirement: `>=3\.11`/);
  });
});
