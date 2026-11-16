// Numeric arguments at their edges, in both facades (Astra's PY12-S2; PY-3: every invalid argument
// is refused locally with a ValueProfileError naming it). e2e/workers/python/arguments.py gives every
// public numeric argument a huge integer (10**1000), a negative number, NaN, infinity, a bool and a
// 1.5 ms timedelta: the producers' (App, SyncApp, Task.item, TaskRef, SyncTaskRef, App.task,
// RetryPolicy, Deadlines, migrate), the worker's settings, and the durable API's in an async and a
// sync handler. At da65435 result(timeout=10**1000), RetryPolicy(factor=10**1000) and
// jitter=10**1000 through Task.item, and a step or transaction timeout of 10**1000 raised a raw
// OverflowError, a step's timedelta timeout was refused, and a step's retry policy wasn't checked.

import { expect, test } from '../../fixtures/index.ts';

interface Case {
  readonly where: string;
  readonly field: string;
  readonly edge: string;
  readonly got: string;
}

// The README's durations, which take a timedelta and round it up: delays, sleeps, deadlines and
// retry delays everywhere; receive, wait, step and transaction timeouts in the durable API.
const DURATIONS = new Set(['delay', 'duration', 'deadlines.start', 'deadlines.run', 'deadlines.total', 'deadlines.progress', 'retry.delay', 'retry.base', 'retry.max_delay']);
const DURABLE = new Set(['Context', 'SyncContext']);

function expected(c: Case): string | RegExp {
  if (c.edge === 'timedelta' && (DURATIONS.has(c.field) || (DURABLE.has(c.where) && c.field === 'timeout'))) {
    return /^ok:(2|enqueued|StepTimeout: (step|transaction 'slow_tx') timed out after 0\.002 s)$/;
  }
  return `refused:${c.field}`;
}

test.describe('python sdk: numeric arguments at their edges', () => {
  test('huge, negative, NaN, infinite, bool and timedelta arguments are refused naming the argument, in both facades, or rounded up where the README takes a duration', { timeout: 180_000 }, async ({ python }) => {
    const run = await python.run('arguments.py', [], { timeoutMs: 150_000 });
    expect(run.code, run.process.output()).toBe(0);
    const { cases } = JSON.parse(run.stdout.trim().split('\n').at(-1) ?? '{}') as { cases: Case[] };
    const wrong = cases.filter((c) => {
      const want = expected(c);
      return typeof want === 'string' ? c.got !== want : !want.test(c.got);
    });
    expect(wrong).toEqual([]);
    expect(cases.filter((c) => c.got.startsWith('error:'))).toEqual([]);
    // Every place was reached, both facades alike.
    const count = (where: string): number => cases.filter((c) => c.where === where).length;
    expect(count('Context')).toBe(count('SyncContext'));
    expect(count('Context')).toBeGreaterThanOrEqual(60);
    for (const where of ['App', 'SyncApp', 'TaskRef', 'SyncTaskRef', 'Task.item', 'Task.enqueue', 'App.task', 'Worker']) {
      expect(count(where), where).toBeGreaterThan(0);
    }
    const rounded = cases.filter((c) => c.got.startsWith('ok:')).map((c) => `${c.where} ${c.field}`);
    expect(rounded).toEqual(expect.arrayContaining(['Context timeout', 'SyncContext timeout', 'Context duration', 'SyncContext duration', 'Task.item retry.delay', 'Task.item deadlines.run']));
    expect(cases).toHaveLength(370); // 364, and the worker's arm_delay since S5b
  });
});
