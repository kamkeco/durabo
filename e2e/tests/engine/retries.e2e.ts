// Retries run on the database clock: every wait here is virtual time (ripresa.fake_now).

import { expect, test } from '../../fixtures/index.ts';
import { BOOM, Engine, WORKER_A } from './helpers.ts';

test.describe('retries', () => {
  test('a fixed backoff waits on the database clock, until max_attempts', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {}, { max_attempts: 3, retry: { kind: 'fixed', delay_ms: 5000 } });

    for (let attempt = 1; attempt <= 2; attempt++) {
      const c = await e.claimOne();
      expect(c).toMatchObject({ epoch: String(attempt), failures: attempt - 1, max_attempts: 3 });
      const failed = await e.fail(c);
      expect(failed.status).toBe('retry_scheduled');
      expect(failed.retry_at?.getTime()).toBe(e.now.getTime() + 5000);
      expect(await e.task(id)).toMatchObject({ state: 'scheduled', failures: attempt, error: BOOM });

      await e.advance(4999);
      await e.tick();
      expect(await e.claim()).toHaveLength(0);
      await e.advance(1);
      expect((await e.tick()).report.promote).toMatchObject({ promoted: 1 });
    }
    const last = await e.claimOne();
    expect(await e.fail(last)).toEqual({ status: 'failed', retry_at: null });
    const task = await e.task(id);
    expect(task).toMatchObject({ state: 'failed', failures: 3, epoch: '3', error: BOOM });
    expect(task.finished_at?.getTime()).toBe(e.now.getTime());
    expect((await e.attempts(id)).map((a) => a.outcome)).toEqual(['failed', 'failed', 'failed']);
  });

  test('exponential backoff multiplies by factor up to max_ms', async ({ db }) => {
    const e = await Engine.open(db);
    await e.enqueue('q', 'job', {}, {
      max_attempts: 6,
      retry: { kind: 'exponential', base_ms: 1000, factor: 2, max_ms: 3000, jitter: 0 },
    });
    const delays: number[] = [];
    for (let attempt = 1; attempt <= 5; attempt++) {
      const c = await e.claimOne();
      const failed = await e.fail(c);
      expect(failed.status).toBe('retry_scheduled');
      const delay = (failed.retry_at as Date).getTime() - e.now.getTime();
      delays.push(delay);
      await e.advance(delay);
      await e.tick();
    }
    expect(delays).toEqual([1000, 2000, 3000, 3000, 3000]);
    expect((await e.fail(await e.claimOne())).status).toBe('failed');
  });

  test('jitter shortens a delay by at most its fraction', async ({ db }) => {
    const e = await Engine.open(db);
    for (let i = 0; i < 20; i++) {
      await e.enqueue('q', 'job', i, { retry: { kind: 'exponential', base_ms: 10_000, jitter: 0.5 } });
    }
    const claimed = await e.claim('q', { limit: 20 });
    expect(claimed).toHaveLength(20);
    for (const c of claimed) {
      const failed = await e.fail(c);
      const delay = (failed.retry_at as Date).getTime() - e.now.getTime();
      expect(delay).toBeGreaterThan(4999);
      expect(delay).toBeLessThanOrEqual(10_000);
    }
  });

  test('every jitter the policy accepts, however small, works through claim, fail and tick', async ({ db }) => {
    const e = await Engine.open(db);
    // Written as JSON text, so each decimal reaches the engine exactly: 1e-1000 is no double, and
    // 1e-323 is a subnormal one whose product with random() underflows a double.
    const jitters = ['1e-1000', '1e-400', '1e-323', '5e-324', '2.2250738585072014e-308', '1e-7', '0.999999999999999999999999', '1'];
    for (const jitter of jitters) {
      for (let i = 0; i < 10; i++) {
        await e.query('select ripresa_v1.enqueue($1, $2, $3, $4)', [
          'q',
          'job',
          JSON.stringify(jitter),
          `{"max_attempts": 3, "retry": {"kind": "exponential", "base_ms": 1000, "jitter": ${jitter}}}`,
        ]);
      }
    }
    const tasks = jitters.length * 10;
    const claimed = await e.claim('q', { limit: 1000, leaseMs: 1000 });
    expect(claimed).toHaveLength(tasks);
    let readyAtOnce = 0;
    for (const c of claimed) {
      const jitter = Number(c.payload);
      const failed = await e.fail(c);
      const delay = (failed.retry_at as Date).getTime() - e.now.getTime();
      expect({ jitter: c.payload, status: failed.status }).toEqual({ jitter: c.payload, status: 'retry_scheduled' });
      // Less a random fraction of up to `jitter`, rounded down to a whole millisecond.
      expect(delay).toBeGreaterThanOrEqual(Math.floor(1000 * (1 - jitter)) - 1);
      expect(delay).toBeLessThanOrEqual(1000);
      // A jitter near 1 can round the delay down to 0 ms, which makes the task ready at once.
      const { state } = await e.task(c.task_id);
      expect({ delay, state }).toEqual({ delay, state: delay === 0 ? 'ready' : 'scheduled' });
      if (delay === 0) readyAtOnce++;
    }

    // The second failure is a lost lease, which tick reaps through the same policy. Tick promotes
    // every retry that wasn't ready at once.
    await e.advance(1000);
    expect((await e.tick()).report.promote).toMatchObject({ promoted: tasks - readyAtOnce, quarantined: 0, errors: 0 });
    expect(await e.claim('q', { limit: 1000, leaseMs: 1000 })).toHaveLength(tasks);
    await e.advance(1000);
    expect((await e.tick()).report.running).toMatchObject({ reaped: tasks, quarantined: 0, errors: 0 });
    const states = await e.query<{ state: string; failures: number; n: string }>(
      'select state, failures, count(*) as n from ripresa.tasks group by state, failures',
    );
    expect(states.every((s) => s.failures === 2 && ['scheduled', 'ready'].includes(s.state))).toBe(true);
  });

  test('a non-retryable error fails at once, and kind none never retries', async ({ db }) => {
    const e = await Engine.open(db);
    const fatal = await e.enqueue('q', 'job', 'fatal', { max_attempts: 10 });
    const none = await e.enqueue('q', 'job', 'none', { max_attempts: 10, retry: { kind: 'none' } });
    const byId = new Map((await e.claim('q', { limit: 2 })).map((c) => [c.task_id, c]));

    expect(await e.fail(byId.get(fatal)!, { type: 'Fatal', message: 'bad input', detail: [1] }, false)).toEqual({
      status: 'failed',
      retry_at: null,
    });
    expect(await e.fail(byId.get(none)!)).toEqual({ status: 'failed', retry_at: null });
    expect(await e.task(fatal)).toMatchObject({ state: 'failed', failures: 1, error: { type: 'Fatal', detail: [1] } });
    expect(await e.task(none)).toMatchObject({ state: 'failed', failures: 1 });
  });

  test('a lost lease counts as a failure, up to max_attempts', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {}, { max_attempts: 2, retry: { kind: 'fixed', delay_ms: 0 } });

    await e.claimOne('q', { leaseMs: 1000 });
    await e.advance(1000);
    expect((await e.tick()).report.running).toMatchObject({ reaped: 1 });
    expect(await e.task(id)).toMatchObject({ state: 'ready', failures: 1, error: { type: 'lease_expired' } });

    await e.claimOne('q', { leaseMs: 1000 });
    await e.advance(1000);
    await e.tick();
    expect(await e.task(id)).toMatchObject({ state: 'failed', failures: 2, epoch: '2' });
    expect(await e.attempts(id)).toEqual([
      { epoch: '1', outcome: 'lost', worker_id: WORKER_A },
      { epoch: '2', outcome: 'lost', worker_id: WORKER_A },
    ]);
  });

  test('release and sleep use up no attempts', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {}, { max_attempts: 1 });

    expect(await e.release(await e.claimOne())).toBe('ok');
    expect(await e.task(id)).toMatchObject({ state: 'ready', failures: 0 });

    const second = await e.claimOne();
    expect(await e.sleep(second, 0, 'nap', { delayMs: 1000 })).toMatchObject({ status: 'suspended' });
    expect(await e.task(id)).toMatchObject({ state: 'scheduled', failures: 0 });
    await e.advance(1000);
    await e.tick();

    const third = await e.claimOne();
    expect(third).toMatchObject({ epoch: '3', failures: 0, max_attempts: 1 });
    expect(await e.complete(third, 'done')).toBe('ok');
    expect((await e.attempts(id)).map((a) => a.outcome)).toEqual(['released', 'suspended', 'succeeded']);
  });

  test('the retry policy and max_attempts are snapshotted at enqueue', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { default_max_attempts: 2, default_retry: { kind: 'fixed', delay_ms: 100 } });
    const id = await e.enqueue('q', 'job', {});
    await e.putQueue('q', { default_max_attempts: 9, default_retry: { kind: 'none' } });
    const failed = await e.fail(await e.claimOne());
    expect(failed).toEqual({ status: 'retry_scheduled', retry_at: new Date(e.now.getTime() + 100) });
    await e.advance(100);
    await e.tick();
    expect(await e.fail(await e.claimOne())).toMatchObject({ status: 'failed' });
    expect(await e.task(id)).toMatchObject({ max_attempts: 2, failures: 2 });
  });
});
