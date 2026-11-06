// No silent failure (E12; Python round 12, item 14): with no logging configured at all, a retry, a
// quarantine, a lost lease and a reconnection each reach stderr at its level through Python's
// last-resort handler, which shows WARNING and above. worker.py's --default-logging configures
// nothing, and only gives the last resort's format the level and the logger.

import { expect, test } from '../../fixtures/index.ts';
import { enqueue, taskState, waitForEffect } from './support.ts';

test.describe('python sdk: no silent failure', () => {
  test('a retry, a quarantine, a lost lease and a reconnection are each logged with nothing configured, at its level', { timeout: 120_000 }, async ({ db, fx, network, python }) => {
    const proxy = await network.proxy({ name: 'worker' });
    const args = ['--queues', 'basic,slots', '--lease', '3', '--concurrency', '4', '--poll', '0.2', '--default-logging'];
    const worker = await python.spawn('worker.py', args, { name: 'worker', env: { RIPRESA_DSN: proxy.url } });

    // A retry: 'fails' raises RuntimeError, retried at once, twice in all.
    const retried = await enqueue(db, 'basic', 'fails', {}, { max_attempts: 2, retry: { kind: 'fixed', delay_ms: 0 } });
    // A quarantine: 'typed' takes a dataclass, and this payload misses one of its fields.
    const quarantined = await enqueue(db, 'basic', 'typed', { order_id: 'o-1' });
    await expect.poll(() => taskState(db, retried), { timeout: 30_000 }).toBe('failed');
    await expect.poll(() => taskState(db, quarantined), { timeout: 30_000 }).toBe('quarantined');

    // A lost lease: the worker's connections are reset while a task runs, and refused after, so
    // the lease isn't renewed and its local deadline gives the attempt up.
    const held = await enqueue(db, 'slots', 'hold', { name: 'L', secs: 30 });
    await waitForEffect(fx, held, 'L', { phase: 'start' });
    proxy.reset();
    await worker.waitForLine(`WARNING ripresa.worker: task ${held}: attempt 1 abandoned after losing its lease`, { timeoutMs: 20_000 });
    // A reconnection: once PostgreSQL answers again, the next lease's renewal connects again.
    proxy.pass();
    await enqueue(db, 'slots', 'hold', { name: 'N', secs: 5 });
    await worker.waitForLine(/WARNING ripresa\.worker: renewal connection re-established \(backend pid \d+\)/, { timeoutMs: 60_000 });

    const out = worker.output();
    expect(out).toMatch(new RegExp(`WARNING ripresa\\.worker: task ${retried} failed on attempt 1; retry at `));
    expect(out).toMatch(new RegExp(`ERROR ripresa\\.worker: task ${quarantined} quarantined: `));
    expect(out).toMatch(/WARNING ripresa\.worker: lease renewal failed \(attempt 1\): .+; reconnecting/);
    // Nothing below WARNING shows: nothing was configured.
    expect(out).not.toMatch(/\bINFO ripresa\./);
    await worker.kill();
  });
});
