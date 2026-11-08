// E07, Done-when 2: a listener blackholed one way (research/pgtask/p6_latency.py's `silent` case)
// gets its wake-up latency back within two health-check intervals. The listener connection goes
// through a proxy whose open connections then hold whatever PostgreSQL sends back (one-way, from
// the target): the listener's commands still reach the server, but no answer and no notification
// comes back, and the proxy's kernel still answers TCP keepalives, so only the health ping
// (ping_listener from the pool, heard on the listener) can notice. New connections pass, as after a
// NAT or load balancer forgets one flow. Measured in real time: the SDK's health timers are
// monotonic clocks in the worker process, which the database's test clock doesn't drive.

import { expect, test } from '../../fixtures/index.ts';
import { enqueue, sleep, taskRow } from './support.ts';
import { holds, IDLE, listenerPid, onShards, wokenIn } from './wake-support.ts';

/** The listener's health-check interval and ping timeout (sdk/python/src/ripresa/_listener.py:59-60). */
const PING_INTERVAL_MS = 10_000;
/** What a recovery may add to two intervals: the health loop's wake-up, a fresh session, ending the old backend. */
const SLACK_MS = 5_000;

test.describe('python sdk: a silent listener', () => {
  test('a listener blackholed one way (silent) is lost by its health ping, and wake-ups are back within two health-check intervals', { timeout: 120_000 }, async ({ db, fx, network, python }) => {
    const [q] = await onShards(db, 1);
    const proxy = await network.proxy({ name: 'listener' });
    const worker = await python.worker(['--queues', q!.queue, ...IDLE, '--listener-dsn', proxy.url]);
    const old = await listenerPid(worker);
    await holds(db, old, `arm ${q!.shard}`, 'the worker');
    const before = await enqueue(db, q!.queue, 'wake_job', {});
    expect(await wokenIn(db, fx, before)).toBeLessThan(2_000);
    // The listener idle again before the silence: the task finished and its arm taken back. A call
    // of its own in flight (wake_arm) would time out first (5 s) and lose the session before the
    // health ping has a chance to.
    await expect.poll(async () => (await taskRow(db, before)).state, { timeout: 20_000 }).toBe('succeeded');
    await holds(db, old, `arm ${q!.shard}`, 'the worker, after its task');
    await sleep(1_000);

    const mark = worker.cursor;
    const silenced = Date.now();
    proxy.blackhole('from-target', { openOnly: true });
    // The health check must notice: if it never does, this wait fails (the poll is 30 s).
    const lost = await worker.waitForLine(/the listener is lost/, { after: mark, timeoutMs: 2 * PING_INTERVAL_MS + 3 * SLACK_MS });
    const fresh = await listenerPid(worker, mark);
    expect(fresh).not.toBe(old);
    await holds(db, fresh, `arm ${q!.shard}`, "the worker's fresh listener");
    const recovered = Date.now();
    const after = await enqueue(db, q!.queue, 'wake_job', {});
    const latency = await wokenIn(db, fx, after);
    console.log(
      `silent listener: lost ${lost.at - silenced} ms after the blackhole (${lost.text.trim()}); ` +
        `a fresh listener holds the arm ${recovered - silenced} ms after it; the next task woken in ${latency} ms`,
    );
    expect(lost.text).toMatch(/health ping/);
    expect(lost.at - silenced).toBeLessThanOrEqual(2 * PING_INTERVAL_MS + SLACK_MS);
    expect(recovered - silenced).toBeLessThanOrEqual(2 * PING_INTERVAL_MS + SLACK_MS);
    expect(latency).toBeLessThan(2_000);
  });
});
