// Bounded connection use (E12; Python round 12, item 16). The README's bound for a worker whose
// handlers run no transactional step and enqueue nothing: one pool of pool_size connections (default
// min(concurrency, 4) + 1), the renewal connection and the listener. Every connection of the worker
// carries the DSN's application_name, so pg_stat_activity counts them, sampled while it's saturated.

import { expect, test } from '../../fixtures/index.ts';
import { uniqueApplicationName } from '../../support/sessions.ts';
import { enqueue, sleep, taskState } from './support.ts';

test.describe('python sdk: connections', () => {
  test('a worker under load stays within the README\'s bound: its pool, the renewal connection and the listener', { timeout: 120_000 }, async ({ db, python }) => {
    const application = uniqueApplicationName('py-bound');
    const url = new URL(db.url);
    url.searchParams.set('application_name', application);
    const concurrency = 8;
    const bound = Math.min(concurrency, 4) + 1 + 1 + 1;
    await python.worker(['--queues', 'slots', '--concurrency', String(concurrency), '--lease', '3', '--poll', '0.1'], { env: { RIPRESA_DSN: url.toString() } });
    const ids: string[] = [];
    for (let i = 0; i < 64; i += 1) ids.push(await enqueue(db, 'slots', 'hold', { name: `B${i}`, secs: 0.3 }));
    let most = 0;
    const count = "select count(*)::int as n from pg_stat_activity where datname = current_database() and application_name = $1";
    const done = async (): Promise<boolean> => (await Promise.all(ids.map((id) => taskState(db, id)))).every((state) => state === 'succeeded');
    const deadline = Date.now() + 60_000;
    while (Date.now() < deadline) {
      most = Math.max(most, (await db.one<{ n: number }>(count, [application])).n);
      if (await done()) break;
      await sleep(50);
    }
    expect(await done()).toBe(true);
    console.log(`at most ${most} connections, bound ${bound}`);
    expect(most).toBeGreaterThanOrEqual(3); // the pool, the renewal connection and the listener at least
    expect(most).toBeLessThanOrEqual(bound);
  });
});
