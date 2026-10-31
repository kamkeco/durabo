// A claim whose reply comes late. The engine commits worker A's claim while a silent network (a
// blackhole) holds the reply; A's lease expires, worker B takes the task over and finishes it, and
// only then does the network heal and A get its reply. A must not run the handler, async or sync:
// right before the handler's first line it checks that at least half of the lease is left,
// measured from before the claim was sent, and drops the task otherwise.

import { expect, test } from '../../fixtures/index.ts';
import { expectBlocked } from '../../support/sessions.ts';
import { waitUntil } from '../../support/wait.ts';
import { RETRY_AT_ONCE, enqueue, taskEffects, taskRow, taskState } from './support.ts';

const ARGS = ['--queues', 'late', '--lease', '4', '--concurrency', '1', '--poll', '0.1'];

test.describe('python sdk: late claims', () => {
  for (const task of ['once', 'once_sync'] as const) {
    test(`a claim whose reply arrives after another worker took the task over runs nothing (${task})`, { timeout: 90_000 }, async ({ db, fx, network, python, sessions }) => {
      const proxy = await network.proxy({ name: 'worker-a' });
      const url = new URL(proxy.url);
      url.searchParams.set('application_name', 'worker-a');
      const a = await python.worker(ARGS, { name: 'worker-a', env: { RIPRESA_DSN: url.toString() } });

      // Due in a second, so that the lease row its claim inserts can be taken first.
      const id = await enqueue(db, 'late', task, {}, { ...RETRY_AT_ONCE, delay_ms: 1_000 });
      const holder = await sessions.holding('holder', 'insert into ripresa.leases (task_id, expires_at) values ($1, clock_timestamp())', [id]);
      const claim = await waitUntil(
        async () =>
          (
            await db.query<{ pid: number }>(
              "select pid from pg_stat_activity where application_name = 'worker-a' and query like '%ripresa_v1.claim(%' and state = 'active'",
            )
          )[0],
        "worker A's claim",
        { timeoutMs: 10_000, intervalMs: 10 },
      );
      // A's claim has taken the task and waits for the lease row: cut the network, then let it commit.
      await expectBlocked(db, claim.pid, { by: holder, on: 'transactionid' }, "worker A's claim");
      proxy.blackhole();
      await holder.rollback();
      await expect.poll(async () => Number((await taskRow(db, id)).epoch), { timeout: 5_000 }).toBe(1);
      expect(await taskState(db, id)).toBe('running');

      const b = await python.worker(ARGS, { name: 'worker-b' });
      await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
      proxy.pass();
      // A ends the attempt one of two ways, both before any user code: the half-lease check drops
      // the claim, or the local deadline's abort (or a renewal answering lost) gets there first,
      // before the handler's first line could run that check. What matters is the ledger below.
      await a.waitForLine(
        new RegExp(`task ${id}: attempt 1 abandoned after losing its lease: .*(dropped without running it|the lease is lost \\((deadline|lost)\\))`),
        { timeoutMs: 15_000 },
      );

      // No user code ran in A: the handler records `start` as its first line, and only B's is there.
      const effects = await taskEffects(fx, id);
      expect(effects.filter((e) => e.pid === a.pid)).toEqual([]);
      expect(effects.map((e) => `${e.phase}@${e.attempt}/${e.pid}`)).toEqual([`start@2/${b.pid}`]);
      expect(await taskRow(db, id)).toMatchObject({ state: 'succeeded', result: 2, failures: 1 });
      expect(a.running).toBe(true);
    });
  }
});
