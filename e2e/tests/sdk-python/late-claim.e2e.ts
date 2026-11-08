// A claim whose reply comes late. The engine commits worker A's claim while a silent network (a
// blackhole) holds the reply; A's lease expires, worker B takes the task over and finishes it, and
// only then does the network heal and A get its reply. A must not run the handler, async or sync:
// right before the handler's first line it checks that at least half of the lease is left,
// measured from before the claim was sent, and drops the task otherwise.

import { expect, test } from '../../fixtures/index.ts';
import { expectBlocked } from '../../support/sessions.ts';
import { waitUntil } from '../../support/wait.ts';
import { RETRY_AT_ONCE, attempts, enqueue, sleep, taskEffects, taskRow, taskState } from './support.ts';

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
      expect(await taskRow(db, id)).toMatchObject({ state: 'succeeded', result: 2, failures: 0, losses: 1 });
      expect(a.running).toBe(true);
    });
  }

  // PY-4 (conformance round 10, item 4; contract section 6, item 5), in the shape of conformance's
  // fencing/late-claim-reply-dropped: worker A's claim commits while the network holds its reply,
  // and the reply reaches A more than half its 20 s lease after the claim was sent, before two
  // thirds (where the local deadline's abort would end the attempt instead): the half-lease check
  // drops it unrun. A must not release it: its lease runs out and the task is recovered. At b71d854
  // A released it at once ("released, its lease still held") and ran it again: attempts released,
  // succeeded.
  test('a claim reply that arrives with less than half the lease left is dropped unrun and not released: its lease runs out, then the task is recovered (PY-4)', { timeout: 120_000 }, async ({ db, fx, network, python, sessions }) => {
    const LEASE_S = 20;
    const proxy = await network.proxy({ name: 'worker-a' });
    const url = new URL(proxy.url);
    url.searchParams.set('application_name', 'worker-a');
    const a = await python.worker(['--queues', 'late', '--lease', String(LEASE_S), '--concurrency', '1', '--poll', '0.1'], { name: 'worker-a', env: { RIPRESA_DSN: url.toString() } });
    const id = await enqueue(db, 'late', 'once', {}, { ...RETRY_AT_ONCE, delay_ms: 1_000 });
    const holder = await sessions.holding('holder', 'insert into ripresa.leases (task_id, expires_at) values ($1, clock_timestamp())', [id]);
    // The claim that took the task: it waits for the holder's lease row (the claims before the task
    // was due don't, and end at once).
    const claim = await waitUntil(
      async () =>
        (
          await db.query<{ pid: number }>(
            "select pid from pg_stat_activity where application_name = 'worker-a' and query like '%ripresa_v1.claim(%' and state = 'active' and $1::int = any(pg_blocking_pids(pid))",
            [holder.pid],
          )
        )[0],
      "worker A's claim, waiting for the holder's lease row",
      { timeoutMs: 10_000, intervalMs: 10 },
    );
    const sent = Date.now(); // the claim was sent before this
    await expectBlocked(db, claim.pid, { by: holder, on: 'transactionid' }, "worker A's claim");
    proxy.blackhole();
    await holder.rollback();
    await expect.poll(async () => Number((await taskRow(db, id)).epoch), { timeout: 5_000 }).toBe(1);

    // The reply arrives 0.55 of the lease after the claim was sent, at the earliest.
    await sleep(Math.max(0, sent + LEASE_S * 550 - Date.now()));
    proxy.pass();
    await a.waitForLine(new RegExp(`task ${id}: attempt 1 abandoned after losing its lease: .*less than half: dropped without running it`), { timeoutMs: 15_000 });

    // Not released: a second on, the lease still holds and the task is still attempt 1's. A released
    // task would have been claimed again at once by A, which polls every 100 ms and has a free slot.
    await sleep(1_000);
    const held = await db.one<{ held: boolean }>('select exists (select 1 from ripresa.leases where task_id = $1 and expires_at > clock_timestamp()) as held', [id]);
    expect(held.held, a.output()).toBe(true);
    expect(await taskRow(db, id)).toMatchObject({ state: 'running', epoch: '1' });
    expect((await attempts(db, id)).map((x) => x.outcome)).not.toContain('released');

    // The lease runs out in the database and the task is recovered: attempt 1 lost, attempt 2 runs it.
    await expect.poll(() => taskState(db, id), { timeout: 60_000 }).toBe('succeeded');
    expect((await attempts(db, id)).map((x) => x.outcome)).toEqual(['lost', 'succeeded']);
    expect(await taskRow(db, id)).toMatchObject({ state: 'succeeded', result: 2, epoch: '2' });
    const effects = await taskEffects(fx, id);
    expect(effects.map((e) => `${e.phase}@${e.attempt}/${e.pid}`)).toEqual([`start@2/${a.pid}`]);
    expect(a.output()).not.toMatch(/released/);
    expect(a.running).toBe(true);
  });
});
