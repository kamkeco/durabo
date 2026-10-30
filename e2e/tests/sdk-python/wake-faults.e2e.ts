// Wake-ups (E07): the Python worker's listener when things fail, docs/design/wake-arming.md section 7,
// steps 6 to 8, against the real engine with real worker processes (python review 9). The keys each
// listener holds are read from pg_locks (wake-support.ts).

import type { TestDb } from '../../fixtures/index.ts';
import { expect, test } from '../../fixtures/index.ts';
import type { ManagedProcess } from '../../support/processes.ts';
import { enqueue, waitForEffect } from './support.ts';
import { awaitsOf, holds, listenerPid, onShards } from './wake-support.ts';

/** `ping_listener` answers without notifying: no listener ever hears its ping. */
async function silencePings(db: TestDb): Promise<void> {
  await db.query('alter function ripresa_v1.ping_listener(text) rename to ping_listener_real');
  await db.query(
    `create function ripresa_v1.ping_listener(p_channel text) returns table (channel text, queue_usage double precision)
     language sql as $$ select p_channel, 0::double precision $$`,
  );
}

/**
 * A `wake_awaits` task of `secs` on `queue`, run by `worker` with another slot free, so its claim
 * loop runs beside it: none of its awaits returns half a second late, and the process uses under
 * 0.1 core meanwhile (at the pin of review 9, a loop that never yielded used 0.71).
 */
async function awaitsStayPrompt(db: TestDb, fx: Parameters<typeof waitForEffect>[0], queue: string, secs: number): Promise<void> {
  const id = await enqueue(db, queue, 'wake_awaits', { secs });
  const { late_ms: late, cores } = awaitsOf(await waitForEffect(fx, id, 'awaits', { timeoutMs: 40_000 }));
  console.log(`wake_awaits over ${secs} s: ${late.length} awaits, the latest ${Math.max(...late)} ms late; the worker used ${cores} cores`);
  expect(late.length).toBeGreaterThan(0);
  expect(Math.max(...late)).toBeLessThan(500);
  expect(cores).toBeLessThan(0.1);
}

/** A stop request is honoured within a second: the worker says it is stopping, then exits. */
async function stopsPromptly(worker: ManagedProcess): Promise<void> {
  const mark = worker.cursor;
  const asked = Date.now();
  worker.signal('SIGTERM');
  const stopping = await worker.waitForLine(/ripresa\.worker: stopping: no more claims/, { after: mark, timeoutMs: 20_000 });
  expect(stopping.at - asked).toBeLessThan(1_000);
  expect((await worker.waitForExit({ timeoutMs: 15_000 })).code).toBe(0);
}

test.describe('python sdk: wake-ups when the listener fails', () => {
  // Review 9, L3: a handover owed with no listener session put a due in the past into the claim
  // loop's wait, which then returned at once, forever: the loop never yielded between polls.
  test('the poll-only fallback with a handover owed: the claim loop waits instead of spinning, so a handler\'s awaits and a stop are prompt, at under 0.1 core', { timeout: 120_000 }, async ({ db, fx, python }) => {
    const [q] = await onShards(db, 1);
    await silencePings(db);
    // Three fresh sessions lose their first ping (10 s each), each after it armed the shard: the
    // last loss owes a handover that no session will pay.
    const worker = await python.worker(['--queues', q!.queue, '--poll', '5', '--lease', '10', '--concurrency', '2']);
    await worker.waitForLine(/wake-ups are off, and the worker only polls/, { timeoutMs: 60_000 });
    await awaitsStayPrompt(db, fx, q!.queue, 3);
    await stopsPromptly(worker);
  });

  test('a lost listener whose reconnects keep failing (refused) with a handover owed: the claim loop waits instead of spinning, at under 0.1 core', { timeout: 90_000 }, async ({ db, fx, network, python }) => {
    const [q] = await onShards(db, 1);
    const proxy = await network.proxy({ name: 'listener' });
    const worker = await python.worker(['--queues', q!.queue, '--poll', '2', '--lease', '10', '--concurrency', '2', '--listener-dsn', proxy.url]);
    await holds(db, await listenerPid(worker), `arm ${q!.shard}`, 'the worker');
    const mark = worker.cursor;
    // Every connection through the proxy is reset, the listener's and each new one: the listener
    // is lost while it holds the arm, so it owes a handover, and each reconnect fails.
    proxy.reset();
    try {
      await worker.waitForLine(/the listener is lost/, { after: mark, timeoutMs: 20_000 });
      await worker.waitForLine(/the listener couldn't connect/, { after: mark, timeoutMs: 20_000 });
      await awaitsStayPrompt(db, fx, q!.queue, 4);
      expect(worker.lines.filter((l) => l.seq >= mark && /listening for wake-ups/.test(l.text))).toEqual([]);
      await stopsPromptly(worker);
    } finally {
      proxy.pass();
    }
  });
});
