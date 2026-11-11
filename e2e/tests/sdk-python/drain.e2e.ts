// Suspending calls drain (core contract, section 6 item 9; E06 rule 5): a sleep, a receive or a
// child wait never aborts the attempt's other work. It waits until every durable call made before it
// has settled and been recorded, and every durable call made after it waits for its answer:
// resolved, they go on in seq order; suspended, they never start. TypeScript's four cases
// (e2e/tests/sdk-typescript/drain.e2e.ts), and Python's own for a sync handler, whose step given up
// by its timeout runs on in a helper thread.

import type { TestDb } from '../../fixtures/index.ts';
import { expect, test } from '../../fixtures/index.ts';
import { attempts, enqueue, fxSummary, taskRow, taskState, waitForEffect } from './support.ts';

const PARENTS = ['--queues', 'waits', '--concurrency', '4', '--poll', '0.2'];

async function history(db: TestDb, task: string): Promise<string[]> {
  const rows = await db.query<{ seq: number; kind: string; name: string }>('select seq, kind, name from ripresa_test.checkpoints where task_id = $1 order by seq', [task]);
  return rows.map((c) => `${c.seq} ${c.kind} ${c.name}`);
}

async function send(db: TestDb, task: string, topic: string, value: unknown): Promise<string> {
  const row = await db.one<{ status: string }>('select status from ripresa_v1.send($1::jsonb, $2, $3::jsonb)', [JSON.stringify({ task_id: task }), topic, JSON.stringify(value)]);
  return row.status;
}

async function queued(db: TestDb, task: string, topic: string): Promise<number> {
  return (await db.one<{ n: number }>('select count(*)::int as n from ripresa_test.messages where task_id = $1 and topic = $2', [task, topic])).n;
}

test.describe('python sdk: suspending calls drain', () => {
  test("review 7's rv_concurrent: a 300 ms step beside a receive with a timeout of 0 succeeds in attempt 1, the step recorded once", { timeout: 60_000 }, async ({ db, fx, python }) => {
    const id = await enqueue(db, 'waits', 'rv_concurrent', {}, { max_attempts: 1 });
    await python.worker(PARENTS, { name: 'py-rv-concurrent' });
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toMatch(/^(succeeded|failed|quarantined)$/);
    const row = await taskRow(db, id);
    expect({ state: row.state, result: row.result, error: row.error }).toEqual({ state: 'succeeded', result: { s: 1, r: { outcome: 'timeout' } }, error: null });
    expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'succeeded' }]);
    expect(await history(db, id)).toEqual(['0 step slow', '1 receive none']);
    expect(await fxSummary(fx, id)).toEqual({ 'slow/start@1': 1, 'slow/done@1': 1 });
  });

  for (const task of ['sleep_beside', 'sleep_beside_sync']) {
    const how = task === 'sleep_beside' ? 'a step runs beside it' : 'a step its timeout gave up on still runs in its helper thread';
    test(`a sleep that suspends while ${how}: the step's function finishes first, and the replay doesn't run it again (${task})`, { timeout: 60_000 }, async ({ db, fx, python }) => {
      const id = await enqueue(db, 'waits', task, {}, { max_attempts: 1 });
      await python.worker(PARENTS, { name: 'py-sleep-beside' });
      await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toMatch(/^(succeeded|failed|quarantined)$/);
      expect((await taskRow(db, id)).result).toBe(task === 'sleep_beside' ? 1 : 'StepTimeout');
      expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'suspended' }, { epoch: 2, outcome: 'succeeded' }]);
      const rows = await db.query<{ seq: number; kind: string; value: unknown; created_at: Date }>(
        'select seq, kind, value, created_at from ripresa_test.checkpoints where task_id = $1 order by seq', [id]);
      expect(rows.map((c) => [c.seq, c.kind])).toEqual([[0, 'step'], [1, 'sleep']]);
      if (task === 'sleep_beside') expect(rows[0]?.value).toEqual({ ok: 1 });
      else expect(rows[0]?.value).toMatchObject({ error: { type: 'step_timeout' } });
      expect((rows[0] as { created_at: Date }).created_at.getTime()).toBeLessThanOrEqual((rows[1] as { created_at: Date }).created_at.getTime());
      // The function ran once, to its end, in the attempt that slept: not aborted by the sleep.
      expect(await fxSummary(fx, id)).toEqual({ 'slow/start@1': 1, 'slow/done@1': 1 });
    });
  }

  test('a step made while a receive that suspends is in flight: its function never runs in that attempt (it raises the suspension), and runs once after the replay', { timeout: 60_000 }, async ({ db, fx, python }) => {
    const id = await enqueue(db, 'waits', 'held_step', {});
    await python.worker(PARENTS, { name: 'py-held-step' });
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('waiting');
    // Held until the receive was answered, then refused with the suspension (not aborted before it).
    expect((await waitForEffect(fx, id, 'held', { attempt: 1 })).detail).toBe('Suspended');
    expect(await history(db, id)).toEqual([]);
    expect(await fxSummary(fx, id)).toEqual({ 'held/done@1': 1 });
    expect(await send(db, id, 'go', 'now')).toBe('delivered');
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
    expect((await taskRow(db, id)).result).toEqual({ r: 'now', s: 1 });
    expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'waiting' }, { epoch: 2, outcome: 'succeeded' }]);
    expect(await history(db, id)).toEqual(['0 receive go', '1 step after']);
    expect(await fxSummary(fx, id)).toEqual({ 'held/done@1': 1, 'after/done@2': 1 });
  });

  test('two concurrent receives run one after the other, in seq order: both at once when both messages are queued; the second never starts while the first waits', { timeout: 60_000 }, async ({ db, python }) => {
    const both = await enqueue(db, 'waits', 'two_receives', {}, { max_attempts: 1 });
    expect(await send(db, both, 'b', 'b1')).toBe('queued');
    expect(await send(db, both, 'a', 'a1')).toBe('queued');
    const second = await enqueue(db, 'waits', 'two_receives', {}, { max_attempts: 1 });
    expect(await send(db, second, 'b', 'b2')).toBe('queued');
    await python.worker(PARENTS, { name: 'py-two-receives' });

    await expect.poll(() => taskState(db, both), { timeout: 30_000 }).toMatch(/^(succeeded|failed|quarantined)$/);
    expect((await taskRow(db, both)).result).toEqual(['a1', 'b1']);
    expect(await attempts(db, both)).toEqual([{ epoch: 1, outcome: 'succeeded' }]);
    expect(await history(db, both)).toEqual(['0 receive a', '1 receive b']);

    await expect.poll(() => taskState(db, second), { timeout: 30_000 }).toBe('waiting');
    expect(await history(db, second)).toEqual([]);
    expect(await queued(db, second, 'b')).toBe(1);
    expect(await send(db, second, 'a', 'a2')).toBe('delivered');
    await expect.poll(() => taskState(db, second), { timeout: 30_000 }).toMatch(/^(succeeded|failed|quarantined)$/);
    expect((await taskRow(db, second)).result).toEqual(['a2', 'b2']);
    expect(await attempts(db, second)).toEqual([{ epoch: 1, outcome: 'waiting' }, { epoch: 2, outcome: 'succeeded' }]);
    expect(await history(db, second)).toEqual(['0 receive a', '1 receive b']);
    expect(await queued(db, second, 'b')).toBe(0);
  });
});
