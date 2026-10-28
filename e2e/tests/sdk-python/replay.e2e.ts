// Replay in the Python SDK, from the re-review: durable calls take their sequence numbers when they
// are made, in program order, not when their coroutines first run (asyncio.as_completed schedules
// them in any order, and the unchanged code was quarantined on replay).

import type { TestDb } from '../../fixtures/index.ts';
import { expect, test } from '../../fixtures/index.ts';
import { enqueue, fxSummary, taskRow, taskState } from './support.ts';

const WORKER = ['--queues', 'flow', '--lease', '5', '--concurrency', '2', '--poll', '0.1'];

interface CheckpointRow {
  readonly seq: number;
  readonly kind: string;
  readonly name: string;
  readonly value: unknown;
}

function checkpoints(db: TestDb, id: string): Promise<CheckpointRow[]> {
  return db.query<CheckpointRow>('select seq, kind, name, value from ripresa_v1.checkpoints($1) order by seq', [id]);
}

test.describe('python sdk: replay', () => {
  test('steps awaited through asyncio.as_completed keep the numbers of their calls across a replay', { timeout: 60_000 }, async ({ db, fx, python }) => {
    await python.worker(WORKER);
    const ids = await Promise.all([1, 2, 3].map(() => enqueue(db, 'flow', 'completed_any_order', { secs: 0.3 })));
    for (const id of ids) {
      await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
      expect(await taskRow(db, id)).toMatchObject({ result: [...'abcdefgh'], epoch: '2', failures: 0 });
      // Every step ran once, in epoch 1; epoch 2 replayed them after the sleep.
      expect(await fxSummary(fx, id)).toEqual(Object.fromEntries([...'abcdefgh'].map((n) => [`${n}/done@1`, 1])));
      const rows = await checkpoints(db, id);
      expect(rows.map((c) => `${c.seq} ${c.kind} ${c.name}`)).toEqual([
        '0 step fails',
        ...[...'abcdefgh'].map((n, i) => `${i + 1} step ${n}`),
        '9 sleep sleep',
      ]);
      for (const [i, n] of [...'abcdefgh'].entries()) expect(rows[i + 1]?.value).toEqual({ ok: n });
    }
  });
});
