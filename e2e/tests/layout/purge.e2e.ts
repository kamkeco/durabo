// purge over the history layout (E17, L2, the build's item 2: 435_purge.sql, 500_waits.sql): purge
// deletes a finished task from its bucket's partition or the overflow table with its history in
// every place (its twins, and what the move left pending in the live tables), and E06's keep rule
// and the delete guard read children and parents over both places.

import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';
import { buckets, history, place, running } from './helpers.ts';

const DAY = 86_400_000;

async function purge(e: Engine, ids: string[]): Promise<{ task_id: string; status: string }[]> {
  return e.query('select * from ripresa_v1.purge($1::uuid[], $2)', [ids, 'a data subject asked']);
}

test.describe('purge over both places', () => {
  test('purge deletes a task from its bucket with its finished history and the history its move left pending, and its side rows', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', { retention_ms: DAY });
    // 600 checkpoints: the move takes 500 rows, the rest stays pending in the live tables.
    const { id, lease } = await running(e, 600);
    expect(await e.complete(lease, { ok: 1 })).toBe('ok');
    expect(await place(e, id)).toEqual({ place: 'bucket', state: 'succeeded', pending: true });
    const before = await history(e, id);
    expect(before.checkpoints?.live).toBeGreaterThan(0);
    expect(before.checkpoints?.finished).toBeGreaterThan(0);
    expect(await e.query('select 1 from ripresa.history_moves where task_id = $1', [id])).toHaveLength(1);
    // And one in the overflow table: no bucket holds its expiry.
    await e.query("update ripresa.history_buckets set state = 'closing' where state = 'open'");
    const over = await running(e, 2);
    expect(await e.complete(over.lease, { ok: 2 })).toBe('ok');
    expect((await place(e, over.id)).place).toBe('overflow');

    expect(await purge(e, [id, over.id])).toEqual([id, over.id].sort().map((t) => ({ task_id: t, status: 'purged' })));
    for (const t of [id, over.id]) {
      expect(await place(e, t)).toEqual({ place: 'gone', state: null, pending: false });
      expect(Object.values(await history(e, t)).every((h) => h.live === 0 && h.finished === 0)).toBe(true);
      for (const side of ['history_moves', 'retention_due', 'retention_deferred', 'final_parents']) {
        expect({ side, rows: await e.query(`select 1 from ripresa.${side} where task_id = $1`, [t]) }).toEqual({ side, rows: [] });
      }
    }
  });

  test("the keep rule and the delete guard see a finished task's finished children and finished parent", async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', { retention_ms: DAY });
    const parent = await e.enqueue('q', 'job', {});
    const lease = await e.claimOne();
    const child = (await e.one<{ child_id: string }>("select child_id from ripresa_v1.spawn($1, $2, $3, 0, 'c', 'job', '{}', '{}')", [lease.task_id, lease.epoch, lease.lease_token])).child_id;
    expect(await e.complete(await e.claimOne())).toBe('ok');
    expect(await e.complete(lease, { ok: 1 })).toBe('ok');
    expect((await place(e, parent)).place).toBe('bucket');
    expect((await place(e, child)).place).toBe('bucket');

    // Its cascade pending (it spawned), the parent is kept; the cascade, which finds it by its
    // side row (530_wait_jobs.sql, final_parents), clears its flag on the finished row.
    expect(await purge(e, [parent])).toEqual([{ task_id: parent, status: 'kept' }]);
    expect((await e.tick(60_000)).report.cascade).toMatchObject({ parents_done: 1 });
    expect(await e.query('select cascade_pending from ripresa.finished where id = $1', [parent])).toEqual([{ cascade_pending: false }]);
    expect(await e.query('select 1 from ripresa.final_parents where task_id = $1', [parent])).toEqual([]);
    // It has a child, finished: kept, by purge and by a delete that doesn't ask first.
    expect(await purge(e, [parent])).toEqual([{ task_id: parent, status: 'kept' }]);
    await e.query('delete from ripresa.finished where id = $1', [parent]);
    expect((await place(e, parent)).place).toBe('bucket');
    // The child's parent is final: nothing waits for it, so it goes, and then its parent.
    expect(await purge(e, [child])).toEqual([{ task_id: child, status: 'purged' }]);
    expect(await purge(e, [parent])).toEqual([{ task_id: parent, status: 'purged' }]);
  });
});
