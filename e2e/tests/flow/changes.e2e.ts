// Limit changes (E09, contract: "Flow control (E09)"; invariant I7): put_queue raising, lowering
// or removing a limit while workers claim, free and get reaped. put_queue never touches holder rows
// or tasks, so no worker call waits for it; what a removal leaves, tick's flow job sweeps.

import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';
import { enqueueKeyed, i7Violations, lease, states } from './helpers.ts';

import type { TestDb } from '../../fixtures/index.ts';

/** A put_queue that sets `options` in a transaction left open, as an operator's slow change would. */
async function heldPutQueue(db: TestDb, options: Record<string, unknown>, queue = 'q'): Promise<{ commit: () => Promise<void> }> {
  const admin = await Engine.open(db);
  await admin.client.query('begin');
  await admin.putQueue(queue, options);
  return { commit: async () => void (await admin.client.query('commit')) };
}

/** Rows of every flow table that belong to limit `keyId`. */
async function limitRows(e: Engine, keyId: number): Promise<{ free: number; held: number; owed: number; removed: number }> {
  return e.one(`
    select (select count(*)::int from ripresa.flow_free where key_id = $1) as free,
           (select count(*)::int from ripresa.flow_slots where key_id = $1) as held,
           (select count(*)::int from ripresa.flow_owed where key_id = $1) as owed,
           (select count(*)::int from ripresa.flow_removed where key_id = $1) as removed`, [keyId]);
}

async function keyId(e: Engine, key: string | null, queue = 'q'): Promise<number> {
  const rows = await e.query<{ id: string }>('select id from ripresa.flow_keys where queue = $1 and key is not distinct from $2', [queue, key]);
  if (rows[0] === undefined) throw new Error(`no limit for ${queue}/${key}`);
  return Number(rows[0].id);
}

test.describe('limit changes', () => {
  test('a claim of a woken task that kept its slot waits for no put_queue removing its limit', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { max_running_per_key: 1, keep_slots_per_key: true });
    const [id] = await enqueueKeyed(e, 1, 'k');
    const c = await e.claimOne('q');
    // A sleep that is over at once: the task is ready again and keeps its slot.
    expect((await e.sleep(lease(c), 0, 'nap', { delayMs: 0 })).status).toBe('suspended');
    expect(await states(e, [id as string])).toEqual(['ready']);
    const k = await keyId(e, 'k');
    const removal = await heldPutQueue(db, { max_running_per_key: null });
    await e.query("set lock_timeout = '500ms'");
    const [again] = await e.claim('q', { limit: 1 });
    expect(again?.task_id).toBe(id);
    await removal.commit();
    // Its slot is a row of a limit that no longer exists, owned by the running attempt, whose end
    // deletes it.
    expect(await limitRows(e, k)).toEqual({ free: 0, held: 1, owed: 0, removed: 1 });
    expect(await e.complete(lease(again as never))).toBe('ok');
    await e.tick();
    expect(await limitRows(e, k)).toEqual({ free: 0, held: 0, owed: 0, removed: 0 });
    expect(await i7Violations(e.client)).toEqual({});
  });

  test('a claim drops the slot its task kept of a limit removed since, instead of keeping it', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { max_running_per_key: 1, keep_slots_per_key: true });
    const [id] = await enqueueKeyed(e, 1, 'k');
    const c = await e.claimOne('q');
    expect((await e.sleep(lease(c), 0, 'nap', { delayMs: 0 })).status).toBe('suspended');
    const k = await keyId(e, 'k');
    await e.putQueue('q', { max_running_per_key: null });
    expect(await limitRows(e, k)).toEqual({ free: 0, held: 1, owed: 0, removed: 1 });
    const [again] = await e.claim('q', { limit: 1 });
    expect(again?.task_id).toBe(id);
    expect(await e.query('select key_id from ripresa.flow_slots where task_id = $1', [id])).toEqual([]);
    await e.tick();
    expect(await limitRows(e, k)).toEqual({ free: 0, held: 0, owed: 0, removed: 0 });
  });

  test("tick's reaper waits for no put_queue removing the limit of the holders it reaps", async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { max_running_per_key: 2 });
    const ids = await enqueueKeyed(e, 2, 'k');
    expect(await e.claim('q', { limit: 2, leaseMs: 10_000 })).toHaveLength(2);
    await e.advance(11_000);
    const removal = await heldPutQueue(db, { max_running_per_key: null });
    await e.query("set lock_timeout = '500ms'");
    const { report } = await e.tick();
    // Both expired attempts were reaped in this tick, none set aside as locked.
    expect(report.running).toMatchObject({ processed: 2, locked: 0 });
    expect(await states(e, ids)).not.toContain('running');
    expect(await e.query('select 1 from ripresa.flow_slots where task_id = any ($1)', [ids])).toEqual([]);
    await removal.commit();
    await e.tick();
    expect(await e.query('select count(*)::int as n from ripresa.flow_free')).toEqual([{ n: 0 }]);
    expect(await e.query('select count(*)::int as n from ripresa.flow_removed')).toEqual([{ n: 0 }]);
  });

  test('complete waits for no put_queue removing its limit, and the flow job sweeps the token the free returned', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { max_running_per_key: 2 });
    await enqueueKeyed(e, 2, 'k');
    const [first, second] = await e.claim('q', { limit: 2 });
    const k = await keyId(e, 'k');
    const removal = await heldPutQueue(db, { max_running_per_key: null });
    await e.query("set lock_timeout = '500ms'");
    expect(await e.complete(lease(first as never))).toBe('ok');
    await removal.commit();
    // The free still saw the limit, so its slot came back as a token after the removal had deleted
    // the limit's tokens; the other holder is its running task's.
    expect(await limitRows(e, k)).toEqual({ free: 1, held: 1, owed: 0, removed: 1 });
    expect((await e.tick()).report.flow).toMatchObject({ swept: 1 });
    expect(await limitRows(e, k)).toEqual({ free: 0, held: 1, owed: 0, removed: 1 });
    expect(await e.complete(lease(second as never))).toBe('ok');
    await e.tick();
    expect(await limitRows(e, k)).toEqual({ free: 0, held: 0, owed: 0, removed: 0 });
    expect(await i7Violations(e.client)).toEqual({});
  });
});
