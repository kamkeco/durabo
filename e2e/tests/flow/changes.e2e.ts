// Limit changes (E09, contract: "Flow control (E09)"; invariant I7): put_queue raising, lowering
// or removing a limit while workers claim, free and get reaped. put_queue never touches holder rows
// or tasks, so no worker call waits for it; what a removal leaves, tick's flow job sweeps.

import { expect, test } from '../../fixtures/index.ts';
import { Engine, pause } from '../engine/helpers.ts';
import { enqueueKeyed, i7Violations, keyUse, lease, states } from './helpers.ts';

import type { TestDb } from '../../fixtures/index.ts';

/**
 * A put_queue that sets `options` in a transaction left open, as an operator's slow change would: at
 * READ COMMITTED, the only level put_queue changes the per-key settings at.
 */
async function heldPutQueue(db: TestDb, options: Record<string, unknown>, queue = 'q'): Promise<{ commit: () => Promise<void> }> {
  const admin = await Engine.open(db);
  await admin.client.query('begin isolation level read committed');
  await admin.putQueue(queue, options);
  return { commit: async () => void (await admin.client.query('commit')) };
}

/** Rows of the slot tables that belong to limit `keyId`: tokens, holders and owed slots. */
async function limitRows(e: Engine, keyId: number): Promise<{ free: number; held: number; owed: number }> {
  return e.one(`
    select (select count(*)::int from ripresa.flow_free where key_id = $1) as free,
           (select count(*)::int from ripresa.flow_slots where key_id = $1) as held,
           (select count(*)::int from ripresa.flow_owed where key_id = $1) as owed`, [keyId]);
}

/** Whether limit `keyId` is still recorded as removed with rows left for the flow job. */
async function removed(e: Engine, keyId: number): Promise<boolean> {
  return (await e.query('select 1 from ripresa.flow_removed where key_id = $1', [keyId])).length > 0;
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
    expect(await limitRows(e, k)).toEqual({ free: 0, held: 1, owed: 0 });
    expect(await removed(e, k)).toBe(true);
    expect(await e.complete(lease(again as never))).toBe('ok');
    await e.tick();
    expect(await limitRows(e, k)).toEqual({ free: 0, held: 0, owed: 0 });
    expect(await removed(e, k)).toBe(false);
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
    expect(await limitRows(e, k)).toEqual({ free: 0, held: 1, owed: 0 });
    expect(await removed(e, k)).toBe(true);
    const [again] = await e.claim('q', { limit: 1 });
    expect(again?.task_id).toBe(id);
    expect(await e.query('select key_id from ripresa.flow_slots where task_id = $1', [id])).toEqual([]);
    await e.tick();
    expect(await limitRows(e, k)).toEqual({ free: 0, held: 0, owed: 0 });
    expect(await removed(e, k)).toBe(false);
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
    expect(await limitRows(e, k)).toEqual({ free: 1, held: 1, owed: 0 });
    expect(await removed(e, k)).toBe(true);
    expect((await e.tick()).report.flow).toMatchObject({ swept: 1 });
    expect(await limitRows(e, k)).toEqual({ free: 0, held: 1, owed: 0 });
    expect(await removed(e, k)).toBe(true);
    expect(await e.complete(lease(second as never))).toBe('ok');
    await e.tick();
    expect(await limitRows(e, k)).toEqual({ free: 0, held: 0, owed: 0 });
    expect(await removed(e, k)).toBe(false);
    expect(await i7Violations(e.client)).toEqual({});
  });

  test('a removal overlapping a free leaves an orphan token, which the flow job sweeps', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { max_running_per_key: 2 });
    await enqueueKeyed(e, 2, 'k');
    const [first, second] = await e.claim('q', { limit: 2 });
    const k = await keyId(e, 'k');
    // The free runs first and stays uncommitted: it saw the limit, so its slot is a new token. At
    // READ COMMITTED: under a stronger level the free holds the queue's flow lock (flow_fresh), the
    // removal waits for it and then sees the token, and no orphan is left to sweep.
    const freer = await Engine.open(db);
    await freer.client.query('begin isolation level read committed');
    expect(await freer.complete(lease(first as never))).toBe('ok');
    // The removal can't see that token to delete it. (It waits for nothing the free holds, but the
    // free commits after a while either way.)
    const admin = await Engine.open(db);
    const removal = admin.putQueue('q', { max_running_per_key: null });
    await Promise.race([removal, pause(300)]);
    await freer.client.query('commit');
    await removal;
    expect(await i7Violations(e.client)).toEqual({ orphans: [{ kind: 'free', key_id: String(k), slot: expect.any(String) }] });
    expect((await e.tick()).report.flow).toMatchObject({ swept: 1 });
    expect(await i7Violations(e.client)).toEqual({});
    expect(await e.complete(lease(second as never))).toBe('ok');
    await e.tick();
    expect(await limitRows(e, k)).toEqual({ free: 0, held: 0, owed: 0 });
    expect(await removed(e, k)).toBe(false);
  });

  test('a free during a lowering leaves a token beside the debt, and the next claim pays the debt with it and parks instead of passing the new limit', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { max_running: 3 });
    const ids = await enqueueKeyed(e, 6, null);
    const running = await e.claim('q', { limit: 3 });
    expect(running).toHaveLength(3);
    const lowering = await heldPutQueue(db, { max_running: 1 });
    expect(await e.complete(lease(running[0] as never))).toBe('ok');
    await lowering.commit();
    const k = await keyId(e, null);
    // The free couldn't see the owed rows put_queue was writing: a token beside a debt of two, with
    // two tasks running under a limit of one.
    expect(await limitRows(e, k)).toEqual({ free: 1, held: 2, owed: 2 });
    expect(await i7Violations(e.client)).toEqual({ token_beside_debt: [expect.objectContaining({ id: String(k) })] });
    // The claim locks the token, pays one slot of the debt with it, and parks what it can't run.
    expect(await e.claim('q', { limit: 1 })).toEqual([]);
    expect(await keyUse(e, null)).toEqual({ inUse: 2, held: 3, owed: 1, max: 1 });
    expect(await limitRows(e, k)).toEqual({ free: 0, held: 2, owed: 1 });
    expect(await i7Violations(e.client)).toEqual({});
    // The next finish pays the rest of the debt; the one after frees the slot for a held task.
    expect(await e.complete(lease(running[1] as never))).toBe('ok');
    expect(await e.claim('q', { limit: 10 })).toEqual([]);
    expect(await e.complete(lease(running[2] as never))).toBe('ok');
    expect(await e.claim('q', { limit: 10 })).toHaveLength(1);
    expect(await keyUse(e, null)).toEqual({ inUse: 1, held: 2, owed: 0, max: 1 });
    expect(await i7Violations(e.client)).toEqual({});
    expect(ids).toHaveLength(6);
  });

  test('a claim parks while a free holds the only owed row, so a free that rolls back leaves no task running past the lowered limit (review N2, i.sh R)', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { max_running: 3 });
    const ids = await enqueueKeyed(e, 5, null);
    const [t1, t2, t3] = await e.claim('q', { limit: 3 });
    await e.putQueue('q', { max_running: 2 });
    const k = await keyId(e, null);
    expect(await limitRows(e, k)).toEqual({ free: 0, held: 3, owed: 1 });
    // F pays the debt with T1's slot and stays open; T2's free finds no owed row it can lock and
    // returns its slot as a token.
    const freer = await Engine.open(db);
    await freer.client.query('begin');
    expect(await freer.complete(lease(t1 as never))).toBe('ok');
    expect(await e.complete(lease(t2 as never))).toBe('ok');
    expect(await limitRows(e, k)).toEqual({ free: 1, held: 2, owed: 1 });
    // Two tasks run under the limit of 2 until F commits: the claim parks both ready tasks instead
    // of taking the token, without waiting for F.
    await e.query("set lock_timeout = '500ms'");
    expect(await e.claim('q', { limit: 1 })).toEqual([]);
    expect(await states(e, ids.slice(3))).toEqual(['held', 'held']);
    // F rolls back: T1 runs again, with T3, at the limit; the token and the debt pay each other.
    await freer.client.query('rollback');
    expect(await e.query("select count(*)::int as n from ripresa.tasks where queue = 'q' and state = 'running'")).toEqual([{ n: 2 }]);
    expect((await e.tick()).report.flow).toMatchObject({ paid: 1, admitted: 0 });
    expect(await keyUse(e, null)).toEqual({ inUse: 2, held: 2, owed: 0, max: 2 });
    expect(await i7Violations(e.client)).toEqual({});
    // T1's end frees a slot for a held task.
    expect(await e.complete(lease(t1 as never))).toBe('ok');
    expect(await e.claim('q', { limit: 10 })).toHaveLength(1);
    expect(await keyUse(e, null)).toEqual({ inUse: 2, held: 1, owed: 0, max: 2 });
    expect(t3).toBeDefined();
  });

  test('a slot kept under keep_slots stays kept, and owned, after the setting is turned off (review F8, e.sh)', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { max_running_per_key: 1, keep_slots_per_key: true });
    const [id, next] = await enqueueKeyed(e, 2, 'k');
    const c = await e.claimOne('q');
    expect((await e.sleep(lease(c), 0, 'nap', { delayMs: 600_000 })).status).toBe('suspended');
    await e.putQueue('q', { keep_slots_per_key: false });
    expect(await i7Violations(e.client)).toEqual({});
    // The sleeper still holds the key's slot: the other task parks.
    expect(await e.claim('q', { limit: 10 })).toEqual([]);
    expect(await states(e, [id as string, next as string])).toEqual(['scheduled', 'held']);
    expect(await keyUse(e, 'k')).toEqual({ inUse: 1, held: 1, owed: 0, max: 1 });
  });

  for (const change of [{ max_running: null }, { max_running: 2 }]) {
    test(`a ${change.max_running === null ? 'removal' : 'raise'} of a limit that still owes leaves the debt to frees, so a claim meanwhile parks instead of passing the limit in force (FlowSlots!NoGrantAtLimit)`, async ({ db }) => {
      const e = await Engine.open(db);
      await e.putQueue('q', { max_running: 2 });
      await enqueueKeyed(e, 4, null);
      const running = await e.claim('q', { limit: 2 });
      await e.putQueue('q', { max_running: 1 });
      const k = await keyId(e, null);
      expect(await limitRows(e, k)).toEqual({ free: 0, held: 2, owed: 1 });
      const held = await heldPutQueue(db, change);
      await e.query("set lock_timeout = '500ms'");
      // The free pays the debt, which put_queue leaves alone, instead of returning a token.
      expect(await e.complete(lease(running[0] as never))).toBe('ok');
      expect(await limitRows(e, k)).toEqual({ free: 0, held: 1, owed: 0 });
      // Under the limit still in force, one task runs: the claim parks the next.
      expect(await e.claim('q', { limit: 1 })).toEqual([]);
      await held.commit();
      await e.tick();
      // Then the change holds: no limit, so both parked tasks run, or two slots, so one more does.
      expect(await e.claim('q', { limit: 10 })).toHaveLength(change.max_running === null ? 2 : 1);
      expect(await i7Violations(e.client)).toEqual({});
    });
  }
});
