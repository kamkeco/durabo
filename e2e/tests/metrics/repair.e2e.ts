// The repair of the counts (E18, contract "Observability (E18)", design 2.1 "Drift and its repair"
// and 2.9): recount_metrics(p_queue) at READ COMMITTED only, the witness row first, then one
// statement computing the correction from a snapshot that holds every earlier repair.
import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';
import { events, gaugeDiffs, publishedDiffs, runFold, settle } from './helpers.ts';

const recount = (e: Engine, queue = 'q', options: Record<string, unknown> = {}) =>
  e.query<{ task: string; version: number; state: string; was: string; now: string; corrected: string }>(
    'select task, version, state, was, now, (now - was)::text as corrected from ripresa_v1.recount_metrics($1, $2)',
    [queue, JSON.stringify(options)],
  );

/** A task enqueued with the trigger off (as the owner): a drift of one missing ready task. */
async function missing(e: Engine, payload: unknown): Promise<void> {
  await e.query('begin');
  await e.query("set local session_replication_role = 'replica'");
  await e.enqueue('q', 'job', payload);
  await e.query('commit');
}

test.describe('recount_metrics', () => {
  test('refused at REPEATABLE READ and SERIALIZABLE with 25000, before it writes its witness', async ({ db }) => {
    const e = await Engine.open(db);
    await e.enqueue('q', 'job', {});
    for (const level of ['repeatable read', 'serializable']) {
      await e.query(`begin isolation level ${level}`);
      const err = await recount(e).then(() => null, (x: { code?: string; hint?: string }) => x);
      await e.query('rollback');
      expect(err?.code, level).toBe('25000');
      expect(err?.hint, level).toMatch(/READ COMMITTED/);
    }
    expect(await e.query('select * from ripresa.metric_repairs')).toEqual([]);
  });

  test('repairs a drift made by hand, moving no event counter, audited; a second call corrects nothing', async ({ db }) => {
    const e = await Engine.open(db);
    const ids = [await e.enqueue('q', 'job', 1), await e.enqueue('q', 'job', 2)];
    await e.enqueue('other', 'job', 3);
    await settle(e.client);
    await e.query('begin');
    await e.query("set local session_replication_role = 'replica'");
    await e.query("update ripresa.tasks set state = 'quarantined', entered_by = 'q', entered_at = ripresa.now(), error = jsonb_build_object('type', 'nondeterminism', 'message', 'by hand') where id = $1", [ids[0]]);
    await e.query('commit');
    await missing(e, 4);
    expect((await gaugeDiffs(e.client)).length).toBeGreaterThan(0);
    const edges = await events(e.client, "kind in ('m', 'o')", 'op_name');
    const fixed = await recount(e, 'q', { reason: 'drift by hand', on_behalf_of: 'ops' });
    expect(fixed.map((r) => [r.was, r.now])).toEqual([['0', '1']]);
    // One task moved to quarantined and one created, both by hand: ready is right by chance (2 for
    // 2), quarantined one short.
    expect(fixed.map((r) => [r.task, r.version, r.state, Number(r.corrected)])).toEqual([['job', 1, 'quarantined', 1]]);
    expect(await gaugeDiffs(e.client)).toEqual([]);
    expect(await events(e.client, "kind in ('m', 'o')", 'op_name')).toEqual(edges);
    expect(await recount(e)).toEqual([]);
    expect(await recount(e, 'other')).toEqual([]);
    await settle(e.client);
    expect(await publishedDiffs(e.client)).toEqual([]);
    const audit = await e.query<{ details: { queue: string; corrections: number } }>(
      "select details from ripresa.audit where action = 'recount_metrics' order by at, id");
    const key = (d: { queue: string; corrections: number }) => `${d.queue}:${d.corrections}`;
    expect(audit.map((a) => key(a.details)).sort()).toEqual(['other:0', 'q:0', 'q:1']);
  });

  test('two overlapping repairs: the second waits on the witness until the first commits, then corrects nothing', async ({ db }) => {
    const e = await Engine.open(db);
    const a = await Engine.open(db);
    const b = await Engine.open(db);
    await e.enqueue('q', 'job', 1);
    await settle(e.client);
    await missing(e, 2);
    await a.query('begin isolation level read committed');
    expect((await recount(a)).map((r) => [r.state, Number(r.corrected)])).toEqual([['ready', 1]]);
    const pid = await b.pid();
    let done = false;
    const second = recount(b).finally(() => { done = true; });
    await expect.poll(async () => (await e.one<{ w: string | null }>(
      'select wait_event_type as w from pg_stat_activity where pid = $1', [pid])).w, { timeout: 30_000 }).toBe('Lock');
    expect(done).toBe(false);
    await a.query('commit');
    expect(await second).toEqual([]);
    expect(await gaugeDiffs(e.client)).toEqual([]);
    const ready = await e.one<{ n: string }>(
      `select (select coalesce(sum(n), 0) from ripresa.metric_deltas where to_state = 'ready' and kind = 'r') as n`);
    expect(Number(ready.n)).toBe(1);
  });

  test("a repair computing while a writer's transition is open and a round seals ends equal to the table", async ({ db }) => {
    const e = await Engine.open(db);
    const w = await Engine.open(db);
    await e.enqueue('q', 'job', 1);
    await settle(e.client);
    await missing(e, 2);
    await w.query('begin');
    await w.enqueue('q', 'job', 3);
    await e.enqueue('q', 'job', 4);
    // A round seals with the writer open, the repair corrects the missing task only, then the
    // writer commits and the rounds go on.
    expect(await runFold(e.client, 0)).toMatchObject({ batches: 1 });
    expect((await recount(e)).map((r) => [r.state, Number(r.corrected)])).toEqual([['ready', 1]]);
    await runFold(e.client);
    await w.query('commit');
    await settle(e.client);
    expect(await gaugeDiffs(e.client)).toEqual([]);
    expect(await publishedDiffs(e.client)).toEqual([]);
    expect(await recount(e)).toEqual([]);
  });
});
