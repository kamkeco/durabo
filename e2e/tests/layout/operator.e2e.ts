// The operator reads over both places (E17, L2-B2r, item 2; docs/design/upgrades-and-history.md,
// "Readers use one statement over both places"): list_tasks' pages by id and by final state, their
// cursors across the boundary between live and finished rows and across a task that finishes
// between two pages, task_counts' final states, find_tasks_by_key and task_detail (its deleting,
// attempts and checkpoints) of a moved task.

import { expect, test } from '../../fixtures/index.ts';
import { CAPS, Engine } from '../engine/helpers.ts';
import { buckets, place } from './helpers.ts';

type Page = { tasks: Array<{ task_id: string; state: string }>; next: unknown; capped: boolean };

async function list(e: Engine, args: { queue?: string; state?: string; limit: number }, after: unknown = null): Promise<Page> {
  return (await e.one<{ p: Page }>('select ripresa_v1.list_tasks($1, $2, null, $3::jsonb, $4) as p',
    [args.queue ?? null, args.state ?? null, after === null ? null : JSON.stringify(after), args.limit])).p;
}

/** Every page of a listing, `between` run after each page. */
async function all(e: Engine, args: { queue?: string; state?: string; limit: number }, between: (n: number) => Promise<void> = async () => {}): Promise<string[]> {
  const ids: string[] = [];
  let next: unknown = null;
  let n = 0;
  do {
    const page = await list(e, args, next);
    ids.push(...page.tasks.map((t) => t.task_id));
    next = page.next;
    await between(n++);
    expect(n).toBeLessThan(20);
  } while (next !== null);
  return ids;
}

const desc = (ids: string[]) => [...ids].sort().reverse();

test.describe('operator reads over both places', () => {
  test('list_tasks pages every task once across live and finished rows, and across a task that finishes between two pages', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const ids: string[] = [];
    for (let i = 0; i < 6; i++) ids.push(await e.enqueue('q', 'job', { i }));
    // The three oldest finish and move; the three newest stay live.
    for (let i = 0; i < 3; i++) {
      const lease = await e.claimOne('q', { caps: CAPS });
      expect(await e.complete(lease, { i })).toBe('ok');
    }
    const moved = (await Promise.all(ids.map(async (id) => [id, (await place(e, id)).place] as const))).filter(([, p]) => p === 'bucket').map(([id]) => id);
    expect(moved).toHaveLength(3);
    // Pages of 2: one boundary falls between the live rows and the finished ones.
    expect(await all(e, { limit: 2 })).toEqual(desc(ids));
    expect(await all(e, { queue: 'q', limit: 4 })).toEqual(desc(ids));
    // A live task finishes after the first page: listed once, wherever the cursor stands.
    const live = ids.filter((id) => !moved.includes(id));
    const seen = await all(e, { limit: 2 }, async (n) => {
      if (n !== 0) return;
      for (const _ of live) expect(await e.complete(await e.claimOne('q', { caps: CAPS }), {})).toBe('ok');
    });
    expect(seen).toEqual(desc(ids));
    for (const id of live) expect((await place(e, id)).place).toBe('bucket');
  });

  test('a final state\'s listing reads the finished tables after the live rows, its cursor their id', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    await e.putQueue('r', {});
    const ok: string[] = [];
    const cancelled: string[] = [];
    for (let i = 0; i < 3; i++) {
      const id = await e.enqueue('q', 'job', {});
      expect(await e.complete(await e.claimOne('q', { caps: CAPS }), {})).toBe('ok');
      ok.push(id);
      const c = await e.enqueue('r', 'job', {});
      await e.query('select ripresa_v1.cancel($1)', [c]);
      cancelled.push(c);
    }
    await e.enqueue('q', 'job', {});
    const first = await list(e, { state: 'succeeded', limit: 1 });
    expect(first.tasks.map((t) => t.state)).toEqual(['succeeded']);
    expect((first.next as { key: unknown[] }).key).toHaveLength(1);
    expect(await all(e, { state: 'succeeded', limit: 1 })).toEqual(desc(ok));
    expect(await all(e, { state: 'succeeded', queue: 'q', limit: 2 })).toEqual(desc(ok));
    expect(await all(e, { state: 'succeeded', queue: 'r', limit: 2 })).toEqual([]);
    expect(await all(e, { state: 'cancelled', limit: 2 })).toEqual(desc(cancelled));
    expect(await all(e, { state: 'cancelled', queue: 'r', limit: 5 })).toEqual(desc(cancelled));
    expect(await all(e, { state: 'failed', limit: 5 })).toEqual([]);
    // A cursor into the finished rows belongs to its listing only.
    const refused = await list(e, { state: 'scheduled', limit: 1 }, { ...(first.next as object), state: 'scheduled' }).then(() => 'accepted', (err: Error) => err.message);
    expect(refused).toMatch(/must be the cursor of a page of this listing/);

    const counts = Object.fromEntries((await e.query<{ state: string; count: number; capped: boolean }>('select * from ripresa_v1.task_counts(null, 100)')).map((c) => [c.state, `${c.count}${c.capped ? '+' : ''}`]));
    expect(counts).toMatchObject({ finished: '6', failed: '0', cancelled: '3', ready: '1' });
    const inQ = Object.fromEntries((await e.query<{ state: string; count: number; capped: boolean }>("select * from ripresa_v1.task_counts('q', 100)")).map((c) => [c.state, `${c.count}${c.capped ? '+' : ''}`]));
    expect(inQ).toMatchObject({ finished: '3', cancelled: '0', ready: '1' });
  });

  test('list_queues\' oldest_finished_at estimates a queue\'s moved tasks from the oldest held bucket, null only for a queue without finished tasks', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    await e.putQueue('r', {});
    await e.enqueue('r', 'job', {});
    const id = await e.enqueue('q', 'job', {});
    expect(await e.complete(await e.claimOne('q', { caps: CAPS }), {})).toBe('ok');
    expect((await place(e, id)).place).toBe('bucket');
    const oldest = async () => Object.fromEntries((await e.one<{ p: { queues: Array<{ queue: string; oldest_finished_at: string | null }> } }>(
      'select ripresa_v1.list_queues(null, 100, 1000) as p')).p.queues.map((q) => [q.queue, q.oldest_finished_at]));
    // The oldest bucket neither retiring nor gone, less q's retention: no later than the task finished.
    const { want, finished } = await e.one<{ want: string; finished: Date }>(
      `select ripresa.iso(ripresa.add_ms(b.lo, -q.retention_ms)) as want, f.finished_at as finished
       from ripresa.history_buckets as b, ripresa.queues as q, ripresa.finished as f
       where b.state in ('open', 'closing', 'sealed') and q.name = 'q' and f.id = $1 order by b.lo limit 1`, [id]);
    const before = await oldest();
    expect(before).toEqual({ q: want, r: null });
    expect(new Date(want).getTime()).toBeLessThanOrEqual(finished.getTime());
    // The oldest held bucket retiring: the next one's start.
    await e.query(`update ripresa.history_buckets set state = 'retiring' where id = (
                     select id from ripresa.history_buckets where state = 'open' order by lo limit 1)`);
    const next = (await e.one<{ w: string }>(`select ripresa.iso(ripresa.add_ms(b.lo, -q.retention_ms)) as w
                     from ripresa.history_buckets as b, ripresa.queues as q
                     where b.state = 'open' and q.name = 'q' order by b.lo limit 1`)).w;
    expect((await oldest()).q).toBe(next);
    expect(next > want).toBe(true);
    await e.query("update ripresa.history_buckets set state = 'open' where state = 'retiring'");
  });

  test('task_detail and find_tasks_by_key read a moved task: its attempts, checkpoints and deleting from its finished row', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const id = await e.enqueue('q', 'job', {}, { idempotency_key: 'k' });
    const lease = await e.claimOne('q', { caps: CAPS });
    await e.query(`insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
                   select $1, g, 'step', 's', '{"outcome": "value", "value": 1}', $2, ripresa.now() from generate_series(0, 2) as g`, [id, lease.epoch]);
    expect(await e.complete(lease, { r: 1 })).toBe('ok');
    expect((await place(e, id)).place).toBe('bucket');
    const detail = (await e.one<{ d: Record<string, unknown> }>('select ripresa_v1.task_detail($1) as d', [id])).d;
    expect(detail).toMatchObject({ task_id: id, state: 'succeeded', deleting: false, result: { r: 1 }, checkpoints: { count: 3, capped: false } });
    expect((detail.attempts as Array<{ outcome: string }>).map((a) => a.outcome)).toEqual(['succeeded']);
    await e.query('update ripresa.finished set deleting = true where id = $1', [id]);
    expect((await e.one<{ d: { deleting: boolean } }>('select ripresa_v1.task_detail($1) as d', [id])).d.deleting).toBe(true);
    expect(await e.one('select ripresa_v1.task_detail(gen_random_uuid()) as d')).toEqual({ d: null });
    const found = (await e.one<{ f: { tasks: Array<{ task: { state: string } | null }> } }>("select ripresa_v1.find_tasks_by_key('k', 'q', null) as f")).f;
    expect(found.tasks.map((t) => t.task?.state)).toEqual(['succeeded']);
  });

  test("task_detail reads a moved task's patches (E11's cli_detail_patches) from its bucket: the first 20 names in the order taken, and the count", async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const id = await e.enqueue('q', 'job', {});
    const lease = await e.claimOne('q', { caps: CAPS });
    // 25 patches at seqs -1 to -25, taken in the order p1, p2, ..., and 2 checkpoints of the run's own.
    await e.query(`insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
                   select $1::uuid, -g, 'patch', 'p' || g, jsonb_build_object('seq', g), $2::bigint, ripresa.now() from generate_series(1, 25) as g
                   union all select $1::uuid, g, 'step', 's', '{"outcome": "value", "value": 1}'::jsonb, $2::bigint, ripresa.now() from generate_series(0, 1) as g`, [id, lease.epoch]);
    expect(await e.complete(lease, { r: 1 })).toBe('ok');
    expect(await place(e, id)).toMatchObject({ place: 'bucket', pending: false });
    expect(await e.one('select count(*)::int as n from ripresa.checkpoints where task_id = $1', [id])).toEqual({ n: 0 });
    const detail = (await e.one<{ d: { patches: unknown; checkpoints: unknown } }>('select ripresa_v1.task_detail($1) as d', [id])).d;
    expect(detail.patches).toEqual({ names: Array.from({ length: 20 }, (_, i) => `p${i + 1}`), count: 25 });
    expect(detail.checkpoints).toEqual({ count: 27, capped: false });
  });
});
