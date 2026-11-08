// The reads over both places (E17, L2, the build's item 3; P1, Read): one statement, live first,
// then the finished table, then the overflow table: OI-15's recorded response (with Astra's S1 on
// B1: an exact repeat of complete while the task's history is still moving), the idempotency
// lookup by the reservation's bucket, checkpoints() (a live task's read stays on the live tables),
// a parent's recorded children (wait_results) and a child wait over finished children, watch_result
// and result_channel; and each read path's relation locks, cold under a custom plan, against the
// cap's formula (B, "Partitions and reads": 25 + 5P).

import { expect, test } from '../../fixtures/index.ts';
import { CAPS, Engine } from '../engine/helpers.ts';
import { buckets, place, running } from './helpers.ts';

test.describe('reads over both places', () => {
  // Astra's reproduction (review of B1, S1), copied from her private reviewer.e2e.ts:107-116.
  test('an exact repeat of complete answers ok while the bounded move left the attempt live', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const { id, lease } = await running(e, 600);
    expect(await e.complete(lease, { r: 1 })).toBe('ok');
    expect((await place(e, id)).pending).toBe(true);
    expect(await e.complete(lease, { r: 1 })).toBe('ok');
    // A different result is no repeat.
    expect(await e.complete(lease, { r: 2 })).toBe('lease_lost');
  });

  test('enqueue with a finished task\'s key returns it, checkpoints and wait_results read a finished task, watch_result answers its state', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const parent = await e.enqueue('q', 'job', {}, { idempotency_key: 'k' });
    const lease = await e.claimOne('q', { caps: CAPS });
    const kids: string[] = [];
    for (const seq of [0, 1]) {
      kids.push((await e.one<{ child_id: string }>("select child_id from ripresa_v1.spawn($1, $2, $3, $4, 'c', 'job', '{}', '{}')", [parent, lease.epoch, lease.lease_token, seq])).child_id);
    }
    // Both children finish (and move) before the parent waits: the wait reads them finished.
    for (let i = 0; i < 2; i++) expect(await e.complete(await e.claimOne('q', { caps: CAPS }), { i })).toBe('ok');
    for (const k of kids) expect((await place(e, k)).place).toBe('bucket');
    const w = await e.one<{ status: string }>("select status from ripresa_v1.wait_tasks($1, $2, $3, 2, 'w', $4, 'all')", [parent, lease.epoch, lease.lease_token, kids]);
    expect(w.status).toBe('resolved');
    expect(await e.complete(lease, { done: true })).toBe('ok');
    expect((await place(e, parent)).place).toBe('bucket');

    expect(await e.one('select task_id, created from ripresa_v1.enqueue($1, $2, $3, $4)', ['q', 'job', '{}', JSON.stringify({ idempotency_key: 'k' })])).toEqual({ task_id: parent, created: false });
    expect((await e.checkpoints(parent)).map((c) => c.kind)).toEqual(['spawn', 'spawn', 'wait']);
    expect((await e.query<{ task_id: string }>('select task_id from ripresa_v1.wait_results($1, 2)', [parent])).map((r) => r.task_id)).toEqual(kids);
    expect(await e.one<{ s: string }>('select ripresa_v1.watch_result($1) as s', [parent])).toEqual({ s: 'succeeded' });
    expect(await e.one('select enabled is not null as known from ripresa_v1.result_channel($1)', [parent])).toEqual({ known: true });
  });

  test('each read path of a finished task locks at most 25 + 5P relations, cold under a custom plan', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const { id, lease } = await running(e, 2);
    expect(await e.complete(lease, { ok: 1 })).toBe('ok');
    const p = (await e.one<{ n: number }>("select count(*)::int as n from pg_inherits where inhparent = 'ripresa.finished'::regclass")).n;
    const paths: Record<string, string> = {
      task: 'select * from ripresa_v1.task($1)',
      checkpoints: 'select * from ripresa_v1.checkpoints($1)',
      wait_results: 'select * from ripresa_v1.wait_results($1, 0)',
      watch_result: 'select ripresa_v1.watch_result($1)',
      recorded_response: "select * from ripresa.recorded_response($1, 1, gen_random_uuid(), 'complete', '\\x00'::bytea, null, '{}'::jsonb)",
    };
    const counts: Record<string, number> = {};
    for (const [name, sql] of Object.entries(paths)) {
      const s = await db.session();
      await s.query("set plan_cache_mode = 'force_custom_plan'");
      await s.query('begin');
      await s.query(sql, [id]);
      const n = (await s.query<{ n: number }>(
        `select count(*)::int as n from pg_locks as l join pg_class as c on c.oid = l.relation
         where l.pid = pg_backend_pid() and l.locktype = 'relation' and c.relnamespace = 'ripresa'::regnamespace`,
      )).rows[0]?.n ?? 0;
      await s.query('rollback');
      counts[name] = n;
    }
    console.log(`read paths' relation locks at P = ${p}: ${JSON.stringify(counts)}`);
    for (const [name, n] of Object.entries(counts)) expect({ name, ok: n <= 25 + 5 * p }).toEqual({ name, ok: true });
  });
});
