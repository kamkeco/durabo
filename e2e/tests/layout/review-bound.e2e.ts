// E17 B2c review regression (Astra's counterexample): a lone queued cancellation that resolves a
// 1,000-child wait, with all seven of its move's rows (finished insert and live delete, idempotency
// key, final_parents, retention due and deferred entries, history_moves), stays within the 1,022
// rows tick_prefix reserves for it, at every isolation level: (B) never clears the flag of a queued
// task, which no part of the batch charged (cascade_clear_rows). 1,024 on snapshot f0817d85.
import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';
import { buckets } from './helpers.ts';
import { spawn, waitTasks } from '../waits/helpers.ts';

const WRITES = `select relname, (n_tup_ins + n_tup_upd + n_tup_del)::int as n from pg_stat_xact_user_tables
                 where schemaname = 'ripresa' and relname <> 'metric_deltas'`;

for (const isolation of ['read committed', 'repeatable read', 'serializable']) {
  test(`a lone cancellation with all seven move rows writes no more than its reservation: ${isolation}`, async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('x', { max_running: 2, max_running_per_key: 1, keep_slots: true, keep_slots_per_key: true, max_outstanding: 100, retention_ms: 1000 });
    const parent = await e.enqueue('p', 'job', {});
    const p = await e.claimOne('p');
    const siblings = (await e.query<{ id: string }>(
      `select s.child_id as id from generate_series(0, 998) as g
         cross join lateral ripresa_v1.spawn($1, $2, $3, g, 's' || g, 'job', '{}', '{"queue":"siblings"}') as s`,
      [p.task_id, p.epoch, p.lease_token])).map((r) => r.id);
    await e.query('select ripresa_v1.cancel(i) from unnest($1::uuid[]) as i', [siblings]);
    const x = (await spawn(e, p, 999, 'x', 'job', {}, { queue: 'x', concurrency_key: 'k', idempotency_key: 'x' })).child_id as string;
    const c = await e.claimOne('x');
    // x is a parent whose only child is final: its move inserts its final_parents row.
    const grand = (await spawn(e, c, 0, 'g', 'job', {}, { queue: 'grand' })).child_id as string;
    await e.cancel(grand);
    await e.query("select ripresa_v1.receive($1, $2, $3, 1, 'r', 't', null)", [x, c.epoch, c.lease_token]);
    // Two kept slots can each wake one other held task when freed.
    await e.enqueue('x', 'job', {}, { concurrency_key: 'k' });
    expect(await e.claim('x')).toHaveLength(0);
    const filler = await e.enqueue('x', 'job', {}, { concurrency_key: 'other' });
    expect((await e.claimOne('x')).task_id).toBe(filler);
    await e.enqueue('x', 'job', {}, { concurrency_key: 'third' });
    expect(await e.claim('x')).toHaveLength(0);
    await waitTasks(e, p, 1000, 'abandon', [x], 'all', 0);
    const ab = await e.one<{ id: string }>('select id from ripresa.abandoned where owner_id = $1', [parent]);
    await e.query('select ripresa.cascade_expand_rows(array[$1::uuid], array[1], ripresa.now())', [ab.id]);
    await waitTasks(e, p, 1001, 'all', [...siblings, x]);
    // Legal routing and fence states, set before the tick's transaction: the nearest bucket closed,
    // so the move routes to overflow or a later bucket, and a published fence past this expiry.
    await e.query("update ripresa.history_buckets set state = 'closing' where state = 'open' and lo <= ripresa.now() + interval '1 hour'");
    await e.query("update ripresa.retention_cursor set published_fence = ripresa.now() + interval '1 day'");
    await e.query(`begin isolation level ${isolation}`);
    const reservation = await e.one<{ o_rows: number }>("select * from ripresa.tick_prefix(array[$1::uuid], 'cancel', 200, 1, true)", [x]);
    const before = new Map((await e.query<{ relname: string; n: number }>(WRITES)).map((r) => [r.relname, r.n]));
    await e.one('select ripresa.tick_cascade(ripresa.now(), clock_timestamp(), 40) as r');
    const total = (await e.query<{ relname: string; n: number }>(WRITES))
      .reduce((s, r) => s + r.n - (before.get(r.relname) ?? 0), 0);
    await e.query('commit');
    expect(reservation.o_rows).toBe(1022);
    expect(total).toBeLessThanOrEqual(reservation.o_rows);
  });
}
