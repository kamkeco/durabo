// Dead worker registrations are deleted (contract section 8, "Retention"). At 742c615
// ripresa.workers kept a registration forever after its worker stopped heartbeating, so
// list_workers --all and worker_health's reads grew. tick's retention job now deletes registrations
// not seen for a week (ripresa.retention_worker_ms()) on the database clock, at most 500 a call,
// never one still heartbeating.

import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';

const WEEK = 7 * 24 * 3600 * 1000;

/** Registers n workers in one statement; returns nothing. */
async function register(e: Engine, n: number): Promise<void> {
  await e.query(`select ripresa_v1.register_worker(ripresa.uuidv7(), '{"sdk": "test"}') from generate_series(1, $1::int)`, [n]);
}

async function workers(e: Engine): Promise<number> {
  return (await e.one<{ n: number }>('select count(*)::int as n from ripresa.workers')).n;
}

test.describe('worker registrations', () => {
  test('a registration not seen for a week is deleted; one that heartbeats within the week stays, and its next due time is a week after its last heartbeat, reported no later than the next look', async ({ db }) => {
    const e = await Engine.open(db);
    const live = '01a1b21d-0000-7000-8000-000000000001';
    const dead = '01a1b21d-0000-7000-8000-000000000002';
    await e.query(`select ripresa_v1.register_worker($1, '{}'), ripresa_v1.register_worker($2, '{}')`, [live, dead]);

    // A week, to the millisecond, since both were seen: neither has been gone longer than a week.
    await e.advance(WEEK - 1000);
    await e.query('select ripresa_v1.heartbeat_worker($1)', [live]);
    await e.advance(1000);
    let { report } = await e.tick(60_000);
    expect(report.retention).toMatchObject({ workers_deleted: 0, errors: 0 });
    expect(await workers(e)).toBe(2);

    // A millisecond later the silent one is deleted; the live one, seen a second ago, stays.
    await e.advance(1);
    ({ report } = await e.tick(60_000));
    expect(report.retention).toMatchObject({ workers_deleted: 1, more: false, errors: 0 });
    expect(await e.query('select id from ripresa.workers')).toEqual([{ id: live }]);
    // Nothing else pending: the live one falls due when it would have been silent a week, which the
    // sweep row keeps; retention reports the earlier next look, at the cursor's restart a minute on.
    const sweep = await e.one<{ workers_next: Date }>('select workers_next from ripresa.retention_sweep');
    expect(sweep.workers_next.getTime()).toBe(e.now.getTime() - 1001 + WEEK);
    expect(new Date(report.retention!.next_due_at as string).getTime()).toBe(e.now.getTime() + 60_000);

    // A deleted worker that comes back registers again on its heartbeat.
    await e.query('select ripresa_v1.heartbeat_worker($1)', [dead]);
    expect(await workers(e)).toBe(2);
  });

  test('stale registrations go at most 500 a call, the rest on the next', async ({ db }) => {
    const e = await Engine.open(db);
    await register(e, 501);
    await e.advance(WEEK + 1);
    let { report } = await e.tick(60_000);
    expect(report.retention).toMatchObject({ workers_deleted: 500, more: true, errors: 0 });
    expect(await workers(e)).toBe(1);
    ({ report } = await e.tick(60_000));
    expect(report.retention).toMatchObject({ workers_deleted: 1, more: false, errors: 0 });
    expect(await workers(e)).toBe(0);
  });

  test('a registration another transaction holds stays for a later call', async ({ db, sessions }) => {
    const e = await Engine.open(db);
    await register(e, 2);
    await e.advance(WEEK + 1);
    const held = await e.one<{ id: string }>('select id from ripresa.workers order by id limit 1');
    const holder = await sessions.holding('holder', 'select 1 from ripresa.workers where id = $1 for update', [held.id]);
    expect((await e.tick(60_000)).report.retention).toMatchObject({ workers_deleted: 1, errors: 0 });
    expect(await e.query('select id from ripresa.workers')).toEqual([{ id: held.id }]);
    await holder.rollback();
    expect((await e.tick(60_000)).report.retention).toMatchObject({ workers_deleted: 1, errors: 0 });
    expect(await workers(e)).toBe(0);
  });
});
