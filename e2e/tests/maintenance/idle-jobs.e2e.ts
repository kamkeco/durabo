// The idle tick's retention and cascade jobs exit early (contract section 8, "Retention"; flow
// control's slice 4 measured them the largest shares of an idle tick left, 9 and 8 buffers, the
// other jobs 5 each). Retention probes its deferred rows once, reads the oldest reservation once
// (deleting only when one is due), and probes the oldest worker registration once (deleting only
// when one is due); the cascade, with no deferred row, asks three empty index heads.
// Nothing caches the registrations' due time, so none is skipped: a registration committed after a
// call is seen by the next, whatever the clock did in between. Rounds 4 and 5 kept a bound in the
// sweep row instead. At a35e81c1 it lasted a week, and a registration that committed after the look
// was skipped and missing from next_due_at until then (Astra's B1); at 254044cd it lasted until the
// cursor's restart, which a clock set back with a cursor in use left days ahead, and the same
// registration stayed past its week (Astra's B1-R5). Every test below but the first fails at
// 254044cd.

import { expect, test } from '../../fixtures/index.ts';
import { callBuffers } from '../claims/helpers.ts';
import { Engine } from '../engine/helpers.ts';

const WEEK = 7 * 24 * 3600 * 1000;
const DAY = 24 * 3600 * 1000;
const job = (name: string) => `select ripresa.tick_${name}(ripresa.now(), clock_timestamp() + interval '100 milliseconds', 4)`;

/** One retention call, its budget already spent (one batch still runs); returns its report. */
async function retention(e: Engine): Promise<Record<string, unknown>> {
  return (await e.one<{ r: Record<string, unknown> }>(
    "select ripresa.tick_retention(ripresa.now(), clock_timestamp() - interval '1 second', 4) as r")).r;
}

test.describe('the idle tick', () => {
  test("retention and the cascade cost an idle tick no more than promote's probe and a few buffers", async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', {});
    await e.query(`select ripresa_v1.enqueue('q', 'job', '{}') from generate_series(1, 1000)`);
    await e.query(`select ripresa_v1.register_worker(ripresa.uuidv7(), '{"queues": ["q"]}') from generate_series(1, 500)`);
    await e.query('vacuum analyze ripresa.workers');
    for (const s of ['jit = off', 'enable_seqscan = off', 'enable_bitmapscan = off', 'enable_sort = off']) await e.query(`set ${s}`);
    for (let i = 0; i < 8; i++) await e.tick();
    const cost: Record<string, number> = {};
    for (const name of ['promote', 'cascade', 'retention']) {
      for (let i = 0; i < 4; i++) await e.query(job(name));
      cost[name] = Math.min(await callBuffers(e.client, job(name)), await callBuffers(e.client, job(name)));
    }
    // At 742c615 merged with main, promote 6, cascade 9, retention 10 (15 with two probes of the
    // registrations); at 254044cd, with the registrations' bound cached, 6, 6 and 7; now, with one
    // probe of workers_seen every call (3 buffers among 500 registrations), 6, 6 and 10.
    expect(cost.cascade).toBeLessThanOrEqual(cost.promote! + 1);
    expect(cost.retention).toBeLessThanOrEqual(cost.promote! + 4);
  });

  test("an idle tick reports the oldest registration's due time, and a clock set back deletes one made then", async ({ db }) => {
    const e = await Engine.open(db);
    const first = '01a1b21d-0000-7000-8000-00000000000a';
    const early = '01a1b21d-0000-7000-8000-00000000000b';
    await e.query("select ripresa_v1.register_worker($1, '{}')", [first]);
    const due = e.now.getTime() + WEEK;
    expect(Date.parse((await e.tick()).report.retention!.next_due_at as string)).toBe(due);
    await e.advance(1000);
    expect(Date.parse((await e.tick()).report.retention!.next_due_at as string)).toBe(due);

    // The clock set back two weeks: a registration made then is due first, and is deleted.
    await e.advance(-2 * WEEK);
    await e.query("select ripresa_v1.register_worker($1, '{}')", [early]);
    await e.advance(WEEK + 1);
    expect((await e.tick()).report.retention).toMatchObject({ workers_deleted: 1, errors: 0 });
    expect(await e.query('select id from ripresa.workers')).toEqual([{ id: first }]);
  });

  test('a registration that commits after a call is reported by the next and deleted at the first call after its week', async ({ db }) => {
    const e = await Engine.open(db);
    const writer = await Engine.open(db);
    const late = '01a1b21d-0000-7000-8000-00000000000c';
    const t0 = writer.now.getTime();
    // Registered at T0 in a transaction still open when retention looks, 30 s before its week.
    await writer.query('begin');
    await writer.query("select ripresa_v1.register_worker($1, '{}')", [late]);
    await e.advance(WEEK - 30_000);
    expect((await e.tick()).report.retention).toMatchObject({ workers_deleted: 0, next_due_at: null, errors: 0 });
    await writer.query('commit');
    // The next call sees it: at 254044cd the empty look's bound reported null until the restart.
    await e.advance(10_000);
    expect(Date.parse((await e.tick()).report.retention!.next_due_at as string)).toBe(t0 + WEEK);
    // A week and a millisecond after T0, within a minute of the look: deleted (254044cd: kept).
    await e.advance(20_001);
    expect((await e.tick()).report.retention).toMatchObject({ workers_deleted: 1, errors: 0 });
    expect(await e.query('select id from ripresa.workers')).toEqual([]);
  });

  test.skip('until E17 B3: retention\'s sweep of finished tasks (row-delete cursor) sets its recheck from the finished task: a clock set back with a cursor in use hides no registration that commits after a call (B1-R5)', async ({ db, invariants }) => {
    invariants.optOut('forges a failed task with history by direct inserts, to leave a cursor in use', ['I2', 'S']);
    const e = await Engine.open(db);
    const writer = await Engine.open(db);
    const late = '01a1b21d-0000-7000-8000-00000000000e';
    const live = '01a1b21d-0000-7000-8000-00000000000f';
    const t0 = e.now.getTime();
    // A cursor in use, twenty days on: a finished task with more history than one batch deletes
    // keeps it, and its restart a minute after that call.
    await e.putQueue('q', {});
    await e.advance(20 * DAY);
    const { task_id } = await e.one<{ task_id: string }>("select task_id from ripresa_v1.enqueue('q', 'job', '{}')");
    await e.query(`insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
                   select $1, g, 'step', 's', '{}', 1, now() from generate_series(0, 999) as g`, [task_id]);
    await e.query("update ripresa.tasks set state = 'failed', finished_at = $2, expire_at = $3 where id = $1",
      [task_id, new Date(t0 + 18 * DAY), new Date(t0 + 19 * DAY)]);
    expect(await retention(e)).toMatchObject({ deleted: 0, errors: 0 });
    const sweep = await e.one<{ recheck_at: Date }>('select recheck_at from ripresa.retention_sweep');
    expect(sweep.recheck_at.getTime()).toBe(t0 + 20 * DAY + 60_000);

    // A registration at T0 left uncommitted; the clock set back to a week and a millisecond after
    // it, the cursor's restart still days ahead; a call that can't see it; then the commit.
    await writer.query('begin');
    await writer.query("select ripresa_v1.register_worker($1, '{}')", [late]);
    await e.setNow(new Date(t0 + WEEK + 1));
    await e.query("select ripresa_v1.register_worker($1, '{}')", [live]);
    expect(await retention(e)).toMatchObject({ workers_deleted: 0, errors: 0 });
    await writer.query('commit');
    // The next call deletes it and keeps the live one (254044cd: kept both past the restart).
    await e.advance(1);
    expect(await retention(e)).toMatchObject({ workers_deleted: 1, errors: 0 });
    expect(await e.query('select id from ripresa.workers')).toEqual([{ id: live }]);
  });

  test("a registration made after an empty call is in the next call's next_due_at", async ({ db }) => {
    const e = await Engine.open(db);
    const added = '01a1b21d-0000-7000-8000-00000000000d';
    const t0 = e.now.getTime();
    expect((await e.tick()).report.retention).toMatchObject({ next_due_at: null, errors: 0 });
    await e.advance(1000);
    await e.query("select ripresa_v1.register_worker($1, '{}')", [added]);
    // At 254044cd the empty call's bound held until the restart, and this reported null.
    await e.advance(1000);
    expect(Date.parse((await e.tick()).report.retention!.next_due_at as string)).toBe(t0 + 1000 + WEEK);
  });
});
