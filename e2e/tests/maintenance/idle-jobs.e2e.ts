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
const job = (name: string) => `select durabo.tick_${name}(durabo.now(), clock_timestamp() + interval '100 milliseconds', 4)`;

/** One retention call, its budget already spent (one batch still runs); returns its report. */
async function retention(e: Engine): Promise<Record<string, unknown>> {
  return (await e.one<{ r: Record<string, unknown> }>(
    "select durabo.tick_retention(durabo.now(), clock_timestamp() - interval '1 second', 4) as r")).r;
}

test.describe('the idle tick', () => {
  test("retention and the cascade cost an idle tick no more than promote's probe and a few buffers", async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', {});
    await e.query(`select durabo_v1.enqueue('q', 'job', '{}') from generate_series(1, 1000)`);
    // Flush the registrations before vacuum and the warm-up ticks before measuring. Otherwise
    // on PG 15, workers_seen can need a heap fetch (4 buffers instead of 3) and scans can still
    // visit old history_buckets_retiring entries until they are marked dead (2 instead of 1).
    await e.query('set synchronous_commit = on');
    await e.query(`select durabo_v1.register_worker(durabo.uuidv7(), '{"queues": ["q"]}') from generate_series(1, 500)`);
    await e.query('vacuum analyze durabo.workers');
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
    // E17's row-delete cursor (430) reads its row, one descent of the due list and of the deferrals,
    // and one of the retiring buckets' index (the fallback without a maintainer, design B): 11, one
    // buffer more than L1's sweep, which had no fallback to look for.
    // The bound, promote + 5 (6 + 5 = 11): before E17 retention was promote + 4 (10 against 6: its
    // probes of the deferrals, the reservations and workers_seen beyond what promote reads); the
    // fallback adds one keyed probe of the retiring buckets (history_buckets' partial index on
    // state = 'retiring', empty when idle: its root page, one buffer). Nothing in it grows with the
    // backlog; idle.e2e.ts checks the whole idle tick against 1M ready and 1M finished tasks.
    expect(cost.cascade).toBeLessThanOrEqual(cost.promote! + 1);
    expect(cost.retention).toBeLessThanOrEqual(cost.promote! + 5);
  });

  test("an idle tick reports the oldest registration's due time, and a clock set back deletes one made then", async ({ db }) => {
    const e = await Engine.open(db);
    const first = '01a1b21d-0000-7000-8000-00000000000a';
    const early = '01a1b21d-0000-7000-8000-00000000000b';
    await e.query("select durabo_v1.register_worker($1, '{}')", [first]);
    const due = e.now.getTime() + WEEK;
    expect(Date.parse((await e.tick()).report.retention!.next_due_at as string)).toBe(due);
    await e.advance(1000);
    expect(Date.parse((await e.tick()).report.retention!.next_due_at as string)).toBe(due);

    // The clock set back two weeks: a registration made then is due first, and is deleted.
    await e.advance(-2 * WEEK);
    await e.query("select durabo_v1.register_worker($1, '{}')", [early]);
    await e.advance(WEEK + 1);
    expect((await e.tick()).report.retention).toMatchObject({ workers_deleted: 1, errors: 0 });
    expect(await e.query('select id from durabo.workers')).toEqual([{ id: first }]);
  });

  test('a registration that commits after a call is reported by the next and deleted at the first call after its week', async ({ db }) => {
    const e = await Engine.open(db);
    const writer = await Engine.open(db);
    const late = '01a1b21d-0000-7000-8000-00000000000c';
    const t0 = writer.now.getTime();
    // Registered at T0 in a transaction still open when retention looks, 30 s before its week.
    await writer.query('begin');
    await writer.query("select durabo_v1.register_worker($1, '{}')", [late]);
    await e.advance(WEEK - 30_000);
    expect((await e.tick()).report.retention).toMatchObject({ workers_deleted: 0, next_due_at: null, errors: 0 });
    await writer.query('commit');
    // The next call sees it: at 254044cd the empty look's bound reported null until the restart.
    await e.advance(10_000);
    expect(Date.parse((await e.tick()).report.retention!.next_due_at as string)).toBe(t0 + WEEK);
    // A week and a millisecond after T0, within a minute of the look: deleted (254044cd: kept).
    await e.advance(20_001);
    expect((await e.tick()).report.retention).toMatchObject({ workers_deleted: 1, errors: 0 });
    expect(await e.query('select id from durabo.workers')).toEqual([]);
  });

  // E17 B3: L1's sweep, whose restart a clock set back left days ahead, is gone; the row-delete
  // cursor (430_tick_retention.sql) never restarts and caches no bound. A cursor in use, twenty days
  // on: a finished task with more history than one batch deletes, partly deleted and due again.
  test('a clock set back with a cursor in use hides no registration that commits after a call (B1-R5)', async ({ db }) => {
    const e = await Engine.open(db);
    const writer = await Engine.open(db);
    const late = '01a1b21d-0000-7000-8000-00000000000e';
    const live = '01a1b21d-0000-7000-8000-00000000000f';
    const t0 = e.now.getTime();
    await e.putQueue('q', { retention_ms: 0 });
    await e.advance(20 * DAY);
    const { task_id } = await e.one<{ task_id: string }>("select task_id from durabo_v1.enqueue('q', 'job', '{}')");
    const lease = await e.claimOne('q');
    await e.query(`insert into durabo.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
                   select $1, g, 'step', 's', '{}', 1, durabo.now() from generate_series(0, 999) as g`, [task_id]);
    await e.complete(lease);
    expect((await e.tick()).report.retention).toMatchObject({ fence_published: true, deleted: 0 });
    expect((await e.tick()).report.retention).toMatchObject({ deleted: 0, errors: 0 });
    expect(await e.one('select cursor_id::text as id from durabo.retention_cursor')).toEqual({ id: task_id });

    // A registration at T0 left uncommitted; the clock set back to a week and a millisecond after
    // it, the cursor's restart still days ahead; a call that can't see it; then the commit.
    await writer.query('begin');
    await writer.query("select durabo_v1.register_worker($1, '{}')", [late]);
    await e.setNow(new Date(t0 + WEEK + 1));
    await e.query("select durabo_v1.register_worker($1, '{}')", [live]);
    expect(await retention(e)).toMatchObject({ workers_deleted: 0, errors: 0 });
    await writer.query('commit');
    // The next call deletes it and keeps the live one (254044cd: kept both past the restart).
    await e.advance(1);
    expect(await retention(e)).toMatchObject({ workers_deleted: 1, errors: 0 });
    expect(await e.query('select id from durabo.workers')).toEqual([{ id: live }]);
  });

  test("a registration made after an empty call is in the next call's next_due_at", async ({ db }) => {
    const e = await Engine.open(db);
    const added = '01a1b21d-0000-7000-8000-00000000000d';
    const t0 = e.now.getTime();
    expect((await e.tick()).report.retention).toMatchObject({ next_due_at: null, errors: 0 });
    await e.advance(1000);
    await e.query("select durabo_v1.register_worker($1, '{}')", [added]);
    // At 254044cd the empty call's bound held until the restart, and this reported null.
    await e.advance(1000);
    expect(Date.parse((await e.tick()).report.retention!.next_due_at as string)).toBe(t0 + 1000 + WEEK);
  });
});
