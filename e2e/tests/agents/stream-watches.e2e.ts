// Stream watches and notifications (agents.md 2.3, "Notifications"; contract section "Durable AI
// agents (E22)"): an append notifies ripresa_stream_<task> with an empty payload, once per notifying
// transaction, only while a watch's until is after its fence time, the streams switches are on and
// the notification queue is below its limit; a watch racing an append at READ COMMITTED; and tick's
// stream_watches job, bounded per batch and cheap when idle.

import { expect, test } from '../../fixtures/index.ts';
import { callBuffers, planProblems, statementPlans } from '../claims/helpers.ts';
import { type Claimed, Engine, T0, sqlError } from '../engine/helpers.ts';
import { Listener } from '../notify/helpers.ts';
import { type TickReport, sessionAt } from '../waits/helpers.ts';
import { STREAM_APPEND_SQL, streamAppend, streamArgs, streamRead } from './helpers.ts';

async function started(e: Engine): Promise<{ id: string; c: Claimed; channel: string }> {
  const id = await e.enqueue('q', 'job', {});
  const c = await e.claimOne();
  const { channel } = await e.one<{ channel: string }>('select channel from ripresa_v1.stream_channel($1)', [id]);
  return { id, c, channel };
}

const watch = (e: Engine | { one: Engine['one'] }, id: string, ms = 60_000) =>
  e.one<{ s: string }>('select ripresa_v1.watch_stream($1, $2) as s', [id, ms]).then((r) => r.s);

const configure = (e: Engine, queue: string | null, options: Record<string, unknown>) =>
  e.one('select * from ripresa_v1.configure_notifications($1, $2)', [queue, JSON.stringify(options)]);

/** Moves the clock on by `ms`, renewing the lease every 5 s so it stays held. */
async function pass(e: Engine, c: Claimed, ms: number): Promise<void> {
  for (let left = ms; left > 0; left -= 5_000) {
    await e.advance(Math.min(left, 5_000));
    expect((await e.renew([c]))[0]?.status).not.toBe('lost');
  }
}

test.describe('stream notifications', () => {
  test('one notification per notifying transaction while watched; none unwatched, after the watch expires, with a switch off, or above the queue limit', async ({ db }) => {
    const e = await Engine.open(db);
    const { id, c, channel } = await started(e);
    expect(channel).toBe(`ripresa_stream_${id.replaceAll('-', '')}`);
    expect(await e.one('select * from ripresa_v1.stream_channel($1)', [id])).toEqual({ channel, enabled: true });
    const listener = await Listener.open(db, [channel], { arm: false });
    const one = [{ channel, payload: '' }];

    expect((await streamAppend(e, c, 0, 1, ['unwatched'])).status).toBe('stored');
    expect(await listener.drain(e.client)).toEqual([]);

    expect(await watch(e, id)).toBe('running');
    expect(await e.one('select task_id, until from ripresa.stream_watches')).toEqual({ task_id: id, until: new Date(Date.parse(T0) + 60_000) });
    expect((await streamAppend(e, c, 0, 1, ['a'])).status).toBe('stored');
    expect(await listener.drain(e.client)).toEqual(one);
    // Three appends in one transaction: one notification.
    await e.query('begin');
    for (let i = 0; i < 3; i++) expect((await streamAppend(e, c, 1, 1, [`b${i}`])).status).toBe('stored');
    await e.query('commit');
    expect(await listener.drain(e.client)).toEqual(one);
    // A rolled-back append notifies nothing.
    await e.query('begin');
    await streamAppend(e, c, 2, 1, ['gone']);
    await e.query('rollback');
    expect(await listener.drain(e.client)).toEqual([]);

    // A shorter watch keeps the later until; at the until itself the watch no longer notifies.
    expect(await watch(e, id, 1_000)).toBe('running');
    expect((await e.one<{ until: Date }>('select until from ripresa.stream_watches where task_id = $1', [id])).until).toEqual(new Date(Date.parse(T0) + 60_000));
    await pass(e, c, 59_999);
    expect((await streamAppend(e, c, 3, 1, ['last'])).status).toBe('stored');
    expect(await listener.drain(e.client)).toEqual(one);
    await pass(e, c, 1);
    expect((await streamAppend(e, c, 3, 1, ['expired'])).status).toBe('stored');
    expect(await listener.drain(e.client)).toEqual([]);

    // The switches: the installation's, then the queue's; the others don't silence streams.
    expect(await watch(e, id)).toBe('running');
    expect(await configure(e, null, { streams: false })).toEqual({ queue: null, wake: true, results: true, streams: false });
    expect(await e.one('select enabled from ripresa_v1.stream_channel($1)', [id])).toEqual({ enabled: false });
    expect((await streamAppend(e, c, 4, 1, ['off'])).status).toBe('stored');
    expect(await listener.drain(e.client)).toEqual([]);
    await configure(e, null, { streams: true, wake: false, results: false });
    expect((await streamAppend(e, c, 4, 1, ['on'])).status).toBe('stored');
    expect(await listener.drain(e.client)).toEqual(one);
    await configure(e, 'q', { streams: false });
    expect(await e.one('select enabled from ripresa_v1.stream_channel($1)', [id])).toEqual({ enabled: false });
    expect((await streamAppend(e, c, 4, 1, ['queue off'])).status).toBe('stored');
    expect(await listener.drain(e.client)).toEqual([]);
    await configure(e, 'q', { streams: true });
    const audit = await e.query<{ details: { to: Record<string, boolean> } }>(
      "select details from ripresa.audit where action = 'configure_notifications' order by at, id",
    );
    expect(audit.map((a) => a.details.to.streams)).toEqual([false, true, false, true]);

    // Above the notification queue's limit (moved to 0, as tests/notify/health.e2e.ts does).
    await db.query(`create or replace function ripresa.notify_queue_limit() returns double precision
                    language sql immutable parallel safe as $$ select 0::double precision $$`);
    expect((await streamAppend(e, c, 5, 1, ['full'])).status).toBe('stored');
    expect(await listener.drain(e.client)).toEqual([]);
    expect((await streamRead(e, id)).map((r) => r.value)).toEqual(['unwatched', 'a', 'b0', 'b1', 'b2', 'last', 'expired', 'off', 'on', 'queue off', 'full']);
  });

  test('watch_stream: the task state, not_found, nothing recorded for a finished task, and its arguments', async ({ db }) => {
    const e = await Engine.open(db);
    const finished = await e.enqueue('q', 'job', {});
    const c = await e.claimOne();
    expect(c.task_id).toBe(finished);
    expect(await e.complete(c, 'ok')).toBe('ok');
    expect(await watch(e, finished)).toBe('succeeded');
    const ready = await e.enqueue('q', 'job', {});
    expect(await watch(e, ready)).toBe('ready');
    expect(await watch(e, '00000000-0000-4000-8000-000000000009')).toBe('not_found');
    const rows = await e.query<{ task_id: string }>('select task_id from ripresa.stream_watches');
    expect(rows.map((r) => r.task_id)).toEqual([ready]);
    for (const [task, ms] of [[ready, 999], [ready, 600_001], [null, 1_000]] as const) {
      expect((await sqlError(e.query('select ripresa_v1.watch_stream($1, $2)', [task, ms])))?.code).toBe('22023');
    }
    expect(await watch(e, ready, 600_000)).toBe('ready');
    expect((await sqlError(e.query('select * from ripresa_v1.stream_channel($1)', [null])))?.code).toBe('22023');
    // An unknown task's channel follows the installation's switch.
    expect(await e.one('select enabled from ripresa_v1.stream_channel($1)', ['00000000-0000-4000-8000-000000000009'])).toEqual({ enabled: true });
  });

  test('READ COMMITTED: a watch racing an append waits for it; the append in flight is in the next read, and a later one notifies', async ({ db, sessions }) => {
    const e = await Engine.open(db);
    const { id, c, channel } = await started(e);
    const listener = await Listener.open(db, [channel], { arm: false });
    const appender = await sessionAt(sessions, 'appender', 'read committed');
    const reader = await sessionAt(sessions, 'reader', 'read committed');
    await appender.begin();
    expect(await appender.query(STREAM_APPEND_SQL, streamArgs(c, 0, 1, ['in flight']))).toEqual([{ status: 'stored', first_position: '0', last_position: '0' }]);
    const pending = reader.start<{ s: string }>('select ripresa_v1.watch_stream($1, 60000) as s', [id]);
    await reader.expectBlocked({ by: appender, on: 'transactionid' });
    await appender.commit();
    expect(await pending).toEqual([{ s: 'running' }]);
    // The append in flight saw no watch: no notification, and the reader's read after its watch has it.
    expect(await listener.drain(e.client)).toEqual([]);
    expect((await streamRead(reader, id, -1)).map((r) => r.value)).toEqual(['in flight']);
    expect((await streamAppend(appender, c, 1, 1, ['later'])).status).toBe('stored');
    expect(await listener.drain(e.client)).toEqual([{ channel, payload: '' }]);
    expect((await streamRead(reader, id, 0)).map((r) => r.value)).toEqual(['later']);
  });
});

test.describe("tick's stream_watches job", () => {
  test('deletes expired watches only, at most a batch of 500 per budget check, and reports the next expiry', async ({ db }) => {
    const e = await Engine.open(db);
    await e.query(
      `insert into ripresa.stream_watches (task_id, until)
       select gen_random_uuid(), $1::timestamptz - make_interval(secs => g) from generate_series(1, 1200) as g`,
      [T0],
    );
    await e.query(
      `insert into ripresa.stream_watches (task_id, until)
       select gen_random_uuid(), $1::timestamptz + make_interval(secs => g) from generate_series(0, 299) as g`,
      [T0],
    );
    // A budget already spent: the first batch runs, and the job stops with more to do.
    const first = (await e.one<{ r: Record<string, unknown> }>(
      // The budget's end is on the wall clock, as tick's is.
      'select ripresa.tick_stream_watches(ripresa.now(), clock_timestamp() - interval \'1 second\', 4) as r',
    )).r;
    expect(first).toMatchObject({ deleted: 500, batches: 1, more: true, subxacts: 0, processed: 500, lag_ms: 1_200_000 });
    expect((await e.one<{ n: number }>('select count(*)::int as n from ripresa.stream_watches')).n).toBe(1000);
    // A watch at now exactly has expired (an append notifies only while until is after its time).
    const { report } = await e.tick(60_000);
    const job = (report as TickReport).stream_watches!;
    expect(job).toMatchObject({ deleted: 701, batches: 2, more: false, lag_ms: 700_000, next_due_at: '2030-01-01T00:00:01.000000Z' });
    expect((await e.one<{ n: number }>('select count(*)::int as n from ripresa.stream_watches')).n).toBe(299);
    expect((await e.one<{ n: number }>('select count(*)::int as n from ripresa.stream_watches where until <= $1', [T0])).n).toBe(0);
  });

  test('idle, the job reads the head of its index: plans by index under stale statistics, and buffers that live watches do not grow', async ({ db }) => {
    const e = await Engine.open(db);
    const s = await db.session();
    await s.query('alter table ripresa.stream_watches set (autovacuum_enabled = off)');
    await s.query('analyze ripresa.stream_watches');
    for (let i = 0; i < 3; i++) await e.tick();
    const before = await callBuffers(e.client, 'select * from ripresa_v1.tick()');
    await s.query(
      `insert into ripresa.stream_watches (task_id, until)
       select gen_random_uuid(), $1::timestamptz + make_interval(secs => g) from generate_series(1, 5000) as g`,
      [T0],
    );
    for (const label of ['stale', 'fresh']) {
      if (label === 'fresh') await s.query('analyze ripresa.stream_watches');
      const plans = (await statementPlans(e.client, 'select * from ripresa_v1.tick()')).filter((p) => p.query.includes('stream_watches'));
      expect(plans.length, label).toBeGreaterThan(0);
      expect(planProblems(plans), label).toEqual([]);
      for (let i = 0; i < 3; i++) await e.tick();
      const after = await callBuffers(e.client, 'select * from ripresa_v1.tick()');
      expect(after - before, `${label}: ${before} -> ${after}`).toBeLessThanOrEqual(6);
    }
    expect((await e.one<{ n: number }>('select count(*)::int as n from ripresa.stream_watches')).n).toBe(5000);
  });

  test("job 100 is declared after the runner, holding its run as ripresa.tick_run; its line in tick comes after retention's and metrics', and its name isn't in tick_jobs()", async ({ db }) => {
    const e = await Engine.open(db);
    const src = (await e.one<{ s: string }>("select prosrc as s from pg_proc where oid = 'ripresa.tick_stream_watches(timestamptz, timestamptz, int)'::regprocedure")).s;
    expect(src).toMatch(/\bv_run ripresa\.tick_run;/);
    expect(src).not.toMatch(/\bv_run record\b/);
    const tick = (await e.one<{ s: string }>("select prosrc as s from pg_proc where oid = 'ripresa_v1.tick(uuid, int)'::regprocedure")).s;
    const at = (job: string) => tick.indexOf(`'${job}'`);
    expect(at('stream_watches')).toBeGreaterThan(at('metrics'));
    expect(at('metrics')).toBeGreaterThan(at('retention'));
    expect(await e.one('select not (\'stream_watches\' = any (ripresa.tick_jobs())) as outside')).toEqual({ outside: true });
    // Idle, the job reports its due time from its one probe, with no scope opened.
    const { report } = await e.tick(60_000);
    expect((report as TickReport).stream_watches).toMatchObject({ subxacts: 0, batches: 0, errors: 0, next_due_at: null });
  });
});
