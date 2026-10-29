// The batches of tick's E06 jobs: rows another transaction holds are skipped before a batch's limit
// counts them, so a held prefix never starves the work after it; a batch writes at most 300 rows,
// counting what the triggers write, however many children a wait names; and the fallback that
// redoes a failed batch unit by unit takes every time it writes after its own locks.

import { expect, test } from '../../fixtures/index.ts';
import { type Claimed, Engine } from '../engine/helpers.ts';
import { LEVELS, continueAsNew, receive, sessionAt, spawn, waitTasks } from './helpers.ts';

const CAPS = [
  { task: 'parent', version: 1 },
  { task: 'child', version: 1 },
];
const TICK_SQL = 'select * from ripresa_v1.tick(null, 1000)';
// What the current transaction has written so far, triggers included.
const WRITTEN_SQL = `select coalesce(sum(n_tup_ins + n_tup_upd + n_tup_del), 0)::int as n
  from pg_stat_xact_user_tables where schemaname = 'ripresa'`;

type Report = Record<string, Record<string, unknown>>;

const stateOf = async (e: Engine, id: string) => (await e.one<{ state: string }>('select state from ripresa.tasks where id = $1', [id])).state;

/** Spawns n children of the claimed parent from seq 0 in one statement; their ids, sorted. */
async function spawnMany(e: Engine, p: Claimed, n: number): Promise<string[]> {
  const rows = await e.query<{ id: string }>(
    `select s.child_id as id from generate_series(0, $4 - 1) as g,
       lateral ripresa_v1.spawn($1, $2, $3, g, 'spawn-' || g, 'child', '{}', '{}') as s`,
    [p.task_id, p.epoch, p.lease_token, n],
  );
  return rows.map((r) => r.id).sort();
}

/** Runs sql in its own transaction on e; returns its rows and how many rows the transaction wrote. */
async function measured<R extends Record<string, unknown>>(e: Engine, sql: string): Promise<{ rows: R[]; written: number }> {
  await e.query('begin');
  // The view also counts what earlier transactions of the session wrote and the server hasn't
  // flushed yet (PostgreSQL 15 on), which nothing flushes inside a transaction: take the difference.
  const before = (await e.one<{ n: number }>(WRITTEN_SQL)).n;
  const rows = await e.query<R>(sql);
  const written = (await e.one<{ n: number }>(WRITTEN_SQL)).n - before;
  await e.query('commit');
  return { rows, written };
}

test.describe("a held prefix never starves tick's E06 jobs", () => {
  for (const level of LEVELS) {
    test(`${level}: 100 held due waits don't starve the one after them`, async ({ db, sessions }) => {
      const e = await Engine.open(db);
      for (let i = 0; i < 101; i++) await e.enqueue('q', 'job', { i });
      const ids: string[] = [];
      for (let batch = await e.claim('q', { limit: 100 }); batch.length > 0; batch = await e.claim('q', { limit: 100 })) {
        for (const c of batch) {
          expect((await receive(e, c, 0, 'r', 't', 1_000)).status).toBe('waiting');
          ids.push(c.task_id);
        }
      }
      ids.sort();
      await e.advance(5_000);
      // The 100 oldest due waits (same deadline, so by task id) are held by another transaction.
      const holder = await sessionAt(sessions, 'holder', 'read committed');
      await holder.begin();
      await holder.query('select id from ripresa.tasks where id = any ($1::uuid[]) for no key update', [ids.slice(0, 100)]);
      const ticker = await sessionAt(sessions, 'ticker', level);
      await ticker.query("select set_config('ripresa.fake_now', $1, false)", [e.now.toISOString()]);
      const [t] = await ticker.query<{ report: Report }>(TICK_SQL);
      expect(t!.report.waits).toMatchObject({ resolved: 1, errors: 0, quarantined: 0 });
      expect(await stateOf(e, ids[100]!)).toBe('ready');
      await holder.rollback();
      const [rest] = await ticker.query<{ report: Report }>(TICK_SQL);
      expect(rest!.report.waits).toMatchObject({ resolved: 100 });
    });

    test(`${level}: 33 held queued cancellations don't starve the one after them`, async ({ db, sessions }) => {
      const e = await Engine.open(db);
      await e.enqueue('q', 'parent', {});
      const p = await e.claimOne('q', { caps: [CAPS[0]] });
      const kids = await spawnMany(e, p, 34);
      // continue_as_new queues the old run's 34 open children for cancellation.
      expect((await continueAsNew(e, p, {})).status).toBe('continued');
      expect((await e.one<{ n: number }>('select count(*)::int as n from ripresa.cancel_queue')).n).toBe(34);
      const holder = await sessionAt(sessions, 'holder', 'read committed');
      await holder.begin();
      await holder.query('select id from ripresa.tasks where id = any ($1::uuid[]) for no key update', [kids.slice(0, 33)]);
      const ticker = await sessionAt(sessions, 'ticker', level);
      const [t] = await ticker.query<{ report: Report }>(TICK_SQL);
      expect(t!.report.cascade).toMatchObject({ cancelled: 1, dequeued: 1, errors: 0, quarantined: 0 });
      expect(await stateOf(e, kids[33]!)).toBe('cancelled');
      await holder.rollback();
      const [rest] = await ticker.query<{ report: Report }>(TICK_SQL);
      expect(rest!.report.cascade).toMatchObject({ cancelled: 33, dequeued: 33 });
    });

    test(`${level}: queueing abandoned children never waits on a continue_as_new that hasn't committed`, async ({ db, sessions }) => {
      const e = await Engine.open(db);
      await e.enqueue('q', 'parent', {});
      const p = await e.claimOne('q', { caps: [CAPS[0]] });
      const kid = (await spawn(e, p, 0, 'spawn', 'child', {})).child_id as string;
      // A timeout of 0 resolves at once and hands the open child to the cascade as an abandoned row.
      expect((await waitTasks(e, p, 1, 'kids', [kid], 'all', 0)).status).toBe('resolved');
      // Another session continues the parent as new, which queues the same child, and doesn't commit.
      const continuer = await sessionAt(sessions, 'continuer', level);
      await continuer.begin();
      expect((await continueAsNew(continuer, p, {})).status).toBe('continued');
      // The cascade passes over the abandoned row, whose owner the continuer holds, instead of waiting
      // for the continuer's uncommitted entry: it returns while the continuer is still open (a lock
      // wait would fail it with 55P03).
      const ticker = await sessionAt(sessions, 'ticker', level);
      await ticker.query("select set_config('lock_timeout', '5s', false)");
      const cascade = (budget: string) =>
        ticker.query<{ r: Record<string, unknown>; now: Date }>(
          `select ripresa.tick_cascade(ripresa.now(), clock_timestamp() + interval '${budget}', 30) as r, ripresa.now() as now`,
        );
      const [held] = await cascade('10 milliseconds');
      expect(held!.r).toMatchObject({ queued: 0, cancelled: 0, dequeued: 0, errors: 0, quarantined: 0 });
      // The abandoned row is left whole, its cursor where it was, and the job is due again at once.
      expect(await e.query('select next_idx from ripresa.abandoned')).toEqual([{ next_idx: 0 }]);
      expect(Date.parse(held!.r.next_due_at as string)).toBe(held!.now.getTime());
      expect(await stateOf(e, kid)).toBe('ready');
      await continuer.commit();
      // Once the continuer commits, the child is cancelled once, whichever producer queued it.
      const [after] = await cascade('10 seconds');
      expect(after!.r).toMatchObject({ cancelled: 1, dequeued: 1, errors: 0, quarantined: 0 });
      expect(await stateOf(e, kid)).toBe('cancelled');
      expect(await e.one('select (select count(*)::int from ripresa.abandoned) as abandoned, (select count(*)::int from ripresa.cancel_queue) as queued')).toEqual({
        abandoned: 0,
        queued: 0,
      });
    });
  }
});

test.describe("a batch of tick's E06 jobs writes at most 300 rows", () => {
  test('a timeout on 1,000 children, and the cancellations it leads to, stay within the bound', async ({ db }) => {
    const e = await Engine.open(db);
    const parent = await e.enqueue('q', 'parent', {});
    const p = await e.claimOne('q', { caps: [CAPS[0]] });
    const kids = await spawnMany(e, p, 1000);
    expect((await waitTasks(e, p, 1000, 'kids', kids, 'all', 1)).status).toBe('waiting');
    await e.advance(1_000);

    // The timeout is one batch of four rows, however many children the wait names.
    const timeout = await measured<{ r: Record<string, unknown> }>(e, "select ripresa.tick_waits(ripresa.now(), clock_timestamp() + interval '10 seconds', 30) as r");
    expect(timeout.rows[0]!.r).toMatchObject({ resolved: 1, batches: 1 });
    expect(timeout.written).toBeLessThanOrEqual(300);
    expect(await stateOf(e, parent)).toBe('ready');

    // The parent runs again and waits for all of them, with no timeout: the cancellation of the
    // last one resolves that wait, recording 1,000 rows, a unit that can't be split.
    const again = await e.claimOne('q', { caps: [CAPS[0]] });
    expect((await waitTasks(e, again, 1001, 'kids-again', kids, 'all')).status).toBe('waiting');

    type Batch = { o_cancelled: number; o_dequeued: number; o_queued: number; o_rows: number };
    const big: Array<{ batch: Batch; written: number }> = [];
    let batches = 0;
    for (;;) {
      const { rows, written } = await measured<Batch>(e, 'select * from ripresa.cascade_batch(ripresa.now(), null)');
      const batch = rows[0]!;
      if (batch.o_rows === 0) break;
      batches++;
      expect(written).toBeLessThanOrEqual(Math.max(batch.o_rows, 0));
      if (written > 300) big.push({ batch, written });
      expect(batches).toBeLessThan(200);
    }
    // Only the resolving cancellation exceeds 300 rows, alone in its batch.
    expect(big).toHaveLength(1);
    expect(big[0]!.batch).toMatchObject({ o_cancelled: 1, o_dequeued: 1, o_queued: 0 });
    expect(big[0]!.written).toBeLessThanOrEqual(1006);
    expect((await e.one<{ n: number }>("select count(*)::int as n from ripresa.tasks where parent_id = $1 and state = 'cancelled'", [parent])).n).toBe(1000);
    expect(await stateOf(e, parent)).toBe('ready');
    expect((await e.one<{ n: number }>('select count(*)::int as n from ripresa.wait_results where task_id = $1 and seq = 1001', [parent])).n).toBe(1000);
  });
});

test.describe("the cascade's fallback", () => {
  test("takes the time it writes after its own locks, never the tick's start", async ({ db }) => {
    const e = await Engine.open(db);
    // A finished parent's child, for the cascade, and an abandoned child, for the queue.
    await e.enqueue('q', 'parent', {});
    const p = await e.claimOne('q', { caps: [CAPS[0]] });
    const orphan = (await spawn(e, p, 0, 'spawn', 'child', {})).child_id as string;
    expect(await e.complete(p, null)).toBe('ok');
    await e.enqueue('q', 'parent', {});
    const o = await e.claimOne('q', { caps: [CAPS[0]] });
    const dropped = (await spawn(e, o, 0, 'spawn', 'child', {})).child_id as string;
    expect((await waitTasks(e, o, 1, 'kids', [dropped], 'all', 0)).status).toBe('resolved');
    // Fault injection in this test's database: the first cancellation the tick attempts waits 200 ms
    // and fails, so the fast path rolls back and the fallback redoes the batch unit by unit.
    await db.query('create sequence public.fault_seq');
    await db.query(`create function public.slow_fault() returns trigger language plpgsql as $$
      begin
        if nextval('public.fault_seq') = 1 then
          perform pg_sleep(0.2);
          raise exception 'injected fault';
        end if;
        return new;
      end $$`);
    await db.query(`create trigger slow_fault before update on ripresa.tasks for each row
      when (new.state = 'cancelled' and old.state <> 'cancelled') execute function public.slow_fault()`);
    const real = await Engine.openRealClock(db);
    const t = await real.tick();
    expect(t.report.cascade).toMatchObject({ cancelled: 2, errors: 0, quarantined: 0 });
    for (const id of [orphan, dropped]) {
      expect(
        await real.one('select finished_at >= $2::timestamptz + interval \'200 milliseconds\' as late from ripresa.tasks where id = $1', [id, t.report.now]),
      ).toEqual({ late: true });
    }
  });
});
