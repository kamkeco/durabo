// tick's E06 jobs never wait for a row lock, never mistake a serialization failure for a bad row,
// never let a held family starve the others, and keep pending work visible in next_due_at. A bad
// unit of work is isolated and reported, and the rest of the tick commits.

import { expect, test } from '../../fixtures/index.ts';
import { type Claimed, Engine, T0 } from '../engine/helpers.ts';
import { LEVELS, SEND_SQL, receive, sessionAt, settle, spawn, waitTasks } from './helpers.ts';

const CAPS = [
  { task: 'parent', version: 1 },
  { task: 'child', version: 1 },
];
const TICK_SQL = 'select * from ripresa_v1.tick(null, 60000)';
const NOW = new Date(T0);

type Report = Record<string, Record<string, unknown>>;

/** Parents that each spawned one child (left ready), then completed. Returns [parent, child] ids. */
async function finishedFamilies(e: Engine, n: number): Promise<Array<[string, string]>> {
  for (let i = 0; i < n; i++) await e.enqueue('q', 'parent', { i });
  const families: Array<[string, string]> = [];
  for (;;) {
    const parents = (await e.claim('q', { caps: [CAPS[0]], limit: 100 })) as Claimed[];
    if (parents.length === 0) break;
    for (const p of parents) {
      families.push([p.task_id, (await spawn(e, p, 0, 'spawn', 'child', {})).child_id as string]);
      expect(await e.complete(p, null)).toBe('ok');
    }
  }
  return families.sort((a, b) => (a[0] < b[0] ? -1 : 1));
}

/**
 * A running parent whose wait with a timeout of 0 abandoned its ready child: handed to the cascade,
 * which queues it for cancellation.
 */
async function abandoned(e: Engine) {
  const parent = await e.enqueue('q', 'parent', {});
  const p = await e.claimOne('q', { caps: CAPS });
  const child = (await spawn(e, p, 0, 'spawn', 'child', {})).child_id as string;
  expect(await waitTasks(e, p, 1, 'kids', [child], 'all', 0)).toMatchObject({ status: 'resolved', outcome: { outcome: 'timeout' } });
  expect(await e.query('select owner_id, children, next_idx from ripresa.abandoned')).toEqual([
    { owner_id: parent, children: [child], next_idx: 0 },
  ]);
  return { parent, p, child };
}

const stateOf = async (e: Engine, id: string) => (await e.one<{ state: string }>('select state from ripresa_test.tasks where id = $1', [id])).state;

/** The exception scopes every job of a tick opened together. */
const subxactsOf = (report: Report) =>
  Object.values(report).reduce((sum, job) => sum + (typeof job === 'object' && job !== null ? Number(job.subxacts ?? 0) : 0), 0);

test.describe("tick's wait and cascade jobs", () => {
  test('the cascade passes over a family whose parent a producer holds instead of waiting for it', async ({ db, sessions }) => {
    const e = await Engine.open(db);
    const [[parent, child]] = (await finishedFamilies(e, 1)) as [[string, string]];
    // Another transaction, left uncommitted, holds the finished parent's row the cascade locks: its
    // ripresa.final_parents row (E17's history layout; a send to a finished task answers from the
    // finished row and locks nothing now).
    const producer = await sessionAt(sessions, 'producer', 'read committed');
    await producer.begin();
    expect(await producer.query(SEND_SQL, [JSON.stringify({ task_id: parent }), 't', '1'])).toEqual([{ status: 'finished', task_id: parent }]);
    expect(await producer.query('select task_id from ripresa.final_parents where task_id = $1 for no key update', [parent])).toEqual([{ task_id: parent }]);
    // A blocked tick would hold every job's advisory lock; a lock timeout turns a wait into an error.
    const ticker = await sessionAt(sessions, 'ticker', 'read committed');
    await ticker.query("select set_config('lock_timeout', '30s', false)");
    const [held] = await ticker.query<{ next_due_at: Date; report: Report }>(TICK_SQL);
    expect(held!.report.cascade).toMatchObject({ processed: 0, errors: 0, quarantined: 0, next_due_at: '2030-01-01T00:00:00.000000Z' });
    expect(held!.next_due_at).toEqual(NOW);
    expect(await stateOf(e, child)).toBe('ready');

    // Counted as locked and set aside for a second (rule d; the coordinator's decision for S2): the
    // next tick after it is due again takes the family.
    expect(held!.report.cascade).toMatchObject({ locked: 1 });
    await producer.commit();
    await ticker.query("select set_config('ripresa.fake_now', $1, false)", [new Date(NOW.getTime() + 1_000).toISOString()]);
    const [done] = await ticker.query<{ next_due_at: Date | null; report: Report }>(TICK_SQL);
    expect(done!.report.cascade).toMatchObject({ cancelled: 1, parents_done: 1, quarantined: 0, next_due_at: null });
    expect(await stateOf(e, child)).toBe('cancelled');
  });

  test('a queued cancellation whose owner a producer holds waits for the next tick, not for the lock', async ({ db, sessions }) => {
    const e = await Engine.open(db);
    const { parent, child } = await abandoned(e);
    const producer = await sessionAt(sessions, 'producer', 'read committed');
    await producer.begin();
    expect(await producer.query(SEND_SQL, [JSON.stringify({ task_id: parent }), 't', '1'])).toEqual([{ status: 'queued', task_id: parent }]);
    const ticker = await sessionAt(sessions, 'ticker', 'read committed');
    await ticker.query("select set_config('lock_timeout', '30s', false)");
    const [held] = await ticker.query<{ next_due_at: Date; report: Report }>(TICK_SQL);
    expect(held!.report.cascade).toMatchObject({ processed: 0, dequeued: 0, errors: 0 });
    expect(held!.next_due_at).toEqual(NOW);
    expect(await stateOf(e, child)).toBe('ready');

    await producer.commit();
    const [done] = await ticker.query<{ report: Report }>(TICK_SQL);
    expect(done!.report.cascade).toMatchObject({ cancelled: 1, dequeued: 1 });
    expect(await e.query('select state, error ->> $2 as reason from ripresa_test.tasks where id = $1', [child, 'reason'])).toEqual([
      { state: 'cancelled', reason: 'abandoned' },
    ]);
  });

  for (const level of LEVELS) {
    test(`${level}: a tick whose snapshot predates a write to the owner retries instead of quarantining the child`, async ({ db, sessions }) => {
      const e = await Engine.open(db);
      const { parent, child } = await abandoned(e);
      const ticker = await sessionAt(sessions, 'ticker', level);
      await ticker.begin();
      await ticker.query('select 1');
      // A send versions the owner's row after the tick's snapshot.
      expect((await db.one<{ status: string }>(SEND_SQL, [JSON.stringify({ task_id: parent }), 't', '1'])).status).toBe('queued');
      const rows = await settle(level, ticker, ticker.start<{ report: Report }>(TICK_SQL), TICK_SQL, []);
      expect(rows[0]!.report.cascade).toMatchObject({ cancelled: 1, dequeued: 1, quarantined: 0, errors: 0 });
      expect(await stateOf(e, child)).toBe('cancelled');
      expect(await e.query('select * from ripresa.maintenance_errors')).toEqual([]);
    });
  }

  test('a hundred held families never starve the next one, and the work they hold stays due', async ({ db, sessions }) => {
    const e = await Engine.open(db);
    const families = await finishedFamilies(e, 101);
    const kids = families.map(([, child]) => child);
    const holder = await sessions.holding('holder', 'select 1 from ripresa.tasks where id = any ($1::uuid[]) for update', [kids.slice(0, 100)]);
    const t = await e.tick(60_000);
    expect(t.report.cascade).toMatchObject({ cancelled: 1, quarantined: 0, errors: 0 });
    expect(await stateOf(e, kids[100]!)).toBe('cancelled');
    expect(t.next_due_at).toEqual(NOW);
    await holder.commit();
    expect((await e.tick(60_000)).report.cascade).toMatchObject({ cancelled: 100 });
    expect((await e.query("select count(*)::int as n from ripresa_test.tasks where state = 'cancelled'"))[0]).toEqual({ n: 101 });
  });

  test("a parent whose flag can't be cleared is reported, and the rest of the cascade commits", async ({ db }) => {
    const e = await Engine.open(db);
    const [[bad, badChild], [, goodChild]] = (await finishedFamilies(e, 2)) as [[string, string], [string, string]];
    // An injected fault: the first parent's cascade_pending can't be cleared.
    await db.query(`create function public.stuck_flag() returns trigger language plpgsql as $$
      begin raise exception 'injected flag fault'; end $$`);
    // The parent has moved (E17's history layout): its flag is cleared on its finished row.
    for (const place of ['ripresa.tasks', 'ripresa.finished', 'ripresa.finished_overflow']) {
      await db.query(`create trigger stuck_flag before update of cascade_pending on ${place} for each row
        when (old.id = '${bad}' and old.cascade_pending and not new.cascade_pending) execute function public.stuck_flag()`);
    }
    const t = await e.tick(60_000);
    // Reported and set aside with a backoff (rule d), never quarantined: it's a finished task.
    expect(t.report.cascade).toMatchObject({ cancelled: 2, parents_done: 1, errors: 1, deferred: 1, quarantined: 0, more: false });
    expect(t.report.cascade!.next_due_at).toBe('2030-01-01T00:00:01.000000Z');
    expect(await stateOf(e, badChild)).toBe('cancelled');
    expect(await stateOf(e, goodChild)).toBe('cancelled');
    expect(await e.query('select job, task_id, message from ripresa.maintenance_errors')).toEqual([
      { job: 'cascade', task_id: bad, message: 'injected flag fault' },
    ]);
    // Passed over until it's due again, then reported again, never silent, never blocking the rest.
    expect((await e.tick(60_000)).report.cascade).toMatchObject({ errors: 0, batches: 0 });
    await e.advance(1_000);
    const again = await e.tick(60_000);
    expect(again.report.cascade).toMatchObject({ errors: 1, deferred: 1 });
    expect(again.report.cascade!.next_due_at).toBe('2030-01-01T00:00:03.000000Z');
  });

  test("a queue entry that can't be dequeued is reported without undoing the tick's other work", async ({ db }) => {
    const e = await Engine.open(db);
    const { child } = await abandoned(e);
    // A healthy timed wait, due in this tick.
    const waiter = await e.enqueue('q', 'job', {});
    const w = await e.claimOne('q');
    expect((await receive(e, w, 0, 'r', 'topic', 1_000)).status).toBe('waiting');
    await db.query(`create function public.stuck_entry() returns trigger language plpgsql as $$
      begin raise exception 'injected queue fault'; end $$`);
    await db.query(`create trigger stuck_entry before delete on ripresa.cancel_queue for each row
      when (old.task_id = '${child}') execute function public.stuck_entry()`);
    await e.advance(5_000);
    const t = await e.tick(60_000);
    expect(t.report.waits).toMatchObject({ resolved: 1 });
    expect(t.report.cascade).toMatchObject({ cancelled: 1, dequeued: 0, errors: 1, quarantined: 0 });
    expect(await stateOf(e, waiter)).toBe('ready');
    expect(await stateOf(e, child)).toBe('cancelled');
    expect(await e.query('select job, task_id, message from ripresa.maintenance_errors')).toEqual([
      { job: 'cascade', task_id: child, message: 'injected queue fault' },
    ]);
  });

  test('failing timeouts never take a tick past 48 subtransactions, and later ticks quarantine them all', async ({ db, invariants }) => {
    invariants.optOut('inserts a checkpoint at each wait\'s seq directly, so its timeout fails', ['I2']);
    const e = await Engine.open(db);
    // 40 due waits whose timeouts fail: their seq already holds a checkpoint (23505).
    for (let i = 0; i < 40; i++) await e.enqueue('q', 'job', { i });
    for (const c of await e.claim('q', { limit: 40 })) {
      expect((await receive(e, c, 0, 'r', 't', 1_000)).status).toBe('waiting');
      await e.query("insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at) values ($1, 0, 'step', 'x', '{}', 1, now())", [c.task_id]);
    }
    await e.advance(5_000);
    // pg_stat_get_backend_subxact exists from PostgreSQL 16: older servers skip that assertion.
    const { v } = await e.one<{ v: number }>("select current_setting('server_version_num')::int as v");
    await e.query('begin');
    const t = await e.tick(60_000);
    const [stats] =
      v >= 160000
        ? await e.query<{ subxact_count: number; subxact_overflowed: boolean }>(
            `select s.subxact_count, s.subxact_overflowed
             from pg_stat_get_backend_idset() as b(id), pg_stat_get_backend_subxact(b.id) as s
             where pg_stat_get_backend_pid(b.id) = pg_backend_pid()`,
          )
        : [];
    await e.query('commit');
    // Every job's scopes count against the tick's one budget; the waits job gets what the jobs
    // before it left, less the cascade's and retention's minimum shares.
    expect(subxactsOf(t.report)).toBeLessThanOrEqual(48);
    expect(t.report.waits!.subxacts as number).toBeLessThanOrEqual(48 - 2 * 4);
    expect(t.report.waits).toMatchObject({ more: true, errors: 0 });
    expect(t.report.waits!.quarantined as number).toBeGreaterThan(0);
    if (v >= 160000) expect(stats).toMatchObject({ subxact_overflowed: false });
    if (v >= 160000) expect(stats!.subxact_count).toBeLessThanOrEqual(48);
    // Later ticks take the rest, a budget's worth at a time, from where the halving stopped.
    for (let i = 0; i < 10; i++) {
      const later = await e.tick(60_000);
      expect(subxactsOf(later.report)).toBeLessThanOrEqual(48);
    }
    expect((await e.query("select count(*)::int as n from ripresa_test.tasks where state = 'quarantined'"))[0]).toEqual({ n: 40 });
  });

  test("a timed-out wait's abandoned children don't count in its batch, and the queue's head is indexed", async ({ db, invariants }) => {
    invariants.optOut('grows its tables with direct inserts, without the attempts, waits and leases the engine would write behind them', ['I2r']);
    const e = await Engine.open(db);
    await e.putQueue('q', {});
    // Two parents, each waiting on 200 children with a deadline: four rows each (the wait, the
    // task, the checkpoint and one abandoned row), so both in one batch.
    for (let i = 0; i < 2; i++) {
      const parent = await e.enqueue('q', 'parent', { i });
      await e.query(
        `insert into ripresa.tasks (id, queue, task, state, run_at, payload, max_attempts, retry, epoch, enqueued_at, parent_id, root_id)
         select ripresa.uuidv7(), 'q', 'child', 'ready', now(), '{}', 5, '{"kind": "none"}', 0, now(), $1, $1 from generate_series(1, 200)`,
        [parent],
      );
      await e.query("update ripresa.tasks set state = 'waiting', cascade_pending = true where id = $1", [parent]);
      await e.query(
        `insert into ripresa.waits (task_id, seq, kind, name, epoch, children, mode, deadline_at, created_at)
         select $1, 0, 'wait', 'kids', 1, array_agg(id order by id), 'all', $2::timestamptz + interval '1 second', $2
         from ripresa_test.tasks where parent_id = $1`,
        [parent, T0],
      );
    }
    await e.advance(5_000);
    const t = await e.tick(60_000);
    expect(t.report.waits).toMatchObject({ resolved: 2, batches: 1 });
    // The cascade then queues and drains the 400 abandoned children, 33 queue entries per batch,
    // within its share of the tick's scopes. It did all 400 in this one tick until E17's history
    // job (72, 445_tick_history.sql) joined ripresa.tick_jobs(): rule (a) reserves a minimum share
    // (tick_min_share, 4) of the 48 scopes for every job still to come, so the cascade now did 398
    // and said more. The contract promises the cascade no count a tick (coordinator, 2026-11-11):
    // what it does promise is asserted here, each level cancelled, every tick within its bound
    // (its scopes, its batches' entries) with no error, and the rest in the next tick, at most two.
    const total = { cancelled: 0, queued: 0, dequeued: 0, batches: 0 };
    let cascade = t.report.cascade!;
    for (let ticks = 0; ; ticks++) {
      expect({ errors: cascade.errors, quarantined: cascade.quarantined }, JSON.stringify(cascade)).toEqual({ errors: 0, quarantined: 0 });
      expect(cascade.subxacts as number, JSON.stringify(cascade)).toBeLessThanOrEqual(48);
      expect(cascade.dequeued as number, JSON.stringify(cascade)).toBeLessThanOrEqual(33 * (cascade.batches as number));
      for (const k of Object.keys(total) as (keyof typeof total)[]) total[k] += cascade[k] as number;
      if (cascade.more !== true) break;
      expect(ticks, 'the cascade drains the 400 within two ticks').toBeLessThan(1);
      cascade = (await e.tick(60_000)).report.cascade!;
    }
    expect(total).toMatchObject({ cancelled: 400, queued: 400, dequeued: 400 });
    expect(total.batches >= 13).toBe(true);
    await e.query("insert into ripresa.cancel_queue (task_id, reason, queued_at) select gen_random_uuid(), 'abandoned', now() from generate_series(1, 5000)");
    await e.query('analyze ripresa.cancel_queue');
    const plan = await e.query<{ 'QUERY PLAN': string }>('explain select min(queued_at) from ripresa.cancel_queue');
    expect(plan.map((r) => r['QUERY PLAN']).join('\n')).toContain('cancel_queue_queued');
  });
});
