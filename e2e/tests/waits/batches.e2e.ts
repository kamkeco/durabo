// The batches of tick's E06 jobs: rows another transaction holds are passed over, so a held prefix
// never starves the work after it; a batch writes at most 300 rows, counting what the triggers
// write and each cancellation's move to the finished tables (E17, P1: the finished row, the live
// row's delete and the history it moves), however many children a wait names, but for the one
// cancellation that resolves a wait, which runs in a batch of its own, keeping its history pending;
// and each batch takes the time it writes after its own locks.

import { expect, test } from '../../fixtures/index.ts';
import { type Claimed, Engine, T0 } from '../engine/helpers.ts';
import { LEVELS, type Runner, continueAsNew, receive, sessionAt, spawn, waitTasks } from './helpers.ts';
import { deltaWitness } from "../metrics/helpers.ts";
import { buckets, place } from '../layout/helpers.ts';

const CAPS = [
  { task: 'parent', version: 1 },
  { task: 'child', version: 1 },
];
const TICK_SQL = 'select * from ripresa_v1.tick(null, 60000)';
// What the current transaction has written so far, triggers included, less the metric deltas,
// which rule (f) doesn't count (contract section 8; one append a transition, E18).
const WRITTEN_SQL = `select coalesce(sum(n_tup_ins + n_tup_upd + n_tup_del), 0)::int as n
  from pg_stat_xact_user_tables where schemaname = 'ripresa' and relname <> 'metric_deltas'`;

type Report = Record<string, Record<string, unknown>>;

const stateOf = async (e: Engine, id: string) => (await e.one<{ state: string }>('select state from ripresa_test.tasks where id = $1', [id])).state;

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
async function measured<R extends Record<string, unknown>>(e: Runner, sql: string): Promise<{ rows: R[]; written: number }> {
  await e.query('begin');
  // The view also counts what earlier transactions of the session wrote and the server hasn't
  // flushed yet (PostgreSQL 15 on), which nothing flushes inside a transaction: take the difference.
  const before = (await e.one<{ n: number }>(WRITTEN_SQL)).n;
  const witness = await deltaWitness(e);
  const rows = await e.query<R>(sql);
  const written = (await e.one<{ n: number }>(WRITTEN_SQL)).n - before;
  // The deltas rule (f) leaves out: one a transition the batch made.
  const d = await witness.check();
  expect(d.deltas, 'the metric deltas of the batch').toBe(d.transitions);
  await e.query('commit');
  return { rows, written };
}

/**
 * A parent waiting for all of 1,000 children: 999 already cancelled, and x, whose cancellation
 * resolves the wait, a unit of more than 300 rows. x and y, both waiting on a receive (so that
 * cancelling one writes its own wait and checkpoint too), were abandoned by an earlier wait of the
 * parent that timed out; x sorts first, so the cascade's queue reaches it first.
 */
async function resolvingUnit(e: Engine): Promise<{ parent: string; x: string; y: string }> {
  // Buckets for the fake clock, so final transitions move their task and history there (E17).
  await buckets(e);
  const parent = await e.enqueue('q', 'parent', {});
  const p = await e.claimOne('q', { caps: [CAPS[0]] });
  const others = await spawnMany(e, p, 999);
  for (const seq of [999, 1000]) {
    expect((await spawn(e, p, seq, `spawn-${seq}`, 'child', {}, { queue: 'x' })).status).toBe('stored');
  }
  const pair = await e.claim('x', { caps: [CAPS[1]], limit: 2 });
  expect(pair).toHaveLength(2);
  for (const c of pair) expect((await receive(e, c, 0, 'r', 't')).status).toBe('waiting');
  const [x, y] = pair.map((c) => c.task_id).sort() as [string, string];
  await e.query('select ripresa_v1.cancel(id) from unnest($1::uuid[]) as id', [others]);
  expect((await waitTasks(e, p, 1001, 'pair', [x, y], 'all', 1)).status).toBe('waiting');
  await e.advance(1_000);
  const timeout = await e.one<{ r: unknown }>("select ripresa.tick_waits(ripresa.now(), clock_timestamp() + interval '10 seconds', 30) as r");
  expect(timeout.r).toMatchObject({ resolved: 1 });
  const again = await e.claimOne('q', { caps: [CAPS[0]] });
  expect((await waitTasks(e, again, 1002, 'all', [...others, x], 'all')).status).toBe('waiting');
  return { parent, x, y };
}

// One call of the cascade whose budget is spent from the start: it runs one batch, then stops.
const SPENT_SQL = 'select ripresa.tick_cascade(ripresa.now(), clock_timestamp(), 30) as r';
type Job = { r: Record<string, unknown> };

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
  test('a batch admits work by the rows it will write: 100 timeouts of three rows, 75 of four, the open children of an abandoned row', async ({ db, invariants }) => {
    invariants.optOut('grows its tables with direct inserts, without the attempts, waits and leases the engine would write behind them', ['I2r', 'I5']);
    const e = await Engine.open(db);
    await e.putQueue('q', {});
    const id = (series: number, g: string) => `('00000000-0000-7000-${series.toString(16).padStart(4, '0')}-' || lpad(to_hex(${g}), 12, '0'))::uuid`;
    // 100 tasks waiting on a message, then 100 waiting on a child of their own, all due; and an owner
    // whose abandoned row names 100 children, the first 60 of them cancelled already.
    await e.query(
      `insert into ripresa.tasks (id, queue, task, state, run_at, payload, max_attempts, retry, epoch, enqueued_at, parent_id, root_id, finished_at, expire_at)
       select ${id(1, 'g')}, 'q', 'job', 'waiting', $1::timestamptz, '{}'::jsonb, 5, '{"kind": "none"}'::jsonb, 1, $1::timestamptz, null::uuid, ${id(1, 'g')}, null::timestamptz, null::timestamptz
       from generate_series(1, 200) as g
       union all
       select ${id(2, 'g')}, 'q', 'job', 'ready', $1::timestamptz, '{}'::jsonb, 5, '{"kind": "none"}'::jsonb, 0, $1::timestamptz, ${id(1, 'g + 100')}, ${id(1, 'g + 100')}, null::timestamptz, null::timestamptz
       from generate_series(1, 100) as g
       union all
       select ${id(3, '1')}, 'q', 'job', 'ready', $1::timestamptz, '{}'::jsonb, 5, '{"kind": "none"}'::jsonb, 0, $1::timestamptz, null::uuid, ${id(3, '1')}, null::timestamptz, null::timestamptz
       union all
       select ${id(4, 'g')}, 'q', 'job', case when g <= 60 then 'cancelled' else 'ready' end, $1::timestamptz, '{}'::jsonb, 5, '{"kind": "none"}'::jsonb, 0,
              $1::timestamptz, ${id(3, '1')}, ${id(3, '1')}, case when g <= 60 then $1::timestamptz end,
              case when g <= 60 then $1::timestamptz + interval '7 days' end
       from generate_series(1, 100) as g`,
      [T0],
    );
    await e.query(
      `insert into ripresa.waits (task_id, seq, kind, name, epoch, topic, children, mode, deadline_at, created_at)
       select ${id(1, 'g')}, 0, case when g <= 100 then 'receive' else 'wait' end, 'w', 1,
              case when g <= 100 then 't' end, case when g > 100 then array[${id(2, 'g - 100')}] end, case when g > 100 then 'all' end,
              $1::timestamptz - interval '1 second' + g * interval '1 millisecond', $1::timestamptz
       from generate_series(1, 200) as g`,
      [T0],
    );
    await e.query(
      `insert into ripresa.abandoned (id, owner_id, children, queued_at)
       select ${id(5, '1')}, ${id(3, '1')}, array_agg(${id(4, 'g')} order by g), $1::timestamptz from generate_series(1, 100) as g`,
      [T0],
    );
    // Each call, its budget spent, runs one batch. The abandoned row's 40 open children fit one
    // batch of the cascade, the 60 final ones costing nothing, so the row is done with.
    const expanded = await measured<Job>(e, SPENT_SQL);
    expect(expanded.rows[0]!.r).toMatchObject({ queued: 40, batches: 1, errors: 0 });
    expect(expanded.written).toBe(40 + 1);
    expect(await e.query('select 1 from ripresa.abandoned')).toEqual([]);
    // 100 receive timeouts (three rows each), then 75 child-wait timeouts (four, with their
    // abandoned rows), then the last 25.
    const timeouts = 'select ripresa.tick_waits(ripresa.now(), clock_timestamp(), 40) as r';
    for (const [resolved, rows] of [
      [100, 300],
      [75, 300],
      [25, 100],
    ] as const) {
      const call = await measured<Job>(e, timeouts);
      expect(call.rows[0]!.r).toMatchObject({ resolved, batches: 1, errors: 0, quarantined: 0 });
      expect(call.written).toBe(rows);
    }
  });

  test("a batch of the waits job's deferred rows counts each deferral's delete: 75 timeouts and their deferrals, then the rest", async ({ db, invariants }) => {
    invariants.optOut('grows its tables with direct inserts, without the attempts, waits and leases the engine would write behind them', ['I2r', 'I5']);
    const e = await Engine.open(db);
    await e.putQueue('q', {});
    const id = (g: string) => `('00000000-0000-7000-0001-' || lpad(to_hex(${g}), 12, '0'))::uuid`;
    // 100 tasks waiting on a message, all due, which the job set aside earlier and are due again.
    await e.query(
      `with t as (
         insert into ripresa.tasks (id, queue, task, state, run_at, payload, max_attempts, retry, epoch, enqueued_at, root_id)
         select ${id('g')}, 'q', 'job', 'waiting', $1::timestamptz, '{}', 5, '{"kind": "none"}', 1, $1::timestamptz, ${id('g')}
         from generate_series(1, 100) as g
         returning id)
       insert into ripresa.waits (task_id, seq, kind, name, epoch, topic, deadline_at, created_at)
       select t.id, 0, 'receive', 'w', 1, 't', $1::timestamptz - interval '1 second', $1::timestamptz from t`,
      [T0],
    );
    await e.query(
      `insert into ripresa.tick_deferrals (job, task_id, reason, until)
       select 10, ${id('g')}, 'failed', $1::timestamptz - interval '1 second' from generate_series(1, 100) as g`,
      [T0],
    );
    // Each call, its budget spent, runs one batch: three rows a timeout and the delete of its
    // deferral, so 75 of them make 300 rows; then the last 25.
    const timeouts = 'select ripresa.tick_waits(ripresa.now(), clock_timestamp(), 40) as r';
    for (const [resolved, rows] of [
      [75, 300],
      [25, 100],
    ] as const) {
      const call = await measured<Job>(e, timeouts);
      expect(call.rows[0]!.r).toMatchObject({ resolved, batches: 1, errors: 0, quarantined: 0 });
      expect(call.written).toBe(rows);
    }
    expect(await e.query('select 1 from ripresa.tick_deferrals')).toEqual([]);
  });

  test("a full batch of the cascade keeps its cursor's row within 300: 196 rows of cancellations with their moves, 25 parents' flags of two rows, 49 rows of abandoned children", async ({ db, invariants }) => {
    // I3 too: the 22 children the batch leaves waiting have no attempt row behind their wait.
    invariants.optOut('grows its tables with direct inserts, without the attempts, waits and leases the engine would write behind them', ['I2r', 'I3', 'I5']);
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const id = (series: number, g: string) => `('00000000-0000-7000-${series.toString(16).padStart(4, '0')}-' || lpad(to_hex(${g}), 12, '0'))::uuid`;
    const task = (series: number, state: string, epoch: number, parent: string | null, pending: boolean, n: number) =>
      `select ${id(series, 'g')}, 'q', 'job', '${state}', $1::timestamptz, '{}'::jsonb, 5, '{"kind": "none"}'::jsonb, ${epoch}, $1::timestamptz,
              ${parent ?? 'null::uuid'}, ${parent ?? id(series, 'g')}, ${state === 'succeeded' ? '$1::timestamptz' : 'null::timestamptz'},
              ${state === 'succeeded' ? "$1::timestamptz + interval '7 days'" : 'null::timestamptz'}, ${pending}
       from generate_series(1, ${n}) as g`;
    // A finished parent (series 1) with 50 children waiting on a message (series 2), seven rows each
    // to cancel (the child, its wait, its checkpoint, and its move, E17: the finished row's insert,
    // the live row's delete and the checkpoint moved; the parent has moved, so the trigger's write
    // of its row writes nothing): (A) takes 28 of them, 196 rows. 49 more finished parents with
    // nothing to cancel (series 3): (B) clears 25 flags, two rows each (the parent's row in
    // final_parents and the flag on its finished row). Two abandoned rows (series 5) of two owners
    // (series 4), the older naming 49 open children (series 6), the other one (series 7): (C) queues
    // as many of them as fit beside the cursor's row. Before the move was counted, (A) took all 50
    // (350 rows) and (B) wrote 100.
    await e.query(
      `insert into ripresa.tasks (id, queue, task, state, run_at, payload, max_attempts, retry, epoch, enqueued_at, parent_id, root_id, finished_at, expire_at, cascade_pending)
       ${task(1, 'ready', 0, null, true, 1)}
       union all ${task(2, 'waiting', 1, id(1, '1'), false, 50)}
       union all ${task(3, 'ready', 0, null, true, 49)}
       union all ${task(4, 'ready', 0, null, false, 2)}
       union all ${task(6, 'ready', 0, null, false, 49)}
       union all ${task(7, 'ready', 0, null, false, 1)}`,
      [T0],
    );
    await e.query(
      `insert into ripresa.waits (task_id, seq, kind, name, epoch, topic, created_at)
       select ${id(2, 'g')}, 0, 'receive', 'r', 1, 't', $1::timestamptz from generate_series(1, 50) as g`,
      [T0],
    );
    await e.query(
      `insert into ripresa.abandoned (id, owner_id, children, queued_at)
       select ${id(5, '1')}, ${id(4, '1')}, array_agg(${id(6, 'g')} order by g), $1::timestamptz from generate_series(1, 49) as g
       union all
       select ${id(5, '2')}, ${id(4, '2')}, array[${id(7, '1')}], $1::timestamptz + interval '1 millisecond'`,
      [T0],
    );
    // The parents finish: each moves to its bucket with its ripresa.final_parents row (E17, P1).
    await e.query(
      `update ripresa.tasks set state = 'succeeded', finished_at = $1::timestamptz, expire_at = $1::timestamptz + interval '7 days'
       where id = ${id(1, '1')} or id = any (array(select ${id(3, 'g')} from generate_series(1, 49) as g))`,
      [T0],
    );
    expect(await e.one('select count(*)::int as n from ripresa.final_parents')).toEqual({ n: 50 });
    // One batch, its budget spent: 196 + 50 + 48 entries and the older row's update.
    const call = await measured<Job>(e, SPENT_SQL);
    expect(call.rows[0]!.r).toMatchObject({ cancelled: 28, parents_done: 25, queued: 48, errors: 0, quarantined: 0, more: true });
    expect(call.written).toBe(196 + 50 + 48 + 1);
  });

  test("a failing row's handling runs alone and writes at most 4 rows: a running child whose request can't be written", async ({ db }) => {
    const e = await Engine.open(db);
    await e.enqueue('q', 'parent', {});
    const p = await e.claimOne('q', { caps: [CAPS[0]] });
    const kid = (await spawn(e, p, 0, 's', 'child', {})).child_id as string;
    expect((await e.claimOne('q', { caps: [CAPS[1]] })).task_id).toBe(kid);
    expect(await e.complete(p, null)).toBe('ok');
    // Fault injection in this test's database: the cascade's request to cancel the child raises.
    await db.query(`create function public.no_request() returns trigger language plpgsql as $$
      begin raise exception 'injected request fault'; end $$`);
    await db.query(`create trigger no_request before update on ripresa.tasks for each row
      when (old.id = '${kid}' and new.cancel_requested and not old.cancel_requested) execute function public.no_request()`);
    const call = await measured<Job>(e, SPENT_SQL);
    expect(call.rows[0]!.r).toMatchObject({ cancel_requested: 0, quarantined: 1, deferred: 1, errors: 0 });
    // The attempt that raised wrote nothing (the trigger refused the row first); the handling wrote
    // the child's attempt, lease and row (its quarantine) and its deferral, and nothing else ran.
    expect(call.written).toBe(4);
    expect(await stateOf(e, kid)).toBe('quarantined');
  });

  test("a batch with a failing row writes the others' rows once and the failing row's handling on top", async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const id = (series: number, g: string) => `('00000000-0000-7000-${series.toString(16).padStart(4, '0')}-' || lpad(to_hex(${g}), 12, '0'))::uuid`;
    // A finished parent with 50 open children; cancelling the first, whose id sorts first, raises.
    await e.query(
      `insert into ripresa.tasks (id, queue, task, state, run_at, payload, max_attempts, retry, epoch, enqueued_at, parent_id, root_id, finished_at, expire_at, cascade_pending)
       select ${id(1, '1')}, 'q', 'job', 'ready', $1::timestamptz, '{}'::jsonb, 5, '{"kind": "none"}'::jsonb, 0, $1::timestamptz, null::uuid, ${id(1, '1')}, null::timestamptz,
              null::timestamptz, true
       union all
       select ${id(2, 'g')}, 'q', 'job', 'ready', $1::timestamptz, '{}'::jsonb, 5, '{"kind": "none"}'::jsonb, 0, $1::timestamptz, ${id(1, '1')}, ${id(1, '1')}, null, null, false
       from generate_series(1, 50) as g`,
      [T0],
    );
    // The parent finishes: it moves to its bucket with its ripresa.final_parents row (E17, P1).
    await e.query(
      `update ripresa.tasks set state = 'succeeded', finished_at = $1::timestamptz, expire_at = $1::timestamptz + interval '7 days'
       where id = ${id(1, '1')}`,
      [T0],
    );
    const bad = (await e.one<{ id: string }>(`select ${id(2, '1')} as id`)).id;
    await db.query(`create function public.no_cancel() returns trigger language plpgsql as $$
      begin raise exception 'injected cancel fault'; end $$`);
    await db.query(`create trigger no_cancel before update on ripresa.tasks for each row
      when (old.id = '${bad}' and new.state = 'cancelled') execute function public.no_cancel()`);
    const call = await measured<Job>(e, SPENT_SQL);
    expect(call.rows[0]!.r).toMatchObject({ cancelled: 49, quarantined: 1, deferred: 1, errors: 0 });
    // The batch is halved down to the failing child. Every attempt that raised did so at it, the
    // first row its statement reached, before writing anything; the 49 others wrote their rows once
    // (the child and its move, E17: the finished row's insert and the live row's delete; the parent
    // has moved, so the trigger's write of its row writes nothing), and the failing child's handling
    // its row and its deferral: at most 4 rows on top of the rolled-back attempts, which
    // pg_stat_xact counts too.
    expect(call.written - 49 * 3).toBe(2);
    expect(await stateOf(e, bad)).toBe('quarantined');
  });

  test('a timeout on 1,000 children, and the cancellations it leads to, stay within the bound', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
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

    // Each call, its budget spent, runs one batch of the cascade. Every batch writes at most 300
    // rows but one: the cancellation that resolves the wait, alone in its batch.
    const big: Array<{ job: Record<string, unknown>; written: number }> = [];
    for (let calls = 0; ; calls++) {
      expect(calls).toBeLessThan(200);
      const { rows, written } = await measured<Job>(e, SPENT_SQL);
      const job = rows[0]!.r;
      expect(job).toMatchObject({ errors: 0, quarantined: 0 });
      if (written > 300) big.push({ job, written });
      if (!job.more && job.next_due_at === null) break;
    }
    expect(big).toHaveLength(1);
    expect(big[0]!.job).toMatchObject({ cancelled: 1, dequeued: 1, queued: 0, parents_done: 0 });
    // The child's row, its queue entry, the parent's row twice, its wait and checkpoint and the 1,000
    // rows it records, and the child's move (E17): the finished row's insert and the live row's
    // delete (it never ran, so it has no history to move or keep pending).
    expect(big[0]!.written).toBeLessThanOrEqual(1006 + 2);
    expect((await e.one<{ n: number }>("select count(*)::int as n from ripresa_test.tasks where parent_id = $1 and state = 'cancelled'", [parent])).n).toBe(1000);
    expect(await stateOf(e, parent)).toBe('ready');
    expect((await e.one<{ n: number }>('select count(*)::int as n from ripresa_test.wait_results where task_id = $1 and seq = 1001', [parent])).n).toBe(1000);
  });

  test('a cancellation that resolves a wait for 1,000 children runs alone, within 1,011 rows, keeping its history pending, and the job stops after it once its budget is spent', async ({ db }) => {
    const e = await Engine.open(db);
    const { parent, x, y } = await resolvingUnit(e);
    // The batch that queues x and y stops short of x's cancellation, which shares no batch.
    const first = await measured<Job>(e, SPENT_SQL);
    // One statement: the abandoned row's two children queued.
    expect(first.rows[0]!.r).toMatchObject({ batches: 1, queued: 2, cancelled: 0, more: true });
    expect(first.written).toBeLessThanOrEqual(300);
    expect(await stateOf(e, x)).toBe('waiting');
    // The next batch is that cancellation alone: x, its wait and checkpoint, its queue entry, the
    // parent's row twice, the parent's wait and checkpoint, and the 1,000 rows the wait records;
    // and x's move (E17), whose history (its attempt and checkpoint) the batch keeps pending: the
    // finished row's insert, the live row's delete and its history_moves row.
    const unit = await measured<Job>(e, SPENT_SQL);
    // Two statements, the cancellation and its dequeue; the batch does nothing else.
    expect(unit.rows[0]!.r).toMatchObject({ batches: 2, cancelled: 1, dequeued: 1, queued: 0, parents_done: 0, more: true });
    expect(unit.written).toBeGreaterThan(1000);
    expect(unit.written).toBeLessThanOrEqual(1000 + 8 + 3);
    expect(await stateOf(e, x)).toBe('cancelled');
    expect(await place(e, x)).toEqual({ place: 'bucket', state: 'cancelled', pending: true });
    expect(await stateOf(e, parent)).toBe('ready');
    expect((await e.one<{ n: number }>('select count(*)::int as n from ripresa_test.wait_results where task_id = $1 and seq = 1002', [parent])).n).toBe(1000);
    // Its budget spent, the job stopped there: y is still queued, and the job is due at once.
    expect(await stateOf(e, y)).toBe('waiting');
    expect(Date.parse(unit.rows[0]!.r.next_due_at as string)).toBe(e.now.getTime());
    const rest = await e.one<Job>("select ripresa.tick_cascade(ripresa.now(), clock_timestamp() + interval '10 seconds', 30) as r");
    expect(rest.r).toMatchObject({ cancelled: 1, dequeued: 1, more: false });
    expect(await stateOf(e, y)).toBe('cancelled');
  });
});

test.describe("the cascade's batches", () => {
  test("take the time they write after their own locks, never the tick's start", async ({ db }) => {
    const e = await Engine.open(db);
    // A finished parent's child, which the cascade's first batch cancels, and an abandoned child,
    // which that batch queues and the next one cancels.
    await e.enqueue('q', 'parent', {});
    const p = await e.claimOne('q', { caps: [CAPS[0]] });
    const orphan = (await spawn(e, p, 0, 'spawn', 'child', {})).child_id as string;
    expect(await e.complete(p, null)).toBe('ok');
    await e.enqueue('q', 'parent', {});
    const o = await e.claimOne('q', { caps: [CAPS[0]] });
    const dropped = (await spawn(e, o, 0, 'spawn', 'child', {})).child_id as string;
    expect((await waitTasks(e, o, 1, 'kids', [dropped], 'all', 0)).status).toBe('resolved');
    // Fault injection in this test's database: the orphan's cancellation takes 200 ms.
    await db.query(`create function public.slow() returns trigger language plpgsql as $$
      begin perform pg_sleep(0.2); return new; end $$`);
    await db.query(`create trigger slow before update on ripresa.tasks for each row
      when (new.id = '${orphan}' and new.state = 'cancelled' and old.state <> 'cancelled') execute function public.slow()`);
    const real = await Engine.openRealClock(db);
    const t = await real.tick(60_000);
    expect(t.report.cascade).toMatchObject({ cancelled: 2, queued: 1, dequeued: 1, errors: 0, quarantined: 0 });
    // What the statements after the slow one wrote is stamped after it: each read its own time.
    expect(
      await real.one("select finished_at >= $2::timestamptz + interval '200 milliseconds' as late from ripresa_test.tasks where id = $1", [dropped, t.report.now]),
    ).toEqual({ late: true });
  });

  for (const level of LEVELS) {
    test(`${level}: a cancellation over the bound shares its batch with no other unit's writes, an error included (R4-1)`, async ({ db, sessions }) => {
      const e = await Engine.open(db);
      const { parent, x, y } = await resolvingUnit(e);
      const ticker = await sessionAt(sessions, 'ticker', level);
      await ticker.query("select set_config('ripresa.fake_now', $1, false)", [e.now.toISOString()]);
      // The first batch queues x and y.
      expect((await measured<Job>(ticker, SPENT_SQL)).rows[0]!.r).toMatchObject({ queued: 2, cancelled: 0 });
      // The review's schedule: another parent's wait times out at once and abandons its child,
      // whose queue entry can't be inserted.
      await e.enqueue('q', 'parent', {});
      const o = await e.claimOne('q', { caps: [CAPS[0]] });
      const kid = (await spawn(e, o, 0, 'spawn', 'child', {})).child_id as string;
      expect((await waitTasks(e, o, 1, 'kids', [kid], 'all', 0)).status).toBe('resolved');
      await db.query(`create function public.rv4_fault() returns trigger language plpgsql as $$
        begin if new.task_id = '${kid}'::uuid then raise exception 'injected expansion failure'; end if; return new; end $$`);
      await db.query('create trigger rv4_fault before insert on ripresa.cancel_queue for each row execute function public.rv4_fault()');
      // The queue comes first in a batch, so x's cancellation, over the bound, starts one and runs
      // alone: it writes nothing else, no other unit's error, no quarantine, not the job's cursor.
      const unit = await measured<Job>(ticker, SPENT_SQL);
      expect(unit.rows[0]!.r).toMatchObject({ cancelled: 1, dequeued: 1, queued: 0, errors: 0, quarantined: 0 });
      expect(unit.written).toBeGreaterThan(1000);
      // 1,008 and x's move with its history kept pending (E17), as above.
      expect(unit.written).toBeLessThanOrEqual(1000 + 8 + 3);
      expect(await stateOf(e, x)).toBe('cancelled');
      expect(await place(e, x)).toEqual({ place: 'bucket', state: 'cancelled', pending: true });
      expect(await e.query('select * from ripresa.maintenance_errors')).toEqual([]);
      // The next batch cancels y, and the expansion fails: reported and set aside by owner.
      const next = await measured<Job>(ticker, SPENT_SQL);
      expect(next.rows[0]!.r).toMatchObject({ cancelled: 1, dequeued: 1, queued: 0, errors: 1, quarantined: 0 });
      expect(next.written).toBeLessThanOrEqual(300);
      expect(await stateOf(e, y)).toBe('cancelled');
      expect(await e.query('select job, task_id, message from ripresa.maintenance_errors')).toEqual([
        { job: 'cascade', task_id: o.task_id, message: 'injected expansion failure' },
      ]);
      // Once the fault is gone and the owner's deferral has ended, the child is queued and cancelled.
      await db.query('drop trigger rv4_fault on ripresa.cancel_queue');
      await e.advance(1_000);
      await ticker.query("select set_config('ripresa.fake_now', $1, false)", [e.now.toISOString()]);
      const rest = await ticker.one<Job>("select ripresa.tick_cascade(ripresa.now(), clock_timestamp() + interval '10 seconds', 30) as r");
      expect(rest.r).toMatchObject({ queued: 1, cancelled: 1, dequeued: 1, errors: 0, more: false });
      expect(await stateOf(e, kid)).toBe('cancelled');
      expect(await stateOf(e, parent)).toBe('ready');
    });
  }
});
