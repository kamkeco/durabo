// tick's E06 jobs on the hot path's runner, through real tick calls: their scopes come out of
// tick's one budget of 48 whatever the jobs before them take; every cancellation they request goes
// through request_cancel; a job another caller holds is skipped and still says when its work falls
// due; work another transaction holds or a job set aside stays in next_due_at; and held tasks and
// owners never starve the rest, every statement reading a bounded number of rows.

import { expect, test } from '../../fixtures/index.ts';
import { planProblems, statementPlans } from '../claims/helpers.ts';
import { type Claimed, Engine, T0 } from '../engine/helpers.ts';
import { checkpointAt, receive, spawn, waitTasks } from './helpers.ts';

const CAPS = [
  { task: 'parent', version: 1 },
  { task: 'child', version: 1 },
];

type Report = Record<string, Record<string, unknown>>;

/** T0 plus ms, as a Date and as the report writes it. */
const at = (ms: number) => new Date(Date.parse(T0) + ms);
const iso = (ms: number) => at(ms).toISOString().replace('Z', '000Z');

/** The exception scopes every job of a tick opened together. */
const subxactsOf = (report: Report) =>
  Object.values(report).reduce((n, job) => n + (typeof job === 'object' && job !== null ? Number(job.subxacts ?? 0) : 0), 0);

/**
 * 1,500 deferrals for each of E06's jobs, due in an hour, of the tasks `ids` selects, which neither
 * job has work for (the hot path's plan guards grow as many per job): a statement that asks whether
 * a row is set aside probes for it, and never reads all of a job's deferrals.
 */
async function growDeferrals(e: Engine, ids: string): Promise<void> {
  await e.query(
    `insert into ripresa.tick_deferrals (job, task_id, reason, until)
     select j.job, x.id, 'failed', $1::timestamptz + interval '1 hour' from (${ids}) as x(id), (values (10), (11)) as j(job)`,
    [T0],
  );
}

/** A tick in its own transaction, with this backend's subtransaction cache before it commits (16+). */
async function tickWithCache(e: Engine) {
  const { v } = await e.one<{ v: number }>("select current_setting('server_version_num')::int as v");
  await e.query('begin');
  const t = await e.tick(60_000);
  const [cache] =
    v >= 160000
      ? await e.query<{ subxact_count: number; subxact_overflowed: boolean }>(
          `select s.subxact_count, s.subxact_overflowed
           from pg_stat_get_backend_idset() as b(id), pg_stat_get_backend_subxact(b.id) as s
           where pg_stat_get_backend_pid(b.id) = pg_backend_pid()`,
        )
      : [];
  await e.query('commit');
  return { t, cache };
}

test.describe("tick's E06 jobs on the runner", () => {
  test('the cascade asks a running child to cancel through request_cancel, cancels a waiting one at once, and the request is enforced a lease later', async ({
    db,
  }) => {
    const e = await Engine.open(db);
    await e.enqueue('q', 'parent', {});
    const p = await e.claimOne('q', { caps: [CAPS[0]] });
    const running = (await spawn(e, p, 0, 'a', 'child', {})).child_id as string;
    const waiting = (await spawn(e, p, 1, 'b', 'child', {})).child_id as string;
    const kids = await e.claim('q', { caps: [CAPS[1]], limit: 2, leaseMs: 30_000 });
    const r = kids.find((c) => c.task_id === running) as Claimed;
    const w = kids.find((c) => c.task_id === waiting) as Claimed;
    expect((await receive(e, w, 0, 'r', 'topic')).status).toBe('waiting');
    expect(await e.complete(p, null)).toBe('ok');
    await e.advance(1_000);
    const t = await e.tick(60_000);
    expect(t.report.cascade).toMatchObject({ cancel_requested: 1, cancelled: 1, errors: 0, quarantined: 0 });
    // The request is whole, so the CHECK holds: the cascade's time, read after its locks, and the
    // lease in force then.
    expect(await e.one('select state, cancel_requested, cancel_requested_at, cancel_lease_ms from ripresa_test.tasks where id = $1', [running])).toEqual({
      state: 'running',
      cancel_requested: true,
      cancel_requested_at: at(1_000),
      cancel_lease_ms: 30_000,
    });
    // The waiting one is cancelled at once, its wait resolved as cancelled.
    expect(await e.one('select state from ripresa_test.tasks where id = $1', [waiting])).toEqual({ state: 'cancelled' });
    expect(await checkpointAt(e, waiting, 0)).toMatchObject({ value: { outcome: 'cancelled' } });
    // The running child hears of it at its next renewal; tick cancels it one lease after the
    // request, however far renewals moved the lease.
    expect(await e.renew([r], 60_000)).toMatchObject([{ status: 'cancel_requested' }]);
    await e.advance(29_999);
    expect((await e.tick(60_000)).report.running).toMatchObject({ processed: 0 });
    await e.advance(1);
    expect((await e.tick(60_000)).report.running).toMatchObject({ cancelled: 1 });
    expect(await e.one('select state from ripresa_test.tasks where id = $1', [running])).toEqual({ state: 'cancelled' });
  });

  test('a job another caller holds is skipped, and its report still says when its work falls due', async ({ db, sessions }) => {
    const e = await Engine.open(db);
    // A wait due in 5 s, and a child abandoned by a wait that timed out at once: the cascade's, due now.
    await e.enqueue('q', 'job', {});
    const w = await e.claimOne('q');
    expect((await receive(e, w, 0, 'r', 'topic', 5_000)).status).toBe('waiting');
    await e.enqueue('q', 'parent', {});
    const p = await e.claimOne('q', { caps: [CAPS[0]] });
    const child = (await spawn(e, p, 0, 's', 'child', {})).child_id as string;
    expect((await waitTasks(e, p, 1, 'kids', [child], 'all', 0)).status).toBe('resolved');
    const holder = await sessions.holding('holder', 'select ripresa.tick_lock(10), ripresa.tick_lock(11)');
    const t = await e.tick(60_000);
    expect(t.report.skipped).toEqual(['waits', 'cascade']);
    expect(t.report.waits).toEqual({ skipped: true, next_due_at: iso(5_000) });
    expect(t.report.cascade).toEqual({ skipped: true, next_due_at: iso(0) });
    expect(t.next_due_at).toEqual(at(0));
    await holder.commit();
    const after = await e.tick(60_000);
    expect(after.report.skipped).toEqual([]);
    expect(after.report.cascade).toMatchObject({ queued: 1, cancelled: 1, dequeued: 1, next_due_at: null });
    expect(after.report.waits).toMatchObject({ processed: 0, next_due_at: iso(5_000) });
    expect(after.next_due_at).toEqual(at(5_000));
  });

  test('next_due_at folds the work another transaction holds and the work a job set aside', async ({ db, sessions, invariants }) => {
    invariants.optOut('inserts a checkpoint at a wait\'s seq directly, so its timeout fails and is set aside', ['I2', 'I3']);
    const e = await Engine.open(db);
    // A wait due at 1 s, and a child abandoned by a wait that timed out at once.
    await e.enqueue('q', 'job', {});
    const w = await e.claimOne('q', { leaseMs: 60_000 });
    expect((await receive(e, w, 0, 'r', 'topic', 1_000)).status).toBe('waiting');
    await e.enqueue('q', 'parent', {});
    const p = await e.claimOne('q', { caps: [CAPS[0]], leaseMs: 60_000 });
    const child = (await spawn(e, p, 0, 's', 'child', {})).child_id as string;
    expect((await waitTasks(e, p, 1, 'kids', [child], 'all', 0)).status).toBe('resolved');
    await e.advance(2_000);
    // Another transaction holds the waiting task and the abandoned child's owner: both are passed
    // over and stay due.
    const holder = await sessions.holding('holder', 'select 1 from ripresa.tasks where id = any ($1::uuid[]) for no key update', [
      [w.task_id, p.task_id],
    ]);
    const held = await e.tick(60_000);
    expect(held.report.waits).toMatchObject({ resolved: 0, next_due_at: iso(1_000) });
    expect(held.report.cascade).toMatchObject({ queued: 0, locked: 1, next_due_at: iso(0) });
    expect(held.next_due_at).toEqual(at(2_000));
    await holder.rollback();

    // A timeout that can't be written, on a task that can't be quarantined either, and a queue entry
    // that can't be dequeued: each reported and set aside for a second, then for two.
    await e.query("insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at) values ($1, 0, 'step', 'x', '{}', 1, now())", [
      w.task_id,
    ]);
    await db.query(`create function public.stuck() returns trigger language plpgsql as $$ begin raise exception 'injected fault'; end $$`);
    await db.query(`create trigger stuck_quarantine before update on ripresa.tasks for each row
      when (old.id = '${w.task_id}' and new.state = 'quarantined') execute function public.stuck()`);
    await db.query(`create trigger stuck_entry before delete on ripresa.cancel_queue for each row
      when (old.task_id = '${child}') execute function public.stuck()`);
    const set = await e.tick(60_000);
    expect(set.report.waits).toMatchObject({ errors: 1, deferred: 1, quarantined: 0, next_due_at: iso(3_000) });
    expect(set.report.cascade).toMatchObject({ queued: 1, cancelled: 1, dequeued: 0, errors: 1, deferred: 1, next_due_at: iso(3_000) });
    expect(set.next_due_at).toEqual(at(3_000));
    await e.advance(1_000);
    const again = await e.tick(60_000);
    expect(again.report.waits).toMatchObject({ errors: 1, next_due_at: iso(5_000) });
    expect(again.report.cascade).toMatchObject({ errors: 1, next_due_at: iso(5_000) });
    expect(again.next_due_at).toEqual(at(5_000));
  });

  test('waits and the cascade get their share of the 48 scopes when promote takes most of them', { timeout: 120_000 }, async ({ db, invariants }) => {
    invariants.optOut('inserts a checkpoint at each wait\'s seq directly, so its timeout fails', ['I2']);
    const e = await Engine.open(db);
    await e.putQueue('q', {});
    // 1,000 scheduled tasks due, one in 50 of which can't be promoted: promote splits its batches
    // down to them, and spends its whole share.
    await e.query(
      `insert into ripresa.tasks (id, queue, task, state, run_at, payload, max_attempts, retry, epoch, enqueued_at, root_id)
       select x.id, 'q', 'job', 'scheduled', $1::timestamptz - interval '1 second', jsonb_build_object('bad', g % 50 = 0),
              5, '{"kind": "none"}', 0, $1::timestamptz, x.id
       from generate_series(1, 1000) as g, lateral (select ('00000000-0000-7000-0005-' || lpad(to_hex(g), 12, '0'))::uuid as id) as x`,
      [T0],
    );
    await db.query(`create function public.bad_promote() returns trigger language plpgsql as $$
      begin raise exception 'injected promote fault'; end $$`);
    await db.query(`create trigger bad_promote before update on ripresa.tasks for each row
      when (old.state = 'scheduled' and new.state = 'ready' and (old.payload ->> 'bad')::boolean) execute function public.bad_promote()`);
    // 20 waits whose timeouts fail (their seq holds a checkpoint already), and a finished parent
    // with 200 open children.
    for (let i = 0; i < 20; i++) await e.enqueue('w', 'job', { i });
    for (const c of await e.claim('w', { limit: 20, leaseMs: 60_000 })) {
      expect((await receive(e, c, 0, 'r', 't', 1_000)).status).toBe('waiting');
      await e.query("insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at) values ($1, 0, 'step', 'x', '{}', 1, now())", [c.task_id]);
    }
    const parent = await e.enqueue('c', 'parent', {});
    await e.query(
      `insert into ripresa.tasks (id, queue, task, state, run_at, payload, max_attempts, retry, epoch, enqueued_at, parent_id, root_id)
       select ripresa.uuidv7(), 'c', 'child', 'ready', now(), '{}', 5, '{"kind": "none"}', 0, now(), $1, $1 from generate_series(1, 200)`,
      [parent],
    );
    await e.query("update ripresa.tasks set state = 'succeeded', finished_at = $2, expire_at = $2::timestamptz + interval '7 days', cascade_pending = true where id = $1", [parent, T0]);
    await e.advance(5_000);

    // Every job keeps a minimum share of 4 scopes for each job after it in tick's order.
    const { jobs } = await e.one<{ jobs: string[] }>('select ripresa.tick_jobs() as jobs');
    const after = (job: string) => jobs.length - 1 - jobs.indexOf(job);
    const usedBefore = (report: Report, job: string) =>
      jobs.slice(0, jobs.indexOf(job)).reduce((n, name) => n + Number((report[name] as { subxacts?: number } | undefined)?.subxacts ?? 0), 0);
    for (let i = 0; ; i++) {
      expect(i).toBeLessThan(60);
      const { t, cache } = await tickWithCache(e);
      // No tick opens more than 48 scopes, all jobs together; the cache never overflows.
      expect(subxactsOf(t.report)).toBeLessThanOrEqual(48);
      if (cache) expect(cache).toMatchObject({ subxact_overflowed: false });
      if (cache) expect(cache.subxact_count).toBeLessThanOrEqual(48);
      if (i === 0) {
        // promote takes its share, most of the budget, and stops with work left; the jobs after it
        // still get theirs and make progress: waits what deadlines left less two minimum shares,
        // the cascade what waits left less retention's.
        expect(t.report.promote).toMatchObject({ more: true });
        const promoteShare = 48 - usedBefore(t.report, 'promote') - 4 * after('promote');
        expect(t.report.promote!.subxacts as number).toBeGreaterThanOrEqual(promoteShare - 1);
        expect(t.report.promote!.subxacts as number).toBeLessThanOrEqual(promoteShare);
        const waits = t.report.waits!.subxacts as number;
        expect(waits).toBeGreaterThan(0);
        expect(waits).toBeLessThanOrEqual(48 - usedBefore(t.report, 'waits') - 4 * after('waits'));
        expect(t.report.waits!.quarantined as number).toBeGreaterThan(0);
        expect(t.report.cascade!.subxacts as number).toBeGreaterThan(0);
        expect(t.report.cascade!.subxacts as number).toBeLessThanOrEqual(48 - usedBefore(t.report, 'cascade') - 4 * after('cascade'));
        expect(t.report.cascade!.cancelled as number).toBeGreaterThan(0);
      }
      const left = await e.one<{ scheduled: number; waiting: number; open: number }>(
        `select count(*) filter (where state = 'scheduled')::int as scheduled,
                count(*) filter (where state = 'waiting')::int as waiting,
                count(*) filter (where parent_id = $1 and state <> 'cancelled')::int as open
         from ripresa_test.tasks`,
        [parent],
      );
      if (left.scheduled + left.waiting + left.open === 0) break;
    }
    expect(
      await e.one(
        `select count(*) filter (where queue = 'q' and state = 'ready')::int as promoted,
                count(*) filter (where queue = 'q' and state = 'quarantined')::int as bad,
                count(*) filter (where queue = 'w' and state = 'quarantined')::int as timeouts
         from ripresa_test.tasks`,
      ),
    ).toEqual({ promoted: 980, bad: 20, timeouts: 20 });
  });

  test("a tick that times out waits and runs the cascade over 10,000 other tasks plans every statement as index probes, with no sort", async ({ db, invariants }) => {
    invariants.optOut('grows its tables with direct inserts, without the attempts, waits and leases the engine would write behind them', ['I3', 'I5']);
    const e = await Engine.open(db);
    await e.putQueue('q', {});
    const id = (series: number, g: string) => `('00000000-0000-7000-${series.toString(16).padStart(4, '0')}-' || lpad(to_hex(${g}), 12, '0'))::uuid`;
    const task = (series: number, state: string, parent: string | null, n: number) =>
      `select ${id(series, 'g')}, 'q', 'job', '${state}', $1::timestamptz, '{}'::jsonb, 5, '{"kind": "none"}'::jsonb, ${state === 'waiting' ? 1 : 0},
              $1::timestamptz, ${parent ?? 'null::uuid'}, coalesce(${parent ?? 'null::uuid'}, ${id(series, 'g')}) from generate_series(1, ${n}) as g`;
    await e.query(
      `insert into ripresa.tasks (id, queue, task, state, run_at, payload, max_attempts, retry, epoch, enqueued_at, parent_id, root_id)
       ${task(11, 'ready', null, 10_000)}
       union all ${task(12, 'waiting', null, 100)}
       union all ${task(13, 'ready', null, 51)}
       union all ${task(14, 'ready', id(13, '((g - 1) % 51) + 1'), 300)}`,
      [T0],
    );
    // 100 due waits; a finished parent (the first of series 13) whose 50 children of series 14 the
    // cascade cancels; 50 abandoned rows, two children each; 100 queue entries.
    await e.query(
      `insert into ripresa.waits (task_id, seq, kind, name, epoch, topic, deadline_at, created_at)
       select ${id(12, 'g')}, 0, 'receive', 'r', 1, 't', $1::timestamptz - interval '1 second', $1::timestamptz from generate_series(1, 100) as g`,
      [T0],
    );
    await e.query(`update ripresa.tasks set state = 'succeeded', finished_at = $2, expire_at = $2::timestamptz + interval '7 days', cascade_pending = true
                   where id = ${id(13, '$1::int')}`, [1, T0]);
    await e.query(
      `insert into ripresa.abandoned (id, owner_id, children, queued_at)
       select ${id(15, 'g')}, ${id(13, 'g + 1')}, array[${id(14, 'g + 1 + 51')}, ${id(14, 'g + 1 + 102')}], $1::timestamptz from generate_series(1, 50) as g`,
      [T0],
    );
    await e.query(
      `insert into ripresa.cancel_queue (task_id, reason, owner_id, queued_at)
       select ${id(14, 'g + 153')}, 'abandoned', ${id(13, '((g + 152) % 51) + 1')}, $1::timestamptz from generate_series(1, 100) as g`,
      [T0],
    );
    // And a parent waiting for all of two children, one finished and one queued: its cancellation
    // resolves the wait, recording both, in the trigger of the cascade's statement.
    const [waiter, done, last] = [id(16, '1'), id(16, '2'), id(16, '3')];
    await e.query(
      `insert into ripresa.tasks (id, queue, task, state, run_at, payload, max_attempts, retry, epoch, enqueued_at, parent_id, root_id, finished_at, expire_at, result)
       values (${waiter}, 'q', 'job', 'waiting', $1::timestamptz, '{}', 5, '{"kind": "none"}', 1, $1::timestamptz, null, ${waiter}, null, null, null),
              (${done}, 'q', 'job', 'succeeded', $1::timestamptz, '{}', 5, '{"kind": "none"}', 1, $1::timestamptz, ${waiter}, ${waiter}, $1::timestamptz,
               $1::timestamptz + interval '7 days', '1'),
              (${last}, 'q', 'job', 'ready', $1::timestamptz, '{}', 5, '{"kind": "none"}', 0, $1::timestamptz, ${waiter}, ${waiter}, null, null, null)`,
      [T0],
    );
    await e.query(
      `insert into ripresa.waits (task_id, seq, kind, name, epoch, children, mode, created_at)
       values (${waiter}, 0, 'wait', 'w', 1, array[${done}, ${last}], 'all', $1::timestamptz)`,
      [T0],
    );
    await e.query(`insert into ripresa.cancel_queue (task_id, reason, owner_id, queued_at) values (${last}, 'abandoned', ${waiter}, $1::timestamptz)`, [T0]);
    await growDeferrals(e, `select ${id(11, 'g')} from generate_series(1, 1500) as g`);
    // And work each job set aside earlier, due again, so each starts with a batch of its deferred
    // rows: ten of the due waits; for the cascade, five queue entries, a child of the finished
    // parent, the finished parent itself and an owner of an abandoned row.
    await e.query(
      `insert into ripresa.tick_deferrals (job, task_id, reason, until)
       select 10, ${id(12, 'g')}, 'failed', $1::timestamptz - interval '1 second' from generate_series(1, 10) as g
       union all select 11, ${id(14, 'g')}, 'failed', $1::timestamptz - interval '1 second' from generate_series(154, 158) as g
       union all select 11, ${id(14, '52')}, 'quarantined', $1::timestamptz - interval '1 second'
       union all select 11, ${id(13, 'g')}, 'failed', $1::timestamptz - interval '1 second' from generate_series(1, 2) as g`,
      [T0],
    );
    await e.query('vacuum analyze ripresa.tasks, ripresa.waits, ripresa.abandoned, ripresa.cancel_queue, ripresa.tick_deferrals');
    const s = await db.session();
    await s.query(`set ripresa.fake_now = '${T0}'`);
    const plans = await statementPlans(s, 'select * from ripresa_v1.tick(null, 60000)');
    // The jobs' statements ran: timeouts, cancellations, expansions, dequeues, and each job's batch
    // of deferred rows.
    const texts = plans.map((p) => p.query.replace(/\s+/g, ' '));
    for (const what of [
      'delete from ripresa.waits as w',
      "state = 'cancelled', finished_at = p_now",
      'insert into ripresa.cancel_queue',
      'delete from ripresa.cancel_queue',
      'insert into ripresa.wait_results',
      'coalesce(w.deadline_at, p_now)',
    ]) {
      expect({ what, ran: texts.some((q) => q.includes(what)) }).toEqual({ what, ran: true });
    }
    expect(texts.some((q) => q.includes("'parent_finished'") && q.includes('p_ids'))).toBe(true);
    expect(planProblems(plans)).toEqual([]);
  });

  test('a tick that times out 2,000 due waits among 10,000 tasks probes each wait by its task, never the range of due waits', async ({ db, invariants }) => {
    invariants.optOut('grows its tables with direct inserts, without the attempts, waits and leases the engine would write behind them', ['I3', 'I5']);
    const e = await Engine.open(db);
    await e.putQueue('q', {});
    const id = (g: string) => `('00000000-0000-7000-0017-' || lpad(to_hex(${g}), 12, '0'))::uuid`;
    await e.query(
      `with t as (
         insert into ripresa.tasks (id, queue, task, state, run_at, payload, max_attempts, retry, epoch, enqueued_at, root_id)
         select ${id('g')}, 'q', 'job', case when g <= 2000 then 'waiting' else 'ready' end, $1::timestamptz, '{}', 5, '{"kind": "none"}',
                case when g <= 2000 then 1 else 0 end, $1::timestamptz, ${id('g')}
         from generate_series(1, 10000) as g
         returning id, state)
       insert into ripresa.waits (task_id, seq, kind, name, epoch, topic, deadline_at, created_at)
       select t.id, 0, 'receive', 'r', 1, 't', $1::timestamptz - interval '1 second', $1::timestamptz from t where t.state = 'waiting'`,
      [T0],
    );
    await growDeferrals(e, `select ${id('g')} from generate_series(5001, 6500) as g`);
    await e.query('vacuum analyze ripresa.tasks, ripresa.waits, ripresa.tick_deferrals');
    const s = await db.session();
    await s.query(`set ripresa.fake_now = '${T0}'`);
    const plans = await statementPlans(s, 'select * from ripresa_v1.tick(null, 60000)');
    expect(plans.some((p) => p.query.includes('delete from ripresa.waits as w'))).toBe(true);
    // Each batch's timeouts read their own waits: the deadline is checked on the wait, not by
    // reading waits_deadline up to now, which holds every due wait.
    expect(planProblems(plans)).toEqual([]);
  });

  test('a tick that cancels a wide tree level by level probes every child and parent by its key', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', {});
    const id = (series: number, g: string) => `('00000000-0000-7000-${series.toString(16).padStart(4, '0')}-' || lpad(to_hex(${g}), 12, '0'))::uuid`;
    const task = (series: number, parent: string | null, pending: boolean, n: number) =>
      `select ${id(series, 'g')}, 'q', 'job', 'ready', $1::timestamptz, '{}'::jsonb, 5, '{"kind": "none"}'::jsonb, 0, $1::timestamptz,
              ${parent ?? 'null::uuid'}, ${parent === null ? id(series, 'g') : id(22, '1')}, ${pending} from generate_series(1, ${n}) as g`;
    // 10,000 other tasks, and a finished root with 300 children of three children each: the cascade
    // cancels the children from tasks_cascade, then follows them as its frontier to the 900.
    await e.query(
      `insert into ripresa.tasks (id, queue, task, state, run_at, payload, max_attempts, retry, epoch, enqueued_at, parent_id, root_id, cascade_pending)
       ${task(21, null, false, 10_000)}
       union all ${task(22, null, true, 1)}
       union all ${task(23, id(22, '1'), true, 300)}
       union all ${task(24, id(23, '((g - 1) % 300) + 1'), false, 900)}`,
      [T0],
    );
    await e.query(`update ripresa.tasks set state = 'succeeded', finished_at = $1, expire_at = $1::timestamptz + interval '7 days' where id = ${id(22, '1')}`, [T0]);
    await growDeferrals(e, `select ${id(21, 'g')} from generate_series(1, 1500) as g`);
    await e.query('vacuum analyze ripresa.tasks, ripresa.tick_deferrals');
    const s = await db.session();
    await s.query(`set ripresa.fake_now = '${T0}'`);
    const plans = await statementPlans(s, 'select * from ripresa_v1.tick(null, 60000)');
    // The frontier was followed, and every parent's flag cleared.
    expect(plans.some((p) => p.query.includes("'parent_finished'") && p.query.includes('p_parents'))).toBe(true);
    expect(plans.some((p) => p.query.includes('set cascade_pending = false'))).toBe(true);
    expect(planProblems(plans)).toEqual([]);
  });

  test('held queue entries and abandoned rows whose owners are held starve nothing, and no statement reads more than its bound', { timeout: 180_000 }, async ({
    db,
    sessions,
    invariants,
  }) => {
    invariants.optOut('grows its tables with direct inserts, without the attempts, waits and leases the engine would write behind them', ['I3', 'I5']);
    const e = await Engine.open(db);
    await e.putQueue('q', {});
    const N = 2_000;
    const id = (series: number, g: string) => `('00000000-0000-7000-${series.toString(16).padStart(4, '0')}-' || lpad(to_hex(${g}), 12, '0'))::uuid`;
    // N + 1 owners, each with a child queued for cancellation and a child an abandoned row names;
    // the last owner's sort last, in cancel_queue's order and in abandoned's.
    await e.query(
      `insert into ripresa.tasks (id, queue, task, state, run_at, payload, max_attempts, retry, epoch, enqueued_at, parent_id, root_id)
       select ${id(6, 'g')}, 'q', 'parent', 'ready', $1::timestamptz, '{}'::jsonb, 5, '{"kind": "none"}'::jsonb, 0, $1::timestamptz, null::uuid, ${id(6, 'g')} from generate_series(1, $2::int + 1) as g
       union all
       select ${id(7, 'g')}, 'q', 'child', 'ready', $1::timestamptz, '{}'::jsonb, 5, '{"kind": "none"}'::jsonb, 0, $1::timestamptz, ${id(6, 'g')}, ${id(6, 'g')} from generate_series(1, $2::int + 1) as g
       union all
       select ${id(8, 'g')}, 'q', 'child', 'ready', $1::timestamptz, '{}'::jsonb, 5, '{"kind": "none"}'::jsonb, 0, $1::timestamptz, ${id(6, 'g')}, ${id(6, 'g')} from generate_series(1, $2::int + 1) as g`,
      [T0, N],
    );
    await e.query(
      `insert into ripresa.cancel_queue (task_id, reason, owner_id, queued_at)
       select ${id(7, 'g')}, 'abandoned', ${id(6, 'g')}, $1::timestamptz from generate_series(1, $2::int + 1) as g`,
      [T0, N],
    );
    await e.query(
      `insert into ripresa.abandoned (id, owner_id, children, queued_at)
       select ${id(9, 'g')}, ${id(6, 'g')}, array[${id(8, 'g')}], $1::timestamptz + g * interval '1 millisecond' from generate_series(1, $2::int + 1) as g`,
      [T0, N],
    );
    // And 10,000 waits due tomorrow, which the waits job answers from its index's head.
    await e.query(
      `with t as (
         insert into ripresa.tasks (id, queue, task, state, run_at, payload, max_attempts, retry, epoch, enqueued_at, root_id)
         select ${id(10, 'g')}, 'q', 'job', 'waiting', $1::timestamptz, '{}', 5, '{"kind": "none"}', 1, $1::timestamptz, ${id(10, 'g')} from generate_series(1, 10000) as g
         returning id)
       insert into ripresa.waits (task_id, seq, kind, name, epoch, topic, deadline_at, created_at)
       select t.id, 0, 'receive', 'r', 1, 'never', $1::timestamptz + interval '1 day', $1::timestamptz from t`,
      [T0],
    );
    await e.query('analyze ripresa.tasks, ripresa.cancel_queue, ripresa.abandoned, ripresa.waits');
    const owners = (await e.query<{ id: string }>(`select ${id(6, 'g')} as id from generate_series(1, $1::int) as g`, [N])).map((r) => r.id);
    const lastQueued = (await e.one<{ id: string }>(`select ${id(7, '$1::int')} as id`, [N + 1])).id;
    const lastAbandoned = (await e.one<{ id: string }>(`select ${id(8, '$1::int')} as id`, [N + 1])).id;
    // Another transaction holds the first N owners: their entries and abandoned rows are passed over.
    const holder = await sessions.holding('holder', 'select 1 from ripresa.tasks where id = any ($1::uuid[]) for no key update', [owners]);

    // A tick that examines every one of them reads at most a window of each per statement.
    const s = await db.session();
    await s.query(`set ripresa.fake_now = '${T0}'`);
    expect(planProblems(await statementPlans(s, 'select * from ripresa_v1.tick(null, 60000)'))).toEqual([]);

    // Ticks that run one batch each still get to the end, past what's held: the cursor resumes.
    let ticks = 0;
    for (;;) {
      expect(ticks).toBeLessThan(300);
      const t = await e.tick(1);
      ticks++;
      expect(t.report.cascade).toMatchObject({ errors: 0, quarantined: 0 });
      const done = await e.one<{ n: number }>("select count(*)::int as n from ripresa_test.tasks where id = any ($1::uuid[]) and state = 'cancelled'", [
        [lastQueued, lastAbandoned],
      ]);
      if (done.n === 2) break;
    }
    // The held work stays: nothing waited for it, nothing failed on it, and it's still due.
    expect(await e.one('select count(*)::int as n from ripresa.cancel_queue')).toEqual({ n: N });
    expect(await e.one('select count(*)::int as n from ripresa.abandoned')).toEqual({ n: N });
    expect((await e.tick(1)).next_due_at).toEqual(at(0));
    await holder.rollback();
  });
});
