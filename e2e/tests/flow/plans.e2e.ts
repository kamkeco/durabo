// Rule (g) for tick's flow job (contract section 8; "Flow control (E09)"): every statement it runs
// reaches its rows by id or from an index head, on generic plans, under tick's own settings, over
// grown tables: held tasks behind limits with and without room, tokens, owed rows, holders, a
// removed limit's rows, count rows of many queues, and the admission count's establishing pass in
// each of its regions, with other queues' scheduled and waiting tasks grown. Asserted with the hot
// path's planProblems on the nested plans of real ticks, each rolled back.

import type pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import { callBuffers, lit, planProblems, record, type StatementPlan, statementPlans, T0 } from '../claims/helpers.ts';

const TICK = 'select * from durabo_v1.tick(null, 60000)';
const AT = `${lit(T0)}::timestamptz`;
const id = (series: number, g: string) => `('00000000-0000-7000-${series.toString(16).padStart(4, '0')}-' || lpad(to_hex(${g}), 12, '0'))::uuid`;

/** Tasks g = from + 1 to `to` of a series in `queue`, with extra columns as SQL expressions of g. */
async function tasks(s: pg.Client, series: number, to: number, queue: string, columns: Record<string, string>, from = 0): Promise<void> {
  const all: Record<string, string> = {
    id: id(series, 'g'), queue: lit(queue), task: "'job'", state: "'ready'", run_at: `${AT} - interval '1 hour' + g * interval '1 ms'`,
    payload: "'{}'", max_attempts: '1', retry: `'{"kind": "none"}'`, enqueued_at: `${AT} - interval '1 hour'`, root_id: id(series, 'g'),
    ...columns,
  };
  await s.query(`insert into durabo.tasks (${Object.keys(all).join(', ')})
                 select ${Object.values(all).join(', ')} from generate_series(${from + 1}, ${to}) as g`);
}

test("the flow job plans every statement as index probes over grown tables, in every region of the establishing pass", { timeout: 180_000 }, async ({ db, invariants }) => {
  invariants.optOut('grows its tables with direct inserts, without the attempts, waits and leases the engine would write behind them', ['I3', 'I5', 'S']);
  invariants.optOut("writes flow-control rows directly (limits, tokens, owed rows, and holders of tasks that don't exist), which neither conserve slots nor belong to attempts", ['I7']);
  const s = await db.session();
  await s.query(`set durabo.fake_now = ${lit(T0)}`);
  // At READ COMMITTED, the only level put_queue sets per-key settings at, whatever DURABO_E2E_ISOLATION says.
  await s.query(`begin isolation level read committed; select durabo_v1.put_queue('q', '{"max_running_per_key": 1}'); commit`);
  await s.query(`select durabo_v1.put_queue('other', '{}')`);
  // 2,000 key limits of q: 1,000 with a token and an owed row, 1,000 with a holder.
  await s.query(`insert into durabo.flow_keys (queue, key, max_running, keep_slots, created_at, updated_at)
                 select 'q', 'k' || g, 1, false, ${AT}, ${AT} from generate_series(1, 2000) as g`);
  await s.query(`insert into durabo.flow_free (key_id) select k.id from durabo.flow_keys as k where k.key in (select 'k' || g from generate_series(1, 1000) as g)`);
  await s.query(`insert into durabo.flow_owed (key_id) select k.id from durabo.flow_keys as k where k.key in (select 'k' || g from generate_series(1, 1000) as g)`);
  await s.query(`insert into durabo.flow_slots (key_id, slot, task_id, epoch, taken_at)
                 select k.id, -k.id, gen_random_uuid(), 1, ${AT} from durabo.flow_keys as k where k.key in (select 'k' || g from generate_series(1001, 2000) as g)`);
  const keyOf = async (key: string) => Number((await s.query(`select id from durabo.flow_keys where key = $1`, [key])).rows[0]?.id);
  // 10,000 held tasks behind a key with room (k1: a second token, left once the job paid the debt
  // with the first) and 10,000 behind one without (k1001).
  await s.query(`insert into durabo.flow_free (key_id) values (${await keyOf('k1')})`);
  await tasks(s, 1, 10_000, 'q', { state: "'held'", flow_key: "'k1'", held_by: String(await keyOf('k1')) });
  await tasks(s, 2, 10_000, 'q', { state: "'held'", flow_key: "'k1001'", held_by: String(await keyOf('k1001')) });
  // A removed limit's tokens, owed rows and holders of ready tasks.
  await s.query(`insert into durabo.flow_removed (key_id) values (999999)`);
  await s.query(`insert into durabo.flow_free (key_id) select 999999 from generate_series(1, 300)`);
  await s.query(`insert into durabo.flow_owed (key_id) select 999999 from generate_series(1, 300)`);
  await tasks(s, 3, 300, 'q', { flow_held: 'true' });
  await s.query(`insert into durabo.flow_slots (key_id, slot, task_id, epoch, taken_at) select 999999, g, ${id(3, 'g')}, 0, ${AT} from generate_series(1, 300) as g`);
  // 10,000 ready tasks of q; 10,000 scheduled and 2,000 waiting tasks of another queue; quarantined.
  await tasks(s, 4, 10_000, 'q', {});
  await tasks(s, 5, 10_000, 'other', { state: "'scheduled'", run_at: `${AT} + interval '1 day' + g * interval '1 ms'` });
  await tasks(s, 6, 2_000, 'other', { state: "'waiting'", epoch: '1' });
  await s.query(`insert into durabo.waits (task_id, seq, kind, name, epoch, topic, created_at)
                 select ${id(6, 'g')}, 0, 'receive', 'r', 1, 't', ${AT} from generate_series(1, 2000) as g`);
  await tasks(s, 7, 600, 'q', { state: "'quarantined'" });
  // Count rows of 300 queues, several each.
  await s.query(`insert into durabo.flow_counts (queue, n) select 'c' || (g % 300), 1 from generate_series(1, 1200) as g`);
  // The pass: q gets an admission limit.
  await s.query(`select durabo_v1.put_queue('q', '{"max_outstanding": 1000000}')`);
  await s.query('vacuum analyze durabo.tasks, durabo.flow_keys, durabo.flow_free, durabo.flow_owed, durabo.flow_slots, durabo.flow_counts, durabo.waits');

  // A tick at each position of the pass: each region from its start, and from the middle.
  const mid = async (sql: string) => (await s.query(sql)).rows[0] as Record<string, unknown>;
  const ready = await mid(`select task, handler_version, claim_rank, run_at, id from durabo.tasks where queue = 'q' and state = 'ready' order by task, handler_version, claim_rank, run_at, id offset 5000 limit 1`);
  const held = await mid(`select held_by, claim_rank, run_at, id from durabo.tasks where state = 'held' and held_by = ${await keyOf('k1')} order by claim_rank, run_at, id offset 5000 limit 1`);
  const sched = await mid(`select run_at, id from durabo.tasks where state = 'scheduled' order by run_at, id offset 5000 limit 1`);
  const positions: [string, unknown[]][] = [
    ["region = 'ready'", []],
    ["region = 'ready', c_task = $1, c_version = $2, c_rank = $3, c_run_at = $4, c_id = $5", [ready.task, ready.handler_version, ready.claim_rank, ready.run_at, ready.id]],
    ["region = 'held'", []],
    ["region = 'held', c_own_done = true, c_task = 'k1', c_limit = $1, c_rank = $2, c_run_at = $3, c_id = $4", [held.held_by, held.claim_rank, held.run_at, held.id]],
    ["region = 'scheduled'", []],
    ["region = 'scheduled', c_run_at = $1, c_id = $2", [sched.run_at, sched.id]],
    ["region = 'waiting'", []],
    ["region = 'waiting', c_id = $1", [`00000000-0000-7000-0006-${(1000).toString(16).padStart(12, '0')}`]],
    ["region = 'quarantined'", []],
    ["region = 'quarantined', c_id = $1", [`00000000-0000-7000-0007-${(300).toString(16).padStart(12, '0')}`]],
  ];
  const plans: StatementPlan[] = [];
  const p = await db.session();
  await p.query(`set durabo.fake_now = ${lit(T0)}`);
  for (const [set, params] of positions) {
    await s.query(`update durabo.flow_establish set c_task = null, c_version = null, c_rank = null, c_run_at = null, c_id = null,
                   c_limit = null, c_own_done = false`);
    await s.query(`update durabo.flow_establish set ${set}`, params);
    plans.push(...(await statementPlans(p, TICK)));
  }
  expect(planProblems(plans)).toEqual([]);
  const texts = plans.map((x) => x.query.replace(/\s+/g, ' '));
  const ran = (f: string) => texts.some((q) => q.includes(f));
  expect({
    heldVisit: ran("where t.state = 'held' and t.held_by > v_after"),
    pay: ran('delete from durabo.flow_free as f where f.key_id = v_key and f.slot = v_s'),
    admit: ran('update durabo.tasks as t set state = \'ready\', entered_by = durabo.entered_code(\'admit\'), entered_at = p_now'),
    sweep: ran('delete from durabo.flow_slots as s where s.key_id = v_key'),
    fold: ran('update durabo.flow_counts as c set n = v_sum'),
    walkReady: ran("(t.task, t.handler_version, t.claim_rank, t.run_at, t.id) < (e.c_task"),
    walkHeld: ran('(t.claim_rank, t.run_at, t.id) < (e.c_rank'),
    walkKeys: ran('k.key > coalesce(e.c_task'),
    walkScheduled: ran('(t.run_at, t.id) < (e.c_run_at, e.c_id)'),
    walkWaiting: ran('w.task_id < e.c_id'),
    walkQuarantined: ran("t.state = 'quarantined' and t.queue = p_queue and t.id < e.c_id"),
    mark: ran('update durabo.tasks as t set counted = true'),
  }).toEqual({
    heldVisit: true, pay: true, admit: true, sweep: true, fold: true, walkReady: true, walkHeld: true, walkKeys: true,
    walkScheduled: true, walkWaiting: true, walkQuarantined: true, mark: true,
  });
});

// Like the hot-path jobs (maintenance/idle.e2e.ts), the flow job plans its statements once per
// session (plan_cache_mode = force_generic_plan on tick_flow): with custom plans, which tick's
// planner settings make look cheaper, every call planned them all again. And, like them, an idle
// call writes nothing, so it takes no transaction id (review round 2, N4): its cursors are read
// without a lock and written only when they move.
test('the flow job plans its statements once: after warming up, its idle call costs the same whether the session forces generic plans or not, and takes no transaction id', { timeout: 120_000 }, async ({ db, invariants }) => {
  invariants.optOut('grows its tables with direct inserts, without the attempts, waits and leases the engine would write behind them', ['I1', 'I5', 'S']);
  const s = await db.session();
  // Flush the seed writes before vacuum and the warm-up ticks before counting buffers.
  // With async commits, heap fetches can otherwise disappear between the two measurements.
  await s.query('set synchronous_commit = on');
  await s.query(`set durabo.fake_now = ${lit(T0)}`);
  await s.query(`begin isolation level read committed; select durabo_v1.put_queue('q', '{"max_running_per_key": 1, "max_outstanding": 100}'); commit`);
  await tasks(s, 1, 2_000, 'q', {});
  // Limits the idle job visits and can do nothing for: a removed one whose holder is a running
  // task's (series 2, task 1), and one lowered from 2 to 1 while two tasks ran (tasks 2 and 3),
  // which owes a slot, has no token and holds a task (series 3).
  await tasks(s, 2, 3, 'q', { state: "'running'", epoch: '1', worker_id: 'gen_random_uuid()', lease_token: 'gen_random_uuid()', flow_held: 'true' });
  await s.query(`insert into durabo.flow_removed (key_id) values (999999)`);
  await s.query(`insert into durabo.flow_keys (queue, key, max_running, keep_slots, created_at, updated_at) values ('q', 'full', 1, false, ${AT}, ${AT})`);
  const full = "(select k.id from durabo.flow_keys as k where k.key = 'full')";
  await s.query(`insert into durabo.flow_slots (key_id, slot, task_id, epoch, taken_at)
                 select case when g = 1 then 999999 else ${full} end, g, ${id(2, 'g')}, 1, ${AT} from generate_series(1, 3) as g`);
  await s.query(`insert into durabo.flow_owed (key_id) select ${full}`);
  await tasks(s, 3, 1, 'q', { state: "'held'", flow_key: "'full'", held_by: full });
  await s.query('vacuum analyze durabo.tasks, durabo.flow_removed, durabo.flow_keys, durabo.flow_slots, durabo.flow_owed, durabo.queues');
  for (const setting of ['jit = off', 'enable_seqscan = off', 'enable_bitmapscan = off', 'enable_sort = off']) await s.query(`set ${setting}`);
  const sql = `select durabo.tick_flow(durabo.now(), clock_timestamp() + interval '100 milliseconds', 4)`;
  // The pass ends on the first calls; then the job is idle.
  const measure = async () => {
    for (let i = 0; i < 12; i++) await s.query(sql);
    return Math.min(await callBuffers(s, sql), await callBuffers(s, sql), await callBuffers(s, sql));
  };
  const auto = await measure();
  await s.query('set plan_cache_mode = force_generic_plan');
  const generic = await measure();
  record({ test: 'idle flow job, default and generic plans', auto, generic });
  expect(auto).toBe(generic);
  await s.query('begin');
  await s.query(sql);
  const { rows } = await s.query('select txid_current_if_assigned() as xid');
  await s.query('rollback');
  expect(rows).toEqual([{ xid: null }]);
});

// Review round 2, N1 and its follow-up 2: limits that give the job nothing to do, removed limits
// whose holders are running tasks', limits holding tasks without room and limits that owe without
// a token (N3's payment), cost it a bounded call. It visits at most 100 of each kind a call, from
// where the last call stopped, so its idle call costs as much over 2,000 of each as over 200, and a
// round of calls reaches every one of them.
test('the flow job visits at most 100 removed limits, 100 limits holding tasks and 100 owing limits a call: its idle call costs as much over 2,000 of each as over 200, and a round of calls reaches them all (review N1)', { timeout: 180_000 }, async ({ db, invariants }) => {
  invariants.optOut('grows its tables with direct inserts, without the attempts, waits and leases the engine would write behind them', ['I1', 'I5', 'S']);
  invariants.optOut("writes flow-control rows directly (limits, tokens, owed rows, and holders of tasks that don't exist), which neither conserve slots nor belong to attempts", ['I7']);
  const s = await db.session();
  await s.query(`set durabo.fake_now = ${lit(T0)}`);
  await s.query(`begin isolation level read committed; select durabo_v1.put_queue('q', '{"max_running_per_key": 1}'); commit`);
  const running = { state: "'running'", epoch: '1', worker_id: 'gen_random_uuid()', lease_token: 'gen_random_uuid()' };
  const grow = async (from: number, to: number) => {
    const g = `generate_series(${from + 1}, ${to}) as g`;
    // Removed limit 1,000,000 + g, its one holder a running task's (series 11).
    await tasks(s, 11, to, 'q', { ...running, flow_held: 'true' }, from);
    await s.query(`insert into durabo.flow_removed (key_id) select 1000000 + g from ${g}`);
    await s.query(`insert into durabo.flow_slots (key_id, slot, task_id, epoch, taken_at)
                   select 1000000 + g, 1, ${id(11, 'g')}, 1, ${AT} from ${g}`);
    // Limit k<g>, lowered from 2 to 1 while two tasks ran (series 12 and 14): it owes one slot and
    // has no token, and a task is held behind it (13).
    await s.query(`insert into durabo.flow_keys (queue, key, max_running, keep_slots, created_at, updated_at)
                   select 'q', 'k' || g, 1, false, ${AT}, ${AT} from ${g}`);
    const key = "(select k.id from durabo.flow_keys as k where k.queue = 'q' and k.key = 'k' || g)";
    for (const series of [12, 14]) {
      await tasks(s, series, to, 'q', { ...running, flow_held: 'true', flow_key: "'k' || g" }, from);
      await s.query(`insert into durabo.flow_slots (key_id, slot, task_id, epoch, taken_at)
                     select ${key}, ${series}, ${id(series, 'g')}, 1, ${AT} from ${g}`);
    }
    await s.query(`insert into durabo.flow_owed (key_id) select ${key} from ${g}`);
    await tasks(s, 13, to, 'q', { state: "'held'", flow_key: "'k' || g", held_by: key }, from);
    await s.query('vacuum analyze durabo.tasks, durabo.flow_keys, durabo.flow_slots, durabo.flow_owed, durabo.flow_removed');
  };
  const sql = `select durabo.tick_flow(durabo.now(), clock_timestamp() + interval '100 milliseconds', 4)`;
  // Rolled-back calls, so each starts where the job last stopped: at the start.
  const idle = async () => {
    for (let i = 0; i < 3; i++) await callBuffers(s, sql);
    return Math.min(await callBuffers(s, sql), await callBuffers(s, sql), await callBuffers(s, sql));
  };
  const none = await idle();
  await grow(0, 200);
  const at200 = await idle();
  await grow(200, 2_000);
  const at2000 = await idle();
  record({ test: 'idle flow job over removed limits with running holders, limits holding tasks without room and owing limits', none, at200, at2000 });
  expect(at2000).toBeLessThanOrEqual(at200 * 1.2 + 50);

  // A round reaches them all: two tokens for k1500 pay its debt and strand its held task, and the
  // removed limits' running tasks end, so nothing of them remains; the first call reaches neither
  // k1500 nor the 101st removed limit, 19 more reach both.
  await s.query(`insert into durabo.flow_free (key_id) select k.id from durabo.flow_keys as k, generate_series(1, 2)
                 where k.queue = 'q' and k.key = 'k1500'`);
  await s.query(`update durabo.tasks set state = 'succeeded', finished_at = ${AT}, expire_at = ${AT} + interval '7 days', worker_id = null, lease_token = null
                 where id = any (array(select ${id(11, 'g')} from generate_series(1, 2000) as g))`);
  const left = async () => (await s.query(`select (select count(*)::int from durabo.flow_removed) as removed,
    (select state from durabo.tasks where id = ${id(13, '1500')}) as stranded`)).rows[0];
  expect(await left()).toEqual({ removed: 2000, stranded: 'held' });
  await s.query(sql);
  expect(await left()).toEqual({ removed: 1900, stranded: 'held' });
  for (let i = 0; i < 19; i++) await s.query(sql);
  expect(await left()).toEqual({ removed: 0, stranded: 'ready' });
  expect((await s.query(`select count(*)::int as n from durabo.flow_owed as o join durabo.flow_keys as k on k.id = o.key_id
                         where k.key = 'k1500'`)).rows).toEqual([{ n: 0 }]);
});
