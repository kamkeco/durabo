// E17 B2c review regressions (Astra, snapshots f0817d85 and r3): the cascade's bookkeeping charges
// only what it writes; I5 counts failures exactly from the last reset, which resume's audit row now
// places by the task's epoch; a move never waits on history another transaction holds, in a tick
// job's slice or in claim's deadline transition; and a caller's own move settings only ever lower
// what its own move writes. Each failed on the snapshot it names (report: .empryo/resume-e17-b2c.md).
import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { INVARIANTS } from '../../support/invariant-catalog.ts';

// Astra (r4, independent-r4): a producer repeating an idempotency key holds its reservation for
// update while its transaction lasts (110_enqueue.sql), and the final move records the task's bucket
// in that reservation (070_history.sql), so tick's deadline job and claim's deadline transition
// waited on the producer (rule c). Both now take the reservation with SKIP LOCKED with the task's
// other rows and leave a task whose reservation is held for a later pass; once it's free the task
// fails, moves and its reservation names its bucket, so the key still answers with the task.
for (const path of ['tick', 'claim'] as const) {
  test(`rule c: ${path} failing a task past its deadline never waits on its idempotency key a producer holds`, async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    const id = await e.enqueue('q', 'job', {}, { idempotency_key: 'key', deadlines: { total_ms: 1000 } });
    const c = await e.claimOne();
    await e.putCheckpoint(c, 0, 'step', 's', { ok: 1 });
    await e.release(c);
    await e.advance(2000);
    const producer = await Engine.open(db);
    await producer.query('begin');
    expect(await producer.enqueue('q', 'job', {}, { idempotency_key: 'key' })).toBe(id);
    let blocked: string | null;
    try {
      blocked = path === 'tick' ? (await tickWatched(db, e)).blocked : (await watched(db, e, () => e.claim('q'))).blocked;
    } finally {
      await producer.query('rollback');
    }
    expect(blocked).toBe(null);
    expect(await place(e, id)).toMatchObject({ place: 'active', state: 'ready' });
    if (path === 'tick') {
      await e.tick(60_000);
    } else {
      expect(await e.claim('q')).toEqual([]);
    }
    expect(await place(e, id)).toMatchObject({ place: 'bucket', state: 'failed', pending: false });
    const [key] = await e.query<{ bucket: string | null }>(
      'select bucket::text as bucket from ripresa.idempotency_keys where queue = $1 and key = $2 and task_id = $3',
      ['q', 'key', id],
    );
    expect(Number(key?.bucket)).toBeGreaterThan(0);
    expect(await e.enqueue('q', 'job', {}, { idempotency_key: 'key' })).toBe(id);
  });
}

import { checkInvariants, teardownCheckOptions } from '../../support/invariants.ts';
import { Engine, pause } from '../engine/helpers.ts';
import { quoteIdent, withRoles } from '../security/helpers.ts';
import { buckets, history, place, running } from './helpers.ts';
import { spawn, waitTasks, tickWatched } from '../waits/helpers.ts';

const WRITES = `select relname, (n_tup_ins + n_tup_upd + n_tup_del)::int as n from pg_stat_xact_user_tables
                 where schemaname = 'ripresa' and relname <> 'metric_deltas'`;
const WRITTEN = `select coalesce(sum(n_tup_ins + n_tup_upd + n_tup_del), 0)::int as n from pg_stat_xact_user_tables
                  where schemaname = 'ripresa' and relname <> 'metric_deltas'`;
const SETTINGS = `select coalesce(current_setting('ripresa.move_allowance', true), '') as a,
                         coalesce(current_setting('ripresa.move_hold', true), '') as h,
                         coalesce(current_setting('ripresa.move_nowait', true), '') as n`;

/** I5's status now, from a connection of its own. */
async function i5(db: TestDb): Promise<string | undefined> {
  const client = await db.pool.connect();
  try {
    return (await checkInvariants(client, INVARIANTS, { ...teardownCheckOptions(), only: ['I5'] })).results[0]?.status;
  } finally {
    client.release();
  }
}

/** Runs `call` on e's session with no lock_timeout, cancelling it if it ever waits on a lock. */
async function watched<T>(db: TestDb, e: Engine, call: () => Promise<T>): Promise<{ blocked: string | null; value: T | null }> {
  await e.query('set lock_timeout = 0');
  const pid = await e.pid();
  let settled = false;
  const pending = call().then(
    (v) => v,
    () => null,
  );
  void pending.finally(() => {
    settled = true;
  });
  let blocked: string | null = null;
  while (!settled) {
    const [row] = await db.query<{ type: string | null; event: string | null }>(
      'select wait_event_type as type, wait_event as event from pg_stat_activity where pid = $1',
      [pid],
    );
    if (row?.type === 'Lock') {
      blocked = row.event;
      await db.query('select pg_cancel_backend($1)', [pid]);
      break;
    }
    await pause(5);
  }
  return { blocked, value: await pending };
}

// Astra (review-b2c-safety): a tick job's move waited on a history row another transaction held
// (rule c, section 8: a job never waits). It now takes the rows it may move with SKIP LOCKED and,
// when one is held, leaves the history pending for job 72; nothing is lost and the task is final.
test('rule c: a tick job never waits on history another transaction holds; the history stays pending, whole', async ({ db }) => {
  const e = await Engine.open(db);
  await buckets(e);
  const id = await e.enqueue('q', 'job', {}, { deadlines: { total_ms: 1000 } });
  const c = await e.claimOne();
  await e.putCheckpoint(c, 0, 'step', 's', { ok: 1 });
  await e.putCheckpoint(c, 1, 'step', 's', { ok: 2 });
  await e.advance(2000);
  const holder = await db.session();
  await holder.query('begin');
  await holder.query('select 1 from ripresa.checkpoints where task_id = $1 and seq = 1 for update', [id]);
  let observed: Awaited<ReturnType<typeof tickWatched>>;
  try {
    observed = await tickWatched(db, e);
  } finally {
    await holder.query('rollback');
  }
  expect(observed.blocked).toBe(null);
  expect(await place(e, id)).toMatchObject({ place: 'bucket', state: 'failed', pending: true });
  expect(await history(e, id)).toMatchObject({ checkpoints: { live: 2, finished: 0 } });
  expect(await e.one('select count(*)::int as n from ripresa.history_moves where task_id = $1', [id])).toEqual({ n: 1 });
});

// Coordinator (r3): rule c names claim's deadline transition too, whose move ran without an
// allowance and so waited on a held history row. Claim now runs that move without waiting, and
// gives its caller's setting back.
test('rule c: claim failing a task past its deadline never waits on history another transaction holds; the history stays pending, whole', async ({ db }) => {
  const e = await Engine.open(db);
  await buckets(e);
  const id = await e.enqueue('q', 'job', {}, { deadlines: { total_ms: 1000 } });
  const c = await e.claimOne();
  await e.putCheckpoint(c, 0, 'step', 's', { ok: 1 });
  await e.putCheckpoint(c, 1, 'step', 's', { ok: 2 });
  await e.release(c);
  expect(await place(e, id)).toMatchObject({ place: 'active', state: 'ready' });
  await e.advance(2000);
  const holder = await db.session();
  await holder.query('begin');
  await holder.query('select 1 from ripresa.checkpoints where task_id = $1 and seq = 1 for update', [id]);
  let observed: Awaited<ReturnType<typeof watched>>;
  try {
    observed = await watched(db, e, () => e.claim('q'));
  } finally {
    await holder.query('rollback');
  }
  expect(observed).toEqual({ blocked: null, value: [] });
  expect(await place(e, id)).toMatchObject({ place: 'bucket', state: 'failed', pending: true });
  expect(await history(e, id)).toMatchObject({ checkpoints: { live: 2, finished: 0 } });
  expect(await e.one('select count(*)::int as n from ripresa.history_moves where task_id = $1', [id])).toEqual({ n: 1 });
  expect((await e.query(SETTINGS))[0]).toEqual({ a: '', h: '', n: '' });
});

// Unheld, claim's deadline move takes all the bound allows, as before.
test('claim failing a task past its deadline moves its whole history when nothing holds it', async ({ db }) => {
  const e = await Engine.open(db);
  await buckets(e);
  const id = await e.enqueue('q', 'job', {}, { deadlines: { total_ms: 1000 } });
  const c = await e.claimOne();
  await e.putCheckpoint(c, 0, 'step', 's', { ok: 1 });
  await e.release(c);
  await e.advance(2000);
  expect(await e.claim('q')).toEqual([]);
  expect(await place(e, id)).toMatchObject({ place: 'bucket', state: 'failed', pending: false });
  expect(await history(e, id)).toMatchObject({ checkpoints: { live: 0, finished: 1 } });
});

// Coordinator (r3) and Astra (review-b2c-safety): any role may set the move's settings, and nothing
// resets them on entry, so the guarantee is what they can do, probed here as the worker role
// itself: a value that isn't a count, a huge count, a hold without an allowance, nowait, each
// leaves the move writing no more than with none set; a zero allowance, or a hold with an
// allowance, keeps only the caller's own task's history pending (one history_moves row); another
// session's settings reach none of this session's moves; tick clears them for its jobs; and no
// value of the engine's outlives the caller's transaction.
test('caller move settings, as the worker role: none raises what a move writes, none reaches another session, none outlives the transaction', async ({ db }) => {
  await withRoles(db, ['worker'], async (roles) => {
    const worker = roles.worker as string;
    await db.query('select * from ripresa_v1.configure_grants($1)', [JSON.stringify({ worker: [worker] })]);
    const e = await Engine.open(db);
    await buckets(e);
    const w = await db.session();
    await w.query(`set session authorization ${quoteIdent(worker)}`);
    const who = (
      await w.query<{ u: string; s: boolean; v: number }>(
        "select current_user as u, (select rolsuper from pg_roles where rolname = current_user) as s, current_setting('server_version_num')::int as v",
      )
    ).rows[0];
    expect(who).toMatchObject({ u: worker, s: false });
    await w.query("select set_config('ripresa.fake_now', $1, false)", [e.now.toISOString()]);

    const finish = async (sets: Record<string, string>) => {
      const t = await running(e, 3);
      await w.query('begin');
      for (const [k, v] of Object.entries(sets)) await w.query('select set_config($1, $2, true)', [k, v === '<own>' ? t.id : v]);
      const before = (await w.query<{ n: number }>(WRITTEN)).rows[0]?.n ?? 0;
      const s = (await w.query<{ s: string }>('select ripresa_v1.complete($1, $2, $3, $4) as s', [t.lease.task_id, t.lease.epoch, t.lease.lease_token, 'null'])).rows[0]?.s;
      const writes = ((await w.query<{ n: number }>(WRITTEN)).rows[0]?.n ?? 0) - before;
      await w.query('commit');
      const after = (await w.query(SETTINGS)).rows[0];
      const moves = (await e.one<{ n: number }>('select count(*)::int as n from ripresa.history_moves where task_id = $1', [t.id])).n;
      return { s, writes, after, at: await place(e, t.id), rows: await history(e, t.id), moves };
    };

    const none = await finish({});
    expect(none).toMatchObject({ s: 'ok', at: { place: 'bucket', pending: false }, rows: { checkpoints: { live: 0, finished: 3 } }, moves: 0 });
    const probes: Record<string, unknown> = { role: who, none: none.writes };
    for (const sets of [
      { 'ripresa.move_allowance': 'not-a-count' },
      { 'ripresa.move_allowance': '-1' },
      { 'ripresa.move_allowance': '99999999999' },
      { 'ripresa.move_allowance': '999999999' },
      { 'ripresa.move_hold': '<own>' },
      { 'ripresa.move_hold': 'x'.repeat(100_000) },
      { 'ripresa.move_nowait': 'on' },
      { 'ripresa.move_nowait': 'garbage' },
    ]) {
      const label = JSON.stringify(sets).slice(0, 80);
      const r = await finish(sets);
      probes[label] = r.writes;
      expect(r, label).toMatchObject({ s: 'ok', at: { place: 'bucket', pending: false }, rows: { checkpoints: { live: 0, finished: 3 } }, moves: 0 });
      expect(r.writes, label).toBeLessThanOrEqual(none.writes);
      expect(r.after, label).toEqual({ a: '', h: '', n: '' });
    }
    // A zero allowance, or a hold with an allowance: only this task's history stays pending: its
    // four rows (an attempt, three checkpoints) not moved, eight writes fewer, one history_moves row.
    for (const sets of [{ 'ripresa.move_allowance': '0' }, { 'ripresa.move_allowance': '999999999', 'ripresa.move_hold': '<own>' }]) {
      const label = JSON.stringify(sets);
      const r = await finish(sets);
      probes[label] = r.writes;
      expect(r, label).toMatchObject({ s: 'ok', at: { place: 'bucket', pending: true }, rows: { attempts: { live: 1, finished: 0 }, checkpoints: { live: 3, finished: 0 } }, moves: 1 });
      expect(r.writes, label).toBe(none.writes - 8 + 1);
      expect(r.after, label).toEqual({ a: '', h: '', n: '' });
    }

    // Another session's settings, its whole session long, reach none of this session's moves.
    const other = await running(e, 3);
    await w.query("set ripresa.move_allowance = '0'");
    await w.query(`set ripresa.move_hold = '${other.id}'`);
    await w.query("set ripresa.move_nowait = 'on'");
    expect(await e.complete(other.lease)).toBe('ok');
    expect(await place(e, other.id)).toMatchObject({ place: 'bucket', pending: false });
    expect(await history(e, other.id)).toMatchObject({ checkpoints: { live: 0, finished: 3 } });

    // tick, called by the worker with its own settings: its jobs' moves take their reservations
    // (the task past its deadline moves whole), the engine's values end with the transaction, and
    // the caller's own session values are back after it.
    const late = await e.enqueue('q', 'job', {}, { deadlines: { total_ms: 1000 } });
    const lease = await e.claimOne();
    await e.putCheckpoint(lease, 0, 'step', 's', { ok: 1 });
    await e.advance(2000);
    await w.query("select set_config('ripresa.fake_now', $1, false)", [e.now.toISOString()]);
    await w.query('begin');
    await w.query('select * from ripresa_v1.tick(null, 60000)');
    expect((await w.query(SETTINGS)).rows[0]).toEqual({ a: '', h: '', n: '' });
    await w.query('commit');
    expect((await w.query(SETTINGS)).rows[0]).toEqual({ a: '0', h: other.id, n: 'on' });
    expect(await place(e, late)).toMatchObject({ place: 'bucket', state: 'failed', pending: false });
    expect(await history(e, late)).toMatchObject({ checkpoints: { live: 0, finished: 1 } });
    expect((await e.query(SETTINGS))[0]).toEqual({ a: '', h: '', n: '' });
    await w.query('reset all');
    console.log(`move-settings probe: ${JSON.stringify(probes)}`);
  });
});

test('I5: a loss reaped after a cancel request, a resume and three charged losses: exact count holds, one too few or too many is a violation', async ({ db }) => {
  const e = await Engine.open(db);
  await buckets(e);
  await e.putQueue('q', { default_max_attempts: 3, default_retry: { kind: 'fixed', delay_ms: 0 } });
  const id = await e.enqueue('q', 'job', {});
  await e.claimOne('q', { leaseMs: 1000 });
  await e.cancel(id);
  await e.advance(2000);
  await e.tick(60000);
  await e.query('select ripresa_v1.resume($1)', [id]);
  // The resume's row records the epoch it reset at, read under the task's row lock.
  expect(await e.one("select details -> 'epoch' as epoch, details -> 'failures' as failures from ripresa.audit where task_id = $1 and action = 'resume'", [id])).toEqual({
    epoch: 1,
    failures: 0,
  });
  for (let i = 0; i < 3; i++) {
    await e.claimOne('q', { leaseMs: 1000 });
    await e.advance(2000);
    await e.tick(60000);
  }
  try {
    expect(await i5(db)).toBe('holds');
    await e.query('update ripresa.finished set failures = 2 where id = $1', [id]);
    expect(await i5(db)).toBe('violated');
    // Astra's case 2: one charge too many after the uncharged loss.
    await e.query('update ripresa.finished set failures = 4 where id = $1', [id]);
    expect(await i5(db)).toBe('violated');
  } finally {
    await e.query('update ripresa.finished set failures = 3 where id = $1', [id]);
  }
  expect(await i5(db)).toBe('holds');
});

// The history Astra's case 2 couldn't be told from without the epoch: a cancel before any claim,
// a resume (at epoch 0), four charged losses. Exact at 4, and either neighbour is a violation.
test('I5: a cancel before any claim, a resume and four charged losses: 4 holds, 3 and 5 are violations', async ({ db }) => {
  const e = await Engine.open(db);
  await buckets(e);
  await e.putQueue('q', { default_max_attempts: 6, default_retry: { kind: 'fixed', delay_ms: 0 } });
  const id = await e.enqueue('q', 'job', {});
  await e.cancel(id);
  await e.query('select ripresa_v1.resume($1)', [id]);
  expect(await e.one("select details -> 'epoch' as epoch from ripresa.audit where task_id = $1 and action = 'resume'", [id])).toEqual({ epoch: 0 });
  for (let i = 0; i < 4; i++) {
    await e.claimOne('q', { leaseMs: 1000 });
    await e.advance(2000);
    await e.tick(60000);
  }
  expect(await e.one('select failures, epoch::int as epoch, state from ripresa.tasks where id = $1', [id])).toEqual({ failures: 4, epoch: 4, state: 'ready' });
  try {
    expect(await i5(db)).toBe('holds');
    for (const wrong of [3, 5]) {
      await e.query('update ripresa.tasks set failures = $2 where id = $1', [id, wrong]);
      expect(await i5(db), `failures = ${wrong}`).toBe('violated');
    }
  } finally {
    await e.query('update ripresa.tasks set failures = 4 where id = $1', [id]);
  }
  expect(await i5(db)).toBe('holds');
});

test('I5: an acknowledged cancellation (no lost attempt) and a resume allow no uncharged loss', async ({ db }) => {
  const e = await Engine.open(db);
  await buckets(e);
  await e.putQueue('q', { default_max_attempts: 5, default_retry: { kind: 'fixed', delay_ms: 0 } });
  const id = await e.enqueue('q', 'job', {});
  const c = await e.claimOne();
  await e.cancel(id);
  await e.acknowledgeCancel(c);
  await e.query('select ripresa_v1.resume($1)', [id]);
  await e.fail(await e.claimOne());
  try {
    expect(await i5(db)).toBe('holds');
    await e.query('update ripresa.tasks set failures = 0 where id = $1', [id]);
    expect(await i5(db)).toBe('violated');
  } finally {
    await e.query('update ripresa.tasks set failures = 1 where id = $1', [id]);
  }
});

// On an engine whose resume records the epoch, a resume row without it, or with one that can't be
// the task's, is a violation: never a fall back to the range an older engine's rows are held to.
test('I5: a resume row without its epoch, or with one that is not a whole number from 0 to the task epoch, is a violation', async ({ db }) => {
  const e = await Engine.open(db);
  await buckets(e);
  const id = await e.enqueue('q', 'job', {});
  await e.fail(await e.claimOne(), undefined, false);
  await e.query('select ripresa_v1.resume($1)', [id]);
  const original = await e.one<{ d: Record<string, unknown> }>("select details as d from ripresa.audit where task_id = $1 and action = 'resume'", [id]);
  expect(original.d).toMatchObject({ from: 'failed', failures: 1, epoch: 1 });
  const restore = () => e.query("update ripresa.audit set details = $2 where task_id = $1 and action = 'resume'", [id, JSON.stringify(original.d)]);
  try {
    expect(await i5(db)).toBe('holds');
    for (const corrupt of ["details - 'epoch'", `details || '{"epoch": null}'`, `details || '{"epoch": "1"}'`, `details || '{"epoch": 0.5}'`, `details || '{"epoch": -1}'`, `details || '{"epoch": 2}'`]) {
      await e.query(`update ripresa.audit set details = ${corrupt} where task_id = $1 and action = 'resume'`, [id]);
      expect(await i5(db), corrupt).toBe('violated');
      await restore();
    }
  } finally {
    await restore();
  }
  expect(await i5(db)).toBe('holds');
});

test('cascade: queue entries that are final parents keep their flag for cascade_done, so a batch stays within 300 rows', async ({ db }) => {
  const e = await Engine.open(db);
  await buckets(e);
  // 25 final parents with nothing left to cancel: (B)'s 25.
  for (let i = 0; i < 25; i++) {
    await e.enqueue('old', 'job', {});
    const p = await e.claimOne('old');
    const c = (await spawn(e, p, 0, 's', 'job', {}, { queue: 'grand' })).child_id as string;
    await e.cancel(c);
    await e.complete(p);
  }
  await e.advance(1);
  // 22 queued children, each a parent whose only child is final, then 48 more abandoned.
  const owner = await e.enqueue('owner', 'job', {});
  const p = await e.claimOne('owner');
  const kids: string[] = [];
  for (let i = 0; i < 22; i++) {
    const id = (await spawn(e, p, i, `s${i}`, 'job', {}, { queue: 'kids' })).child_id as string;
    kids.push(id);
    const k = await e.claimOne('kids');
    const c = (await spawn(e, k, 0, 's', 'job', {}, { queue: 'grand' })).child_id as string;
    await e.cancel(c);
    await e.release(k);
    await e.query("update ripresa.tasks set run_at = ripresa.now() + interval '1 day', state = 'scheduled' where id = $1", [id]);
  }
  await waitTasks(e, p, 22, 'abandon', kids, 'all', 0);
  const ab = await e.one<{ id: string }>('select id from ripresa.abandoned where owner_id = $1', [owner]);
  await e.query('select ripresa.cascade_expand_rows(array[$1::uuid], array[22], ripresa.now())', [ab.id]);
  const more: string[] = [];
  for (let i = 0; i < 48; i++) more.push((await spawn(e, p, 23 + i, `c${i}`, 'job', {}, { queue: 'more' })).child_id as string);
  await waitTasks(e, p, 71, 'abandon2', more, 'all', 0);
  await e.query('begin');
  const before = new Map((await e.query<{ relname: string; n: number }>(WRITES)).map((r) => [r.relname, r.n]));
  const result = await e.one<{ r: Record<string, number> }>('select ripresa.tick_cascade(ripresa.now(), clock_timestamp(), 40) as r');
  const total = (await e.query<{ relname: string; n: number }>(WRITES)).reduce((s, r) => s + r.n - (before.get(r.relname) ?? 0), 0);
  await e.query('commit');
  expect(total).toBeLessThanOrEqual(300);
  // The queued parents' flags wait for a later batch's cascade_done; none is lost.
  expect(result.r.parents_done).toBeLessThanOrEqual(25);
  for (let i = 0; i < 5; i++) await e.tick(60000);
  expect(await e.one('select count(*)::int as n from ripresa.final_parents')).toEqual({ n: 0 });
});
