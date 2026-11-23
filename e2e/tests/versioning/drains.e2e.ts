// Draining a version (E11): drain_version, undrain_version, drain_status and the drain check on every
// way of creating a task (contract section "Changing workflow code (E11)", "Versions and drains";
// design docs/design/versioning.md, section 2.6), as the owner. A drained (queue, task, version)
// refuses new tasks with RP004; its report says empty only once no transaction that could have
// missed the drain is left and no live task of the version remains, and every result it records or
// reports belongs to the generation (the drain's mark) it read.

import type { TestDb } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import { pgBin, skipWithoutPg, withScratch } from '../../support/scratch-postgres.ts';
import { Sessions } from '../../support/sessions.ts';
import { waitUntil } from '../../support/wait.ts';
import { Engine, type Lease, sqlError } from '../engine/helpers.ts';
import { Scheduler } from '../schedules/helpers.ts';
import { continueAsNew, receive, sessionAt, spawn } from '../waits/helpers.ts';
import { DRAIN_STATUS_SQL, drain, drainRow, drainStatus, drainsOf, undrain, xid32, xidOf } from './helpers.ts';

const ENQUEUE_SQL = 'select * from ripresa_v1.enqueue($1, $2, $3, $4)';
/** The binaries for a scratch primary and standby of the test's own (e2e/support/scratch-postgres.ts). */
const BIN = pgBin();
const DRAINED = 'version drained: queue q task job version 1 takes no new tasks';
const AT_T0 = '2030-01-01T00:00:00.000000Z';
const NOTHING = { ready: false, scheduled: false, held: false, waiting: false, quarantined: false, running: false };
const BOTH = [
  { task: 'job', version: 1 },
  { task: 'job', version: 2 },
];

function counts(e: Engine) {
  return e.one('select (select count(*)::int from ripresa.tasks) as tasks, (select count(*)::int from ripresa.idempotency_keys) as keys');
}

async function claimed(e: Engine, queue: string, ids: string[], caps: unknown = BOTH): Promise<Lease[]> {
  const leases = await e.claim(queue, { caps, limit: 100 });
  return ids.map((id) => {
    const l = leases.find((c) => c.task_id === id);
    if (l === undefined) throw new Error(`task ${id} wasn't claimed`);
    return l;
  });
}

test.describe('a drained version takes no new task (RP004), whichever way it would be created', () => {
  test('enqueue and enqueue_many refuse it, writing nothing; a repeated key, another version, task or queue are accepted', async ({ db }) => {
    const e = await Engine.open(db);
    const kept = await e.enqueue('q', 'job', {}, { idempotency_key: 'k1' });
    expect(await drain(e, 'q', 'job', 1)).toBe('draining');
    const before = await counts(e);
    for (const options of [{}, { handler_version: 1 }, { idempotency_key: 'k2' }, { delay_ms: 60_000 }]) {
      const err = await sqlError(e.enqueue('q', 'job', {}, options));
      expect([options, err?.code, err?.message]).toEqual([options, 'RP004', DRAINED]);
    }
    const batch = [
      { queue: 'q', task: 'job', payload: {}, options: { handler_version: 2 } },
      { queue: 'q', task: 'job', payload: {} },
    ];
    expect((await sqlError(e.query('select * from ripresa_v1.enqueue_many($1)', [JSON.stringify(batch)])))?.code).toBe('RP004');
    expect(await counts(e)).toEqual(before);
    // A repeat of an existing task returns it, as admission's RP001 does.
    expect(await e.one(ENQUEUE_SQL, ['q', 'job', '{}', JSON.stringify({ idempotency_key: 'k1' })])).toEqual({ task_id: kept, created: false });
    for (const [queue, task, options] of [
      ['q', 'job', { handler_version: 2 }],
      ['q', 'other', {}],
      ['q2', 'job', {}],
    ] as const) {
      expect((await e.one<{ created: boolean }>(ENQUEUE_SQL, [queue, task, '{}', JSON.stringify(options)])).created).toBe(true);
    }
  });

  test('spawn refuses it, writing nothing, and the attempt goes on; a replayed spawn finds its child and is never refused', async ({ db }) => {
    const e = await Engine.open(db);
    const parent = await e.enqueue('q', 'parent', {});
    const [l] = (await claimed(e, 'q', [parent], [{ task: 'parent', version: 1 }])) as [Lease];
    const first = await spawn(e, l, 0, 'a', 'child', {});
    expect(first).toMatchObject({ status: 'stored', created: true });
    expect(await drain(e, 'q', 'child', 1)).toBe('draining');
    expect(await spawn(e, l, 0, 'a', 'child', {})).toEqual({ ...first, status: 'exists' });
    const err = await sqlError(spawn(e, l, 1, 'b', 'child', {}));
    expect([err?.code, err?.message]).toEqual(['RP004', 'version drained: queue q task child version 1 takes no new tasks']);
    expect((await e.checkpoints(parent)).map((c) => c.seq)).toEqual([0]);
    expect(await e.one("select count(*)::int as n from ripresa.tasks where task = 'child'")).toEqual({ n: 1 });
    expect(await spawn(e, l, 1, 'b', 'child', {}, { handler_version: 2 })).toMatchObject({ status: 'stored', created: true });
  });

  // G4b's generator (generative-families.e2e.ts, seeds 11 and 14) met rerun's RP004, which the
  // contract's list of what a drain refuses left out.
  test('rerun of a finished task of it refuses it, writing nothing; undrained, the task reruns', async ({ db }) => {
    const e = await Engine.open(db);
    const done = await e.enqueue('q', 'job', {});
    const [l] = (await claimed(e, 'q', [done])) as [Lease];
    expect(await e.complete(l, 'ok')).toBe('ok');
    expect(await drain(e, 'q', 'job', 1)).toBe('draining');
    const before = await counts(e);
    const err = await sqlError(e.query('select * from ripresa_v1.rerun($1)', [done]));
    expect([err?.code, err?.message]).toEqual(['RP004', DRAINED]);
    expect(await counts(e)).toEqual(before);
    expect(await e.one("select count(*)::int as n from ripresa.audit where action = 'rerun'")).toEqual({ n: 0 });
    expect(await undrain(e, 'q', 'job', 1)).toBe('undrained');
    expect(await e.one<{ status: string }>('select * from ripresa_v1.rerun($1)', [done])).toMatchObject({ status: 'rerun' });
  });

  test('continue_as_new into it, the version kept or given, is refused after the cancellation check; into another it continues', async ({ db }) => {
    const e = await Engine.open(db);
    const ids = [await e.enqueue('q', 'job', {}), await e.enqueue('q', 'job', {}, { handler_version: 2 }), await e.enqueue('q', 'job', {})];
    const [l1, l2, l3] = (await claimed(e, 'q', ids)) as [Lease, Lease, Lease];
    expect(await drain(e, 'q', 'job', 1)).toBe('draining');
    const kept = await sqlError(continueAsNew(e, l1, { n: 1 }));
    expect([kept?.code, kept?.message]).toEqual(['RP004', DRAINED]);
    expect((await sqlError(continueAsNew(e, l2, { n: 1 }, { handler_version: 1 })))?.code).toBe('RP004');
    // Refused, the attempts are still live.
    expect(await e.query('select state, run, handler_version from ripresa.tasks where id = any ($1) order by handler_version', [ids.slice(0, 2)])).toEqual([
      { state: 'running', run: 1, handler_version: 1 },
      { state: 'running', run: 1, handler_version: 2 },
    ]);
    expect(await continueAsNew(e, l1, { n: 1 }, { handler_version: 2 })).toMatchObject({ status: 'continued' });
    expect(await continueAsNew(e, l2, { n: 1 })).toMatchObject({ status: 'continued' });
    expect(await e.query('select handler_version, run, state from ripresa.tasks where id = any ($1)', [ids.slice(0, 2)])).toEqual([
      { handler_version: 2, run: 2, state: 'ready' },
      { handler_version: 2, run: 2, state: 'ready' },
    ]);
    // A cancellation requested first ends the run instead.
    expect(await e.cancel(ids[2] as string)).toBe('cancel_requested');
    expect(await continueAsNew(e, l3, {})).toMatchObject({ status: 'cancelled' });
  });

  test("a schedule's occurrence quarantines the schedule with the drain's error; a definition of the new version lifts it", async ({ db }) => {
    const s = await Scheduler.open(db);
    const spec = { cron: '* * * * * *', queue: 'q', task: 'job', payload: {} };
    await s.put('every-second', spec);
    expect(await drain(s.e, 'q', 'job', 1)).toBe('draining');
    expect((await drainStatus(s.e, 'q', 'job', 1)).schedules).toBe(1);
    await s.advance(1000);
    expect((await s.tick()).report).toMatchObject({ fired: 0, quarantined: 1, errors: 0 });
    expect(await s.get('every-second')).toMatchObject({
      state: 'quarantined',
      error: { type: 'maintenance_error', job: 'schedules', sqlstate: 'RP004', message: DRAINED },
    });
    expect(await s.occurrences('every-second')).toEqual([]);
    expect((await s.put('every-second', { ...spec, options: { handler_version: 2 } })).status).toBe('updated');
    expect((await s.get('every-second')).state).toBe('active');
    await s.advance(1000);
    expect(await s.drain()).toBeGreaterThan(0);
    expect(await s.e.query("select distinct handler_version from ripresa.tasks where headers ->> 'ripresa-schedule' = 'every-second'")).toEqual([
      { handler_version: 2 },
    ]);
    expect((await drainStatus(s.e, 'q', 'job', 1)).schedules).toBe(0);
  });
});

test.describe('drain_version and undrain_version', () => {
  test("a key drains and undrains once each; the queue counts its drains; the mark is the drain's own xid; both are audited", async ({ db }) => {
    const e = await Engine.open(db);
    expect(await drainsOf(e, 'q')).toBeNull();
    // The queue is created with its counter, so its first enqueue reads the drain.
    expect(await drain(e, 'q', 'job', 1, { on_behalf_of: 'alice', reason: 'v2 rollout' })).toBe('draining');
    expect(await drainsOf(e, 'q')).toBe(1);
    expect(await drain(e, 'q', 'job', 1)).toBe('already_draining');
    expect(await drain(e, 'q', 'job', 2)).toBe('draining');
    await e.query('begin');
    expect(await drain(e, 'q', 'job', 3)).toBe('draining');
    const xid = await xidOf(e);
    await e.query('commit');
    expect(await drainRow(e, 'q', 'job', 3)).toMatchObject({ mark: xid, horizon: null, settled_at: null, on_behalf_of: null, reason: null });
    expect(await drainRow(e, 'q', 'job', 1)).toMatchObject({ on_behalf_of: 'alice', reason: 'v2 rollout' });
    expect(await drainsOf(e, 'q')).toBe(3);
    expect((await sqlError(e.enqueue('q', 'job', {})))?.code).toBe('RP004');
    // The session's ripresa.on_behalf_of attributes a call without the option.
    await e.query("select set_config('ripresa.on_behalf_of', 'bob', false)");
    expect(await undrain(e, 'q', 'job', 1, { reason: 'rolled back' })).toBe('undrained');
    expect(await undrain(e, 'q', 'job', 1)).toBe('not_draining');
    expect(await drainsOf(e, 'q')).toBe(2);
    expect(await drainRow(e, 'q', 'job', 1)).toBeNull();
    expect(await drainStatus(e, 'q', 'job', 1)).toEqual({
      state: 'not_draining',
      generation: null,
      live: null,
      waiting_for: null,
      schedules: 0,
      drained_at: null,
      settled_at: null,
    });
    expect((await e.one<{ created: boolean }>(ENQUEUE_SQL, ['q', 'job', '{}', '{}'])).created).toBe(true);
    const audit = await e.query(
      `select action, actor = session_user as by_caller, on_behalf_of, details from ripresa.audit
        where action in ('drain_version', 'undrain_version') order by action, (details ->> 'version')::int`,
    );
    const details = (version: number, reason: string | null) => ({ queue: 'q', task: 'job', version, reason });
    expect(audit).toEqual([
      { action: 'drain_version', by_caller: true, on_behalf_of: 'alice', details: details(1, 'v2 rollout') },
      { action: 'drain_version', by_caller: true, on_behalf_of: null, details: details(2, null) },
      { action: 'drain_version', by_caller: true, on_behalf_of: null, details: details(3, null) },
      { action: 'undrain_version', by_caller: true, on_behalf_of: 'bob', details: details(1, 'rolled back') },
    ]);
  });

  test('arguments are checked before anything (22023)', async ({ db }) => {
    const e = await Engine.open(db);
    for (const sql of ['drain_version', 'undrain_version', 'drain_status'].map((f) => `select ripresa_v1.${f}($1, $2, $3)`)) {
      for (const args of [
        ['no spaces', 'job', 1],
        [null, 'job', 1],
        ['q', '', 1],
        ['q', 'job', 0],
        ['q', 'job', null],
      ]) {
        expect([sql, args, (await sqlError(e.query(sql, args)))?.code]).toEqual([sql, args, '22023']);
      }
    }
    expect((await sqlError(drain(e, 'q', 'job', 1, { nope: 1 })))?.code).toBe('22023');
    expect((await sqlError(undrain(e, 'q', 'job', 1, { reason: 7 })))?.code).toBe('22023');
    expect(await drainsOf(e, 'q')).toBeNull();
  });
});

test.describe('drain_status says empty only once nothing that could have missed the drain runs and no live task is left', () => {
  test('READ COMMITTED: an enqueue idle in its transaction keeps it settling at its xid; its task is then counted until it finishes', async ({
    db,
    sessions,
  }) => {
    const e = await Engine.open(db);
    // The queue exists: a drain creating it would wait for the producer's own insert of it.
    await e.putQueue('q', {});
    const producer = await sessionAt(sessions, 'producer', 'read committed');
    await producer.begin();
    await producer.query(ENQUEUE_SQL, ['q', 'job', '{}', '{}']);
    const pxid = await xidOf(producer);
    expect(await drain(e, 'q', 'job', 1)).toBe('draining');
    const { mark } = (await drainRow(e, 'q', 'job', 1)) as { mark: string };
    const first = await drainStatus(e, 'q', 'job', 1);
    expect(first).toEqual({
      state: 'settling',
      generation: mark,
      live: null,
      waiting_for: { pid: producer.pid, xmin: null, xid: xid32(pxid) },
      schedules: 0,
      drained_at: AT_T0,
      settled_at: null,
    });
    // The call recorded its horizon for the generation; the next one resumes from it.
    const { horizon } = (await drainRow(e, 'q', 'job', 1)) as { horizon: string };
    expect(BigInt(horizon) > BigInt(pxid)).toBe(true);
    expect(await drainStatus(e, 'q', 'job', 1)).toEqual(first);
    expect(await drainRow(e, 'q', 'job', 1)).toMatchObject({ mark, horizon, settled_at: null });
    await producer.commit();
    const counted = await drainStatus(e, 'q', 'job', 1);
    expect(counted).toMatchObject({ state: 'draining', generation: mark, waiting_for: null, live: { ...NOTHING, ready: true } });
    expect(counted.settled_at).toBe(AT_T0);
    const l = await e.claimOne('q');
    expect((await drainStatus(e, 'q', 'job', 1)).live).toEqual({ ...NOTHING, running: true });
    expect(await e.complete(l, 'done')).toBe('ok');
    expect(await drainStatus(e, 'q', 'job', 1)).toEqual({ ...counted, state: 'empty', live: NOTHING });
  });

  test('REPEATABLE READ: a snapshot held from before the drain keeps it settling at its xmin, taking no horizon, until it commits', async ({
    db,
    sessions,
  }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', {});
    await e.putQueue('other', {});
    await e.enqueue('q', 'job', {});
    const producer = await sessionAt(sessions, 'producer', 'repeatable read');
    await producer.begin();
    // Into another queue: a REPEATABLE READ enqueue into q itself holds q's row share-locked until it
    // ends (the queue's settings in force, contract section 3, "Snapshots"), and the drain, which
    // writes q's row, would wait for it instead of settling.
    await producer.query(ENQUEUE_SQL, ['other', 'job', '{}', '{}']);
    const pxid = await xidOf(producer);
    expect(await drain(e, 'q', 'job', 1)).toBe('draining');
    const held = await drainStatus(e, 'q', 'job', 1);
    expect(held).toMatchObject({ state: 'settling', waiting_for: { pid: producer.pid, xid: xid32(pxid) } });
    expect(held.waiting_for?.xmin).not.toBeNull();
    expect(await drainRow(e, 'q', 'job', 1)).toMatchObject({ horizon: null, settled_at: null });
    await producer.commit();
    expect(await drainStatus(e, 'q', 'job', 1)).toMatchObject({ state: 'draining', live: { ...NOTHING, ready: true } });
  });

  test("the exact check finds the version's task in each live state, and never another version's or task's", async ({ db }) => {
    const e = await Engine.open(db);
    const [running, waiting, quarantined] = [await e.enqueue('q', 'job', {}), await e.enqueue('q', 'job', {}), await e.enqueue('q', 'job', {})];
    const [lr, lw, lq] = (await claimed(e, 'q', [running, waiting, quarantined])) as [Lease, Lease, Lease];
    const ready = await e.enqueue('q', 'job', {});
    const scheduled = await e.enqueue('q', 'job', {}, { delay_ms: 60_000 });
    expect((await receive(e, lw, 0, 'r', 'topic', 60_000)).status).toBe('waiting');
    expect(await e.quarantine(lq)).toBe('quarantined');
    // Others live beside them: version 2 and another task.
    await e.enqueue('q', 'job', {}, { handler_version: 2 });
    await e.enqueue('q', 'other', {});
    // Held behind a full concurrency limit, on a queue of its own.
    await e.putQueue('h', { max_running: 1 });
    const slot = await e.enqueue('h', 'job', {});
    const [ls] = (await claimed(e, 'h', [slot])) as [Lease];
    const held = await e.enqueue('h', 'job', {});
    expect((await e.task(held)).state).toBe('held');

    expect(await drain(e, 'q', 'job', 1)).toBe('draining');
    expect(await drain(e, 'h', 'job', 1)).toBe('draining');
    expect((await drainStatus(e, 'q', 'job', 1)).live).toEqual({ ...NOTHING, ready: true, scheduled: true, waiting: true, quarantined: true, running: true });
    expect((await drainStatus(e, 'h', 'job', 1)).live).toEqual({ ...NOTHING, held: true, running: true });
    const left = { ready: true, scheduled: true, waiting: true, quarantined: true, running: true };
    for (const [state, id] of [
      ['ready', ready],
      ['scheduled', scheduled],
      ['waiting', waiting],
      ['quarantined', quarantined],
    ] as const) {
      expect(await e.cancel(id)).toBe('cancelled');
      left[state] = false;
      expect([state, (await drainStatus(e, 'q', 'job', 1)).live]).toEqual([state, { ...NOTHING, ...left }]);
    }
    expect(await e.complete(lr, 'done')).toBe('ok');
    expect((await drainStatus(e, 'q', 'job', 1)).state).toBe('empty');
    expect(await e.cancel(held)).toBe('cancelled');
    expect((await drainStatus(e, 'h', 'job', 1)).live).toEqual({ ...NOTHING, running: true });
    expect(await e.complete(ls, 'done')).toBe('ok');
    expect((await drainStatus(e, 'h', 'job', 1)).state).toBe('empty');
  });
});

test.describe("drain_status's refusals", () => {
  for (const level of ['repeatable read', 'serializable'] as const) {
    test(`${level}: 25000 before it reads anything`, async ({ db, sessions }) => {
      const e = await Engine.open(db);
      expect(await drain(e, 'q', 'job', 1)).toBe('draining');
      const s = await sessionAt(sessions, 'caller', level);
      for (const [queue, version] of [
        ['q', 1],
        ['nowhere', 9],
      ] as const) {
        const err = await sqlError(drainStatus(s, queue, 'job', version, false));
        expect([err?.code, err?.message]).toEqual(['25000', expect.stringContaining(`drain_status must run at READ COMMITTED, not ${level}`)]);
      }
      expect(await drainRow(e, 'q', 'job', 1)).toMatchObject({ horizon: null, settled_at: null });
    });
  }

  test('a transaction that already holds an xid: 25000, the drain\'s own included', async ({ db, sessions }) => {
    const e = await Engine.open(db);
    expect(await drain(e, 'q', 'job', 1)).toBe('draining');
    const s = await sessionAt(sessions, 'caller', 'read committed');
    await s.begin('isolation level read committed');
    await s.query('select pg_current_xact_id()');
    const err = await sqlError(drainStatus(s, 'q', 'job', 1, false));
    expect([err?.code, err?.message]).toEqual(['25000', expect.stringContaining('drain_status must run in a transaction that holds no xid')]);
    await s.rollback();
    await e.query('begin isolation level read committed');
    expect(await drain(e, 'q', 'job', 2)).toBe('draining');
    expect((await sqlError(drainStatus(e, 'q', 'job', 2, false)))?.code).toBe('25000');
    await e.query('rollback');
    expect(await drainStatus(s, 'q', 'job', 1)).toMatchObject({ state: 'empty' });
  });

  // On a scratch primary and its streaming standby, made and destroyed by the test (round 1e): the
  // drain is written on the primary, and drain_status is called on the standby once it has replayed it.
  test('a hot standby: 25006', { timeout: 180_000, skip: skipWithoutPg(BIN) }, async () => {
    await withScratch(BIN, { standby: true }, async (scratch) => {
      const e = await Engine.open(scratch.db);
      expect(await drain(e, 'q', 'job', 1)).toBe('draining');
      await scratch.replayed();
      const standby = await scratch.standby();
      expect((await standby.query('select pg_is_in_recovery() as r')).rows[0]).toEqual({ r: true });
      expect((await standby.query("select count(*)::int as n from ripresa.version_drains where queue = 'q' and task = 'job' and version = 1")).rows[0]).toEqual({ n: 1 });
      expect((await sqlError(standby.query(DRAIN_STATUS_SQL, ['q', 'job', 1])))?.code).toBe('25006');
    });
  });
});

test.describe("every result belongs to the drain's generation it read (round 3's B4)", () => {
  // On a scratch primary of its own (round 1e): the barrier waits for every older transaction of the
  // cluster, and on the shared server another run's long transaction can hold that back for minutes.
  test("Astra's interleaving through drain_status's steps: D1's barrier passes after a re-drain, its compare-and-set raises 40001 and records nothing, and D2 waits for the enqueue that missed it", { timeout: 180_000, skip: skipWithoutPg(BIN) }, async () => {
    await withScratch(BIN, {}, async (scratch) => {
      await interleaving(scratch.db, new Sessions(scratch.db));
    });
  });
});

async function interleaving(db: TestDb, sessions: Sessions): Promise<void> {
  {
    const e = await Engine.open(db);
    expect(await drain(e, 'q', 'job', 1)).toBe('draining');
    const d1 = ((await drainRow(e, 'q', 'job', 1)) as { mark: string }).mark;
    // A drain_status call for D1 reads its row once, without a lock, at READ COMMITTED.
    const call = await sessionAt(sessions, 'call', 'read committed');
    await call.begin('isolation level read committed');
    expect(await call.one("select (ripresa.drain_read('q', 'job', 1)).mark::text as mark")).toEqual({ mark: d1 });
    expect(await undrain(e, 'q', 'job', 1)).toBe('undrained');
    // Once no transaction of the cluster older than D1's mark runs, every snapshot's xmin is after it:
    // on the scratch primary only autovacuum's can hold it back, briefly.
    await waitUntil(
      async () => (await e.one<{ ok: boolean }>('select pg_snapshot_xmin(pg_current_snapshot()) > $1::xid8 as ok', [d1])).ok || undefined,
      `every transaction of the cluster older than ${d1} to end`,
      { timeoutMs: 30_000, intervalMs: 50 },
    );
    // A READ COMMITTED enqueue in flight in the gap: its snapshot and its read of the queue's drains
    // come before the re-drain, and a share lock on tasks, which assigns no xid, holds its insert.
    const blocker = await sessionAt(sessions, 'blocker', 'read committed');
    await blocker.begin();
    await blocker.query('lock table ripresa.tasks in share mode');
    const producer = await sessionAt(sessions, 'producer', 'read committed');
    await producer.begin();
    const enqueued = producer.start<{ task_id: string; created: boolean }>(ENQUEUE_SQL, ['q', 'job', '{}', '{}']);
    await producer.expectBlocked({ by: blocker });
    expect(await drain(e, 'q', 'job', 1)).toBe('draining');
    const d2 = ((await drainRow(e, 'q', 'job', 1)) as { mark: string }).mark;
    // D1's barrier passes: the producer's snapshot is after D1's mark, and it holds no xid yet.
    const barrier = await call.one<{ horizon: string; passed: boolean }>(
      'select horizon::text as horizon, passed from ripresa.xact_barrier($1::xid8, null, true)',
      [d1],
    );
    expect(barrier.passed).toBe(true);
    // The compare-and-set on D1's mark finds D2's row: 40001, and the call records nothing.
    const err = await sqlError(call.query("select ripresa.drain_settle('q', 'job', 1, $1::xid8, $2::xid8)", [d1, barrier.horizon]));
    expect([err?.code, err?.message]).toEqual([
      '40001',
      expect.stringContaining('the drain of queue q task job version 1 changed during drain_status: call it again'),
    ]);
    await call.rollback();
    expect(await drainRow(e, 'q', 'job', 1)).toMatchObject({ mark: d2, horizon: null, settled_at: null });
    for (const step of ['drain_record_horizon', 'drain_settle']) {
      expect((await sqlError(e.query(`select ripresa.${step}('q', 'job', 1, $1::xid8, $2::xid8)`, [d1, barrier.horizon])))?.code).toBe('40001');
    }
    expect((await e.one<{ c: Record<string, unknown> }>("select ripresa.drain_count('q', 'job', 1, $1::xid8) as c", [d1])).c.fenced).toBe(false);
    // Round 2's write, by the key and `horizon is null`, settles D2 in the same steps, and the count
    // that follows finds nothing: empty, with the producer's task still to come.
    await e.query('begin isolation level read committed');
    const settled = await e.query(
      `update ripresa.version_drains set horizon = $1::xid8, settled_at = now()
        where queue = 'q' and task = 'job' and version = 1 and horizon is null returning mark::text as mark`,
      [barrier.horizon],
    );
    expect(settled).toEqual([{ mark: d2 }]);
    expect((await e.one("select ripresa.drain_count('q', 'job', 1, $1::xid8) as c", [d2])).c).toEqual({ fenced: true, ...NOTHING });
    await e.query('rollback');
    // D2 stays settling: on the producer's snapshot while its call runs, then on its xid.
    expect(await drainStatus(e, 'q', 'job', 1)).toMatchObject({ state: 'settling', generation: d2, waiting_for: { pid: producer.pid, xid: null } });
    await blocker.commit();
    const [row] = (await enqueued) as [{ task_id: string; created: boolean }];
    expect(row.created).toBe(true);
    const pxid = await xidOf(producer);
    expect(BigInt(pxid) > BigInt(barrier.horizon)).toBe(true);
    expect(await drainStatus(e, 'q', 'job', 1)).toMatchObject({
      state: 'settling',
      generation: d2,
      waiting_for: { pid: producer.pid, xmin: null, xid: xid32(pxid) },
    });
    await producer.commit();
    // The task the enqueue made of the drained version is counted.
    expect(await e.one('select handler_version from ripresa.tasks where id = $1', [row.task_id])).toEqual({ handler_version: 1 });
    expect(await drainStatus(e, 'q', 'job', 1)).toMatchObject({ state: 'draining', generation: d2, live: { ...NOTHING, ready: true } });
  }
}
