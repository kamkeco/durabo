// The drain signal (E11): a drain check at REPEATABLE READ or SERIALIZABLE assigns its xid, then
// compares ripresa.drain_signal's last value with ripresa.drain_ack as its snapshot reads it, and
// raises 40001 when they differ (contract section "Changing workflow code (E11)"; design
// docs/design/versioning.md, section 2.6, round 3's B5, and round 4's decision that it fails
// closed). The snapshot step of the barrier can't see a snapshot imported into a backend it had
// passed; the signal doesn't depend on any backend. The calls run as a deployment role mapped to
// producer and worker, never as the owner, so a check that met 18's null for an unprivileged caller
// (or 15 to 17's error) would fail them.

import { expect, test } from '../../fixtures/index.ts';
import type { Session, Sessions, TestDb } from '../../fixtures/index.ts';
import { Engine, type Lease, sqlError } from '../engine/helpers.ts';
import { quoteIdent, withRoles } from '../security/helpers.ts';
import { continueAsNew, type Level, sessionAt, spawn } from '../waits/helpers.ts';
import { drain, undrain } from './helpers.ts';

const ENQUEUE_SQL = "select * from ripresa_v1.enqueue('q', 'job', '{}')";
const TICK_SQL = 'select * from ripresa_v1.tick(null, 10000)';
const STALE = "a version drain committed after this transaction's snapshot";

/** The sequence's last value and drain_ack's, as text, read as the owner. */
function signal(db: TestDb) {
  return db.one<{ seq: string | null; ack: string }>(
    "select pg_sequence_last_value('ripresa.drain_signal')::text as seq, (select v from ripresa.drain_ack)::text as ack",
  );
}

/** Runs fn with a NOLOGIN role mapped to producer and worker. */
function withApp<T>(db: TestDb, fn: (role: string) => Promise<T>): Promise<T> {
  return withRoles(db, ['app'], async (roles) => {
    const role = roles.app as string;
    await db.query('select * from ripresa_v1.configure_grants($1)', [JSON.stringify({ producer: [role], worker: [role] })]);
    return fn(role);
  });
}

/** A session as the role, its transactions at `level` by default, on the engine's virtual clock. */
async function as(sessions: Sessions, label: string, level: Level, role: string): Promise<Session> {
  const s = await sessionAt(sessions, label, level);
  await s.query(`set session authorization ${quoteIdent(role)}`);
  return s;
}

function leaseOf(leases: Lease[], id: string): Lease {
  const l = leases.find((c) => c.task_id === id);
  if (l === undefined) throw new Error(`task ${id} wasn't claimed`);
  return l;
}

test.describe('REPEATABLE READ and SERIALIZABLE drain checks read the drain signal', () => {
  for (const level of ['repeatable read', 'serializable'] as const) {
    test(`${level}: a snapshot exported before the install's first drain and imported after it raises 40001 on every path, writing nothing; one that sees the drain gets RP004`, async ({
      db,
      sessions,
    }) => {
      const e = await Engine.open(db);
      await withApp(db, async (role) => {
        const parent = await e.enqueue('q', 'parent', {});
        const continued = await e.enqueue('q', 'job', {});
        const leases = await e.claim('q', {
          caps: [
            { task: 'parent', version: 1 },
            { task: 'job', version: 1 },
          ],
        });
        const [lp, lc] = [leaseOf(leases, parent), leaseOf(leases, continued)];
        // The install took the sequence's first value: both start at 1.
        expect(await signal(db)).toEqual({ seq: '1', ack: '1' });
        // Astra's staging: the exporter's snapshot predates the drain; each importer takes it once
        // the drain has committed, and the exporter ends before they call.
        const exporter = await as(sessions, 'exporter', level, role);
        await exporter.begin(`isolation level ${level}`);
        const { sid } = await exporter.one<{ sid: string }>('select pg_export_snapshot() as sid');
        expect(sid).toMatch(/^[0-9A-F-]+$/);
        expect(await drain(e, 'q', 'job', 1)).toBe('draining');
        expect(await signal(db)).toEqual({ seq: '2', ack: '2' });
        const calls: [string, (s: Session) => Promise<unknown>][] = [
          ['enqueue', (s) => s.query(ENQUEUE_SQL)],
          ['enqueue_many', (s) => s.query('select * from ripresa_v1.enqueue_many($1)', [JSON.stringify([{ queue: 'q', task: 'other', payload: {} }])])],
          ['spawn', (s) => spawn(s, lp, 0, 'child', 'other', {})],
          ['continue_as_new', (s) => continueAsNew(s, lc, {}, { handler_version: 2 })],
        ];
        const importers: Session[] = [];
        for (const [name] of calls) {
          const s = await as(sessions, `importer-${name}`, level, role);
          await s.begin(`isolation level ${level}`);
          await s.query(`set transaction snapshot '${sid}'`);
          importers.push(s);
        }
        await exporter.commit();
        for (const [i, [name, call]] of calls.entries()) {
          const s = importers[i] as Session;
          // The importer doesn't see the drain: without the signal its enqueue would create a task
          // of the drained version.
          const err = await sqlError(call(s));
          // spawn reads its own queue's max_task_children first, and the drain wrote that queue's row
          // (its counter): queue_fresh's 40001 comes before the child's drain check (FD-A).
          const stale = name === 'spawn' ? expect.stringMatching(/version drain committed after|settings are being changed|could not serialize/) : expect.stringContaining(STALE);
          expect([name, err?.code, err?.message]).toEqual([name, '40001', stale]);
          await s.rollback();
        }
        expect(await e.query('select task, state from ripresa.tasks order by task')).toEqual([
          { task: 'job', state: 'running' },
          { task: 'parent', state: 'running' },
        ]);
        expect(await e.checkpoints(parent)).toEqual([]);
        // A snapshot that sees the drain reads it: RP004, and version 2 is accepted.
        const fresh = await as(sessions, 'fresh', level, role);
        expect((await sqlError(fresh.query(ENQUEUE_SQL)))?.code).toBe('RP004');
        expect(await fresh.one("select created from ripresa_v1.enqueue('q', 'job', '{}', '{\"handler_version\": 2}')")).toEqual({ created: true });
        expect(await continueAsNew(fresh, lc, {}, { handler_version: 2 })).toMatchObject({ status: 'continued' });
      });
    });
  }

  test('after a drain that rolled back, REPEATABLE READ enqueues raise 40001 and READ COMMITTED ones are accepted until tick catches up; tick never waits for a drain in flight', async ({
    db,
    sessions,
  }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', {});
    await withApp(db, async (role) => {
      const rr = await as(sessions, 'rr', 'repeatable read', role);
      const rc = await as(sessions, 'rc', 'read committed', role);
      await e.query('begin isolation level read committed');
      expect(await drain(e, 'q', 'job', 2)).toBe('draining');
      expect(await signal(db)).toEqual({ seq: '2', ack: '1' });
      // In flight, the drain holds drain_ack's row: tick's catch-up skips it and writes nothing.
      await rc.query(TICK_SQL);
      expect(await signal(db)).toEqual({ seq: '2', ack: '1' });
      await e.query('rollback');
      for (let i = 0; i < 2; i++) {
        const err = await sqlError(rr.query(ENQUEUE_SQL));
        expect([err?.code, err?.message]).toEqual(['40001', expect.stringContaining(STALE)]);
      }
      expect(await rc.query(ENQUEUE_SQL)).toHaveLength(1);
      // tick, called by the worker, catches up; then both levels are accepted.
      await rc.query(TICK_SQL);
      expect(await signal(db)).toEqual({ seq: '2', ack: '2' });
      expect(await rr.query(ENQUEUE_SQL)).toHaveLength(1);
      expect(await rc.query(ENQUEUE_SQL)).toHaveLength(1);
      expect(await e.one("select count(*)::int as n from ripresa.tasks where queue = 'q'")).toEqual({ n: 3 });
    });
  });
});

test.describe('the signal itself', () => {
  test("drain_version advances it under drain_ack's row lock, one drain at a time between its nextval and its commit; already_draining and undrain leave it", async ({
    db,
    sessions,
  }) => {
    const e = await Engine.open(db);
    const other = await sessionAt(sessions, 'other', 'read committed');
    await e.query('begin isolation level read committed');
    expect(await drain(e, 'q', 'job', 1)).toBe('draining');
    expect(await signal(db)).toEqual({ seq: '2', ack: '1' });
    const second = other.start<{ s: string }>("select ripresa_v1.drain_version('q2', 'job', 1) as s");
    await other.expectBlocked({ by: await e.pid() });
    await e.query('commit');
    expect(await second).toEqual([{ s: 'draining' }]);
    expect(await signal(db)).toEqual({ seq: '3', ack: '3' });
    expect(await drain(e, 'q', 'job', 1)).toBe('already_draining');
    expect(await undrain(e, 'q', 'job', 1)).toBe('undrained');
    expect(await signal(db)).toEqual({ seq: '3', ack: '3' });
  });

  test('it fails closed: a null last value raises 40001 at REPEATABLE READ, and tick leaves drain_ack alone', async ({ db, sessions }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', {});
    const rr = await sessionAt(sessions, 'rr', 'repeatable read');
    expect(await rr.query(ENQUEUE_SQL)).toHaveLength(1);
    // A restarted sequence has no last value (pg_sequence_last_value is null until its next nextval).
    await e.query('alter sequence ripresa.drain_signal restart with 1');
    expect(await signal(db)).toEqual({ seq: null, ack: '1' });
    expect((await sqlError(rr.query(ENQUEUE_SQL)))?.code).toBe('40001');
    await e.tick();
    expect(await signal(db)).toEqual({ seq: null, ack: '1' });
    await e.query("select setval('ripresa.drain_signal', 1)");
    expect(await rr.query(ENQUEUE_SQL)).toHaveLength(1);
  });
});
