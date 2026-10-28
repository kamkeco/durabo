// Racing tick callers: each occurrence is created once, because the schedule is locked, its
// occurrence created and the schedule advanced in one transaction, and the occurrence's
// idempotency key (schedule and fire time) backs that up.

import type pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import type { Gate, TestDb } from '../../fixtures/index.ts';
import { Rng } from '../../support/random.ts';
import { Scheduler, type ScheduleReport } from './helpers.ts';

const T0 = '2030-01-01T00:00:00.000Z';
const at = (ms: number) => new Date(Date.parse(T0) + ms).toISOString();

/** `count` sessions, each with its own virtual clock. */
async function sessionsAt(db: TestDb, clocks: string[]): Promise<pg.Client[]> {
  return Promise.all(
    clocks.map(async (clock) => {
      const client = await db.session();
      await client.query("select set_config('ripresa.fake_now', $1, false)", [clock]);
      return client;
    }),
  );
}

/** Every session calls tick in a transaction that first waits at the gate; then the gate opens. */
async function raceTicks(clients: pg.Client[], gate: Gate): Promise<ScheduleReport[]> {
  const runs = clients.map(async (client) => {
    await client.query('begin');
    await client.query(gate.sql);
    const { rows } = await client.query<{ report: { schedules: ScheduleReport } }>('select report from ripresa_v1.tick(null, 10000)');
    await client.query('commit');
    return (rows[0] as { report: { schedules: ScheduleReport } }).report.schedules;
  });
  await gate.waitForWaiters(clients.length, { timeoutMs: 30_000 });
  await gate.open();
  return Promise.all(runs);
}

test.describe('racing tick callers', () => {
  test('fifty sessions racing to fire one occurrence create exactly one task', { timeout: 120_000 }, async ({ db, sessions }) => {
    const s = await Scheduler.open(db, T0);
    await s.put('race', { cron: '* * * * *', queue: 'q', task: 'job', payload: { n: 1 } });
    const clients = await sessionsAt(db, Array.from({ length: 50 }, () => at(60_000)));
    const reports = await raceTicks(clients, await sessions.gate('fire'));

    expect(reports.reduce((n, r) => n + r.fired, 0)).toBe(1);
    expect(reports.every((r) => r.quarantined === 0 && r.errors === 0)).toBe(true);
    expect(await s.fired('race')).toEqual([at(60_000)]);
    expect(await s.get('race')).toMatchObject({ fired: '1', next_fire_at: new Date(at(120_000)) });
  });

  test('fifty sessions with clocks a second apart create each second\'s occurrence once', { timeout: 120_000 }, async ({ db, sessions }) => {
    const s = await Scheduler.open(db, T0);
    await s.put('tick-tock', { cron: '* * * * * *', queue: 'q', task: 'job' });
    const rng = new Rng(50);
    const clients = await sessionsAt(db, rng.shuffle(Array.from({ length: 50 }, (_, i) => at((i + 1) * 1000))));
    const reports = await raceTicks(clients, await sessions.gate('fire'));

    // Whoever locks the schedule first fires everything due by its clock; the others skip the
    // locked row, or find it moved past their clock. A later tick fires the rest.
    const raced = reports.reduce((n, r) => n + r.fired, 0);
    expect(raced).toBeGreaterThan(0);
    await s.setNow(at(50_000));
    expect((await s.tick()).report.fired).toBe(50 - raced);
    expect(await s.fired('tick-tock')).toEqual(Array.from({ length: 50 }, (_, i) => at((i + 1) * 1000)));
  });

  test('a tick stalled before its commit holds the schedule, and nobody fires it again', { timeout: 120_000 }, async ({ db, sessions }) => {
    const s = await Scheduler.open(db, T0);
    await s.put('race', { cron: '* * * * *', queue: 'q', task: 'job' });
    const stalled = await db.session();
    await stalled.query("select set_config('ripresa.fake_now', $1, false)", [at(60_000)]);
    const beforeCommit = await sessions.gate('before-commit');
    await stalled.query('begin');
    const first = await stalled.query<{ report: { schedules: ScheduleReport } }>('select report from ripresa_v1.tick()');
    expect(first.rows[0]?.report.schedules.fired).toBe(1);
    const commit = stalled.query(`${beforeCommit.sql}; commit`);
    await beforeCommit.waitForWaiters(1);

    // Meanwhile 49 others tick, a little later: the schedule is locked, so they skip it.
    const others = await sessionsAt(db, Array.from({ length: 49 }, () => at(61_000)));
    const reports = await raceTicks(others, await sessions.gate('others'));
    expect(reports.reduce((n, r) => n + r.fired, 0)).toBe(0);

    await beforeCommit.open();
    await commit;
    // Once it commits, the schedule has moved on: ticking again fires nothing.
    expect((await Promise.all(others.map((client) => client.query('select report from ripresa_v1.tick()')))).length).toBe(49);
    expect(await s.fired('race')).toEqual([at(60_000)]);
  });

  test('a schedule set back to a fire time it already fired finds its occurrence and makes no other', async ({ db }) => {
    const s = await Scheduler.open(db, T0);
    await s.put('race', { cron: '* * * * *', queue: 'q', task: 'job' });
    await s.setNow(at(60_000));
    expect((await s.tick()).report).toMatchObject({ fired: 1 });
    // As after restoring an old copy of the schedule: the same fire time is due again.
    await s.e.query("update ripresa.schedules set next_fire_at = $1, due_at = $1 where name = 'race'", [at(60_000)]);
    expect((await s.tick()).report).toMatchObject({ fired: 0, existed: 1 });
    expect(await s.fired('race')).toEqual([at(60_000)]);
    // Deleted and declared again, it can't fire the same occurrence twice either.
    expect(await s.remove('race')).toBe('deleted');
    await s.setNow(at(59_000));
    await s.put('race', { cron: '* * * * *', queue: 'q', task: 'job' });
    await s.setNow(at(60_000));
    expect((await s.tick()).report).toMatchObject({ fired: 0, existed: 1 });
    expect(await s.fired('race')).toEqual([at(60_000)]);
  });
});
