// Schedules from the TypeScript SDK (core contract, section "Schedules (E10)"): the App's
// putSchedule, reconcileSchedules, deleteSchedule, schedule, schedules, previewSchedule and
// nextFireTimes, each against the real engine, in one producer process (producer.ts schedules).

import { expect } from '../../fixtures/index.ts';
import { test } from './support.ts';

const lastJson = (stdout: string): Record<string, unknown> => JSON.parse(stdout.trim().split('\n').at(-1) ?? 'null') as Record<string, unknown>;

test.describe('typescript sdk: schedules (E10)', () => {
  test('every schedule call of the App: declare, read, preview, reconcile an owner set, delete, and the refusals', { timeout: 60_000 }, async ({ db, typescript }) => {
    const r = lastJson((await typescript.run('producer.ts', ['schedules'])).stdout);

    // putSchedule: created, unchanged for the same definition, updated for another.
    expect(r.created).toMatchObject({ name: 'nightly', status: 'created', nextFireAt: expect.stringMatching(/^\d{4}-\d\d-\d\dT0[12]:00:00\.000Z$/) });
    expect(r.unchanged).toMatchObject({ name: 'nightly', status: 'unchanged' });
    expect(r.updated).toMatchObject({ name: 'nightly', status: 'updated' });
    // schedule: the definition as stored, normalized, with the task definition's queue and version,
    // in putSchedule's shape (camelCase, the task by its name): passed back, it's unchanged.
    const spec = { cron: '0 3 * * *', timeZone: 'Europe/Berlin', task: 'add', queue: 'basic', payload: { a: 2, b: 2 }, options: { priority: 5, handlerVersion: 1 }, missed: 'latest', graceMs: 60_000, overlap: 'allow' };
    expect(r.info).toMatchObject({ state: 'active', owner: null, fired: 0, spec });
    expect((r.info as { spec: Record<string, unknown> }).spec).toEqual(spec);
    expect(r.roundTrip).toMatchObject({ name: 'nightly', status: 'unchanged' });
    expect(r.copied).toMatchObject({ name: 'nightly_copy', status: 'created' });
    expect([r.copySpec, r.listedSpec]).toEqual([spec, spec]);
    expect(r.missing).toBeNull();

    // previewSchedule: the engine's fire times, through New York's spring-forward gap.
    expect(r.preview).toEqual([
      ['2030-03-09T07:30:00.000Z', '2030-03-09T02:30:00-05:00'],
      ['2030-03-10T07:00:00.000Z', '2030-03-10T03:00:00-04:00'],
      ['2030-03-11T06:30:00.000Z', '2030-03-11T02:30:00-04:00'],
    ]);
    // nextFireTimes: from the schedule's next fire time, 03:00 in Berlin.
    expect(r.next).toHaveLength(2);
    for (const [, local] of r.next as string[][]) expect(local).toMatch(/T03:00:00\+0[12]:00$/);

    // reconcileSchedules: the owner's set becomes exactly the list; an owned schedule refuses another owner.
    expect(r.reconciled).toMatchObject([{ name: 'a', status: 'created' }, { name: 'b', status: 'created' }]);
    expect(r.reconciledAgain).toMatchObject([{ name: 'a', status: 'unchanged' }, { name: 'b', status: 'deleted' }]);
    expect(r.owned).toEqual([['a', 'app-1']]);
    expect(r.all).toEqual(['a', 'nightly']);
    expect(r.conflict).toMatchObject({ name: 'a', status: 'conflict' });

    // deleteSchedule: deleted, then not found; audited without values.
    expect([r.deleted, r.deletedAgain]).toEqual(['deleted', 'not_found']);
    const audit = await db.query<{ action: string; reason: string | null }>(
      "select action, details ->> 'reason' as reason from ripresa.audit where details ->> 'schedule' = 'nightly' and action like '%delete%'",
    );
    expect(audit).toEqual([{ action: expect.stringMatching(/delete/), reason: 'the e2e test' }]);

    // Refusals: client-side before any round trip, and the engine's 22023 as a ValueProfileError.
    expect(r.both).toEqual({ name: 'ValueProfileError', message: 'schedule: give cron or everyMs, not both' });
    expect(r.refused).toMatchObject({ name: 'ValueProfileError', message: expect.stringMatching(/cron/) });
    expect(r.byName).toEqual({ name: 'ValueProfileError', message: 'queue: is required with a task given by its name' });
    expect(await db.one("select count(*)::int as n from ripresa.schedules where name = 'x'")).toEqual({ n: 0 });
  });

  test('a definition with every field, by interval and by cron: each stored value is the one sent, field by field, and calls on a client roll back with its transaction', { timeout: 60_000 }, async ({ db, typescript }) => {
    const r = lastJson((await typescript.run('producer.ts', ['schedules-full'])).stdout);
    expect([r.every, r.cron]).toMatchObject([{ name: 'every_field', status: 'created' }, { name: 'cron_field', status: 'created' }]);
    const stored = async (name: string): Promise<Record<string, unknown>> => (await db.one<{ spec: Record<string, unknown> }>('select spec from ripresa.schedules where name = $1', [name])).spec;

    const every = await stored('every_field');
    expect(Object.keys(every).sort()).toEqual(['anchor', 'catch_up_max', 'every_ms', 'grace_ms', 'missed', 'options', 'overlap', 'payload', 'queue', 'task', 'time_zone']);
    expect(every.every_ms).toBe(90_000);
    expect(every.anchor).toBe('2029-12-31T23:00:30.000000Z'); // 00:00:30+01:00, in UTC
    expect(every.time_zone).toBe('Europe/Rome');
    expect(every.missed).toBe('catch_up');
    expect(every.catch_up_max).toBe(7);
    expect(every.grace_ms).toBe(5_000);
    expect(every.overlap).toBe('queue_one');
    expect(every.task).toBe('stamped');
    expect(every.queue).toBe('stamps'); // the definition's
    expect(every.payload).toEqual({ at: '2030-05-06T07:08:09.010Z', n: 4, v: 1 }); // through its codec
    const options = every.options as Record<string, unknown>;
    expect(Object.keys(options).sort()).toEqual(['deadlines', 'handler_version', 'headers', 'max_attempts', 'priority', 'retry']);
    expect(options.priority).toBe(-3);
    expect(options.max_attempts).toBe(9);
    expect(options.retry).toEqual({ kind: 'exponential', base_ms: 250, factor: 3, max_ms: 60_000, jitter: 0.25 });
    expect(options.handler_version).toBe(3); // the definition's version
    expect(options.headers).toEqual({ traceparent: '00-abc-01', tenant: 't1' });
    expect(options.deadlines).toEqual({ start_ms: 1_000, run_ms: 2_000, progress_ms: 3_000, total_ms: 4_000 });

    const cron = await stored('cron_field');
    expect(Object.keys(cron).sort()).toEqual(['cron', 'grace_ms', 'missed', 'options', 'overlap', 'payload', 'queue', 'task', 'time_zone']);
    expect(cron.cron).toBe('*/15 9-17 * * mon-fri');
    expect(cron.time_zone).toBe('America/New_York');
    expect(cron.missed).toBe('skip');
    expect(cron.grace_ms).toBe(120_000);
    expect(cron.overlap).toBe('skip');
    expect([cron.task, cron.queue]).toEqual(['elsewhere', 'other']);
    expect(cron.payload).toEqual({ raw: [1, 'two', null] });
    expect(cron.options).toEqual({ priority: 7, max_attempts: 2, retry: { kind: 'fixed', delay_ms: 1_500 }, handler_version: 4, headers: { a: 'b' }, deadlines: { total_ms: 86_400_000 } });

    // schedule(): the same values in putSchedule's shape; put back, each is unchanged.
    expect(r.every_field_spec).toEqual({
      everyMs: 90_000, anchor: '2029-12-31T23:00:30.000000Z', timeZone: 'Europe/Rome', missed: 'catch_up', catchUpMax: 7, graceMs: 5_000, overlap: 'queue_one',
      task: 'stamped', queue: 'stamps', payload: { at: '2030-05-06T07:08:09.010Z', n: 4, v: 1 },
      options: {
        priority: -3, maxAttempts: 9, retry: { kind: 'exponential', baseMs: 250, factor: 3, maxMs: 60_000, jitter: 0.25 }, handlerVersion: 3,
        headers: { traceparent: '00-abc-01', tenant: 't1' }, deadlines: { startMs: 1_000, runMs: 2_000, progressMs: 3_000, totalMs: 4_000 },
      },
    });
    expect(r.cron_field_spec).toEqual({
      cron: '*/15 9-17 * * mon-fri', timeZone: 'America/New_York', missed: 'skip', graceMs: 120_000, overlap: 'skip', task: 'elsewhere', queue: 'other',
      payload: { raw: [1, 'two', null] },
      options: { priority: 7, maxAttempts: 2, retry: { kind: 'fixed', delayMs: 1_500 }, handlerVersion: 4, headers: { a: 'b' }, deadlines: { totalMs: 86_400_000 } },
    });
    expect([r.every_field_again, r.cron_field_again]).toMatchObject([{ status: 'unchanged' }, { status: 'unchanged' }]);

    // On a client, in its transaction: seen there, gone with the rollback; a rolled-back delete keeps the schedule.
    expect(r.putInTx).toMatchObject({ name: 'rolled_back', status: 'created' });
    expect(r.reconcileInTx).toMatchObject([{ name: 'tx_a', status: 'created' }]);
    expect([r.seenInTx, r.seenAfter]).toEqual([2, 0]);
    expect([r.deleteInTx, r.goneInTx, r.keptAfter]).toEqual(['deleted', 0, 'cron_field']);
    expect(await db.one("select count(*)::int as n from ripresa.schedules where name in ('rolled_back', 'tx_a')")).toEqual({ n: 0 });
    expect(await db.one("select count(*)::int as n from ripresa.audit where details ->> 'schedule' = 'cron_field' and action like '%delete%'")).toEqual({ n: 0 });
  });
});
