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
});
