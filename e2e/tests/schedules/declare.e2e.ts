// Schedules declared in code: put_schedule upserts one, reconcile_schedules makes an owner's
// schedules exactly a list, as an SDK does at startup. And the administration around them.

import { expect, test } from '../../fixtures/index.ts';
import { HOUR, MINUTE, Scheduler, sqlError } from './helpers.ts';

const T0 = '2030-01-01T00:00:00.000Z';
const at = (ms: number) => new Date(Date.parse(T0) + ms).toISOString();
const job = (cron: string, extra: Record<string, unknown> = {}) => ({ cron, queue: 'q', task: 'job', ...extra });

test.describe('schedules declared in code', () => {
  test('reconciling an owner\'s schedules creates, updates and removes exactly the right ones', async ({ db }) => {
    const s = await Scheduler.open(db, T0);
    expect(await s.reconcile('billing', [{ name: 'theirs', ...job('0 3 * * *') }])).toEqual([
      { name: 'theirs', status: 'created', next_fire_at: new Date(at(3 * HOUR)) },
    ]);
    expect((await s.put('manual', job('0 4 * * *'))).status).toBe('created');
    expect((await s.reconcile('reports', [
      { name: 'a', ...job('0 * * * *') },
      { name: 'b', ...job('30 * * * *', { payload: { v: 1 } }) },
      { name: 'c', ...job('*/5 * * * *') },
    ])).map((r) => [r.name, r.status])).toEqual([['a', 'created'], ['b', 'created'], ['c', 'created']]);

    // Things happen in between: an operator pauses a, c fires, b breaks and is quarantined.
    expect(await s.pause('a')).toBe('paused');
    await s.e.query("update ripresa.schedules set time_zone = 'Atlantis/Capital' where name = 'b'");
    await s.setNow(at(30 * MINUTE));
    expect((await s.tick()).report).toMatchObject({ fired: 1, quarantined: 1 });

    // The next deploy declares a unchanged, b changed, d new, and lists theirs by mistake.
    await s.setNow(at(40 * MINUTE));
    const second = await s.reconcile('reports', [
      { name: 'd', ...job('0 12 * * MON-FRI', { time_zone: 'europe/rome' }) },
      { name: 'b', ...job('45 * * * *', { payload: { v: 2 } }) },
      { name: 'a', ...job('0 * * * *') },
      { name: 'theirs', ...job('0 5 * * *') },
    ]);
    expect(second).toEqual([
      { name: 'a', status: 'unchanged', next_fire_at: new Date(at(HOUR)) },
      { name: 'b', status: 'updated', next_fire_at: new Date(at(45 * MINUTE)) },
      { name: 'c', status: 'deleted', next_fire_at: null },
      { name: 'd', status: 'created', next_fire_at: new Date('2030-01-01T11:00:00Z') },
      { name: 'theirs', status: 'conflict', next_fire_at: new Date(at(3 * HOUR)) },
    ]);
    const all = await s.list();
    expect(all.map((x) => [x.name, x.owner, x.state])).toEqual([
      ['a', 'reports', 'paused'], // the operator's pause survives a deploy
      ['b', 'reports', 'active'], // a new definition lifts the quarantine
      ['d', 'reports', 'active'],
      ['manual', null, 'active'],
      ['theirs', 'billing', 'active'],
    ]);
    expect((await s.get('b')).spec).toMatchObject({ cron: '45 * * * *', payload: { v: 2 }, time_zone: 'UTC' });
    expect((await s.get('d')).spec).toMatchObject({ time_zone: 'Europe/Rome' });
    expect((await s.get('theirs')).spec).toMatchObject({ cron: '0 3 * * *' });
    // c's occurrence is an ordinary task and stays.
    expect(await s.fired('c')).toEqual([at(30 * MINUTE)]);

    // All or nothing: one invalid item changes nothing.
    const error = await sqlError(s.reconcile('reports', [{ name: 'e', ...job('0 * * * *') }, { name: 'f', ...job('61 * * * *') }]));
    expect(error).toMatchObject({ code: '22023', message: expect.stringMatching(/^schedules\[1\]\.cron: minute field/) });
    expect((await s.list('reports')).map((x) => x.name)).toEqual(['a', 'b', 'd']);

    // An empty list removes everything the owner declared, and nothing else.
    expect((await s.reconcile('reports', [])).map((r) => [r.name, r.status])).toEqual([['a', 'deleted'], ['b', 'deleted'], ['d', 'deleted']]);
    expect((await s.list()).map((x) => x.name)).toEqual(['manual', 'theirs']);
    const audit = await s.e.query<{ action: string; schedule: string; via: string | null }>(
      "select action, details ->> 'schedule' as schedule, details ->> 'via' as via from ripresa.audit where details ->> 'schedule' = 'c' order by at, id",
    );
    expect(audit).toEqual([
      { action: 'put_schedule', schedule: 'c', via: null },
      { action: 'delete_schedule', schedule: 'c', via: 'reconcile_schedules' },
    ]);
  });

  test('put_schedule creates, updates or leaves a schedule unchanged, and never takes another owner\'s', async ({ db }) => {
    const s = await Scheduler.open(db, T0);
    expect(await s.put('daily', job('0 6 * * *', { payload: { v: 1 } }))).toEqual({
      name: 'daily', status: 'created', next_fire_at: new Date(at(6 * HOUR)),
    });
    expect((await s.put('daily', job('0  6 * * *', { payload: { v: 1 } }))).status).toBe('unchanged');
    // A new payload keeps the schedule's place; a new time restarts it from now.
    await s.setNow(at(7 * HOUR));
    expect(await s.put('daily', job('0 6 * * *', { payload: { v: 2 } }))).toMatchObject({ status: 'updated', next_fire_at: new Date(at(6 * HOUR)) });
    expect(await s.put('daily', job('0 8 * * *', { payload: { v: 2 } }))).toMatchObject({ status: 'updated', next_fire_at: new Date(at(8 * HOUR)) });
    expect((await s.put('daily', job('0 8 * * *', { payload: { v: 2 }, owner: 'reports' }))).status).toBe('conflict');
    await s.reconcile('reports', [{ name: 'owned', ...job('0 8 * * *') }]);
    expect((await s.put('owned', job('0 9 * * *'))).status).toBe('conflict');
    expect((await s.put('owned', job('0 9 * * *', { owner: 'reports' }))).status).toBe('updated');
    expect((await s.get('owned')).spec).toMatchObject({ cron: '0 9 * * *' });
  });

  test('pause, resume and delete, with previews of the next fire times', async ({ db }) => {
    const s = await Scheduler.open(db, T0);
    await s.put('hourly', job('0 * * * *'));
    expect((await s.nextFireTimes('hourly', 3)).map((f) => f.fire_at.toISOString())).toEqual([at(HOUR), at(2 * HOUR), at(3 * HOUR)]);
    expect(await s.pause('hourly', { on_behalf_of: 'alice', reason: 'maintenance window' })).toBe('paused');
    expect(await s.pause('hourly')).toBe('already_paused');
    await s.setNow(at(5 * HOUR + 30 * MINUTE));
    expect((await s.tick()).report).toMatchObject({ fired: 0 });
    // Paused, it shows what it would fire if resumed now.
    expect((await s.nextFireTimes('hourly', 1))[0]?.fire_at).toEqual(new Date(at(6 * HOUR)));
    expect(await s.resume('hourly', { on_behalf_of: 'alice' })).toBe('resumed');
    expect(await s.resume('hourly')).toBe('already_active');
    // Nothing that fell due while paused is created.
    expect((await s.tick()).report).toMatchObject({ fired: 0, missed: 0 });
    await s.setNow(at(6 * HOUR));
    expect((await s.tick()).report).toMatchObject({ fired: 1 });
    expect(await s.fired('hourly')).toEqual([at(6 * HOUR)]);

    expect(await s.remove('hourly', { reason: 'no longer needed' })).toBe('deleted');
    expect(await s.remove('hourly')).toBe('not_found');
    expect(await s.pause('hourly')).toBe('not_found');
    expect(await s.resume('hourly')).toBe('not_found');
    expect(await s.e.query('select * from ripresa_v1.schedule($1)', ['hourly'])).toEqual([]);
    expect(await s.nextFireTimes('hourly')).toEqual([]);
    expect(await s.fired('hourly')).toEqual([at(6 * HOUR)]);
    const audit = await s.e.query<{ action: string; on_behalf_of: string | null; reason: string | null }>(
      "select action, on_behalf_of, details ->> 'reason' as reason from ripresa.audit where details ->> 'schedule' = 'hourly' order by at, id",
    );
    expect(audit).toEqual([
      { action: 'put_schedule', on_behalf_of: null, reason: null },
      { action: 'pause_schedule', on_behalf_of: 'alice', reason: 'maintenance window' },
      { action: 'resume_schedule', on_behalf_of: 'alice', reason: null },
      { action: 'delete_schedule', on_behalf_of: null, reason: 'no longer needed' },
    ]);
  });
});
