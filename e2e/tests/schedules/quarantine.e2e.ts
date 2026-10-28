// One bad schedule never stops the others (design rule 3). In pgtask, one schedule it couldn't
// decode stopped every schedule in the database: a healthy 1 s schedule fired 8 times in 8 s on
// its own and 0 times beside the bad one (research/pgtask-report.md, section 4; p5_poison.py part
// C). Here the bad schedules are quarantined with their error, and every other one keeps firing.

import { expect, test } from '../../fixtures/index.ts';
import { nested } from '../engine/helpers.ts';
import { Scheduler } from './helpers.ts';

const T0 = '2030-01-01T00:00:00.000Z';

test.describe('a schedule that cannot be fired', () => {
  test('is quarantined with its error while every other schedule keeps firing', async ({ db }) => {
    const s = await Scheduler.open(db, T0);
    for (let i = 0; i < 30; i += 1) {
      await s.put(`every-second-${String(i).padStart(2, '0')}`, { cron: '* * * * * *', queue: 'q', task: 'job', payload: { i } });
    }
    // Faults the validation would have refused, as if written by an older engine or by hand.
    const deep = JSON.parse(nested(200)) as unknown;
    await s.e.query("update ripresa.schedules set payload = $1 where name = 'every-second-03'", [JSON.stringify(deep)]);
    await s.e.query("update ripresa.schedules set time_zone = 'Mars/Olympus_Mons' where name = 'every-second-11'");
    await s.e.query("update ripresa.schedules set queue = 'no spaces allowed' where name = 'every-second-17'");
    // And one the database refuses at insert time.
    await s.e.query(`
      create function public.refuse_occurrence() returns trigger language plpgsql as $$
      begin
        if new.headers ->> 'ripresa-schedule' = 'every-second-29' then
          raise exception 'injected fault';
        end if;
        return new;
      end $$`);
    await s.e.query('create trigger refuse_occurrence before insert on ripresa.tasks for each row execute function public.refuse_occurrence()');
    const bad = ['every-second-03', 'every-second-11', 'every-second-17', 'every-second-29'];

    for (let second = 1; second <= 8; second += 1) {
      await s.advance(1000);
      const { report } = await s.tick();
      expect(report).toMatchObject({ fired: 26, quarantined: second === 1 ? 4 : 0, errors: 0 });
    }
    const schedules = await s.list();
    for (const schedule of schedules) {
      if (bad.includes(schedule.name)) {
        expect(schedule).toMatchObject({ state: 'quarantined', fired: '0', error: { type: 'maintenance_error', job: 'schedules' } });
      } else {
        expect(schedule).toMatchObject({ state: 'active', fired: '8', error: null });
      }
    }
    expect((await s.get('every-second-03')).error).toMatchObject({ sqlstate: '22023', message: expect.stringContaining('payload') });
    expect((await s.get('every-second-11')).error).toMatchObject({ sqlstate: '22023', message: expect.stringContaining('Mars/Olympus_Mons') });
    expect((await s.get('every-second-29')).error).toMatchObject({ sqlstate: 'P0001', message: 'injected fault' });
    const counts = await s.e.query<{ n: string }>(
      "select count(*) as n from ripresa.tasks where headers ->> 'ripresa-schedule' like 'every-second-%' group by headers ->> 'ripresa-schedule'",
    );
    expect(counts).toHaveLength(26);
    expect(counts.every((row) => row.n === '8')).toBe(true);

    // An operator fixes the cause and resumes it, or new code redefines it: it fires again.
    // Quarantine was downtime for those two: the nine seconds since are within the missed-run
    // policy's grace (60 s by default), so all nine occurrences fire.
    await s.e.query('drop trigger refuse_occurrence on ripresa.tasks');
    expect(await s.resume('every-second-29', { on_behalf_of: 'ops', reason: 'trigger removed' })).toBe('resumed');
    expect(await s.put('every-second-03', { cron: '* * * * * *', queue: 'q', task: 'job', payload: { fixed: true } })).toMatchObject({
      status: 'updated',
    });
    await s.advance(1000);
    expect((await s.tick()).report).toMatchObject({ fired: 26 + 9 + 9, quarantined: 0 });
    expect(await s.get('every-second-29')).toMatchObject({ state: 'active', error: null, fired: '9' });
    expect(await s.get('every-second-03')).toMatchObject({ state: 'active', error: null, fired: '9' });
    const audit = await s.e.query<{ action: string; on_behalf_of: string | null }>(
      "select action, on_behalf_of from ripresa.audit where details ->> 'schedule' = 'every-second-29' order by at, id",
    );
    expect(audit.map((a) => a.action)).toEqual(['put_schedule', 'resume_schedule']);
    expect(audit[1]?.on_behalf_of).toBe('ops');
  });

  test('a bad schedule fails only its batch, which is redone one schedule at a time', async ({ db }) => {
    const s = await Scheduler.open(db, T0);
    await s.e.query(
      `select ripresa_v1.put_schedule(format('s%s', lpad(i::text, 3, '0')), '{"cron": "* * * * *", "queue": "q", "task": "job"}')
         from generate_series(1, 250) as i`,
    );
    await s.e.query("update ripresa.schedules set time_zone = 'Nowhere/Land' where name = 's042'");
    await s.advance(60_000);
    const { report } = await s.tick();
    expect(report).toMatchObject({ fired: 249, quarantined: 1, errors: 0, more: false });
    expect(await s.get('s042')).toMatchObject({ state: 'quarantined' });
    const { n } = await s.e.one<{ n: string }>('select count(*) as n from ripresa.tasks');
    expect(n).toBe('249');
  });

  test('a schedule that cannot even be quarantined is recorded, and the others keep firing', async ({ db }) => {
    const s = await Scheduler.open(db, T0);
    for (const name of ['a', 'b', 'cursed', 'd']) await s.put(name, { cron: '* * * * * *', queue: 'q', task: 'job' });
    await s.e.query(`
      create function public.curse() returns trigger language plpgsql as $$
      begin
        if new.name = 'cursed' then
          raise exception 'cursed row';
        end if;
        return new;
      end $$`);
    await s.e.query('create trigger curse before update on ripresa.schedules for each row execute function public.curse()');
    for (let second = 1; second <= 3; second += 1) {
      await s.advance(1000);
      expect((await s.tick()).report).toMatchObject({ fired: 3, quarantined: 0, errors: 1 });
    }
    const errors = await s.e.query<{ job: string; message: string }>('select job, message from ripresa.maintenance_errors order by at');
    expect(errors).toHaveLength(3);
    expect(errors[0]).toMatchObject({ job: 'schedules', message: 'schedule cursed: cursed row' });
    expect((await s.list()).map((x) => [x.name, x.fired])).toEqual([['a', '3'], ['b', '3'], ['cursed', '0'], ['d', '3']]);
  });
});
