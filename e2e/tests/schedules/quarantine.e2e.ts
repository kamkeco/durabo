// One bad schedule never stops the others (design rule 3). In pgtask, one schedule it couldn't
// decode stopped every schedule in the database: a healthy 1 s schedule fired 8 times in 8 s on
// its own and 0 times beside the bad one (research/pgtask-report.md, section 4; p5_poison.py part
// C). Here the bad schedules are quarantined with their error, and every other one keeps firing.

import { expect, test } from '../../fixtures/index.ts';
import { nested } from '../engine/helpers.ts';
import { rejection } from '../../support/wait.ts';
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

    // Each second's work may take more than one tick: the job's share of the budget shrinks as jobs
    // join tick, so tick until it reports nothing left, as workers do.
    for (let second = 1; second <= 8; second += 1) {
      await s.advance(1000);
      const sum = { fired: 0, quarantined: 0, errors: 0 };
      for (let calls = 0; ; calls += 1) {
        expect(calls).toBeLessThan(10);
        const { report } = await s.tick();
        sum.fired += report.fired;
        sum.quarantined += report.quarantined;
        sum.errors += report.errors;
        if (report.more !== true) break;
      }
      expect(sum).toEqual({ fired: 26, quarantined: second === 1 ? 4 : 0, errors: 0 });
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

  test('a schedule that cannot even be quarantined is recorded and parked, backing off, and the others keep firing', async ({ db }) => {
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
    // Parked for 1 s, then tried again and parked for 2 s: passed over at the third second.
    for (const [second, errors] of [[1, 1], [2, 1], [3, 0]] as const) {
      await s.setNow(new Date(Date.parse(T0) + second * 1000));
      expect([second, (await s.tick()).report]).toMatchObject([second, { fired: 3, quarantined: 0, errors, parked: errors }]);
    }
    const errors = await s.e.query<{ job: string; message: string }>('select job, message from ripresa.maintenance_errors order by at');
    expect(errors).toHaveLength(2);
    expect(errors[0]).toMatchObject({ job: 'schedules', message: 'schedule cursed: cursed row' });
    expect(await s.e.query('select name, failures, until from ripresa.schedule_parked')).toEqual([
      { name: 'cursed', failures: 2, until: new Date(Date.parse(T0) + 4000) },
    ]);
    expect((await s.list()).map((x) => [x.name, x.fired])).toEqual([['a', '3'], ['b', '3'], ['cursed', '0'], ['d', '3']]);

    // Once its row can be written again, it fires when its parking ends, and is no longer parked.
    await s.e.query('drop trigger curse on ripresa.schedules');
    await s.setNow(new Date(Date.parse(T0) + 4000));
    expect((await s.tick()).report).toMatchObject({ fired: 3 + 4, errors: 0 });
    expect(await s.e.query('select name from ripresa.schedule_parked')).toEqual([]);
  });

  test('more unquarantinable schedules than a call\'s budget are parked over a few calls, and the healthy ones after them fire', async ({ db }) => {
    const s = await Scheduler.open(db, T0);
    await s.e.query(
      `select ripresa_v1.put_schedule(format('s%s', lpad(i::text, 3, '0')), '{"every_ms": 1000, "queue": "q", "task": "job"}')
         from generate_series(1, 100) as i`,
    );
    // s001 to s060 head the due order and can't be updated at all, not even to quarantine them.
    await s.e.query(`
      create function public.curse() returns trigger language plpgsql as $$
      begin
        if new.name <= 's060' then
          raise exception 'cursed row';
        end if;
        return new;
      end $$`);
    await s.e.query('create trigger curse before update on ripresa.schedules for each row execute function public.curse()');
    await s.advance(1000);

    // PostgreSQL 15 has no pg_stat_get_backend_subxact: there the report's own count is checked.
    const { v } = await s.e.one<{ v: number }>("select current_setting('server_version_num')::int as v");
    let fired = 0;
    let parked = 0;
    // With every job of tick_jobs() after it (deadlines, waits, cascade, flow, history, retention,
    // buckets), the job gets 20 scopes a call and parks 4 schedules: 15 calls, and a 16th fires.
    for (let call = 1; call <= 20 && fired < 40; call += 1) {
      await s.e.query('begin');
      const { report } = await s.e.tick(60_000);
      // Every block counted (48 a call here), and the backend's subtransaction cache never overflows.
      const cache =
        v >= 160000
          ? await s.e.one<{ overflowed: boolean }>(
              `select subxact_overflowed as overflowed from pg_stat_get_backend_subxact(
                 (select id from pg_stat_get_backend_idset() as id where pg_stat_get_backend_pid(id) = pg_backend_pid()))`,
            )
          : { overflowed: false };
      await s.e.query('commit');
      const r = report.schedules as { fired: number; parked: number; subxacts: number; quarantined: number };
      expect([call, r.subxacts <= 48, cache.overflowed, r.quarantined]).toEqual([call, true, false, 0]);
      // Each call makes progress that outlives it.
      expect([call, r.parked + r.fired > 0]).toEqual([call, true]);
      fired += r.fired;
      parked += r.parked;
      console.log(`call ${call}: parked ${r.parked}, fired ${r.fired}, subxacts ${r.subxacts}`);
    }
    expect([fired, parked]).toEqual([40, 60]);
    const counts = await s.e.query<{ n: string }>("select count(*) as n from ripresa.tasks group by headers ->> 'ripresa-schedule'");
    expect(counts).toHaveLength(40);
    expect(await s.e.one('select count(*)::int as n from ripresa.schedule_parked')).toEqual({ n: 60 });
  });

  // The tick runner promises a job only four exception scopes whatever the jobs before it used.
  // With that few, halving a poisoned batch (100, 50, 25, 13) once used them all: nothing parked,
  // the next call did the same, and the healthy schedules behind the head never fired.
  for (const budget of [4, 5, 6]) {
    test(`with only ${budget} exception scopes a call, each call parks a row of a poisoned head or fires, and the healthy schedules fire`, async ({ db }) => {
      const s = await Scheduler.open(db, T0);
      await s.e.query(
        `select ripresa_v1.put_schedule(format('s%s', lpad(i::text, 3, '0')), '{"every_ms": 1000, "queue": "q", "task": "job"}')
           from generate_series(1, 100) as i`,
      );
      // s001 to s030 head the due order and can't be updated at all, not even to quarantine them.
      await s.e.query(`
        create function public.curse() returns trigger language plpgsql as $$
        begin
          if new.name <= 's030' then
            raise exception 'cursed row';
          end if;
          return new;
        end $$`);
      await s.e.query('create trigger curse before update on ripresa.schedules for each row execute function public.curse()');
      await s.advance(1000);

      let fired = 0;
      let parked = 0;
      for (let call = 1; call <= 40 && fired < 70; call += 1) {
        // The job on its own, as the runner calls it with what the earlier jobs left.
        const { r } = await s.e.one<{ r: { fired: number; parked: number; quarantined: number; errors: number; subxacts: number } }>(
          "select ripresa.tick_schedules(ripresa.now(), clock_timestamp() + interval '60 s', $1) as r",
          [budget],
        );
        expect([call, r.subxacts <= budget, r.quarantined, r.errors - r.parked]).toEqual([call, true, 0, 0]);
        // Each call makes progress that outlives it.
        expect([call, r.parked + r.fired > 0]).toEqual([call, true]);
        fired += r.fired;
        parked += r.parked;
      }
      expect([fired, parked]).toEqual([70, 30]);
      expect(await s.e.one('select count(*)::int as n from ripresa.schedule_parked')).toEqual({ n: 30 });
    });
  }

  // An operator's cleanup of run-out parking records, left open, held the record that firing and
  // handling a schedule delete or write: each of those statements waited for it, or failed on the
  // caller's lock_timeout, so every call spent its four scopes on that schedule, and the healthy
  // schedules behind it never fired, even once its row was repaired.
  for (const [poisoned, lockTimeout] of [[false, '25ms'], [true, '0']] as const) {
    const variant = poisoned ? 'its row still cursed, no lock_timeout' : 'its row repaired, a 25 ms lock_timeout';
    test(`a schedule whose parking record another transaction holds is passed over at no scope (${variant}), and the others fire`, async ({ db, sessions }) => {
      const s = await Scheduler.open(db, T0);
      await s.e.query(
        `select ripresa_v1.put_schedule(format('s%s', lpad(i::text, 3, '0')), '{"every_ms": 1000, "queue": "q", "task": "job"}')
           from generate_series(1, 100) as i`,
      );
      await s.e.query(`
        create function public.curse() returns trigger language plpgsql as $$
        begin
          if new.name = 's001' then
            raise exception 'cursed row';
          end if;
          return new;
        end $$`);
      await s.e.query('create trigger curse before update on ripresa.schedules for each row execute function public.curse()');
      type Report = { fired: number; parked: number; errors: number; locked: number; subxacts: number; next_due_at: string };
      // The job on its own, with the four scopes the runner promises it.
      const job = async () =>
        (await s.e.one<{ r: Report }>("select ripresa.tick_schedules(ripresa.now(), clock_timestamp() + interval '60 s', 4) as r")).r;
      await s.advance(1000);
      expect(await job()).toMatchObject({ parked: 1, fired: 0 });
      if (!poisoned) await s.e.query('drop trigger curse on ripresa.schedules');

      // Its parking has run out, and an operator deleting run-out parking records leaves the
      // transaction open.
      await s.advance(1000);
      const cleanup = await sessions.holding('cleanup', 'delete from ripresa.schedule_parked where until <= $1', [s.now.toISOString()]);
      await s.e.query(`set lock_timeout = '${lockTimeout}'`);
      await s.e.query("set statement_timeout = '10s'"); // a wait would fail the call, not hang the test
      for (const call of [1, 2, 3]) {
        // The 99 others fire at the first call, two occurrences each, in two batches (6 rows each:
        // 83 schedules fit in 500); s001 stays due.
        expect([call, await job()]).toMatchObject([call, {
          fired: call === 1 ? 198 : 0, locked: 1, parked: 0, errors: 0, subxacts: call === 1 ? 2 : 0,
          next_due_at: '2030-01-01T00:00:01.000000Z',
        }]);
      }
      expect(await s.e.one('select count(*)::int as n from ripresa.schedules where fired = 2')).toEqual({ n: 99 });

      // Free again: s001 fires, or, still cursed, is parked again with its backoff doubled.
      await cleanup.rollback();
      expect(await job()).toMatchObject(poisoned ? { fired: 0, parked: 1, locked: 0 } : { fired: 2, errors: 0, locked: 0 });
      expect(await s.e.query('select name, failures from ripresa.schedule_parked')).toEqual(poisoned ? [{ name: 's001', failures: 2 }] : []);
    });
  }

  // Nor does parking wait for a parking record another transaction is inserting, which no lock can
  // take beforehand: parking's insert waits on the unique index for 10 ms at most, and the
  // schedule counts as an error until that transaction ends.
  test('parking a schedule does not wait for another transaction inserting its parking record', async ({ db, sessions }) => {
    const s = await Scheduler.open(db, T0);
    for (const name of ['a', 'cursed', 'd']) await s.put(name, { every_ms: 1000, queue: 'q', task: 'job' });
    await s.e.query(`
      create function public.curse() returns trigger language plpgsql as $$
      begin
        if new.name = 'cursed' then
          raise exception 'cursed row';
        end if;
        return new;
      end $$`);
    await s.e.query('create trigger curse before update on ripresa.schedules for each row execute function public.curse()');
    const writer = await sessions.holding(
      'writer',
      "insert into ripresa.schedule_parked (name, until, failures) values ('cursed', $1, 1)",
      [new Date(Date.parse(T0) + 60_000).toISOString()],
    );
    await s.e.query("set statement_timeout = '10s'"); // a wait would fail the tick, not hang the test

    await s.advance(1000);
    expect((await s.tick()).report).toMatchObject({ fired: 2, quarantined: 0, parked: 0, errors: 1 });
    // That record parks it once committed: passed over while the others fire.
    await writer.commit();
    await s.advance(1000);
    expect((await s.tick()).report).toMatchObject({ fired: 2, parked: 0, errors: 0 });
    expect((await s.list()).map((x) => [x.name, x.fired])).toEqual([['a', '2'], ['cursed', '0'], ['d', '2']]);
  });

  // E05's rule (b): an error that isn't the schedule's own (resource, connection or configuration
  // errors, an engine bug) never quarantines or parks it. It aborts the tick, which the caller
  // runs again, and the schedule fires once the cause is gone. A full queue (RP001) stays
  // backpressure (backpressure.e2e.ts).
  for (const code of ['53100', 'XX000', '42883']) {
    test(`an error that isn't the schedule's own (${code}) aborts the tick, and nothing is quarantined`, async ({ db }) => {
      const s = await Scheduler.open(db, T0);
      for (const name of ['a', 'b', 'c']) await s.put(name, { cron: '* * * * * *', queue: 'q', task: 'job' });
      await s.e.query(`
        create function public.system_fault() returns trigger language plpgsql as $$
        begin
          if new.headers ->> 'ripresa-schedule' = 'b' then
            raise exception 'injected system error' using errcode = '${code}';
          end if;
          return new;
        end $$`);
      await s.e.query('create trigger system_fault before insert on ripresa.tasks for each row execute function public.system_fault()');
      await s.advance(1000);

      expect((await rejection(s.tick(), 'the tick')).code).toBe(code);
      // The tick rolled back: nothing fired, and nothing is quarantined, parked or logged.
      expect((await s.list()).map((x) => [x.name, x.state, x.fired, x.error])).toEqual([
        ['a', 'active', '0', null],
        ['b', 'active', '0', null],
        ['c', 'active', '0', null],
      ]);
      expect(await s.e.query('select name from ripresa.schedule_parked')).toEqual([]);
      expect(await s.e.query("select message from ripresa.maintenance_errors where job = 'schedules'")).toEqual([]);

      await s.e.query('drop trigger system_fault on ripresa.tasks');
      expect((await s.tick()).report).toMatchObject({ fired: 3, quarantined: 0, parked: 0, errors: 0 });
    });
  }
});
