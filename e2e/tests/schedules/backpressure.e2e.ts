// A full queue (RP001, from E09's queue limits) is backpressure, not a broken schedule: the
// occurrence stays due and the schedule active, rechecked after a tenth of the time it has been due
// (1 to 10 s), the report counts it in `backpressure`, and the other schedules fire. Once the queue
// has room, what is due fires.

import { expect, test } from '../../fixtures/index.ts';
import { Scheduler } from './helpers.ts';

const T0 = '2030-01-01T00:00:00.000Z';
const at = (ms: number) => new Date(Date.parse(T0) + ms).toISOString();

test('a full queue leaves its schedules due and active while the others fire, and they catch up once it has room', async ({ db }) => {
  const s = await Scheduler.open(db, T0);
  for (const name of ['full-a', 'full-b']) await s.put(name, { every_ms: 1000, queue: 'full', task: 'job' });
  for (const name of ['ok-a', 'ok-b', 'ok-c']) await s.put(name, { every_ms: 1000, queue: 'q', task: 'job' });
  // E09's queue limit, injected: every insert into queue 'full' raises RP001.
  await s.e.query(`
    create function public.queue_full() returns trigger language plpgsql as $$
    begin
      if new.queue = 'full' then
        raise exception 'queue full is full' using errcode = 'RP001';
      end if;
      return new;
    end $$`);
  await s.e.query('create trigger queue_full before insert on ripresa.tasks for each row execute function public.queue_full()');

  await s.setNow(at(1000));
  const first = await s.tick();
  expect(first.report).toMatchObject({ fired: 3, backpressure: 2, quarantined: 0, errors: 0 });
  for (const name of ['full-a', 'full-b']) {
    expect(await s.get(name)).toMatchObject({ state: 'active', error: null, fired: '0', next_fire_at: new Date(at(1000)) });
  }
  expect(first.next_due_at).toEqual(new Date(at(2000)));

  await s.setNow(at(2000));
  expect((await s.tick()).report).toMatchObject({ fired: 3, backpressure: 2, quarantined: 0 });

  // Room again: what is due fires, the occurrences that waited included (within grace).
  await s.e.query('drop trigger queue_full on ripresa.tasks');
  await s.setNow(at(3000));
  expect((await s.tick()).report).toMatchObject({ fired: 3 + 2 * 3, backpressure: 0 });
  expect(await s.fired('full-a')).toEqual([at(1000), at(2000), at(3000)]);
  expect(await s.fired('ok-c')).toEqual([at(1000), at(2000), at(3000)]);
  expect(await s.e.query("select count(*)::int as n from ripresa.maintenance_errors")).toEqual([{ n: 0 }]);
});
