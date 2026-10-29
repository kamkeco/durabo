// When PostgreSQL's time-zone data changes and drops a zone a schedule uses, the schedule is
// quarantined at its next fire with an error saying so, and the job goes on; the other schedules
// fire. ripresa.refresh_time_zones() drops such names from the cache of known zones, so
// declarations refuse them, and lists the schedules still using them. The test can't change the
// server's tzdata, so it stands for a removed zone with a name the data never had, cached and
// stored as an older install would have it.

import { expect, test } from '../../fixtures/index.ts';
import { Scheduler, sqlError } from './helpers.ts';

const T0 = '2030-01-01T00:00:00.000Z';
const GONE = 'Pacific/Removed_Zone';

test('a schedule whose zone no longer resolves is quarantined with a clear error, and a refresh forgets the zone', async ({ db }) => {
  const s = await Scheduler.open(db, T0);
  await s.put('stale', { cron: '* * * * * *', time_zone: 'Pacific/Apia', queue: 'q', task: 'job' });
  await s.put('fine', { cron: '* * * * * *', time_zone: 'Europe/Rome', queue: 'q', task: 'job' });
  // As if the data had GONE when 'stale' was declared, and has it no more.
  await s.e.query('insert into ripresa.time_zones (name) values ($1)', [GONE]);
  await s.e.query("update ripresa.schedules set time_zone = $1, spec = jsonb_set(spec, '{time_zone}', to_jsonb($1::text)) where name = 'stale'", [GONE]);

  await s.advance(1000);
  expect((await s.tick()).report).toMatchObject({ fired: 1, quarantined: 1, errors: 0 });
  expect(await s.get('stale')).toMatchObject({
    state: 'quarantined',
    error: {
      type: 'maintenance_error', job: 'schedules', sqlstate: '22023',
      message: expect.stringMatching(/^time_zone 'Pacific\/Removed_Zone' no longer resolves in PostgreSQL's time-zone data \(.*\): give the schedule a zone that does, after ripresa\.refresh_time_zones\(\) if the data changed$/),
    },
  });
  expect(await s.fired('fine')).toEqual(['2030-01-01T00:00:01.000Z']);

  // The cache still has the name, so a declaration would take it until the refresh.
  expect(await s.e.query('select * from ripresa.refresh_time_zones()')).toEqual([{ time_zone: GONE, schedules: ['stale'] }]);
  expect(await s.e.query('select * from ripresa.refresh_time_zones()')).toEqual([]);
  expect(await sqlError(s.put('again', { cron: '* * * * *', time_zone: GONE, queue: 'q', task: 'job' }))).toMatchObject({
    code: '22023', message: expect.stringContaining(`'${GONE}' is not a time zone`),
  });
  // Given a zone that resolves, it fires again.
  expect(await s.put('stale', { cron: '* * * * * *', time_zone: 'Pacific/Apia', queue: 'q', task: 'job' })).toMatchObject({ status: 'updated' });
  await s.advance(1000);
  expect((await s.tick()).report).toMatchObject({ fired: 2, quarantined: 0 });
});
