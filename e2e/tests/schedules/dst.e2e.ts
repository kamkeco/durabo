// Ripresa's daylight-saving rules, one example each, through previews and through tick: a local
// time the clocks skip fires once at the end of the gap, a repeated one once at its first
// occurrence, and interval schedules ignore the clocks.

import { expect, test } from '../../fixtures/index.ts';
import { Rng } from '../../support/random.ts';
import { HOUR, Scheduler } from './helpers.ts';

const at = (spec: Record<string, unknown>) => spec;

test.describe('daylight saving', () => {
  test('a skipped local time fires at the end of the gap, a repeated one at its first occurrence', async ({ db }) => {
    const s = await Scheduler.open(db);
    const ny = { time_zone: 'America/New_York' };
    // 2030-03-10: 02:00 EST becomes 03:00 EDT at 07:00Z, so 02:30 doesn't exist.
    expect(await s.preview(at({ ...ny, cron: '30 2 * * *' }), 3, '2030-03-09T12:00:00Z')).toEqual([
      { fire_at: new Date('2030-03-10T07:00:00Z'), local_time: '2030-03-10T03:00:00-04:00' },
      { fire_at: new Date('2030-03-11T06:30:00Z'), local_time: '2030-03-11T02:30:00-04:00' },
      { fire_at: new Date('2030-03-12T06:30:00Z'), local_time: '2030-03-12T02:30:00-04:00' },
    ]);
    // 2030-11-03: 02:00 EDT becomes 01:00 EST at 06:00Z, so 01:30 happens at 05:30Z and 06:30Z.
    expect(await s.preview(at({ ...ny, cron: '30 1 * * *' }), 2, '2030-11-02T12:00:00Z')).toEqual([
      { fire_at: new Date('2030-11-03T05:30:00Z'), local_time: '2030-11-03T01:30:00-04:00' },
      { fire_at: new Date('2030-11-04T06:30:00Z'), local_time: '2030-11-04T01:30:00-05:00' },
    ]);
    // Every half hour: the repeated hour runs once, so nothing fires from 06:00Z to 07:00Z.
    const halfHourly = await s.preview(at({ ...ny, cron: '*/30 * * * *' }), 4, '2030-11-03T04:45:00Z');
    expect(halfHourly.map((f) => f.local_time)).toEqual([
      '2030-11-03T01:00:00-04:00', '2030-11-03T01:30:00-04:00', '2030-11-03T02:00:00-05:00', '2030-11-03T02:30:00-05:00',
    ]);
    // Seen from inside the repeated hour, the next fire time is after it.
    expect(await s.preview(at({ ...ny, cron: '* * * * * *' }), 1, '2030-11-03T06:30:00.250Z')).toEqual([
      { fire_at: new Date('2030-11-03T07:00:00Z'), local_time: '2030-11-03T02:00:00-05:00' },
    ]);
    // 2030-03-31 in Berlin: 02:00 CET becomes 03:00 CEST at 01:00Z. Four skipped times fire once.
    const berlin = await s.preview({ cron: '*/15 2 * * *', time_zone: 'Europe/Berlin' }, 3, '2030-03-30T12:00:00Z');
    expect(berlin.map((f) => f.fire_at.toISOString())).toEqual([
      '2030-03-31T01:00:00.000Z', '2030-04-01T00:00:00.000Z', '2030-04-01T00:15:00.000Z',
    ]);
    // Lord Howe moves its clocks by 30 minutes: back from 02:00 to 01:30 on 2030-04-07 (15:00Z),
    // forward from 02:00 to 02:30 on 2030-10-06 (15:30Z).
    const lordHowe = { time_zone: 'Australia/Lord_Howe' };
    expect((await s.preview(at({ ...lordHowe, cron: '45 1 * * *' }), 3, '2030-04-05T12:00:00Z')).map((f) => f.local_time)).toEqual([
      '2030-04-06T01:45:00+11:00', '2030-04-07T01:45:00+11:00', '2030-04-08T01:45:00+10:30',
    ]);
    expect((await s.preview(at({ ...lordHowe, cron: '15 2 * * *' }), 3, '2030-10-04T12:00:00Z')).map((f) => f.local_time)).toEqual([
      '2030-10-05T02:15:00+10:30', '2030-10-06T02:30:00+11:00', '2030-10-07T02:15:00+11:00',
    ]);
    // Havana changes at midnight: 2030-03-10 00:00 doesn't exist, and fires at 01:00 CDT.
    expect(await s.preview({ cron: '0 0 * * *', time_zone: 'America/Havana' }, 3, '2030-03-09T00:00:00Z')).toEqual([
      { fire_at: new Date('2030-03-09T05:00:00Z'), local_time: '2030-03-09T00:00:00-05:00' },
      { fire_at: new Date('2030-03-10T05:00:00Z'), local_time: '2030-03-10T01:00:00-04:00' },
      { fire_at: new Date('2030-03-11T04:00:00Z'), local_time: '2030-03-11T00:00:00-04:00' },
    ]);
  });

  test('tick fires a daily schedule through both clock changes of a year, once a day', async ({ db }) => {
    const s = await Scheduler.open(db, '2030-03-29T12:00:00Z');
    await s.put('nightly', { cron: '30 2 * * *', time_zone: 'Europe/Berlin', queue: 'q', task: 'job', missed: 'skip' });
    const expected = [
      '2030-03-30T01:30:00.000Z', // 02:30 CET
      '2030-03-31T01:00:00.000Z', // 02:30 skipped: 03:00 CEST, the end of the gap
      '2030-04-01T00:30:00.000Z', // 02:30 CEST
      '2030-10-26T00:30:00.000Z', // 02:30 CEST
      '2030-10-27T00:30:00.000Z', // 02:30 CEST, the first of two
      '2030-10-28T01:30:00.000Z', // 02:30 CET
    ];
    // Tick at each fire time, and an hour after each, where the repeated 02:30 would be.
    for (const fire of expected) {
      await s.setNow(fire);
      expect((await s.tick()).report).toMatchObject({ fired: 1, quarantined: 0, errors: 0 });
      await s.setNow(new Date(Date.parse(fire) + HOUR));
      expect((await s.tick()).report).toMatchObject({ fired: 0 });
      if (fire === '2030-04-01T00:30:00.000Z') {
        // Skip the summer: missed = skip drops the occurrences a long pause leaves behind.
        await s.setNow('2030-10-25T12:00:00Z');
        expect((await s.tick()).report).toMatchObject({ fired: 0, missed: 1 });
      }
    }
    expect(await s.fired('nightly')).toEqual(expected);
    // Each occurrence is keyed by schedule and fire time, and says so in its headers.
    const first = (await s.occurrences('nightly'))[0];
    expect(first).toMatchObject({
      idempotency_key: 'ripresa:schedule:nightly@2030-03-30T01:30:00.000000Z',
      fire_at: '2030-03-30T01:30:00.000000Z',
      state: 'ready',
    });
  });

  test('interval schedules fire every every_ms of elapsed time from their anchor, whatever the clocks do', async ({ db }) => {
    const s = await Scheduler.open(db);
    // The default anchor is local midnight on 2000-01-01: on the hour in New York (05:00Z), through
    // the repeated hour.
    const hourly = await s.preview({ every_ms: HOUR, time_zone: 'America/New_York' }, 4, '2030-11-03T04:30:00Z');
    expect(hourly.map((f) => f.local_time)).toEqual([
      '2030-11-03T01:00:00-04:00', '2030-11-03T01:00:00-05:00', '2030-11-03T02:00:00-05:00', '2030-11-03T03:00:00-05:00',
    ]);
    const rng = new Rng(20301103);
    for (let i = 0; i < 40; i += 1) {
      const every = rng.int(1, 10_000) * 1000 + rng.pick([0, 1, 499]);
      const anchor = Date.parse('2001-01-01T00:00:00Z') + rng.int(0, 40 * 365) * 86_400_000 + rng.int(0, 86_399_999);
      const after = Date.parse('2029-01-01T00:00:00Z') + rng.int(0, 1_000_000_000);
      const fires = await s.preview({ every_ms: every, anchor: new Date(anchor).toISOString(), time_zone: 'Europe/Rome' }, 5, new Date(after));
      const k = Math.floor((after - anchor) / every) + 1;
      expect(fires.map((f) => f.fire_at.getTime())).toEqual([0, 1, 2, 3, 4].map((j) => anchor + (k + j) * every));
    }
  });

  test('tick reports the next fire time as next_due_at, so idle workers wake for it', async ({ db }) => {
    const s = await Scheduler.open(db, '2030-01-01T00:00:00Z');
    expect((await s.tick()).next_due_at).toBeNull();
    await s.put('soon', { cron: '0 30 0 * * *', queue: 'q', task: 'job' });
    expect((await s.tick()).next_due_at).toEqual(new Date('2030-01-01T00:30:00Z'));
    await s.put('sooner', { every_ms: 60_000, queue: 'q', task: 'job' });
    expect((await s.tick()).next_due_at).toEqual(new Date('2030-01-01T00:01:00Z'));
    expect((await s.pause('sooner'))).toBe('paused');
    expect((await s.tick()).next_due_at).toEqual(new Date('2030-01-01T00:30:00Z'));
  });
});
