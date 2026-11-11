// A schedule is validated when it is written, against the value profile and the schedule's own
// rules, so tick never meets a definition it can't fire (design rule 2). Each refusal is SQLSTATE
// 22023 naming the field, and writes nothing.

import { expect, test } from '../../fixtures/index.ts';
import { nested } from '../engine/helpers.ts';
import { Scheduler, sqlError } from './helpers.ts';

const job = { queue: 'q', task: 'job' };

// [definition, the start of the error message]
const REFUSED: [Record<string, unknown>, string][] = [
  [{ ...job, cron: '* * * *' }, 'spec.cron: must have 5 fields'],
  [{ ...job, cron: '0 0 0 * * * *' }, 'spec.cron: must have 5 fields'],
  [{ ...job, cron: '' }, 'spec.cron: must be a cron expression of 1 to 255 bytes'],
  [{ ...job, cron: 7 }, 'spec.cron: must be a string'],
  [{ ...job, cron: '60 * * * *' }, "spec.cron: minute field: '60' must be from 0 to 59"],
  [{ ...job, cron: '0 24 * * *' }, "spec.cron: hour field: '24' must be from 0 to 23"],
  [{ ...job, cron: '0 0 0 * *' }, "spec.cron: day-of-month field: '0' must be from 1 to 31"],
  [{ ...job, cron: '0 0 * 13 *' }, "spec.cron: month field: '13' must be from 1 to 12"],
  [{ ...job, cron: '0 0 * * 8' }, "spec.cron: day-of-week field: '8' must be from 0 to 7"],
  [{ ...job, cron: '0 0 * * MON-FUN' }, "spec.cron: day-of-week field: 'FUN' must be from 0 to 7 or a name"],
  [{ ...job, cron: '*/0 * * * *' }, "spec.cron: minute field: the step in '*/0' must be from 1 to 60"],
  [{ ...job, cron: '*/61 * * * *' }, "spec.cron: minute field: the step in '*/61' must be from 1 to 60"],
  [{ ...job, cron: '5/15 * * * *' }, "spec.cron: minute field: '5/15' steps a single value"],
  [{ ...job, cron: '30-10 * * * *' }, "spec.cron: minute field: the range '30-10' runs backwards"],
  [{ ...job, cron: '0 0 L * *' }, "spec.cron: day-of-month field: 'L' must be from 1 to 31"],
  [{ ...job, cron: '0 0 ? * *' }, "spec.cron: day-of-month field: '?' is not *, a value, a range or a step"],
  [{ ...job, cron: '0 0 1,,2 * *' }, "spec.cron: day-of-month field: '' is not *, a value, a range or a step"],
  [{ ...job, cron: '@reboot' }, 'spec.cron: must have 5 fields'],
  [{ ...job, cron: '0 0 30 2 *' }, 'spec.cron: never fires: none of its months has any of its days'],
  [{ ...job, cron: '0 0 31 4,6,9,11 *' }, 'spec.cron: never fires'],
  [{ ...job, cron: '0 0 * * *', every_ms: 60_000 }, 'spec: set cron or every_ms, not both'],
  [{ ...job }, 'spec: set cron or every_ms'],
  [{ ...job, every_ms: 999 }, 'spec.every_ms: must be an integer from 1000 to 3153600000000'],
  [{ ...job, every_ms: 1500.5 }, 'spec.every_ms: must be an integer'],
  [{ ...job, every_ms: 60_000, anchor: '2030-01-01 00:00' }, 'spec.anchor: must be an ISO 8601 timestamp with a UTC offset or Z'],
  [{ ...job, cron: '0 0 * * *', anchor: '2030-01-01T00:00:00Z' }, 'spec.anchor: is only for every_ms schedules'],
  [{ ...job, cron: '0 0 * * *', time_zone: 'Mars/Olympus_Mons' }, "spec.time_zone: 'Mars/Olympus_Mons' is not a time zone"],
  [{ ...job, cron: '0 0 * * *', time_zone: 'CET' }, "spec.time_zone: 'CET' is not a time zone"],
  [{ ...job, cron: '0 0 * * *', time_zone: 'EST' }, "spec.time_zone: 'EST' is not a time zone"],
  [{ ...job, cron: '0 0 * * *', time_zone: '+02:00' }, "spec.time_zone: '+02:00' is not a time zone"],
  [{ ...job, cron: '0 0 * * *', time_zone: 'EST5EDT,M3.2.0,M11.1.0' }, 'spec.time_zone: '],
  [{ ...job, cron: '0 0 * * *', time_zone: 'localtime' }, "spec.time_zone: 'localtime' is not a time zone"],
  [{ ...job, cron: '0 0 * * *', time_zone: ['UTC'] }, 'spec.time_zone: must be a string'],
  [{ task: 'job', cron: '0 0 * * *' }, 'spec.queue: must be a string matching'],
  [{ queue: 'q', task: 'no spaces', cron: '0 0 * * *' }, 'spec.task: must match'],
  [{ ...job, cron: '0 0 * * *', payload: JSON.parse(nested(65)) }, 'spec.payload: must not nest deeper than 64 levels'],
  [{ ...job, cron: '0 0 * * *', payload: { n: 2 ** 60 } }, 'spec.payload: numbers must be within -9007199254740991..9007199254740991'],
  [{ ...job, cron: '0 0 * * *', options: { run_at: '2030-01-01T00:00:00Z' } }, 'spec.options.run_at: is not a known option'],
  [{ ...job, cron: '0 0 * * *', options: { idempotency_key: 'k' } }, 'spec.options.idempotency_key: is not a known option'],
  [{ ...job, cron: '0 0 * * *', options: { priority: 40_000 } }, 'spec.options.priority: must be an integer from -32768 to 32767'],
  [{ ...job, cron: '0 0 * * *', options: { max_attempts: 0 } }, 'spec.options.max_attempts: must be an integer from 1 to 1000'],
  [{ ...job, cron: '0 0 * * *', options: { retry: { kind: 'sometimes' } } }, 'spec.options.retry'],
  [{ ...job, cron: '0 0 * * *', options: { deadlines: { start_ms: -1 } } }, 'spec.options.deadlines.start_ms: must be an integer'],
  [{ ...job, cron: '0 0 * * *', options: { deadlines: { soon: 1 } } }, 'spec.options.deadlines.soon: is not a known option'],
  [{ ...job, cron: '0 0 * * *', options: { headers: { a: 1 } } }, 'spec.options.headers: must be a JSON object of string to string'],
  [{ ...job, cron: '0 0 * * *', options: { headers: { 'ripresa-fire-at': 'x' } } }, 'spec.options.headers: names starting with ripresa- are reserved'],
  [{ ...job, cron: '0 0 * * *', options: { headers: { 'ripresa-trace': 'x' } } }, 'spec.options.headers: names starting with ripresa- are reserved'],
  [{ ...job, cron: '0 0 * * *', options: { headers: { big: 'x'.repeat(16_300) } } }, 'spec.options.headers: must be at most 16384 bytes'],
  [{ ...job, cron: '0 0 * * *', missed: 'sometimes' }, 'spec.missed: must be one of skip, latest, catch_up'],
  [{ ...job, cron: '0 0 * * *', catch_up_max: 3 }, 'spec.catch_up_max: is only for missed = catch_up'],
  [{ ...job, cron: '0 0 * * *', missed: 'catch_up', catch_up_max: 0 }, 'spec.catch_up_max: must be an integer from 1 to 1000'],
  [{ ...job, cron: '0 0 * * *', missed: 'catch_up', catch_up_max: 1001 }, 'spec.catch_up_max: must be an integer from 1 to 1000'],
  [{ ...job, cron: '0 0 * * *', grace_ms: 999 }, 'spec.grace_ms: must be an integer from 1000'],
  [{ ...job, cron: '0 0 * * *', overlap: 'never' }, 'spec.overlap: must be one of allow, skip, queue_one'],
  [{ ...job, cron: '0 0 * * *', owner: 'not an owner' }, 'spec.owner: must match'],
  [{ ...job, cron: '0 0 * * *', colour: 'red' }, 'spec.colour: is not a known option'],
];

test.describe('schedule validation', () => {
  test('a definition outside the profile is refused, naming the field, and nothing is written', async ({ db }) => {
    const s = await Scheduler.open(db);
    const wrong: string[] = [];
    for (const [spec, message] of REFUSED) {
      const error = await sqlError(s.put('nightly', spec));
      if (error?.code !== '22023' || !error.message?.startsWith(message)) {
        wrong.push(`${JSON.stringify(spec).slice(0, 120)}: expected 22023 "${message}...", got ${error?.code} "${error?.message}"`);
      }
    }
    expect(wrong).toEqual([]);
    expect(await sqlError(s.put('no spaces', { ...job, cron: '0 0 * * *' }))).toMatchObject({ code: '22023', message: expect.stringMatching(/^name: must match/) });
    expect(await sqlError(s.e.query("select * from ripresa_v1.put_schedule('x', '[]')"))).toMatchObject({ code: '22023', message: 'spec: must be a JSON object' });
    const written = await s.e.one<{ schedules: string; queues: string; tasks: string }>(
      `select (select count(*) from ripresa.schedules) as schedules, (select count(*) from ripresa.queues) as queues,
              (select count(*) from ripresa.tasks) as tasks`,
    );
    expect(written).toEqual({ schedules: '0', queues: '0', tasks: '0' });
  });

  test('accepted definitions are stored normalized, with every default filled in', async ({ db }) => {
    const s = await Scheduler.open(db);
    await s.put('mixed', {
      cron: '  30   2 1,15 jan-MAR,Oct sun  ', time_zone: 'america/NEW_york', ...job,
      options: { priority: 5, retry: { kind: 'fixed', delay_ms: 1000 }, headers: { team: 'data' }, deadlines: { start_ms: 60_000 } },
      missed: 'catch_up', overlap: 'queue_one',
    });
    expect((await s.get('mixed')).spec).toEqual({
      cron: '30 2 1,15 jan-MAR,Oct sun', time_zone: 'America/New_York', queue: 'q', task: 'job', payload: null,
      options: { priority: 5, retry: { kind: 'fixed', delay_ms: 1000 }, headers: { team: 'data' }, deadlines: { start_ms: 60_000 } },
      missed: 'catch_up', catch_up_max: 10, grace_ms: 60_000, overlap: 'queue_one',
    });
    await s.put('interval', { every_ms: 90_000, time_zone: 'Asia/Kolkata', ...job, payload: { x: [1, 'two'] } });
    expect((await s.get('interval')).spec).toEqual({
      every_ms: 90_000, anchor: '1999-12-31T18:30:00.000000Z', time_zone: 'Asia/Kolkata', queue: 'q', task: 'job',
      payload: { x: [1, 'two'] }, options: {}, missed: 'latest', grace_ms: 60_000, overlap: 'allow',
    });
    // Each macro, and the extremes of every field.
    for (const cron of ['@yearly', '@annually', '@monthly', '@weekly', '@daily', '@midnight', '@HOURLY', '0-59 0-23 1-31 1-12 0-7', '59 59 23 31 12 7', '0 0 29 2 *']) {
      expect((await s.put('edge', { ...job, cron })).status).toMatch(/created|updated/);
    }
    // A preview needs no queue or task.
    expect(await s.preview({ cron: '@yearly', time_zone: 'Pacific/Kiritimati' }, 1, '2030-06-01T00:00:00Z')).toEqual([
      { fire_at: new Date('2030-12-31T10:00:00Z'), local_time: '2031-01-01T00:00:00+14:00' },
    ]);
    expect(await sqlError(s.preview({ cron: '@yearly' }, 0))).toMatchObject({ code: '22023', message: 'count: must be an integer from 1 to 1000' });
    expect(await sqlError(s.preview({ cron: '@yearly' }, 1001))).toMatchObject({ code: '22023' });
  });

  test('a number past the value profile\'s bound is refused at declaration, fractions included', async ({ db }) => {
    const s = await Scheduler.open(db);
    // JSON text, not JavaScript numbers: a double can't hold 9007199254740991.1.
    const spec = (n: string) => `{"every_ms": 1000, "queue": "q", "task": "job", "payload": {"n": ${n}}}`;
    for (const n of ['9007199254740991.1', '-9007199254740991.1', '9007199254740992', '1e16']) {
      const put = await sqlError(s.e.query('select * from ripresa_v1.put_schedule($1, $2::jsonb)', ['num', spec(n)]));
      expect([n, put?.code, put?.message]).toEqual([n, '22023', expect.stringMatching(/^spec\.payload: numbers must be within -9007199254740991\.\.9007199254740991/)]);
      const items = `[{"name": "num", ${spec(n).slice(1)}]`;
      const reconciled = await sqlError(s.e.query('select * from ripresa_v1.reconcile_schedules($1, $2::jsonb)', ['app', items]));
      expect([n, reconciled?.code, reconciled?.message]).toEqual([n, '22023', expect.stringMatching(/^schedules\[0\]\.payload: numbers must be within/)]);
    }
    expect(await s.list()).toEqual([]);
    // The bound itself is a number of the profile: declared, and fired with the payload intact.
    expect((await s.e.one<{ status: string }>('select * from ripresa_v1.put_schedule($1, $2::jsonb)', ['num', spec('9007199254740991')])).status).toBe('created');
    await s.advance(1000);
    expect((await s.tick()).report).toMatchObject({ fired: 1, quarantined: 0, errors: 0 });
    expect(await s.e.query<{ n: string }>("select payload ->> 'n' as n from ripresa.tasks")).toEqual([{ n: '9007199254740991' }]);
  });

  test('a preview keeps the microseconds of a fire time in its local time', async ({ db }) => {
    const s = await Scheduler.open(db);
    const spec = { every_ms: 60_000, anchor: '2030-01-01T00:00:00.123456Z', time_zone: 'Asia/Kolkata' };
    expect(await s.e.query('select ripresa.iso(fire_at) as fire_at, local_time from ripresa_v1.preview_schedule($1, 2, $2)', [JSON.stringify(spec), '2030-01-01T00:00:00Z'])).toEqual([
      { fire_at: '2030-01-01T00:00:00.123456Z', local_time: '2030-01-01T05:30:00.123456+05:30' },
      { fire_at: '2030-01-01T00:01:00.123456Z', local_time: '2030-01-01T05:31:00.123456+05:30' },
    ]);
  });

  test('a preview writes nothing: a time zone missing from the engine list is checked and used, not added; put_schedule adds it', async ({ db }) => {
    const s = await Scheduler.open(db);
    const listed = async () => (await s.e.one<{ n: number }>("select count(*)::int as n from ripresa.time_zones where name = 'Asia/Kolkata'")).n;
    // As if the time-zone data gained the name after the install.
    await s.e.query("delete from ripresa.time_zones where name = 'Asia/Kolkata'");
    expect(await listed()).toBe(0);
    const spec = { every_ms: 60_000, anchor: '2030-01-01T00:00:00Z', time_zone: 'asia/kolkata' };
    await s.e.query('begin');
    const rows = await s.e.query<{ local_time: string }>('select local_time from ripresa_v1.preview_schedule($1, 1, $2)', [
      JSON.stringify(spec),
      '2030-01-01T00:00:00Z',
    ]);
    const xid = await s.e.one<{ x: string | null }>('select pg_current_xact_id_if_assigned()::text as x');
    await s.e.query('commit');
    expect(rows.map((r) => r.local_time.endsWith('+05:30'))).toEqual([true]);
    expect(xid.x).toBeNull();
    expect(await listed()).toBe(0);
    // A stored definition adds it, spelled as the time-zone data spells it.
    await s.put('kolkata', { ...job, ...spec });
    expect(await listed()).toBe(1);
    expect(await s.e.one("select time_zone from ripresa.schedules where name = 'kolkata'")).toEqual({ time_zone: 'Asia/Kolkata' });
  });

  test('reconcile_schedules names the item at fault', async ({ db }) => {
    const s = await Scheduler.open(db);
    const ok = { name: 'a', ...job, cron: '0 0 * * *' };
    const cases: [unknown, string, string][] = [
      ['nope', 'reports', 'schedules: must be a JSON array'],
      [[ok, 'b'], 'reports', 'schedules[1]: must be a JSON object'],
      [[ok, { ...job, cron: '0 0 * * *' }], 'reports', 'schedules[1].name: must be a string matching'],
      [[ok, { ...ok }], 'reports', 'schedules[1].name: a is listed twice'],
      [[{ ...ok, owner: 'someone' }], 'reports', 'schedules[0].owner: is not a known option'],
      [[ok], 'not an owner', 'owner: must match'],
      [Array.from({ length: 1001 }, (_, i) => ({ ...ok, name: `s${i}` })), 'reports', 'schedules: must hold at most 1000 schedules'],
    ];
    for (const [items, owner, message] of cases) {
      const error = await sqlError(s.e.query('select * from ripresa_v1.reconcile_schedules($1, $2)', [owner, JSON.stringify(items)]));
      expect([message, error?.code, error?.message?.startsWith(message)]).toEqual([message, '22023', true]);
    }
    expect(await s.list()).toEqual([]);
  });
});
