// Virtual time: the ripresa.fake_now plumbing, proven with current_setting() until the engine's
// ripresa.now() is installed.

import { join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import {
  advanceFakeNow,
  clearFakeNow,
  fakeNowEnv,
  fakeNowUrl,
  readFakeNow,
  setFakeNow,
} from '../../support/clock.ts';
import { SCRIPTS_DIR } from '../../support/paths.ts';
import { rejection } from '../../support/wait.ts';

const PG_QUERY = join(SCRIPTS_DIR, 'pg-query.ts');
const SHOW_FAKE_NOW = "select current_setting('ripresa.fake_now', true) as v";

test("a session's fake clock can be set, moved, read and cleared", async ({ sessions }) => {
  const s = await sessions.open('s');
  expect(await readFakeNow(s)).toBeNull();

  expect(await setFakeNow(s, '2030-01-01T00:00:00Z')).toBe('2030-01-01T00:00:00.000Z');
  expect(await s.query(SHOW_FAKE_NOW)).toEqual([{ v: '2030-01-01T00:00:00.000Z' }]);
  expect(await advanceFakeNow(s, 90_000)).toBe('2030-01-01T00:01:30.000Z');
  expect(await advanceFakeNow(s, -1)).toBe('2030-01-01T00:01:29.999Z');

  // Any PostgreSQL timestamp syntax and session time zone; the stored value is always UTC.
  await s.query("set timezone = 'Asia/Ho_Chi_Minh'");
  expect(await setFakeNow(s, '2030-06-01 07:00:00+07')).toBe('2030-06-01T00:00:00.000Z');
  expect(await setFakeNow(s, new Date(Date.UTC(2030, 6, 1, 12, 30)))).toBe('2030-07-01T12:30:00.000Z');

  await clearFakeNow(s);
  expect(await readFakeNow(s)).toBeNull();

  // Moving an unset clock starts from the real time of the statement.
  const before = Date.now();
  const moved = Date.parse(await advanceFakeNow(s, 3_600_000));
  expect(moved - before).toBeGreaterThanOrEqual(3_600_000 - 1_000);
  expect(moved - before).toBeLessThan(3_600_000 + 60_000);
});

test('the clock fixture keeps every attached session on one virtual instant', async ({ clock, sessions }) => {
  expect(clock.now).toBeUndefined();
  const advanceUnset = await rejection(clock.advance(1));
  expect(advanceUnset.message).toContain('call clock.set() first');

  const a = await sessions.open('a');
  const b = await sessions.open('b');
  await clock.attach(a);
  await clock.set('2031-02-03T04:05:06.007Z');
  await clock.attach(b); // attaching after set applies the current instant
  for (const s of [a, b]) expect(await readFakeNow(s)).toBe('2031-02-03T04:05:06.007Z');

  await clock.advance(24 * 60 * 60 * 1000);
  expect(clock.now).toBe('2031-02-04T04:05:06.007Z');
  for (const s of [a, b]) expect(await readFakeNow(s)).toBe('2031-02-04T04:05:06.007Z');

  clock.detach(b);
  await clock.advance(-1_000); // a clock jump backwards
  expect(await readFakeNow(a)).toBe('2031-02-04T04:05:05.007Z');
  expect(await readFakeNow(b)).toBe('2031-02-04T04:05:06.007Z');

  const fresh = await clock.session();
  expect(await readFakeNow(fresh)).toBe('2031-02-04T04:05:05.007Z');
});

test('a process gets the virtual instant through PGOPTIONS or its connection URL', async ({ clock, db, procs }) => {
  await clock.set('2032-12-31T23:59:59.999Z');
  const viaEnv = await procs.node('via-env', PG_QUERY, [SHOW_FAKE_NOW], { env: { DATABASE_URL: db.url, ...clock.env() } });
  const viaUrl = await procs.node('via-url', PG_QUERY, [SHOW_FAKE_NOW], { env: { DATABASE_URL: clock.url() } });
  for (const proc of [viaEnv, viaUrl]) {
    expect(await proc.waitForExit()).toEqual({ code: 0, signal: null });
    expect(JSON.parse(proc.output('out'))).toEqual([{ v: '2032-12-31T23:59:59.999Z' }]);
  }

  // Existing options are kept.
  expect(fakeNowEnv('2030-01-01T00:00:00Z', '-c statement_timeout=5s')).toEqual({
    PGOPTIONS: '-c statement_timeout=5s -c ripresa.fake_now=2030-01-01T00:00:00.000Z',
  });
  const both = fakeNowUrl(`${db.url}?options=${encodeURIComponent('-c statement_timeout=5s')}`, '2030-01-01T00:00:00Z');
  const withBoth = await procs.node('both', PG_QUERY, [`${SHOW_FAKE_NOW}, current_setting('statement_timeout') as timeout`], {
    env: { DATABASE_URL: both },
  });
  expect(await withBoth.waitForExit()).toEqual({ code: 0, signal: null });
  expect(JSON.parse(withBoth.output('out'))).toEqual([{ v: '2030-01-01T00:00:00.000Z', timeout: '5s' }]);
});

test('the database default reaches sessions opened later, and open ones keep their value', async ({ clock, sessions }) => {
  const early = await sessions.open('early');
  await clock.set('2033-01-01T00:00:00Z');
  await clock.followDatabase();
  const late = await sessions.open('late');
  expect(await readFakeNow(late)).toBe('2033-01-01T00:00:00.000Z');
  expect(await readFakeNow(early)).toBeNull();

  await clock.advance(60_000);
  expect(await readFakeNow(await sessions.open('later'))).toBe('2033-01-01T00:01:00.000Z');
  expect(await readFakeNow(late)).toBe('2033-01-01T00:00:00.000Z');
});

test('ripresa.now() follows the fake clock', async ({ sessions }) => {
  const s = await sessions.open('s');
  const [{ installed }] = (await s.query<{ installed: boolean }>(
    "select to_regprocedure('ripresa.now()') is not null as installed",
  )) as [{ installed: boolean }];
  test.skip(!installed, 'ripresa.now() is not installed: the engine is not on this branch yet');
  await setFakeNow(s, '2034-05-06T07:08:09.010Z');
  const [{ now }] = (await s.query<{ now: Date }>('select ripresa.now() as now')) as [{ now: Date }];
  expect(now.toISOString()).toBe('2034-05-06T07:08:09.010Z');
  await clearFakeNow(s);
  const [{ real }] = (await s.query<{ real: boolean }>('select ripresa.now() = statement_timestamp() as real')) as [{ real: boolean }];
  expect(real).toBe(true);
});
