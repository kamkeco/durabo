// Fire times: Ripresa computes them in SQL with PostgreSQL's time-zone database. These tests compare
// every fire time in 24 time zones with croner, an independent cron implementation on Node's
// time-zone data, reconciled with Ripresa's daylight-saving rules (oracle.ts explains how): over
// 2024–2025 by default, and over ten years (2016–2025) with RIPRESA_E2E_HEAVY=1, which takes a few
// minutes. Random expressions are seeded: RIPRESA_E2E_SEED replays them.

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { resolveSeed, Rng, SEED_ENV } from '../../support/random.ts';
import { DAY, HOUR, MINUTE } from './helpers.ts';
import { cronerFires, isFixedTime, localTime, offsetMs, reconcile, type Transition, transitions } from './oracle.ts';

const START = Date.parse('2016-01-01T00:00:00Z');
const END = Date.parse('2026-01-01T00:00:00Z');
const HEAVY = process.env.RIPRESA_E2E_HEAVY === '1';

/** A stretch of time to compare: [from, to). */
interface Range {
  from: number;
  to: number;
}
const DECADE: Range = { from: START, to: END };
const RECENT: Range = { from: Date.parse('2024-01-01T00:00:00Z'), to: END };

// Northern and southern daylight saving at 01:00, 02:00 and 03:00, at midnight (Havana, Santiago,
// Asuncion, Sao Paulo until 2019, Tehran until 2022, Cairo), 30-minute (Lord Howe) and 2-hour
// (Troll) shifts, quarter-hour offsets, Ramadan suspensions (Casablanca), zones that dropped
// daylight saving (Sao Paulo, Mexico City, Tehran, Apia) or moved their offset (Volgograd, Almaty),
// and zones without any (Phoenix, Kolkata).
const ZONES = [
  'America/New_York', 'America/Los_Angeles', 'America/Phoenix', 'America/Havana',
  'America/Sao_Paulo', 'America/Santiago', 'America/Asuncion', 'America/St_Johns',
  'America/Mexico_City', 'Europe/London', 'Europe/Berlin', 'Europe/Dublin', 'Europe/Volgograd',
  'Asia/Tehran', 'Asia/Jerusalem', 'Asia/Almaty', 'Asia/Kolkata', 'Asia/Kathmandu',
  'Australia/Sydney', 'Australia/Lord_Howe', 'Pacific/Chatham', 'Africa/Cairo', 'Antarctica/Troll',
  'Africa/Casablanca',
];

// A fixed-time expression every zone runs over the whole decade, at the hour most zones change at.
// The second test covers the hours the other zones change at, around each change.
const FIXED = ['30 2 * * *'];

// Each zone's clock changes over the decade, from Node's data, shared by both tests.
const zoneChanges = new Map<string, Transition[]>();
function changesOf(zone: string): Transition[] {
  let found = zoneChanges.get(zone);
  if (found === undefined) {
    found = transitions(zone, START - 2 * DAY, END + 2 * DAY);
    zoneChanges.set(zone, found);
  }
  return found;
}

const iso = (t: number) => new Date(t).toISOString();

/** Ripresa's fire times of `expr` in `zone`, after `from` and before `to`: preview_schedule, in pages. */
async function sqlFires(db: TestDb, expr: string, zone: string, from: number, to: number): Promise<number[]> {
  const spec = JSON.stringify({ cron: expr, time_zone: zone });
  const fires: number[] = [];
  let after = iso(from);
  for (;;) {
    const rows = await db.query<{ fire_at: Date }>('select fire_at from ripresa_v1.preview_schedule($1, 1000, $2)', [spec, after]);
    for (const row of rows) {
      if (row.fire_at.getTime() >= to) return fires;
      fires.push(row.fire_at.getTime());
    }
    const last = rows[rows.length - 1];
    if (rows.length < 1000 || last === undefined) return fires;
    after = last.fire_at.toISOString();
  }
}

/** Where two fire-time lists first differ, with the neighbouring fire times; null when they agree. */
function difference(zone: string, expr: string, ours: number[], theirs: number[]): string | null {
  const n = Math.max(ours.length, theirs.length);
  for (let i = 0; i < n; i += 1) {
    if (ours[i] === theirs[i]) continue;
    const show = (list: number[]) =>
      list.slice(Math.max(0, i - 2), i + 3).map((t) => `${iso(t)} (${localTime(zone, t)})`).join(', ') || 'none';
    return `${zone} "${expr}": fire #${i} differs (${ours.length} vs ${theirs.length} fires)\n    ripresa: ${show(ours)}\n    croner:  ${show(theirs)}`;
  }
  return null;
}

/**
 * Both time-zone databases must describe the zone the same way, or a difference would be the data,
 * not the algorithm: the offset every 12 hours, and at each transition and the second before it.
 */
async function sameZoneData(db: TestDb, zone: string, zoneTransitions: Transition[], range: Range): Promise<string | null> {
  const probes = zoneTransitions.flatMap((t) => [t.at - 1000, t.at]);
  for (let t = range.from - DAY; t <= range.to + DAY; t += 12 * HOUR) probes.push(t);
  const rows = await db.query<{ at: Date; offset: number }>(
    `select p.at, (extract(epoch from (p.at at time zone $1) - (p.at at time zone 'UTC')) * 1000)::float8 as offset
       from unnest($2::timestamptz[]) as p (at)`,
    [zone, probes.map(iso)],
  );
  for (const row of rows) {
    const node = offsetMs(zone, row.at.getTime());
    if (node !== row.offset) {
      return `${zone} at ${row.at.toISOString()}: PostgreSQL's offset is ${row.offset} ms, Node's ${node} ms`;
    }
  }
  return null;
}

/** A random cron field of values from `min` to `max`; `count` is how many values it allows. */
function randomTimeField(rng: Rng, min: number, max: number, near: number[]): { text: string; count: number } {
  const value = () => (near.length > 0 && rng.bool(0.6) ? rng.pick(near) : rng.int(min, max));
  const kind = rng.weighted([['one', 6], ['two', 3], ['step', 1]] as const);
  if (kind === 'one') return { text: String(value()), count: 1 };
  if (kind === 'two') {
    const a = value();
    const b = value();
    return a === b ? { text: String(a), count: 1 } : { text: `${Math.min(a, b)},${Math.max(a, b)}`, count: 2 };
  }
  const lo = rng.int(min, max - 1);
  const step = rng.int(Math.ceil((max - lo) / 2), max - lo);
  return { text: `${lo}-${max}/${step}`, count: Math.floor((max - lo) / step) + 1 };
}

const MONTHS = ['jan', 'feb', 'mar', 'apr', 'may', 'jun', 'jul', 'aug', 'sep', 'oct', 'nov', 'dec'];
const DAYS = ['sun', 'mon', 'tue', 'wed', 'thu', 'fri', 'sat'];

/**
 * A random expression with lists, ranges, steps, names and the day-of-month/day-of-week rule, at
 * most two fire times a day, its hours drawn mostly from those zones change at.
 */
function randomCron(rng: Rng): string {
  for (;;) {
    const seconds = rng.bool(0.3) ? randomTimeField(rng, 0, 59, [0, 30, 59]) : null;
    const minute = randomTimeField(rng, 0, 59, [0, 15, 30, 45, 59]);
    const hour = randomTimeField(rng, 0, 23, [0, 1, 2, 3, 23]);
    if ((seconds?.count ?? 1) * minute.count * hour.count > 2) continue;
    const dom = rng.weighted([
      ['*', 6], [String(rng.int(1, 31)), 1], [`${rng.int(1, 10)}-${rng.int(11, 31)}`, 1], [`*/${rng.int(2, 10)}`, 1],
      [`1,15,${rng.int(28, 31)}`, 1],
    ] as const);
    const month = rng.weighted([
      ['*', 6], [`${rng.pick(MONTHS.slice(0, 6))},${rng.pick(MONTHS.slice(6))}`, 2], ['MAR-NOV', 1], [`${rng.int(1, 4)}-12/3`, 1],
    ] as const);
    const dow = rng.weighted([
      ['*', 6], ['MON-FRI', 1], [rng.pick(['0', '7', 'sun', 'SAT', '5']), 1], [`${rng.pick(DAYS)},${rng.pick(DAYS)}`, 1], ['*/2', 1],
    ] as const);
    return [seconds?.text, minute.text, hour.text, dom, month, dow].filter((part) => part !== undefined).join(' ');
  }
}

/**
 * Compares every fire time in `range`, in every zone, of `fixed` and of `randoms` random expressions
 * a zone. Returns the failures and how many fire times agreed.
 */
async function compareRange(db: TestDb, range: Range, fixed: string[], randoms: number): Promise<{ failures: string[]; compared: number }> {
  const { seed } = resolveSeed();
  const rng = new Rng(seed);
  console.log(`fire-time property test: seed ${seed}; replay with ${SEED_ENV}=${seed}`);
  const failures: string[] = [];
  let compared = 0;
  for (const zone of ZONES) {
    const zoneTransitions = changesOf(zone);
    const dataProblem = await sameZoneData(db, zone, zoneTransitions, range);
    if (dataProblem !== null) throw new Error(`the time-zone databases disagree, so the comparison would test the data: ${dataProblem}`);
    const zoneRng = rng.fork(zone);
    const exprs = [...fixed, ...Array.from({ length: randoms }, () => randomCron(zoneRng))];
    // PostgreSQL works on its fire times while croner works on its own.
    const ours = Promise.all(exprs.map((expr) => sqlFires(db, expr, zone, range.from, range.to)));
    const theirs = exprs.map((expr) => {
      const raw = cronerFires(expr, zone, range.from, range.to);
      const expected = reconcile(expr, raw, zoneTransitions, range.from, range.to);
      if (isFixedTime(expr)) {
        const changed = difference(zone, expr, expected, raw);
        if (changed !== null) failures.push(`croner's fixed-time rules no longer match Ripresa's: ${changed}`);
      }
      return expected;
    });
    (await ours).forEach((fires, i) => {
      const problem = difference(zone, exprs[i] as string, fires, theirs[i] as number[]);
      if (problem !== null) failures.push(`${problem}\n    (seed ${seed})`);
      compared += fires.length;
    });
  }
  return { failures, compared };
}

/**
 * Compares, around every clock change in `range` of every zone, minute and second expressions and
 * fixed-time ones at the local times the change skips or repeats. Returns the failures and the
 * number of windows.
 */
async function compareChanges(db: TestDb, range: Range): Promise<{ failures: string[]; windows: number }> {
  const failures: string[] = [];
  let windows = 0;
  for (const zone of ZONES) {
    const zoneTransitions = changesOf(zone);
    // Each window with an expression and room for every fire time in it.
    const cases: { expr: string; from: number; to: number; count: number }[] = [];
    for (const t of zoneTransitions.filter((x) => x.at > range.from && x.at < range.to)) {
      // The first local time the change skips or repeats, and one in the middle of them.
      const lo = t.at + Math.min(t.before, t.after);
      const mid = lo + Math.abs(t.after - t.before) / 2;
      const at = (wall: number) => new Date(wall).toISOString();
      const fixed = (wall: number) => `${at(wall).slice(17, 19)} ${Number(at(wall).slice(14, 16))} ${Number(at(wall).slice(11, 13))} * * *`;
      cases.push(
        { expr: '*/5 * * * *', from: t.at - 2 * HOUR, to: t.at + 2 * HOUR, count: 60 },
        { expr: '*/30 * * * * *', from: t.at - 20 * MINUTE, to: t.at + 20 * MINUTE, count: 100 },
        { expr: '0 10,40 * * * *', from: t.at - 3 * HOUR, to: t.at + 3 * HOUR, count: 20 },
        { expr: fixed(lo), from: t.at - DAY, to: t.at + DAY, count: 5 },
        { expr: fixed(mid), from: t.at - DAY, to: t.at + DAY, count: 5 },
      );
    }
    if (cases.length === 0) continue;
    const query = db.query<{ i: number; fire_at: Date }>(
      `select w.i::int as i, p.fire_at
         from unnest($1::jsonb[], $2::timestamptz[], $3::int[]) with ordinality as w (spec, after, n, i)
         cross join lateral ripresa_v1.preview_schedule(w.spec, w.n, w.after) as p
        order by w.i, p.fire_at`,
      [cases.map((c) => JSON.stringify({ cron: c.expr, time_zone: zone })), cases.map((c) => iso(c.from)), cases.map((c) => c.count)],
    );
    const theirs = cases.map((c) => reconcile(c.expr, cronerFires(c.expr, zone, c.from, c.to), zoneTransitions, c.from, c.to));
    const ours = cases.map((): number[] => []);
    for (const row of await query) ours[row.i - 1]?.push(row.fire_at.getTime());
    cases.forEach((c, index) => {
      const fires = (ours[index] as number[]).filter((t) => t < c.to);
      const expected = theirs[index] as number[];
      if (fires.length === c.count && expected.length >= c.count) failures.push(`${zone} "${c.expr}": window too small`);
      const problem = difference(zone, `${c.expr}" from ${iso(c.from)} "`, fires, expected);
      if (problem !== null) failures.push(problem);
    });
    windows += cases.length;
  }
  return { failures, windows };
}

const heavy = HEAVY ? false : 'heavy: set RIPRESA_E2E_HEAVY=1 to run it';

test.describe('fire times', () => {
  test('agree with croner on every fire time of 2024 and 2025 in 24 time zones', { timeout: 120_000 }, async ({ db }) => {
    const { failures, compared } = await compareRange(db, RECENT, ['30 2 * * *'], 1);
    expect(failures).toEqual([]);
    expect(compared).toBeGreaterThan(24 * 730);
  });

  test('agree with croner around every clock change of 2024 and 2025, minute by minute', { timeout: 120_000 }, async ({ db }) => {
    const { failures, windows } = await compareChanges(db, RECENT);
    expect(failures).toEqual([]);
    expect(windows).toBeGreaterThan(300);
  });

  test('agree with croner on every fire time over ten years in 24 time zones', { timeout: 300_000, skip: heavy }, async ({ db }) => {
    const { failures, compared } = await compareRange(db, DECADE, ['30 2 * * *', '30 1 * * *'], 2);
    expect(failures).toEqual([]);
    expect(compared).toBeGreaterThan(2 * 24 * 3650);
  });

  test('agree with croner around every clock change of the decade, minute by minute', { timeout: 300_000, skip: heavy }, async ({ db }) => {
    const { failures, windows } = await compareChanges(db, DECADE);
    expect(failures).toEqual([]);
    expect(windows).toBeGreaterThan(1500);
  });
});
