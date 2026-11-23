// The reference for cron fire times: croner (https://github.com/Hexagon/croner, 11.0.0), an

// The zones the fire-time comparisons cover: northern and southern daylight saving at 01:00, 02:00
// and 03:00, at midnight (Havana, Santiago, Asuncion, Sao Paulo until 2019, Tehran until 2022,
// Cairo), 30-minute (Lord Howe) and 2-hour (Troll) shifts, quarter-hour offsets, Ramadan
// suspensions (Casablanca), zones that dropped daylight saving (Sao Paulo, Mexico City, Tehran,
// Apia) or moved their offset (Volgograd, Almaty), and zones without any (Phoenix, Kolkata).
export const ZONES = [
  'America/New_York', 'America/Los_Angeles', 'America/Phoenix', 'America/Havana',
  'America/Sao_Paulo', 'America/Santiago', 'America/Asuncion', 'America/St_Johns',
  'America/Mexico_City', 'Europe/London', 'Europe/Berlin', 'Europe/Dublin', 'Europe/Volgograd',
  'Asia/Tehran', 'Asia/Jerusalem', 'Asia/Almaty', 'Asia/Kolkata', 'Asia/Kathmandu',
  'Australia/Sydney', 'Australia/Lord_Howe', 'Pacific/Chatham', 'Africa/Cairo', 'Antarctica/Troll',
  'Africa/Casablanca',
];

// independent implementation on Node's own time-zone data (ICU), reconciled with Ripresa's rules
// for daylight saving.
//
// Ripresa: every matching local time fires once, at the first instant whose local time is that
// time or later. A time the clocks skip fires at the end of the gap; a repeated one at its first
// occurrence. croner follows Vixie cron instead (its README, "DST handling"):
// - "fixed-time" expressions, a single value in each of seconds, minutes and hours, behave as
//   Ripresa's: a skipped time runs at the first valid time after the gap, a repeated one once, at
//   the first occurrence;
// - "interval" expressions, with a wildcard, step, range or list in seconds, minutes or hours,
//   skip times in a gap and run repeated times on both occurrences.
// `reconcile` turns croner's answer into Ripresa's: it drops fires in the second pass through a
// repeated stretch, and adds the end of every gap that a matching local time falls in. For
// fixed-time expressions it must change nothing, which the tests check too.

import { Cron } from 'croner';

/** A change of a zone's UTC offset: at `at` (ms since the epoch) from `before` to `after` (ms). */
export interface Transition {
  at: number;
  before: number;
  after: number;
}

const formats = new Map<string, Intl.DateTimeFormat>();

/** A zone's UTC offset at an instant, in ms, from Node's time-zone data. */
export function offsetMs(zone: string, at: number): number {
  let format = formats.get(zone);
  if (format === undefined) {
    format = new Intl.DateTimeFormat('en-US', { timeZone: zone, timeZoneName: 'longOffset' });
    formats.set(zone, format);
  }
  const name = format.formatToParts(at).find((part) => part.type === 'timeZoneName')?.value ?? '';
  const match = /^GMT(?:([+-])(\d{2}):(\d{2})(?::(\d{2}))?)?$/.exec(name);
  if (match === null) throw new Error(`unexpected offset ${JSON.stringify(name)} for ${zone}`);
  if (match[1] === undefined) return 0;
  const ms = ((Number(match[2]) * 60 + Number(match[3])) * 60 + Number(match[4] ?? 0)) * 1000;
  return match[1] === '-' ? -ms : ms;
}

/** Every offset change of a zone in [from, to): steps of 6 hours, then bisection to the second. */
export function transitions(zone: string, from: number, to: number): Transition[] {
  const found: Transition[] = [];
  const step = 6 * 3600_000;
  let at = from;
  let offset = offsetMs(zone, at);
  while (at < to) {
    const next = Math.min(at + step, to);
    const nextOffset = offsetMs(zone, next);
    if (nextOffset !== offset) {
      let lo = at;
      let hi = next;
      while (hi - lo > 1000) {
        const mid = lo + Math.floor((hi - lo) / 2000) * 1000;
        if (offsetMs(zone, mid) === offset) lo = mid;
        else hi = mid;
      }
      found.push({ at: hi, before: offset, after: offsetMs(zone, hi) });
    }
    at = next;
    offset = nextOffset;
  }
  return found;
}

/** The local year and month (0–11) of an instant. */
function localMonth(zone: string, at: number): [number, number] {
  const wall = new Date(at + offsetMs(zone, at));
  return [wall.getUTCFullYear(), wall.getUTCMonth()];
}

/** The instant a local month starts (no zone in this test changes its offset at that moment). */
function monthStart(zone: string, year: number, month: number): number {
  const wall = Date.UTC(year, month, 1);
  return wall - offsetMs(zone, wall - offsetMs(zone, wall));
}

/**
 * croner's next fire time after `cursor`, working around a croner 11.0.0 bug unrelated to daylight
 * saving: looking for a day of month February doesn't have, it overflows into March and skips the
 * days before the overflow. From 2017-02-01T12:00Z it answers 2017-03-30T12:00Z for
 * '0 12 1,30 * *', missing 2017-03-01. Searching again from the start of each month it crossed
 * finds what it skipped.
 */
function cronerNext(job: Cron, zone: string, cursor: number): number | null {
  const next = job.nextRun(new Date(cursor))?.getTime() ?? null;
  if (next === null) return null;
  let [year, month] = localMonth(zone, cursor);
  const [lastYear, lastMonth] = localMonth(zone, next);
  let best = next;
  while (year < lastYear || (year === lastYear && month < lastMonth)) {
    month += 1;
    if (month === 12) [year, month] = [year + 1, 0];
    const start = monthStart(zone, year, month);
    if (start > cursor && start < best) {
      const again = job.nextRun(new Date(start - 1))?.getTime();
      if (again !== undefined && again > cursor && again < best) best = again;
    }
  }
  return best;
}

/** croner's fire times of `expr` in `zone`, after `from` and before `to`. */
export function cronerFires(expr: string, zone: string, from: number, to: number): number[] {
  const job = new Cron(expr, { timezone: zone, paused: true });
  const fires: number[] = [];
  let cursor = from;
  for (;;) {
    const next = cronerNext(job, zone, cursor);
    if (next === null || next >= to) return fires;
    if (next <= cursor) throw new Error(`croner went backwards for ${expr} in ${zone} at ${new Date(cursor).toISOString()}`);
    fires.push(next);
    cursor = next;
  }
}

/** Whether `expr` matches a wall-clock time in [from, to), wall-clock times written as UTC instants. */
function matchesWallClock(expr: string, from: number, to: number): boolean {
  const next = new Cron(expr, { timezone: 'Etc/UTC', paused: true }).nextRun(new Date(from - 1));
  return next !== null && next.getTime() < to;
}

/** croner's fire times (`fires`, between `from` and `to`) under Ripresa's daylight-saving rules. */
export function reconcile(expr: string, fires: number[], zoneTransitions: Transition[], from: number, to: number): number[] {
  const out = new Set(fires);
  for (const t of zoneTransitions) {
    if (t.after < t.before) {
      // The clocks went back: local times from t.at + t.after to t.at + t.before repeat, and their
      // second pass, [t.at, t.at + (t.before - t.after)), never fires.
      for (const fire of fires) if (fire >= t.at && fire < t.at + (t.before - t.after)) out.delete(fire);
    } else if (t.at > from && t.at < to && matchesWallClock(expr, t.at + t.before, t.at + t.after)) {
      // The clocks went forward over a matching local time: it fires at the end of the gap.
      out.add(t.at);
    }
  }
  return [...out].sort((a, b) => a - b);
}

/** Whether croner treats `expr` as fixed-time: one value in each of seconds, minutes and hours. */
export function isFixedTime(expr: string): boolean {
  const fields = expr.trim().split(/\s+/);
  const timeFields = fields.length === 6 ? fields.slice(0, 3) : ['0', ...fields.slice(0, 2)];
  return timeFields.every((field) => /^\d+$/.test(field));
}

/** A local wall-clock time with its offset, for messages. */
export function localTime(zone: string, at: number): string {
  const offset = offsetMs(zone, at);
  const sign = offset < 0 ? '-' : '+';
  const abs = Math.abs(offset) / 60_000;
  const hhmm = `${String(Math.floor(abs / 60)).padStart(2, '0')}:${String(abs % 60).padStart(2, '0')}`;
  return `${new Date(at + offset).toISOString().slice(0, 19)}${sign}${hhmm}`;
}
