// Random cron expressions for the fire-time tests, and an independent classification of them,
// without Ripresa or croner: an expression fires; never fires (no month of it has one of its days,
// which the engine refuses); or is ambiguous (a day field using '*' in more than a lone '*' while
// the other day field is restricted: cron implementations read it differently, and the engine
// refuses it). Only expressions that fire are compared with croner; the others must be refused.

import type { Rng } from '../../support/random.ts';

export const MONTHS = ['jan', 'feb', 'mar', 'apr', 'may', 'jun', 'jul', 'aug', 'sep', 'oct', 'nov', 'dec'];
export const DAYS = ['sun', 'mon', 'tue', 'wed', 'thu', 'fri', 'sat'];
const MONTH_DAYS = [31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];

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

/**
 * One random expression, as drawn: lists, ranges, steps, names and the day-of-month/day-of-week
 * rule, at most two fire times a day, its hours drawn mostly from those zones change at. It may
 * never fire, or be ambiguous: see `classify`.
 */
export function drawCron(rng: Rng): string {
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
 * Random day fields (`0 0 <day of month> <month> <day of week>`), drawn so that expressions that
 * never fire and ambiguous ones are common: the 29th to the 31st, the short months, and day fields
 * using '*' beyond a lone '*'.
 */
export function drawDays(rng: Rng): string {
  const dom = rng.weighted([
    ['*', 1], [rng.pick(['29', '30', '31']), 4], ['30-31', 2], ['30,31', 1], [`*/${rng.int(2, 31)}`, 2],
    [String(rng.int(1, 28)), 1], ['*,31', 1], [`31,*/${rng.int(1, 5)}`, 1],
  ] as const);
  const month = rng.weighted([
    ['*', 1], ['feb', 2], ['FEB', 1], [rng.pick(['apr', 'jun', 'sep', 'nov']), 2], [`feb,${rng.pick(['apr', 'jun', 'sep', 'nov'])}`, 2],
    [`2-11/${rng.pick([2, 3, 9])}`, 1], ['jan', 1],
  ] as const);
  const dow = rng.weighted([['*', 6], ['mon', 2], ['*/2', 1], ['*/1', 1], ['1,*/3', 1], ['MON-FRI', 1]] as const);
  return `0 0 ${dom} ${month} ${dow}`;
}

/** The values a field allows: a list of '*', values or names, ranges, and steps of either. */
function values(field: string, min: number, max: number, names: string[] = []): number[] {
  const value = (t: string) => (/^\d+$/.test(t) ? Number(t) : names.indexOf(t.toLowerCase()) + min);
  const out = new Set<number>();
  for (const item of field.split(',')) {
    const [range = '', stepText] = item.split('/');
    const step = stepText === undefined ? 1 : Number(stepText);
    const [lo, hi] = range === '*' ? [min, max] : range.includes('-') ? range.split('-').map(value) : [value(range), value(range)];
    for (let v = lo ?? min; v <= (hi ?? max); v += step) out.add(v);
  }
  return [...out];
}

export type CronClass = 'fires' | 'never' | 'ambiguous';

/** What an expression `drawCron` makes is, by the contract's day rule. */
export function classify(expr: string): CronClass {
  const [dom = '*', month = '*', dow = '*'] = expr.split(' ').slice(-3);
  if (dom !== '*' && dow !== '*' && (dom.includes('*') || dow.includes('*'))) return 'ambiguous';
  // A restricted day of week: some day of every month matches. Otherwise the day of month decides.
  if (dow !== '*' || dom === '*') return 'fires';
  const days = values(dom, 1, 31);
  const months = values(month, 1, 12, MONTHS);
  return months.some((m) => days.some((d) => d <= (MONTH_DAYS[m - 1] ?? 0))) ? 'fires' : 'never';
}

/** A random expression that fires and means the same in every cron implementation. */
export function randomCron(rng: Rng): string {
  for (;;) {
    const expr = drawCron(rng);
    if (classify(expr) === 'fires') return expr;
  }
}
