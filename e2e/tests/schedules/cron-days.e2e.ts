// The day-of-month and day-of-week rule. A field is unrestricted only when it is exactly '*'; when
// both are restricted, a day matching either fires. A day field using '*' in more than a lone '*'
// while the other is restricted reads differently across cron implementations (Vixie cron and
// cronie: days matching both; Ripresa: either), so it is refused, with both readings and how to
// write each. Literal vectors, which croner (the comparisons' oracle) agrees with, and a seeded
// property: every drawn expression is accepted exactly when, classified independently, it fires and
// is unambiguous.

import { expect, test } from '../../fixtures/index.ts';
import { resolveSeed, Rng, SEED_ENV } from '../../support/random.ts';
import { classify, drawCron, drawDays } from './cron-gen.ts';
import { Scheduler, sqlError } from './helpers.ts';
import { cronerFires } from './oracle.ts';

const AFTER = '2029-12-31T12:00:00.000Z'; // 2030-01-01 is a Tuesday
const days = (...list: string[]) => list.map((d) => `2030-${d}T00:00:00.000Z`);

// [expression, its first fire times after AFTER, in UTC]
const VECTORS: [string, string[]][] = [
  ['0 0 1,15 * mon', days('01-01', '01-07', '01-14', '01-15', '01-21', '01-28', '02-01')],
  ['0 0 1-31/2 * mon', days('01-01', '01-03', '01-05', '01-07', '01-09', '01-11', '01-13', '01-14')],
  ['0 0 */2 * *', days('01-01', '01-03', '01-05', '01-07')],
  ['0 0 * * */2', days('01-01', '01-03', '01-05', '01-06', '01-08')],
  ['0 0 31 * *', days('01-31', '03-31', '05-31', '07-31')],
  ['0 0 29 feb *', ['2032-02-29T00:00:00.000Z', '2036-02-29T00:00:00.000Z']],
];

const either = 'reads differently across cron implementations: days matching either field (Ripresa), or days matching both (Vixie cron, cronie)';
// [expression, the end of the message after "spec.cron: "]
const AMBIGUOUS: [string, string][] = [
  ['0 0 */2 * mon', `day-of-month '*/2' with day-of-week 'mon' ${either}. For either, write the day-of-month as '1-31/2'; for both, no single expression does it: write the day-of-month as '*', and skip the other days in the task`],
  ['0 0 1 * */1', `day-of-week '*/1' with day-of-month '1' ${either}. For either, write the day-of-week as '0-6/1'; for both, write the day-of-week as '*'`],
  ['0 0 *,5 * mon', `day-of-month '*,5' with day-of-week 'mon' ${either}. For either, write the day-of-month as '1-31,5'; for both, write the day-of-month as '*'`],
  ['0 0 5,* * mon', `day-of-month '5,*' with day-of-week 'mon' ${either}. For either, write the day-of-month as '5,1-31'; for both, write the day-of-month as '*'`],
  ['0 0 1 * 1,*/3', `day-of-week '1,*/3' with day-of-month '1' ${either}. For either, write the day-of-week as '1,0-6/3'; for both, no single expression does it: write the day-of-week as '*', and skip the other days in the task`],
  ['0 0 */2 * */3', `day-of-month '*/2' with day-of-week '*/3' ${either}.`],
];

test.describe('the day-of-month and day-of-week rule', () => {
  test('literal vectors, which croner agrees with', async ({ db }) => {
    const s = await Scheduler.open(db);
    for (const [cron, expected] of VECTORS) {
      const ours = (await s.preview({ cron }, expected.length, AFTER)).map((f) => f.fire_at.toISOString());
      const until = Date.parse(expected[expected.length - 1] ?? AFTER) + 1;
      const croner = cronerFires(cron, 'Etc/UTC', Date.parse(AFTER), until).map((t) => new Date(t).toISOString());
      expect([cron, ours, croner]).toEqual([cron, expected, expected]);
    }
  });

  test('a day field using * beyond a lone * beside a restricted one is refused, with both readings', async ({ db }) => {
    const s = await Scheduler.open(db);
    for (const [cron, message] of AMBIGUOUS) {
      const error = await sqlError(s.put('ambiguous', { cron, queue: 'q', task: 'job' }));
      expect([cron, error?.code, error?.message?.startsWith(`spec.cron: ${message}`)]).toEqual([cron, '22023', true]);
    }
    expect(await s.list()).toEqual([]);
  });

  test('every drawn expression is accepted exactly when it fires and reads the same everywhere', { timeout: 120_000 }, async ({ db }) => {
    const s = await Scheduler.open(db);
    const { seed } = resolveSeed();
    console.log(`cron classification: seed ${seed}; replay with ${SEED_ENV}=${seed}`);
    const rng = new Rng(seed);
    const seen = { fires: 0, never: 0, ambiguous: 0 };
    const wrong: string[] = [];
    // The day fields' draws, and the fire-time comparisons' own, refused ones included.
    const exprs = [...Array.from({ length: 400 }, () => drawDays(rng)), ...Array.from({ length: 100 }, () => drawCron(rng)), '20 3 31 feb,sep *'];
    for (const cron of exprs) {
      const kind = classify(cron);
      seen[kind] += 1;
      const error = await sqlError(s.preview({ cron }, 1, AFTER));
      const got = error === null ? 'fires'
        : error.code === '22023' && error.message?.startsWith('spec.cron: never fires') ? 'never'
        : error.code === '22023' && error.message?.includes('reads differently across cron implementations') ? 'ambiguous'
        : `${error.code} ${error.message}`;
      if (got !== kind) wrong.push(`"${cron}": ${kind} by the contract, ${got} by the engine (seed ${seed})`);
    }
    expect(wrong).toEqual([]);
    console.log(`classified: ${JSON.stringify(seen)}`);
    // Not vacuous: about 340, 30 and 120 of each with these draws.
    expect(seen.fires).toBeGreaterThan(100);
    expect(seen.never).toBeGreaterThan(10);
    expect(seen.ambiguous).toBeGreaterThan(50);
  });
});
