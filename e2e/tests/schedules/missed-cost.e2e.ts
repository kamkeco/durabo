// What a missed schedule costs a tick (D1 of the final review): the work follows what its missed-run
// policy creates, never how long the gap is or how dense the fires in it are (design rules 3 and 4,
// E10's Done-when 3 and 4). A schedule that fires every second of January, ticked in July, must
// neither time the job out nor keep an unrelated schedule from firing in the same tick; and the
// cron_next_fire calls a tick makes, counted by pg_stat_xact_user_functions, grow at most with the
// logarithm of the gap, for every policy. The search for the latest missed fires goes backwards
// with the forward search alone, so the last test holds it to croner across clock changes.

import { expect, test } from '../../fixtures/index.ts';
import { DAY, HOUR, MINUTE, Scheduler, sqlError } from './helpers.ts';
import { cronerFires, reconcile, transitions, ZONES } from './oracle.ts';

const T0 = '2030-01-01T00:00:00.000Z';

/**
 * cron_next_fire's calls in one tick at `at`, rolled back so the schedule can be measured again. The
 * counts are the backend's pending ones, which can include earlier transactions' until they are
 * flushed, so the tick's are the difference.
 */
async function tickCalls(s: Scheduler, at: string): Promise<{ calls: number; report: Record<string, unknown>; schedule: Record<string, unknown> }> {
  await s.setNow(at);
  await s.e.query("set track_functions = 'all'");
  await s.e.query('begin');
  const calls = async () =>
    Number((await s.e.one<{ calls: string | null }>(
      `select (select calls from pg_stat_xact_user_functions where schemaname = 'ripresa' and funcname = 'cron_next_fire') as calls`,
    )).calls ?? 0);
  try {
    const before = await calls();
    const { report } = await s.tick();
    const after = await calls();
    const schedule = (await s.e.query<Record<string, unknown>>('select * from ripresa_v1.schedules(null)'))[0] ?? {};
    return { calls: after - before, report, schedule };
  } finally {
    await s.e.query('rollback');
  }
}

test.describe('the cost of missed occurrences', () => {
  test('a seasonal schedule ticked months later fires within a statement timeout, with an unrelated one in the same tick', { timeout: 60_000 }, async ({ db }) => {
    const s = await Scheduler.open(db, T0);
    // Every second of January: 2,678,400 fires, then eleven empty months.
    await s.put('seasonal', { cron: '* * * * 1 *', queue: 'q', task: 'job', missed: 'latest' });
    await s.put('healthy', { every_ms: MINUTE, queue: 'q', task: 'job', missed: 'latest' });
    await s.tick(); // compiles the job before the clock moves; neither is due yet
    await s.setNow('2030-07-01T00:00:00.000Z');
    await s.e.query("set statement_timeout = '2s'");
    const error = await sqlError(s.tick());
    await s.e.query('set statement_timeout = 0');
    expect(error?.code ?? null).toBeNull();
    // latest, with one on time: 23:59 and 00:00, both within the grace.
    expect((await s.get('healthy')).fired).toBe('2');
    // latest: the last second of January runs; the one before it is the latest dropped.
    expect(await s.fired('seasonal')).toEqual(['2030-01-31T23:59:59.000Z']);
    expect(await s.get('seasonal')).toMatchObject({
      missed_through: new Date('2030-01-31T23:59:58.000Z'),
      next_fire_at: new Date('2031-01-01T00:00:00.000Z'),
    });
  });

  test('discarding missed monthly occurrences does not enumerate the burst', async ({ db }) => {
    // The reviewer's case: every minute of the 1st, skipped, ticked on the 4th; it made 781 calls.
    const s = await Scheduler.open(db, T0);
    await s.put('month-start', { cron: '* * 1 * *', queue: 'q', task: 'job', missed: 'skip' });
    await s.tick();
    const { calls, report, schedule } = await tickCalls(s, '2030-01-04T12:00:00.000Z');
    expect(report).toMatchObject({ fired: 0, missed: 1 });
    expect(schedule).toMatchObject({
      missed_through: new Date('2030-01-01T23:59:00.000Z'), next_fire_at: new Date('2030-02-01T00:00:00.000Z'),
    });
    expect(calls).toBeLessThan(100);
  });

  for (const missed of ['skip', 'latest', 'catch_up'] as const) {
    test(`${missed}: a six-month gap after a dense burst costs a tick no more than a six-day one, give or take its logarithm`, { timeout: 60_000 }, async ({ db }) => {
      const s = await Scheduler.open(db, T0);
      // Every minute of January (44,640 fires), then nothing until next January.
      await s.put('burst', { cron: '* * * 1 *', queue: 'q', task: 'job', missed, ...(missed === 'catch_up' ? { catch_up_max: 5 } : {}) });
      await s.tick();
      const kept = { skip: 0, latest: 1, catch_up: 5 }[missed];
      const results = [];
      for (const at of ['2030-02-06T00:00:00.000Z', '2030-07-31T00:00:00.000Z']) {
        const { calls, report, schedule } = await tickCalls(s, at);
        expect([at, report]).toMatchObject([at, { fired: kept, missed: 1 }]);
        // The latest dropped is the one before the kept ones: 23:59 on January 31st, minus `kept` minutes.
        expect([at, schedule]).toMatchObject([at, {
          missed_through: new Date(Date.parse('2030-01-31T23:59:00.000Z') - kept * MINUTE),
          next_fire_at: new Date('2031-01-01T00:00:00.000Z'),
        }]);
        results.push(calls);
      }
      const [sixDays, sixMonths] = results as [number, number];
      console.log(JSON.stringify({ missed, sixDays, sixMonths }));
      // Bisection to the microsecond over a window doubled back from now: about 2 × log2(gap).
      // Thirty times the gap adds about 2 × log2(30) ≈ 10 calls; enumerating would add 44,640.
      expect(sixMonths).toBeLessThanOrEqual(sixDays + 16);
      expect(sixMonths).toBeLessThan(150);
    });
  }

  test('catch_up keeps the latest missed fires croner finds, across clock changes in 24 zones', { timeout: 180_000 }, async ({ db }) => {
    const YEAR = { from: Date.parse('2025-01-01T00:00:00Z'), to: Date.parse('2026-01-01T00:00:00Z') };
    // Ticked 20 minutes after each of a zone's 2025 clock changes (or mid-March, without any), at
    // half a second past a whole second, so no fire is on time (grace_ms 1000) and every fire the
    // policy keeps was found by the backward search.
    const cases = ZONES.flatMap((zone) => {
      const changes = transitions(zone, YEAR.from, YEAR.to).map((t) => t.at);
      return (changes.length > 0 ? changes.slice(0, 2) : [Date.parse('2025-03-15T12:00:00Z')])
        .map((at) => ({ zone, tick: at + 20 * MINUTE + 10_500 }));
    });
    const specs = [
      { kind: 'day', cron: '30 2 * * *', keep: 4, gap: 10 * DAY },
      { kind: 'min', cron: '*/5 * * * *', keep: 30, gap: DAY },
      { kind: 'sec', cron: '*/30 * * * * *', keep: 40, gap: DAY },
    ];
    const s = await Scheduler.open(db, T0);
    const failures: string[] = [];
    let compared = 0;
    for (const [i, c] of cases.entries()) {
      const declared = new Map<string, number>();
      for (const spec of specs) {
        const name = `c${i}-${spec.kind}`;
        const at = c.tick - spec.gap;
        await s.setNow(new Date(at));
        await s.put(name, {
          cron: spec.cron, time_zone: c.zone, queue: 'q', task: 'job', missed: 'catch_up', catch_up_max: spec.keep,
          grace_ms: 1000, overlap: 'allow',
        });
        declared.set(name, at);
      }
      await s.setNow(new Date(c.tick));
      await s.drain();
      for (const spec of specs) {
        const name = `c${i}-${spec.kind}`;
        const from = declared.get(name) as number;
        const onTime = c.tick - 1000;
        // From a whole hour: transitions() bisects to the second from where it starts.
        const zoneChanges = transitions(c.zone, Math.floor(from / HOUR) * HOUR - 2 * DAY, onTime + 2 * DAY);
        const all = reconcile(spec.cron, cronerFires(spec.cron, c.zone, from, onTime), zoneChanges, from, onTime);
        const expected = all.slice(-spec.keep).map((t) => new Date(t).toISOString());
        const dropped = all.length > spec.keep ? new Date(all[all.length - spec.keep - 1] as number) : null;
        const got = await s.fired(name);
        const schedule = await s.get(name);
        if (JSON.stringify(got) !== JSON.stringify(expected) || schedule.missed_through?.getTime() !== dropped?.getTime()) {
          failures.push(`${c.zone} "${spec.cron}" ticked at ${new Date(c.tick).toISOString()}: fired ${got.join(', ')}; croner ${expected.join(', ')}; `
            + `missed_through ${schedule.missed_through?.toISOString() ?? null}, croner ${dropped?.toISOString() ?? null}`);
        }
        compared += expected.length;
        await s.remove(name);
      }
    }
    expect(failures).toEqual([]);
    expect(compared).toBeGreaterThan(cases.length * 70);
  });
});
