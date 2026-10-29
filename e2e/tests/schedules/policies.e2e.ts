// Missed-run and overlap policies. An occurrence more than grace_ms late is missed: skip drops the
// missed ones, latest keeps the latest unless one is on time, catch_up keeps the latest
// catch_up_max. While the previous occurrence is unfinished, allow creates the next anyway, skip
// drops it, and queue_one keeps one waiting, the latest, until the previous one finishes.

import { expect, test } from '../../fixtures/index.ts';
import { DAY, HOUR, MINUTE, Scheduler } from './helpers.ts';

const T0 = '2030-01-01T00:00:00.000Z';
const at = (ms: number) => new Date(Date.parse(T0) + ms).toISOString();
const MISSED = ['skip', 'latest', 'catch_up'] as const;
const OVERLAP = ['allow', 'skip', 'queue_one'] as const;

/** Nine hourly schedules, one per policy pair, each with its first occurrence created at T0 + 1 h. */
async function nineHourly(s: Scheduler): Promise<void> {
  for (const missed of MISSED) {
    for (const overlap of OVERLAP) {
      await s.put(`${missed}-${overlap}`, {
        cron: '0 * * * *', queue: 'q', task: 'job', missed, overlap, ...(missed === 'catch_up' ? { catch_up_max: 5 } : {}),
      });
    }
  }
  await s.setNow(at(HOUR));
  expect((await s.tick()).report).toMatchObject({ fired: 9 });
}

const DOWN_UNTIL = at(HOUR + 3 * DAY + 30 * MINUTE); // 2030-01-04T01:30Z: 72 occurrences missed
const H = (hours: number) => at(hours * HOUR);

test.describe('missed-run and overlap policies', () => {
  test('after three days of downtime, with the previous occurrence still unfinished', async ({ db }) => {
    const s = await Scheduler.open(db, T0);
    await nineHourly(s);
    await s.setNow(DOWN_UNTIL);
    expect((await s.tick()).report).toMatchObject({ fired: 1 + 5, missed: 9, overlapped: 1 + 5 + 4, quarantined: 0 });

    const firstFive = [H(69), H(70), H(71), H(72), H(73)];
    const expected: Record<string, string[]> = {
      'skip-allow': [H(1)],
      'skip-skip': [H(1)],
      'skip-queue_one': [H(1)],
      'latest-allow': [H(1), H(73)],
      'latest-skip': [H(1)],
      'latest-queue_one': [H(1)],
      'catch_up-allow': [H(1), ...firstFive],
      'catch_up-skip': [H(1)],
      'catch_up-queue_one': [H(1)],
    };
    for (const [name, fires] of Object.entries(expected)) expect([name, await s.fired(name)]).toEqual([name, fires]);
    for (const name of Object.keys(expected)) {
      const schedule = await s.get(name);
      expect([name, schedule.next_fire_at]).toEqual([name, new Date(H(74))]);
      // The latest missed occurrence a policy dropped is recorded.
      const dropped = name.startsWith('skip') ? H(73) : name.startsWith('latest') ? H(72) : H(68);
      expect([name, schedule.missed_through]).toEqual([name, new Date(dropped)]);
    }
    expect((await s.get('latest-queue_one')).pending_fire_at).toEqual(new Date(H(73)));
    expect((await s.get('catch_up-queue_one')).pending_fire_at).toEqual(new Date(H(73)));
    expect(await s.get('catch_up-queue_one')).toMatchObject({ overlapped: '4' });

    // The first occurrences finish: the waiting ones start within the recheck, a second later.
    for (const name of Object.keys(expected)) await s.finish((await s.occurrences(name))[0]?.task_id as string);
    await s.advance(1000);
    expect((await s.tick()).report).toMatchObject({ fired: 2 });
    expect(await s.fired('latest-queue_one')).toEqual([H(1), H(73)]);
    expect(await s.fired('catch_up-queue_one')).toEqual([H(1), H(73)]);

    // Back on time at 02:00: allow and skip fire; queue_one waits for the 01:00 occurrence.
    await s.setNow(H(74));
    expect((await s.tick()).report).toMatchObject({ fired: 7 });
    expect(await s.fired('skip-skip')).toEqual([H(1), H(74)]);
    expect(await s.fired('skip-queue_one')).toEqual([H(1), H(74)]);
    expect(await s.fired('catch_up-allow')).toEqual([H(1), ...firstFive, H(74)]);
    expect(await s.fired('latest-queue_one')).toEqual([H(1), H(73)]);
    expect((await s.get('latest-queue_one')).pending_fire_at).toEqual(new Date(H(74)));
  });

  test('after three days of downtime, with the previous occurrence finished', async ({ db }) => {
    const s = await Scheduler.open(db, T0);
    await nineHourly(s);
    for (const missed of MISSED) {
      for (const overlap of OVERLAP) await s.finish((await s.occurrences(`${missed}-${overlap}`))[0]?.task_id as string);
    }
    await s.setNow(DOWN_UNTIL);
    expect((await s.tick()).report).toMatchObject({ fired: 3 + 7, missed: 9 });
    const expected: Record<string, string[]> = {
      'skip-allow': [H(1)],
      'skip-skip': [H(1)],
      'skip-queue_one': [H(1)],
      'latest-allow': [H(1), H(73)],
      'latest-skip': [H(1), H(73)],
      'latest-queue_one': [H(1), H(73)],
      // Overlap applies within the caught-up occurrences too: the oldest starts, the rest wait or go.
      'catch_up-allow': [H(1), H(69), H(70), H(71), H(72), H(73)],
      'catch_up-skip': [H(1), H(69)],
      'catch_up-queue_one': [H(1), H(69)],
    };
    for (const [name, fires] of Object.entries(expected)) expect([name, await s.fired(name)]).toEqual([name, fires]);
    expect(await s.get('catch_up-skip')).toMatchObject({ overlapped: '4', pending_fire_at: null });
    expect(await s.get('catch_up-queue_one')).toMatchObject({ overlapped: '3', pending_fire_at: new Date(H(73)) });
  });

  test('an occurrence is missed only when more than grace_ms late', async ({ db }) => {
    const s = await Scheduler.open(db, T0);
    await s.put('strict', { cron: '*/10 * * * *', queue: 'q', task: 'job', missed: 'skip', grace_ms: 5 * MINUTE });
    await s.put('lenient', { cron: '*/10 * * * *', queue: 'q', task: 'job', missed: 'skip', grace_ms: DAY });
    await s.put('latest', { cron: '*/10 * * * *', queue: 'q', task: 'job', missed: 'latest', grace_ms: 5 * MINUTE });
    // 72 occurrences are due by 12:04; the last one, 12:00, is four minutes late.
    await s.setNow(at(12 * HOUR + 4 * MINUTE));
    expect(await s.drain()).toBe(1 + 72 + 1);
    expect(await s.fired('strict')).toEqual([at(12 * HOUR)]);
    expect((await s.fired('lenient')).length).toBe(72);
    expect(await s.fired('latest')).toEqual([at(12 * HOUR)]);
    // Six minutes late: strict drops it, latest still runs the latest.
    await s.setNow(at(12 * HOUR + 16 * MINUTE));
    await s.tick();
    expect(await s.fired('strict')).toEqual([at(12 * HOUR)]);
    expect(await s.fired('latest')).toEqual([at(12 * HOUR), at(12 * HOUR + 10 * MINUTE)]);
  });

  test('while the previous occurrence runs, allow starts the next, skip drops it and queue_one keeps the latest waiting', async ({ db }) => {
    const s = await Scheduler.open(db, T0);
    for (const overlap of OVERLAP) await s.put(overlap, { cron: '* * * * *', queue: 'q', task: 'job', overlap });
    await s.setNow(at(MINUTE));
    expect((await s.tick()).report).toMatchObject({ fired: 3 });
    // A worker claims all three and keeps running them.
    const running = await s.e.claim('q', { limit: 10, leaseMs: 3_600_000 });
    expect(running).toHaveLength(3);
    // Minutes 2 to 4: allow fires each; skip drops each; queue_one keeps the latest waiting, so the
    // one waiting before is dropped (twice).
    const reports = [];
    for (const minute of [2, 3, 4]) {
      await s.setNow(at(minute * MINUTE));
      reports.push((await s.tick()).report);
    }
    expect(reports.map((r) => [r.fired, r.overlapped])).toEqual([[1, 1], [1, 2], [1, 2]]);
    expect(await s.get('skip')).toMatchObject({ overlapped: '3', pending_fire_at: null });
    expect(await s.get('queue_one')).toMatchObject({ overlapped: '2', pending_fire_at: new Date(at(4 * MINUTE)) });
    // Blocked for two minutes, queue_one is rechecked every 10 s (a tenth of that, at most 10 s).
    expect((await s.tick()).next_due_at).toEqual(new Date(at(4 * MINUTE + 10_000)));

    for (const lease of running) expect(await s.e.complete(lease, 'done')).toBe('ok');
    await s.setNow(at(4 * MINUTE + 10_000));
    expect((await s.tick()).report).toMatchObject({ fired: 1 });
    await s.setNow(at(5 * MINUTE));
    expect((await s.tick()).report).toMatchObject({ fired: 2 });

    expect(await s.fired('allow')).toEqual([1, 2, 3, 4, 5].map((m) => at(m * MINUTE)));
    expect(await s.fired('skip')).toEqual([at(MINUTE), at(5 * MINUTE)]);
    expect(await s.fired('queue_one')).toEqual([at(MINUTE), at(4 * MINUTE)]);
    expect(await s.get('queue_one')).toMatchObject({ pending_fire_at: new Date(at(5 * MINUTE)) });
  });
});
