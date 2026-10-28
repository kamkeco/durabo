// A pass creates at most 10 occurrences per schedule, across all its batches of 100: a schedule
// that reached the cap keeps its place in the due order instead of moving past the pass's cursor,
// where a later batch of the same pass would find it again. The rest stay due (next_due_at is now).
// Around the batch size, with a backlog of 60 per schedule.

import { expect, test } from '../../fixtures/index.ts';
import { Scheduler } from './helpers.ts';

const T0 = '2030-01-01T00:00:00.000Z';

for (const count of [99, 100, 101]) {
  test(`a pass over ${count} schedules with a backlog creates 10 occurrences of each`, async ({ db }) => {
    const s = await Scheduler.open(db, T0);
    await s.e.query(
      `select ripresa_v1.put_schedule(format('s%s', lpad(i::text, 3, '0')), '{"every_ms": 1000, "queue": "q", "task": "job"}')
         from generate_series(1, $1::int) as i`,
      [count],
    );
    await s.advance(60_000); // 60 occurrences each, all within the default grace

    for (let pass = 1; pass <= 2; pass += 1) {
      const { report, next_due_at } = await s.e.tick(60_000);
      expect([pass, report.schedules]).toMatchObject([pass, { fired: 10 * count, processed: count, more: false, quarantined: 0, errors: 0 }]);
      expect(next_due_at).toEqual(s.now); // the rest are due now
      const per = await s.e.query<{ n: number; schedules: number }>(
        `select n, count(*)::int as schedules from (
           select count(*)::int as n from ripresa.tasks group by headers ->> 'ripresa-schedule') as c group by n`,
      );
      expect([pass, per]).toEqual([pass, [{ n: 10 * pass, schedules: count }]]);
    }
  });
}
