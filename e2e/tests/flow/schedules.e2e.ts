// Admission meets schedules (E10): a queue at its max_outstanding raises RP001 from the enqueue a
// schedule's occurrence makes inside tick, which the schedules job counts as backpressure: the
// occurrence stays due, the schedule active, and it fires once the queue has room. The schedules
// suite injects RP001 with a trigger; this is the real limit.

import { expect, test } from '../../fixtures/index.ts';
import { Scheduler } from '../schedules/helpers.ts';
import { flowStatus } from './helpers.ts';

const T0 = '2030-01-01T00:00:00.000Z';
const at = (ms: number) => new Date(Date.parse(T0) + ms).toISOString();

test("a schedule on a full queue gets RP001 as backpressure, and fires once a task finishes", async ({ db }) => {
  const s = await Scheduler.open(db, T0);
  await s.e.putQueue('full', { max_outstanding: 1 });
  await s.e.enqueue('full', 'job', 'first');
  await s.put('tick-tock', { every_ms: 60_000, queue: 'full', task: 'job' });
  await s.put('other', { every_ms: 60_000, queue: 'q', task: 'job' });

  await s.setNow(at(60_000));
  const first = await s.tick();
  expect(first.report).toMatchObject({ fired: 1, backpressure: 1, quarantined: 0, errors: 0 });
  expect(await s.get('tick-tock')).toMatchObject({ state: 'active', error: null, fired: '0' });
  expect(await s.fired('tick-tock')).toEqual([]);
  expect(Number((await flowStatus(s.e, 'full')).find((r) => r.kind === 'admission')?.in_use)).toBe(1);

  // A finished task makes room: at the recheck, a second later, the occurrence that waited fires.
  const [c] = await s.e.claim('full', { limit: 1 });
  expect(await s.e.complete(c as never)).toBe('ok');
  await s.setNow(at(61_000));
  expect((await s.tick()).report).toMatchObject({ fired: 1, backpressure: 0, quarantined: 0 });
  expect(await s.fired('tick-tock')).toEqual([at(60_000)]);
  expect(await s.get('tick-tock')).toMatchObject({ state: 'active', error: null });
  expect(await s.e.query('select count(*)::int as n from ripresa.maintenance_errors')).toEqual([{ n: 0 }]);
});
