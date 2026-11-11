// Each schedule keeps a handled-through watermark: the latest fire time it created, skipped or
// dropped. Resume and timing edits restart from the later of the time and the watermark, so a
// clock that went back never makes an occurrence that was already handled, even once retention
// has removed its task and its idempotency key, which would otherwise back the schedule up.

import { expect, test } from '../../fixtures/index.ts';
import { Scheduler } from './helpers.ts';

const T0 = '2030-01-01T00:00:00.000Z';
const at = (ms: number) => new Date(Date.parse(T0) + ms).toISOString();

async function watermark(s: Scheduler, name: string): Promise<Date | null> {
  return (await s.e.one<{ h: Date | null }>('select handled_through as h from ripresa.schedules where name = $1', [name])).h;
}

/** Cancels the schedule's occurrences and ticks, so retention (retention_ms 0) deletes them and their keys. */
async function forget(s: Scheduler, name: string): Promise<void> {
  for (const o of await s.occurrences(name)) expect(await s.e.cancel(o.task_id)).toBe('cancelled');
  // E17: the row-delete cursor deletes them once a retention fence covers them, published by a tick
  // and settled by the next one's seal.
  let { report } = await s.e.tick();
  if ((report.retention as Record<string, unknown>).fence_published === true) ({ report } = await s.e.tick());
  expect(report.retention).toMatchObject({ keys_expired: expect.any(Number) });
  expect(await s.occurrences(name)).toEqual([]);
  expect(await s.e.query('select key from ripresa.idempotency_keys')).toEqual([]);
}

test.describe('the handled-through watermark', () => {
  test('a clock set back, then a resume or a timing edit, never fires again what retention forgot', async ({ db }) => {
    const s = await Scheduler.open(db, T0);
    await s.e.putQueue('ret', { retention_ms: 0 });
    await s.put('back', { every_ms: 1000, queue: 'ret', task: 'job' });
    await s.setNow(at(1000));
    expect((await s.tick()).report).toMatchObject({ fired: 1 });
    expect(await s.pause('back')).toBe('paused');
    await forget(s, 'back');

    // The clock goes back; the resumed schedule starts after its watermark, not at 00:00:01 again.
    await s.setNow(T0);
    expect(await s.resume('back')).toBe('resumed');
    expect((await s.get('back')).next_fire_at).toEqual(new Date(at(2000)));
    await s.setNow(at(1000));
    expect((await s.tick()).report).toMatchObject({ fired: 0, existed: 0 });
    await s.setNow(at(2000));
    expect((await s.tick()).report).toMatchObject({ fired: 1 });
    expect(await s.fired('back')).toEqual([at(2000)]);
    await forget(s, 'back');

    // The same for a timing edit: the same instants, written as a cron expression.
    await s.setNow(T0);
    expect(await s.put('back', { cron: '* * * * * *', queue: 'ret', task: 'job' })).toMatchObject({ status: 'updated', next_fire_at: new Date(at(3000)) });
    await s.setNow(at(2000));
    expect((await s.tick()).report).toMatchObject({ fired: 0, existed: 0 });
    await s.setNow(at(3000));
    expect((await s.tick()).report).toMatchObject({ fired: 1 });
    expect(await s.fired('back')).toEqual([at(3000)]);
    expect(await watermark(s, 'back')).toEqual(new Date(at(3000)));
  });

  test('occurrences skipped as overlapping count as handled too', async ({ db }) => {
    const s = await Scheduler.open(db, T0);
    await s.put('busy', { every_ms: 1000, queue: 'q', task: 'job', overlap: 'skip' });
    await s.setNow(at(1000));
    expect((await s.tick()).report).toMatchObject({ fired: 1 });
    // The first is unfinished: 00:00:02 and 00:00:03 are skipped.
    await s.setNow(at(3000));
    expect((await s.tick()).report).toMatchObject({ fired: 0, overlapped: 2 });
    expect(await s.pause('busy')).toBe('paused');
    await s.setNow(at(1500));
    expect(await s.resume('busy')).toBe('resumed');
    expect((await s.get('busy')).next_fire_at).toEqual(new Date(at(4000)));
    expect(await watermark(s, 'busy')).toEqual(new Date(at(3000)));
  });
});
