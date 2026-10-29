// The schedule calls read the time after their last wait: ripresa.fence_now(), sampled once the
// schedule's row lock, a queue's creation or a concurrent declaration of the same name is through,
// never the statement's start. A resume or a timing edit that waited for a lock must not restart
// the schedule in the past, where tick would fire occurrences from while it was paused, or fire
// again what the lock's holder had just fired. These run on the database's real clock, with a
// holder that keeps its lock while time passes.

import { expect, test } from '../../fixtures/index.ts';
import type { Session, TestDb } from '../../fixtures/index.ts';

const every = { every_ms: 1000, queue: 'q', task: 'job' };
const PUT = 'select status, next_fire_at from ripresa_v1.put_schedule($1, $2)';

/** Keeps the holder's lock while the database's clock moves on, then commits; the time just before. */
async function holdThenCommit(holder: Session): Promise<Date> {
  // The scenario itself: time passing on the database's clock while the lock is held.
  await holder.query('select pg_sleep(2.2)');
  const { t } = await holder.one<{ t: Date }>('select clock_timestamp() as t');
  await holder.commit();
  return t;
}

async function fireTimes(db: TestDb, name: string): Promise<string[]> {
  const rows = await db.query<{ f: string }>(
    "select headers ->> 'ripresa-fire-at' as f from ripresa.tasks where headers ->> 'ripresa-schedule' = $1 order by 1",
    [name],
  );
  return rows.map((r) => r.f);
}

test.describe("the schedule calls' clock", () => {
  test("a resume that waited for the schedule's lock starts from when it got it, and fires nothing from before", async ({ db, sessions }) => {
    await db.query(PUT, ['x', JSON.stringify(every)]);
    expect(await db.one("select ripresa_v1.pause_schedule('x') as s")).toEqual({ s: 'paused' });
    const holder = await sessions.holding('holder', "select 1 from ripresa.schedules where name = 'x' for update");
    const resumer = await sessions.open('resumer');
    const resume = resumer.start("select ripresa_v1.resume_schedule('x') as s");
    await resumer.expectBlocked({ by: holder, on: 'transactionid' });
    const committed = await holdThenCommit(holder);
    expect(await resume).toEqual([{ s: 'resumed' }]);

    const { next_fire_at } = await db.one<{ next_fire_at: Date }>("select next_fire_at from ripresa_v1.schedule('x')");
    expect(next_fire_at.getTime()).toBeGreaterThan(committed.getTime());
    await db.query('select from ripresa_v1.tick(null, 1000)');
    for (const f of await fireTimes(db, 'x')) expect([f, Date.parse(f) > committed.getTime()]).toEqual([f, true]);
  });

  test('a timing edit that waited while the holder fired makes no occurrence twice, in either queue', async ({ db, sessions }) => {
    await db.query("select from ripresa_v1.put_queue('q2')");
    await db.query(PUT, ['x', JSON.stringify(every)]);
    const holder = await sessions.holding('holder', "select 1 from ripresa.schedules where name = 'x' for update");
    const editor = await sessions.open('editor');
    const edit = editor.start(PUT, ['x', JSON.stringify({ cron: '* * * * * *', queue: 'q2', task: 'job' })]);
    await editor.expectBlocked({ by: holder, on: 'transactionid' });
    await holder.query('select pg_sleep(2.2)');
    // The holder fires, in q, what fell due meanwhile, then commits.
    const { fired } = await holder.one<{ fired: number }>("select (report -> 'schedules' ->> 'fired')::int as fired from ripresa_v1.tick(null, 1000)");
    expect(fired).toBeGreaterThan(0);
    await holder.commit();
    expect(await edit).toMatchObject([{ status: 'updated' }]);

    await db.query('select from ripresa_v1.tick(null, 1000)');
    const times = await fireTimes(db, 'x');
    expect(times.filter((f, i) => times.indexOf(f) !== i)).toEqual([]);
  });

  test('a declaration that waited for its queue, or for another declaration of its name, starts after the wait', async ({ db, sessions }) => {
    // A producer creates the queue and keeps its transaction open: the declaration waits for it.
    const producer = await sessions.open('producer');
    await producer.begin();
    await producer.query("select from ripresa_v1.enqueue('q3', 'job', '{}')");
    const declarer = await sessions.open('declarer');
    const put = declarer.start<{ status: string; next_fire_at: Date }>(PUT, ['y', JSON.stringify({ ...every, queue: 'q3' })]);
    await declarer.expectBlocked({ by: producer, on: 'transactionid' });
    const queued = await holdThenCommit(producer);
    const [created] = await put;
    expect(created?.status).toBe('created');
    expect(created?.next_fire_at.getTime()).toBeGreaterThan(queued.getTime());

    // Two declarations of one new name: the second waits for the first, then restarts the timing it
    // changes from after the wait.
    const first = await sessions.open('first');
    await first.begin();
    await first.query(PUT, ['z', JSON.stringify(every)]);
    const second = declarer.start<{ status: string; next_fire_at: Date }>(PUT, ['z', JSON.stringify({ ...every, every_ms: 2000 })]);
    await declarer.expectBlocked({ by: first, on: 'transactionid' });
    const declared = await holdThenCommit(first);
    const [updated] = await second;
    expect(updated?.status).toBe('updated');
    expect(updated?.next_fire_at.getTime()).toBeGreaterThan(declared.getTime());
  });
});
