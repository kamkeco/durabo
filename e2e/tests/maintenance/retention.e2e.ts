// Retention's bounds (contract section 8), with the hot-path review's reproductions: F8, the keep
// rule is asked per candidate after its row is taken, and a kept task neither stops the ones after
// it nor costs a recheck every tick; F9, a long history is deleted in chunks counted against the
// batch bound; F13, queues cost the sweep nothing (since E17 it reads finished tasks in the order
// of their expire_at, every queue at once); R1, history a batch leaves is in next_due_at even when
// no counter records it and the budget is too large for `more` to say so.

import { expect, test } from '../../fixtures/index.ts';
import { callBuffers, lit } from '../claims/helpers.ts';
import { Engine } from '../engine/helpers.ts';

test.describe('retention', () => {
  // E17 B3: finished tasks leave by the row-delete cursor (430_tick_retention.sql). On the test's
  // clock (2030) no bucket is open, so every final transition goes to the overflow table, which the
  // cursor empties; the first pass that finds a due row past the settled fence publishes the next
  // fence, and the next tick's seal settles it, so a deletion takes one tick more than L1's sweep.
  test('a kept task stays, the ones after it are deleted, and it is asked again only after the recheck interval', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: 0 });
    const ids: string[] = [];
    for (let i = 0; i < 3; i++) ids.push(await e.enqueue('q', 'job', { i }));
    for (const c of await e.claim('q', { limit: 3 })) await e.complete(c);
    const kept = ids[0] as string;
    // The keep rule (E06's, in its stead): keep the first task, and count the questions.
    await e.query(`create table public.asked (task_id uuid);
      create or replace function ripresa.retention_keeps(p_task_id uuid) returns boolean
      language plpgsql volatile as $$
      begin insert into public.asked values (p_task_id); return p_task_id = '${kept}'; end $$;`);
    expect((await e.tick()).report.retention).toMatchObject({ fence_published: true, deleted: 0 });
    const first = await e.tick();
    expect(first.report.retention).toMatchObject({ deleted: 2, kept: 1, errors: 0 });
    expect((await e.query('select id from ripresa_test.tasks')).map((r) => r.id)).toEqual([kept]);
    // The kept task is asked once, then not again until the recheck: ticks pass over it.
    for (let i = 0; i < 3; i++) {
      await e.advance(10_000);
      expect((await e.tick()).report.retention).toMatchObject({ deleted: 0, batches: 0 });
    }
    const asked = async () => (await e.query<{ n: string }>('select count(*) as n from public.asked where task_id = $1', [kept]))[0]?.n;
    expect(await asked()).toBe('1');
    expect((await e.tick()).next_due_at?.getTime()).toBe(Date.parse('2030-01-01T00:01:00.000Z'));
    await e.advance(30_000);
    expect((await e.tick()).report.retention).toMatchObject({ deleted: 0, kept: 1 });
    expect(await asked()).toBe('2');
    // Once the rule lets it go, it is deleted at its next recheck.
    await e.query(`create or replace function ripresa.retention_keeps(p_task_id uuid) returns boolean
      language sql volatile as $$ select false $$`);
    await e.advance(120_000);
    expect((await e.tick()).report.retention).toMatchObject({ deleted: 1 });
    expect(await e.query('select id from ripresa_test.tasks')).toEqual([]);
  });

  test('a task with 2,000 checkpoints is deleted in chunks of at most one batch, over several ticks', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: 0 });
    const id = await e.enqueue('q', 'job', {});
    const lease = await e.claimOne();
    await e.query(
      `insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
       select $1, g, 'step', 's', '{"ok": 1}', 1, ripresa.now() from generate_series(0, 1999) as g`,
      [id],
    );
    await e.complete(lease);
    // The fence's publication (E17): nothing deleted in this tick.
    expect((await e.tick(1)).report.retention).toMatchObject({ fence_published: true, deleted: 0, history: 0 });
    let ticks = 0;
    let gone = false;
    while (!gone && ticks < 20) {
      ticks++;
      const { report, next_due_at } = await e.tick(1);
      const r = report.retention as { deleted: number; history: number };
      // Every row deleted counts against the batch bound of 500.
      expect(r.history + r.deleted).toBeLessThanOrEqual(500);
      gone = (await e.query('select 1 from ripresa_test.tasks where id = $1', [id])).length === 0;
      // What's left is due at once.
      if (!gone) expect(next_due_at?.getTime()).toBe(e.now.getTime());
    }
    expect(gone).toBe(true);
    expect(ticks).toBeGreaterThan(1);
    expect(await e.query('select 1 from ripresa.checkpoints where task_id = $1', [id])).toEqual([]);
    expect(await e.query('select 1 from ripresa.attempts where task_id = $1', [id])).toEqual([]);
  });

  test('history a clean batch leaves is due at once, and history another transaction holds in a second, with a budget too large for more to say so', async ({ db }) => {
    const e = await Engine.open(db);
    const history = async (queue: string, n: number) => {
      await e.putQueue(queue, { retention_ms: 0 });
      const id = await e.enqueue(queue, 'job', {});
      const lease = await e.claimOne(queue);
      await e.query(
        `insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
         select $1, g, 'step', 's', '{"ok": 1}', 1, ripresa.now() from generate_series(0, $2::int - 1) as g`,
        [id, n],
      );
      await e.complete(lease);
      return id;
    };
    const left = async (id: string) => (await e.query('select 1 from ripresa_test.tasks where id = $1', [id])).length > 0;
    const tick = async () => {
      const t = await e.tick(60_000);
      const r = t.report.retention as { more: boolean; deleted: number; history: number; next_due_at: string | null };
      return { r, due: t.next_due_at?.getTime(), dueIn: (t.report as Record<string, unknown>).due_in_ms };
    };

    // The review's reproduction: 2,000 checkpoints, a minute's budget. Every tick deletes a batch's
    // worth, never stops on the budget, and reports what's left due now, the first tick included.
    const long = await history('q', 2000);
    // The fence's publication (E17), then the batches.
    expect((await tick()).r).toMatchObject({ deleted: 0, history: 0 });
    let ticks = 0;
    while ((await left(long)) && ticks < 10) {
      ticks++;
      const { r, due, dueIn } = await tick();
      expect(r).toMatchObject({ more: false });
      expect(r.history).toBeGreaterThan(0);
      if (await left(long)) expect({ ticks, due, dueIn }).toEqual({ ticks, due: e.now.getTime(), dueIn: 0 });
    }
    expect(await left(long)).toBe(false);
    expect(ticks).toBeGreaterThan(1);

    // A checkpoint another transaction holds: the rest goes, and the task is due again in a second,
    // not at the cursor's recheck a minute later.
    // Finished at the settled fence's instant, so its transition registered it (E17, 430): the
    // deferrals take it in the next tick, with no publication.
    const held = await history('held', 10);
    const s = await db.session();
    await s.query('begin');
    await s.query('select 1 from ripresa.checkpoints where task_id = $1 and seq = 0 for update', [held]);
    const first = await tick();
    await s.query('rollback');
    expect(first.r).toMatchObject({ more: false, deleted: 0 });
    expect(await left(held)).toBe(true);
    expect({ due: first.due, dueIn: first.dueIn }).toEqual({ due: e.now.getTime() + 1000, dueIn: 1000 });
    await e.advance(1000);
    expect((await tick()).r).toMatchObject({ more: false, deleted: 1 });
    expect(await left(held)).toBe(false);
  });

  test('queues cost nothing: with nothing expired, a warm pass is one probe of the first expiry, however many queues hold finished tasks (E17)', async ({ db, invariants }) => {
    invariants.optOut('inserts its finished tasks directly, without the attempts the engine would write', ['I5']);
    const e = await Engine.open(db);
    const s = await db.session();
    await s.query(`set ripresa.fake_now = ${lit('2030-01-01T00:00:00.000Z')}`);
    // Each measurement is of a warm call (review 3, N2). The first tick in a session reads
    // thousands of catalog buffers, and the first after new statistics re-plans tick's statements
    // inside itself: so autovacuum is off on the tables the test grows, they are vacuumed and
    // analyzed after each growth, and ticks that plan and cache what the measured one runs go
    // before it. A tick that read every queue fails the first bound (shown in round 4's report).
    await e.query('alter table ripresa.queues set (autovacuum_enabled = off)');
    await e.query('alter table ripresa.tasks set (autovacuum_enabled = off)');
    await e.query('alter table ripresa.finished_overflow set (autovacuum_enabled = off)');
    await e.query('alter table ripresa.retention_due set (autovacuum_enabled = off)');
    const warm = async (): Promise<number> => {
      await s.query('vacuum analyze ripresa.queues, ripresa.tasks, ripresa.finished_overflow, ripresa.retention_due');
      // The metrics job (E18) folds the inserted tasks' deltas first, until it has nothing to do.
      for (let i = 0; i < 1000; i++) {
        const { rows } = await s.query<{ report: { metrics: { batches?: number } } }>('select report from ripresa_v1.tick(null, 100)');
        if (rows[0]?.report.metrics.batches === 0) break;
      }
      for (let i = 0; i < 6; i++) await s.query('select * from ripresa_v1.tick(null, 1)');
      return callBuffers(s, 'select * from ripresa_v1.tick(null, 1)');
    };
    // 2,000 queues without finished tasks, then 10,000.
    await e.query(`insert into ripresa.queues (name, created_at, updated_at)
                   select 'cold-' || g, ripresa.now(), ripresa.now() from generate_series(1, 2000) as g`);
    const few = await warm();
    await s.query(`insert into ripresa.queues (name, created_at, updated_at)
                   select 'cold2-' || g, ripresa.now(), ripresa.now() from generate_series(1, 8000) as g`);
    const many = await warm();
    expect(many - few).toBeLessThanOrEqual(5);

    // 1,000 queues, each with a finished task that expires in a day (and a millisecond apart), in
    // the overflow table with their due entries, as the move puts them there on this clock (E17): the
    // cursor reads the due list in expiry order, every queue at once, so one tick sees that nothing
    // has expired, and reports the first expiry.
    await e.query(`insert into ripresa.queues (name, retention_ms, created_at, updated_at)
                   select 'warm-' || lpad(g::text, 4, '0'), 86400000, ripresa.now(), ripresa.now()
                   from generate_series(1, 1000) as g`);
    await e.query(`with x as (select gen_random_uuid() as id, g from generate_series(1, 1000) as g),
                   f as (insert into ripresa.finished_overflow (id, queue, task, state, run_at, payload, max_attempts, retry,
                           enqueued_at, root_id, epoch, finished_at, expire_at, result, bucket_at, row_delete)
                         select x.id, 'warm-' || lpad(x.g::text, 4, '0'), 'job', 'succeeded', ripresa.now(), '{}', 1,
                           '{"kind": "none"}', ripresa.now(), x.id, 1, ripresa.now() + x.g * interval '1 ms',
                           ripresa.now() + x.g * interval '1 ms' + interval '1 day', '{}',
                           ripresa.now() + x.g * interval '1 ms' + interval '1 day', true
                         from x returning id, expire_at)
                   insert into ripresa.retention_due (expire_at, task_id) select f.expire_at, f.id from f`);
    const finished = await warm();
    console.log(`retention: a warm tick reads ${few} buffers over 2,000 queues, ${many} over 10,000, ${finished} with 1,000 finished tasks`);
    expect(finished - many).toBeLessThanOrEqual(5);
    const last = await e.tick(1);
    expect(last.report.retention).toMatchObject({ more: false, deleted: 0, batches: 0 });
    expect(last.next_due_at?.getTime()).toBe(Date.parse('2030-01-02T00:00:00.001Z'));
  });
});
