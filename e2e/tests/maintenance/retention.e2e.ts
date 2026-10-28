// Retention's bounds (contract section 8), with the hot-path review's reproductions: F8, the keep
// rule is asked per candidate after its row is taken, and a kept task neither stops the ones after
// it nor costs a recheck every tick; F9, a long history is deleted in chunks counted against the
// batch bound; F13, the sweep visits only queues with finished tasks and honours the budget on
// queues with nothing due.

import { expect, test } from '../../fixtures/index.ts';
import { callBuffers, lit } from '../claims/helpers.ts';
import { Engine } from '../engine/helpers.ts';

test.describe('retention', () => {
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
    const first = await e.tick();
    expect(first.report.retention).toMatchObject({ deleted: 2, kept: 1, errors: 0 });
    expect((await e.query('select id from ripresa.tasks')).map((r) => r.id)).toEqual([kept]);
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
    expect(await e.query('select id from ripresa.tasks')).toEqual([]);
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
    let ticks = 0;
    let gone = false;
    while (!gone && ticks < 20) {
      ticks++;
      const { report, next_due_at } = await e.tick(1);
      const r = report.retention as { deleted: number; history: number };
      // Every row deleted counts against the batch bound of 500.
      expect(r.history + r.deleted).toBeLessThanOrEqual(500);
      gone = (await e.query('select 1 from ripresa.tasks where id = $1', [id])).length === 0;
      // What's left is due at once.
      if (!gone) expect(next_due_at?.getTime()).toBe(e.now.getTime());
    }
    expect(gone).toBe(true);
    expect(ticks).toBeGreaterThan(1);
    expect(await e.query('select 1 from ripresa.checkpoints where task_id = $1', [id])).toEqual([]);
    expect(await e.query('select 1 from ripresa.attempts where task_id = $1', [id])).toEqual([]);
  });

  test('queues without finished tasks cost nothing, and a sweep over many queues with nothing due keeps to its budget', async ({ db }) => {
    const e = await Engine.open(db);
    // 2,000 queues without finished tasks.
    await e.query(`insert into ripresa.queues (name, created_at, updated_at)
                   select 'cold-' || g, ripresa.now(), ripresa.now() from generate_series(1, 2000) as g`);
    const s = await db.session();
    await s.query(`set ripresa.fake_now = ${lit('2030-01-01T00:00:00.000Z')}`);
    const few = await callBuffers(s, 'select * from ripresa_v1.tick(null, 1)');
    await s.query(`insert into ripresa.queues (name, created_at, updated_at)
                   select 'cold2-' || g, ripresa.now(), ripresa.now() from generate_series(1, 8000) as g`);
    const many = await callBuffers(s, 'select * from ripresa_v1.tick(null, 1)');
    expect(many - few).toBeLessThanOrEqual(5);

    // 1,000 queues with a finished task not due for a day: each tick stops after one batch's
    // worth of queues, reports due now until the sweep is done, then the day's due time.
    await e.query(`insert into ripresa.queues (name, retention_ms, created_at, updated_at)
                   select 'warm-' || lpad(g::text, 4, '0'), 86400000, ripresa.now(), ripresa.now()
                   from generate_series(1, 1000) as g`);
    await e.query(`insert into ripresa.tasks (id, queue, task, state, run_at, payload, max_attempts, retry,
                     enqueued_at, root_id, epoch, finished_at, result)
                   select x.id, 'warm-' || lpad(x.g::text, 4, '0'), 'job', 'succeeded', ripresa.now(), '{}', 1,
                     '{"kind": "none"}', ripresa.now(), x.id, 1, ripresa.now() + x.g * interval '1 ms', '{}'
                   from (select gen_random_uuid() as id, g from generate_series(1, 1000) as g) as x`);
    let sweeps = 0;
    let last: { next_due_at: Date | null; report: Record<string, Record<string, unknown>> } | undefined;
    do {
      sweeps++;
      last = await e.tick(1);
      if (last.report.retention?.more) {
        expect((last.report as Record<string, unknown>).due_in_ms).toBe(0);
      }
    } while (last.report.retention?.more && sweeps < 50);
    expect(sweeps).toBeGreaterThan(1);
    expect(last?.report.retention).toMatchObject({ more: false, deleted: 0 });
    expect(last?.next_due_at?.getTime()).toBe(Date.parse('2030-01-02T00:00:00.001Z'));
  });
});
