// The tick runner's rules (contract section 8), each with the hot-path review's reproduction:
// F2, a serialization failure or deadlock aborts the tick instead of quarantining a row (rule b);
// F4 and F12, one budget of exception scopes covers every scope, a quarantine that a held row
// stops inside its scope included (third review, R2), and rows that fail both processing and
// quarantine are deferred, so the healthy rows behind them run (rules a, d);
// no job starves under the shared budget; F3, a job never waits on a row it touches (rule c).

import type pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import { Engine, type PgError, sqlError } from '../engine/helpers.ts';
import { settlePublished } from '../layout/helpers.ts';

/** Every update that changes the state of a task whose payload holds "poison" raises 23514. */
const POISON = `
  create function public.poison() returns trigger language plpgsql as $$
  begin
    if old.payload ? 'poison' and new.state is distinct from old.state then
      raise exception using errcode = '23514', message = 'poisoned row ' || old.id;
    end if;
    return new;
  end $$;
  create trigger poison before update on ripresa.tasks for each row execute function public.poison();`;

/** The subtransactions PostgreSQL caches for this backend (16+), or null on older servers. */
async function cachedSubxacts(c: pg.Client): Promise<{ subxact_count: number; subxact_overflowed: boolean } | null> {
  const { rows } = await c.query<{ v: number }>("select current_setting('server_version_num')::int as v");
  if ((rows[0]?.v ?? 0) < 160000) return null;
  const r = await c.query<{ subxact_count: number; subxact_overflowed: boolean }>(
    `select s.subxact_count, s.subxact_overflowed from pg_stat_get_backend_idset() as b,
       lateral pg_stat_get_backend_subxact(b) as s where pg_stat_get_backend_pid(b) = pg_backend_pid()`,
  );
  return r.rows[0] ?? null;
}

function totalSubxacts(report: Record<string, unknown>): number {
  return Object.values(report).reduce<number>(
    (n, j) => n + (typeof j === 'object' && j !== null ? Number((j as { subxacts?: number }).subxacts ?? 0) : 0),
    0,
  );
}

test.describe('tick rules', () => {
  test('a serialization failure in a job aborts the tick, so the caller reruns it, instead of quarantining the row', async ({
    db,
  }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {}, { delay_ms: 1000 });
    // The task's promotion writes a gate row another transaction changes under the tick's snapshot.
    await e.query(`create table public.gate (n int); insert into public.gate values (0);
      create function public.touch() returns trigger language plpgsql as $$
      begin update public.gate set n = n + 1; return new; end $$;
      create trigger touch before update on ripresa.tasks for each row
        when (old.id = '${id}') execute function public.touch();`);
    await e.advance(2000);
    await e.query('begin isolation level repeatable read');
    await e.query('select n from public.gate');
    const other = await db.session();
    await other.query('update public.gate set n = 10');
    const err = (await sqlError(e.tick())) as PgError;
    expect(err?.code).toBe('40001');
    await e.query('rollback');
    expect((await e.task(id)).state).toBe('scheduled');
    // Rerun with a fresh snapshot, it promotes the task.
    expect((await e.tick()).report.promote).toMatchObject({ promoted: 1, quarantined: 0, errors: 0 });
  });

  test('a serialization failure in retention aborts the tick too, and nothing is logged as a maintenance error', async ({
    db,
  }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: 0 });
    const id = await e.enqueue('q', 'job', {});
    await e.complete(await e.claimOne());
    // E17: the row-delete cursor reaches the task once a retention fence is settled: published by
    // this tick, settled by the next one's seal, whose retention job another session holds off (its
    // lock, 4), since a tick at REPEATABLE READ or SERIALIZABLE runs no seal.
    expect((await e.tick()).report.retention).toMatchObject({ fence_published: true, deleted: 0 });
    await settlePublished(db, e);
    // The finished task's row is in the overflow table on this clock (E17, L2).
    await e.query(`create table public.gate (n int); insert into public.gate values (0);
      create function public.touch() returns trigger language plpgsql as $$
      begin update public.gate set n = n + 1; return old; end $$;
      create trigger touch before delete on ripresa.finished_overflow for each row execute function public.touch();`);
    for (const level of ['repeatable read', 'serializable']) {
      await e.query(`begin isolation level ${level}`);
      await e.query('select n from public.gate');
      await (await db.session()).query('update public.gate set n = n + 10');
      const err = (await sqlError(e.tick())) as PgError;
      expect({ level, code: err?.code }).toEqual({ level, code: '40001' });
      await e.query('rollback');
    }
    expect(await e.query('select * from ripresa.maintenance_errors')).toEqual([]);
    expect((await e.tick()).report.retention).toMatchObject({ deleted: 1, errors: 0 });
    expect(await e.query('select id from ripresa_test.tasks where id = $1', [id])).toEqual([]);
  });

  test('a deadlock reported inside a job aborts the tick', async ({ db }) => {
    const e = await Engine.open(db);
    await e.enqueue('q', 'job', {}, { delay_ms: 1000 });
    await e.query(`create function public.deadlock() returns trigger language plpgsql as $$
      begin raise exception using errcode = '40P01', message = 'deadlock detected'; end $$;
      create trigger deadlock before update on ripresa.tasks for each row execute function public.deadlock();`);
    await e.advance(2000);
    expect(((await sqlError(e.tick())) as PgError)?.code).toBe('40P01');
    expect(await e.query("select state from ripresa.tasks where state = 'quarantined'")).toEqual([]);
  });

  test('16 rows that fail both processing and quarantine are deferred and logged, and the healthy row behind them is promoted', async ({
    db,
  }) => {
    const e = await Engine.open(db);
    await e.query(POISON);
    const poison: string[] = [];
    for (let i = 0; i < 16; i++) poison.push(await e.enqueue('q', 'job', { poison: i }, { delay_ms: 1000 }));
    // A millisecond later, so it sorts behind them: ids made in the same millisecond sort at random.
    const healthy = await e.enqueue('q', 'job', { healthy: true }, { delay_ms: 1001 });
    await e.advance(2000);
    let promoted = false;
    // Promote's share is 16 scopes a tick since E17's history and bucket jobs joined tick_jobs()
    // (rule a), against 24 before: the halvings and failed quarantines of 16 rows take more ticks.
    for (let tick = 0; tick < 6 && !promoted; tick++) {
      await e.query('begin');
      const { report } = await e.tick(60_000);
      // Every scope counted, quarantine attempts included, within the one budget below 64.
      expect(totalSubxacts(report)).toBeLessThanOrEqual(48);
      const cached = await cachedSubxacts(e.client);
      if (cached !== null) expect(cached.subxact_overflowed).toBe(false);
      await e.query('commit');
      promoted = (await e.task(healthy)).state === 'ready';
    }
    expect(promoted).toBe(true);
    const logged = await e.query<{ task_id: string; job: string; sqlstate: string }>(
      'select distinct task_id, job, sqlstate from ripresa.maintenance_errors order by task_id',
    );
    expect(logged).toEqual([...poison].sort().map((task_id) => ({ task_id, job: 'promote', sqlstate: '23514' })));
    // The poisoned rows back off instead of costing every tick: the next tick touches none of them.
    const next = await e.tick(60_000);
    expect(next.report.promote).toMatchObject({ batches: 0, errors: 0, subxacts: 0 });
    expect(next.next_due_at?.getTime()).toBeGreaterThan(e.now.getTime());
  });

  test('a quarantine stopped by a held row inside its scope is charged: 100 such rows open at most 48 scopes, each one reported', async ({
    db,
  }) => {
    const e = await Engine.open(db);
    // Promotion raises 23514 on every row; quarantine gets past its prelocks into its own scope and
    // there meets a real 55P03, a FOR UPDATE NOWAIT on a gate row another session holds. Sequences
    // don't roll back, so they count every scope entered, rolled-back ones included.
    await e.query(`
      create table public.gate (id int primary key);
      insert into public.gate values (1);
      create sequence public.batch_scopes;
      create sequence public.quarantine_scopes;
      create function public.gated() returns trigger language plpgsql as $$
      begin
        if new.state = 'quarantined' then
          perform nextval('public.quarantine_scopes');
          perform 1 from public.gate where id = 1 for update nowait;
        else
          perform nextval('public.batch_scopes');
          raise exception using errcode = '23514', message = 'gated row ' || old.id;
        end if;
        return new;
      end $$;
      create trigger gated before update on ripresa.tasks for each row execute function public.gated();`);
    await e.query(`select ripresa_v1.enqueue_many(jsonb_agg(jsonb_build_object('queue', 'q', 'task', 'job',
                     'payload', i, 'options', '{"delay_ms": 1000}'::jsonb))) from generate_series(1, 100) as i`);
    const holder = await db.session();
    await holder.query('begin');
    await holder.query('select 1 from public.gate where id = 1 for update');
    await e.advance(2000);
    await e.query('begin');
    const { report } = await e.tick(60_000);
    const entered = await e.one<{ batch: number; quarantine: number }>(`
      select (select case when is_called then last_value else 0 end from public.batch_scopes)::int as batch,
             (select case when is_called then last_value else 0 end from public.quarantine_scopes)::int as quarantine`);
    await e.query('rollback');
    await holder.query('rollback');
    expect(entered.quarantine).toBeGreaterThan(0);
    expect(report.promote).toMatchObject({ quarantined: 0, errors: 0, locked: entered.quarantine, more: true });
    expect(entered.batch + entered.quarantine).toBeLessThanOrEqual(48);
    expect({ reported: totalSubxacts(report) }).toEqual({ reported: entered.batch + entered.quarantine });
  });

  test('no job starves: with running and promote failing on every row, deadlines and retention still run in the same tick', async ({
    db,
  }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: 0, default_retry: { kind: 'none' } });
    // A finished task due for retention, and a ready one past its start deadline.
    await e.enqueue('done', 'job', {});
    await e.putQueue('done', { retention_ms: 0 });
    await e.complete(await e.claimOne('done'));
    // E17: a tick publishes the retention fence; the measured tick's seal settles it.
    expect((await e.tick()).report.retention).toMatchObject({ fence_published: true, deleted: 0 });
    const late = await e.enqueue('late', 'job', {}, { deadlines: { start_ms: 500 } });
    // 40 running and 40 scheduled rows that fail processing and quarantine alike.
    await e.query(`select ripresa_v1.enqueue_many(jsonb_agg(jsonb_build_object('queue', 'q', 'task', 'job',
                     'payload', jsonb_build_object('poison', i)))) from generate_series(1, 40) as i`);
    await e.claim('q', { limit: 40, leaseMs: 1000 });
    await e.query(`select ripresa_v1.enqueue_many(jsonb_agg(jsonb_build_object('queue', 'q', 'task', 'job',
                     'payload', jsonb_build_object('poison', i), 'options', '{"delay_ms": 500}'::jsonb))) from generate_series(1, 40) as i`);
    await e.query(POISON);
    await e.advance(2000);
    const { report } = await e.tick(60_000);
    expect(report.running).toMatchObject({ processed: 0 });
    expect((report.running?.errors as number) + (report.running?.deferred as number)).toBeGreaterThan(0);
    expect(report.promote).toMatchObject({ processed: 0 });
    expect(report.deadlines).toMatchObject({ failed: 1 });
    expect(report.retention).toMatchObject({ deleted: 1 });
    expect(totalSubxacts(report)).toBeLessThanOrEqual(48);
    expect((await e.task(late)).state).toBe('failed');
  });

  test('a lease row another transaction holds is skipped, never waited for, and reaped once released', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    await e.claimOne('q', { leaseMs: 1000 });
    const holder = await db.session();
    await holder.query('begin');
    await holder.query('select 1 from ripresa.leases where task_id = $1 for update', [id]);
    await e.advance(2000);
    await e.query("set statement_timeout = '5s'");
    const blocked = await e.tick();
    expect(blocked.report.running).toMatchObject({ processed: 0, locked: 1, errors: 0, quarantined: 0 });
    expect((await e.task(id)).state).toBe('running');
    expect(blocked.next_due_at?.getTime()).toBe(e.now.getTime());
    await holder.query('commit');
    expect((await e.tick()).report.running).toMatchObject({ reaped: 1 });
  });

  test('an attempt row another transaction holds is skipped too', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    await e.claimOne('q', { leaseMs: 1000 });
    const holder = await db.session();
    await holder.query('begin');
    await holder.query('select 1 from ripresa.attempts where task_id = $1 for update', [id]);
    await e.advance(2000);
    await e.query("set statement_timeout = '5s'");
    expect((await e.tick()).report.running).toMatchObject({ locked: 1, errors: 0 });
    await holder.query('commit');
    expect((await e.tick()).report.running).toMatchObject({ reaped: 1 });
  });

  // E06's trigger writes a child's parent when the child finishes (review F3, addendum). Here a
  // trigger of the test's own stands for it.
  const PARENT_TRIGGER = `
    create function public.child_finished() returns trigger language plpgsql as $$
    begin
      if new.parent_id is not null and new.state in ('succeeded', 'failed', 'cancelled')
         and old.state is distinct from new.state then
        update ripresa.tasks set headers = headers where id = new.parent_id;
      end if;
      return new;
    end $$;
    create trigger child_finished after update on ripresa.tasks for each row
      execute function public.child_finished();`;

  test("a child past its deadline whose parent another transaction holds is skipped by tick and claim, never waited for", async ({
    db,
  }) => {
    const e = await Engine.open(db);
    const parent = await e.enqueue('parents', 'job', {});
    const child = await e.enqueue('q', 'job', {}, { deadlines: { total_ms: 1000 } });
    await e.query('update ripresa.tasks set parent_id = $1, root_id = $1 where id = $2', [parent, child]);
    await e.query(PARENT_TRIGGER);
    await e.advance(2000);
    const holder = await db.session();
    await holder.query('begin');
    await holder.query('select 1 from ripresa.tasks where id = $1 for update', [parent]);
    await e.query("set statement_timeout = '5s'");
    expect(await e.claim('q')).toEqual([]);
    expect((await e.task(child)).state).toBe('ready');
    const blocked = await e.tick();
    expect(blocked.report.deadlines).toMatchObject({ failed: 0, locked: 1, errors: 0 });
    expect(blocked.next_due_at?.getTime()).toBe(e.now.getTime());
    await holder.query('commit');
    expect((await e.tick()).report.deadlines).toMatchObject({ failed: 1 });
    expect((await e.task(child)).state).toBe('failed');
  });
});
