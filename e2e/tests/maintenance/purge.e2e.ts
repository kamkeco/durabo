// purge (E17): an administrator deletes finished tasks before their time, through retention's own
// statement, so a purged task's idempotency key stays reserved until greatest(deletion, expire_at)
// plus its retention. Each task and its reservation are taken without waiting; a task whose
// history doesn't fit the call's row budget is scheduled (expire_at now) for the retention job.
// Contract: "Upgrades and history (E17)", "Purging finished tasks"; "Roles, privileges and audit".

import { expect, test } from '../../fixtures/index.ts';
import { Engine, sqlError } from '../engine/helpers.ts';
import { quoteIdent, withRoles } from '../security/helpers.ts';

const DAY = 86_400_000;
// ripresa.max_ts(), and a second before it: a week's retention from then saturates to max_ts().
const MAX_TS = '9999-12-31T00:00:00.000Z';
const EVE = '9999-12-30T23:59:59.000Z';

type Row = { task_id: string; status: string };

async function purge(e: Engine, ids: string[], reason = 'a data subject asked'): Promise<Row[]> {
  return e.query<Row>('select * from ripresa_v1.purge($1::uuid[], $2)', [ids, reason]);
}

/** A task enqueued with `key`, claimed and completed: one attempt of history. */
async function finished(e: Engine, key: string | null, checkpoints = 0): Promise<string> {
  const id = await e.enqueue('q', 'job', {}, key === null ? {} : { idempotency_key: key });
  const lease = await e.claimOne();
  expect(lease.task_id).toBe(id);
  if (checkpoints > 0) {
    await e.query(
      `insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
       select $1, g, 'step', 's', '{"ok": 1}', 1, ripresa.now() from generate_series(0, $2::int - 1) as g`,
      [id, checkpoints],
    );
  }
  expect(await e.complete(lease)).toBe('ok');
  return id;
}

async function reservation(e: Engine, key: string): Promise<{ task_id: string; expires_at: Date | null } | undefined> {
  return (await e.query<{ task_id: string; expires_at: Date | null }>("select task_id, expires_at from ripresa.idempotency_keys where queue = 'q' and key = $1", [key]))[0];
}

test.describe('purge', () => {
  test('purge deletes finished tasks with their history now, keeps their keys reserved, and says what it did with each: purged, kept, locked, not_finished or not_found', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: DAY });
    const done = await finished(e, 'done', 3);
    const plain = await finished(e, null);
    const finishedAt = e.now.getTime();
    // E06's keep rule: a finished child whose parent runs and hasn't recorded it.
    const parent = await e.enqueue('q', 'job', {});
    const lease = await e.claimOne();
    const child = (await e.one<{ child_id: string }>("select child_id from ripresa_v1.spawn($1, $2, $3, 0, 'c', 'job', '{}', '{}')", [lease.task_id, lease.epoch, lease.lease_token])).child_id;
    expect(await e.complete(await e.claimOne())).toBe('ok');
    // Another transaction holds a finished task, and the reservation of another.
    const heldTask = await finished(e, null);
    const heldKey = await finished(e, 'held');
    const s = await db.session();
    await s.query('begin');
    // A finished task's row is in ripresa.finished or the overflow table (E17, L2).
    await s.query('select 1 from ripresa.finished where id = $1 for update', [heldTask]);
    await s.query('select 1 from ripresa.finished_overflow where id = $1 for update', [heldTask]);
    await s.query("select 1 from ripresa.idempotency_keys where queue = 'q' and key = 'held' for update");
    const ready = await e.enqueue('q', 'job', {});
    const missing = '00000000-0000-4000-8000-000000000001';

    await e.advance(60_000);
    await e.query("select set_config('ripresa.on_behalf_of', 'alice', false)");
    const ids = [done, plain, parent, child, heldTask, heldKey, ready, missing, done];
    const rows = await purge(e, ids, 'a data subject asked');
    await s.query('rollback');
    const expected: Record<string, string> = {
      [done]: 'purged',
      [plain]: 'purged',
      [parent]: 'not_finished',
      [child]: 'kept',
      [heldTask]: 'locked',
      [heldKey]: 'locked',
      [ready]: 'not_finished',
      [missing]: 'not_found',
    };
    // One row per distinct id, in id order.
    expect(rows).toEqual(Object.keys(expected).sort().map((id) => ({ task_id: id, status: expected[id] })));

    // Gone with their history; the others untouched, their expire_at too.
    const left = await e.query<{ id: string }>('select id from ripresa_test.tasks where id = any ($1::uuid[]) order by id', [ids]);
    expect(left.map((r) => r.id)).toEqual([parent, child, heldTask, heldKey, ready].sort());
    for (const table of ['checkpoints', 'attempts']) {
      expect(await e.query(`select 1 from ripresa_test.${table} where task_id = any ($1::uuid[])`, [[done, plain]])).toEqual([]);
    }
    expect((await e.query<{ n: number }>("select count(*)::int as n from ripresa_test.tasks where id = any ($1::uuid[]) and expire_at = finished_at + interval '1 day'", [[child, heldTask, heldKey]]))[0]?.n).toBe(3);

    // The purged key stays reserved until expire_at plus the task's retention, as if retention had
    // deleted it now: enqueueing it again returns the purged task.
    expect((await reservation(e, 'done'))?.expires_at?.getTime()).toBe(finishedAt + 2 * DAY);
    expect(await e.one('select task_id, created from ripresa_v1.enqueue($1, $2, $3, $4)', ['q', 'job', '{}', JSON.stringify({ idempotency_key: 'done' })])).toEqual({
      task_id: done,
      created: false,
    });

    // One audit row for each task purged, like cancel's: who, for whom, and why.
    const audit = await e.query<{ actor: string; on_behalf_of: string | null; task_id: string; details: Record<string, unknown> }>(
      "select actor, on_behalf_of, task_id, details from ripresa.audit where action = 'purge' order by task_id",
    );
    const actor = (await e.one<{ u: string }>('select session_user as u')).u;
    expect(audit).toEqual(
      [done, plain].sort().map((id) => ({
        actor,
        on_behalf_of: 'alice',
        task_id: id,
        details: { status: 'purged', reason: 'a data subject asked', queue: 'q', task: 'job', state: 'succeeded' },
      })),
    );
    // Once the other transaction lets go, the task it held is purged.
    expect(await purge(e, [heldTask, heldKey])).toEqual([heldTask, heldKey].sort().map((id) => ({ task_id: id, status: 'purged' })));
  });

  test("a task whose history doesn't fit the call's row budget is scheduled: its expire_at is now and it joins the row-delete cursor's due list, its history untouched", async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: DAY });
    const small = await finished(e, 'small');
    const big = await finished(e, 'big', 10_001);
    await e.advance(60_000);
    expect(await purge(e, [big, small])).toEqual([small, big].map((id) => ({ task_id: id, status: id === small ? 'purged' : 'scheduled' })));
    expect(await e.query('select id, expire_at from ripresa_test.tasks where id = any ($1::uuid[]) order by id', [[small, big]])).toEqual([{ id: big, expire_at: e.now }]);
    expect(await e.query('select task_id, expire_at from ripresa.retention_due where task_id = $1', [big])).toEqual([{ task_id: big, expire_at: e.now }]);
    expect((await e.one<{ n: number }>('select count(*)::int as n from ripresa_test.checkpoints where task_id = $1', [big])).n).toBe(10_001);
    expect((await e.one<{ n: number }>('select count(*)::int as n from ripresa.purge_expiry where task_id = $1', [big])).n).toBe(1);
  });

  test("a task whose history doesn't fit the call's row budget is scheduled: its expire_at is now, the retention job deletes it in batches, and its key stays reserved as long as it would have", async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: DAY });
    // In id order: one attempt; one attempt and 10,001 checkpoints, past the budget of 10,000; one
    // attempt, after a call whose budget the second task's count used up.
    const small = await finished(e, 'small');
    const big = await finished(e, 'big', 10_001);
    const after = await finished(e, 'after');
    const finishedAt = e.now.getTime();
    await e.advance(60_000);
    expect(await purge(e, [after, big, small])).toEqual([
      { task_id: small, status: 'purged' },
      { task_id: big, status: 'scheduled' },
      { task_id: after, status: 'scheduled' },
    ]);
    // Scheduled: still here with all its history, due now.
    expect(await e.query('select id, expire_at from ripresa_test.tasks where id = any ($1::uuid[]) order by id', [[big, after]])).toEqual([
      { id: big, expire_at: e.now },
      { id: after, expire_at: e.now },
    ]);
    expect((await e.one<{ n: number }>('select count(*)::int as n from ripresa_test.checkpoints where task_id = $1', [big])).n).toBe(10_001);
    expect((await e.query<{ status: string }>("select details ->> 'status' as status from ripresa.audit where action = 'purge' order by task_id")).map((r) => r.status)).toEqual([
      'purged',
      'scheduled',
      'scheduled',
    ]);

    // The retention job takes them at once and deletes the history a batch at a time.
    let ticks = 0;
    while ((await e.query('select 1 from ripresa_test.tasks where id = any ($1::uuid[])', [[big, after]])).length > 0 && ticks < 40) {
      ticks++;
      const r = (await e.tick(1)).report.retention as { deleted: number; history: number };
      expect(r.history + r.deleted).toBeLessThanOrEqual(500);
      await e.advance(1000);
    }
    expect(ticks).toBeGreaterThan(10);
    expect(await e.query('select 1 from ripresa_test.tasks where id = any ($1::uuid[])', [[small, big, after]])).toEqual([]);
    expect(await e.query('select 1 from ripresa_test.checkpoints where task_id = $1', [big])).toEqual([]);
    expect(await e.query('select 1 from ripresa.purge_expiry')).toEqual([]);
    // Each key reserved until its task's own expire_at plus its retention, as if retention had
    // deleted it: what the purge moved didn't shorten it.
    for (const [key, id] of [['small', small], ['big', big], ['after', after]] as const) {
      expect({ key, ...(await reservation(e, key)) }).toEqual({ key, task_id: id, expires_at: new Date(finishedAt + 2 * DAY) });
    }
    expect(await e.one('select task_id, created from ripresa_v1.enqueue($1, $2, $3, $4)', ['q', 'job', '{}', JSON.stringify({ idempotency_key: 'big' })])).toEqual({
      task_id: big,
      created: false,
    });
  });

  test("at max_ts(), a task purge schedules gets its finished_at as its expire_at, since one at the bound never passes, and the retention job deletes it; its key's reservation runs out at the bound", async ({
    db,
    sessions,
  }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: 7 * DAY });
    // Completed a second before max_ts() with a week's retention: its expire_at saturates to max_ts().
    await e.setNow(EVE);
    const id = await finished(e, 'late');
    expect(await e.query('select finished_at, expire_at from ripresa_test.tasks where id = $1', [id])).toEqual([
      { finished_at: new Date(EVE), expire_at: new Date(MAX_TS) },
    ]);

    // At max_ts() another session holds its attempt, so purge can't delete its history: scheduled.
    await e.setNow(MAX_TS);
    const holder = await sessions.holding('holder', 'select 1 from ripresa.attempts where task_id = $1 for update', [id]);
    expect(await purge(e, [id])).toEqual([{ task_id: id, status: 'scheduled' }]);
    await holder.rollback();
    // Brought forward to its finished_at, a retention of 0, not to now, which as an expire_at never passes.
    expect(await e.query('select expire_at from ripresa_test.tasks where id = $1', [id])).toEqual([{ expire_at: new Date(EVE) }]);

    // The retention job deletes it at once (E17: the row-delete cursor, once the fence the first
    // tick publishes is settled by the next). Its key's reservation, a week past the bound,
    // saturates to max_ts() and runs out there, as a lease does: dropped in the same tick.
    expect((await e.tick(60_000)).report.retention).toMatchObject({ fence_published: true, deleted: 0 });
    expect((await e.tick(60_000)).report.retention).toMatchObject({ deleted: 1, keys_expired: 1, errors: 0 });
    expect(await e.query('select 1 from ripresa_test.tasks where id = $1', [id])).toEqual([]);
    expect(await reservation(e, 'late')).toBeUndefined();
    expect(await e.query('select 1 from ripresa.purge_expiry')).toEqual([]);
  });

  test('only an administrator may purge, at most 1,000 ids a call and with a reason', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: DAY });
    const id = await finished(e, null);
    await withRoles(db, ['producer', 'worker', 'observer', 'administrator'], async (roles) => {
      await db.query('select * from ripresa_v1.configure_grants($1)', [
        JSON.stringify({ producer: [roles.producer], worker: [roles.worker], observer: [roles.observer], administrator: [roles.administrator] }),
      ]);
      const s = await db.session();
      await s.query("select set_config('ripresa.fake_now', $1, false)", [e.now.toISOString()]);
      for (const role of ['producer', 'worker', 'observer'] as const) {
        await s.query(`set session authorization ${quoteIdent(roles[role] ?? '')}`);
        expect({ role, code: (await sqlError(s.query("select * from ripresa_v1.purge(array[$1::uuid], 'r')", [id])))?.code }).toEqual({ role, code: '42501' });
      }
      await s.query(`set session authorization ${quoteIdent(roles.administrator ?? '')}`);
      const invalid = async (sql: string, params: unknown[]) => {
        const error = await sqlError(s.query(sql, params));
        return [error?.code, error?.message];
      };
      expect(await invalid('select * from ripresa_v1.purge(null, $1)', ['r'])).toEqual(['22023', 'task_ids: must not be null']);
      expect(await invalid('select * from ripresa_v1.purge(array(select gen_random_uuid() from generate_series(1, 1001)), $1)', ['r'])).toEqual([
        '22023',
        'task_ids: at most 1000 ids a call',
      ]);
      expect(await invalid('select * from ripresa_v1.purge(array[$1::uuid, null], $2)', [id, 'r'])).toEqual(['22023', 'task_ids: must not hold null']);
      expect(await invalid('select * from ripresa_v1.purge(array[$1::uuid], null)', [id])).toEqual(['22023', 'reason: must be text of 1 to 1000 bytes']);
      expect(await invalid("select * from ripresa_v1.purge(array[$1::uuid], '')", [id])).toEqual(['22023', 'reason: must be text of 1 to 1000 bytes']);
      expect(await e.query('select 1 from ripresa_test.tasks where id = $1', [id])).toHaveLength(1);
      const thousand = (await s.query<{ status: string }>('select status from ripresa_v1.purge(array(select gen_random_uuid() from generate_series(1, 999)) || $1::uuid, $2)', [id, 'r'])).rows;
      expect(thousand.filter((r) => r.status === 'purged')).toHaveLength(1);
      expect(thousand.filter((r) => r.status === 'not_found')).toHaveLength(999);
      await s.query('reset session authorization');
      expect(await db.query("select actor, task_id from ripresa.audit where action = 'purge'")).toEqual([{ actor: roles.administrator, task_id: id }]);
    });
  });
});
