// Patches (E11): ripresa_v1.patched and replay_outline (contract section "Changing workflow code
// (E11)", "Patches"; design docs/design/versioning.md, section 2.1). A patch is a change id the run
// records at a negative seq, outside the operations' numbering; patched refuses to record one while
// the run holds a checkpoint at its k or later, and decides that at READ COMMITTED only.

import { expect, test } from '../../fixtures/index.ts';
import { Engine, type PgError, sqlError } from '../engine/helpers.ts';
import { LEVELS, continueAsNew, sessionAt } from '../waits/helpers.ts';
import { PATCHED_SQL, PUT_SQL, history, outline, patched, patchedArgs, stepArgs } from './helpers.ts';

const NONE = { seq: null, kind: null, name: null };

async function running(db: Parameters<typeof Engine.open>[0]) {
  const e = await Engine.open(db);
  const id = await e.enqueue('q', 'job', {});
  const l = await e.claimOne('q');
  // No progress deadline: put_checkpoint then changes no task tuple, the case the guard must hold in.
  expect(await e.one('select progress_ms from ripresa.tasks where id = $1', [id])).toEqual({ progress_ms: null });
  return { e, id, l };
}

test.describe('patched records a change id outside the numbering', () => {
  test('stored at the next negative seq, exists for a recorded id at any k, conflict at or after k; checkpoints() never returns one', async ({
    db,
  }) => {
    const { e, id, l } = await running(db);
    expect(await outline(e, id)).toEqual({ last_seq: -1, patches: [] });
    expect(await patched(e, l, 0, 'p1')).toEqual({ status: 'stored', seq: 0, kind: 'patch', name: 'p1' });
    // The first call of an id decides for the run: a repeat answers exists with the k it was taken at.
    expect(await patched(e, l, 0, 'p1')).toEqual({ status: 'exists', seq: 0, kind: 'patch', name: 'p1' });
    await e.putCheckpoint(l, 0, 'step', 'a', { ok: 0 });
    expect(await patched(e, l, 5, 'p1')).toEqual({ status: 'exists', seq: 0, kind: 'patch', name: 'p1' });
    // A new id at a k the run has passed: conflict, naming the lowest checkpoint at k or later.
    expect(await patched(e, l, 0, 'p2')).toEqual({ status: 'conflict', seq: 0, kind: 'step', name: 'a' });
    await e.putCheckpoint(l, 3, 'step', 'd', { ok: 3 });
    expect(await patched(e, l, 1, 'p2')).toEqual({ status: 'conflict', seq: 3, kind: 'step', name: 'd' });
    expect(await patched(e, l, 4, 'p2')).toEqual({ status: 'stored', seq: 4, kind: 'patch', name: 'p2' });
    // Names starting ripresa: are the SDK's, and the engine records them like any other.
    expect(await patched(e, l, 4, 'ripresa:sdk')).toEqual({ status: 'stored', seq: 4, kind: 'patch', name: 'ripresa:sdk' });
    expect(await history(e, id)).toEqual([
      { seq: -3, kind: 'patch', name: 'ripresa:sdk', value: { seq: 4 } },
      { seq: -2, kind: 'patch', name: 'p2', value: { seq: 4 } },
      { seq: -1, kind: 'patch', name: 'p1', value: { seq: 0 } },
      { seq: 0, kind: 'step', name: 'a', value: { ok: 0 } },
      { seq: 3, kind: 'step', name: 'd', value: { ok: 3 } },
    ]);
    expect(await outline(e, id)).toEqual({ last_seq: 3, patches: ['p1', 'p2', 'ripresa:sdk'] });
    expect((await e.checkpoints(id)).map((c) => c.seq)).toEqual([0, 3]);
    // stored, exists and conflict end no attempt.
    expect((await e.task(id)).state).toBe('running');
    expect(await e.attempts(id)).toMatchObject([{ epoch: '1', outcome: 'running' }]);
  });

  test('fenced like put_checkpoint: an expired lease, another token or another epoch is lease_lost, and nothing is written', async ({
    db,
  }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    const l = await e.claimOne('q', { leaseMs: 5_000 });
    expect(await patched(e, { ...l, lease_token: '00000000-0000-4000-8000-000000000001' }, 0, 'p')).toEqual({ status: 'lease_lost', ...NONE });
    expect(await patched(e, { ...l, epoch: 2 }, 0, 'p')).toEqual({ status: 'lease_lost', ...NONE });
    // The fence clock, read after the task's row lock, has passed the lease's expiry.
    await e.advance(5_000);
    expect(await patched(e, l, 0, 'p')).toEqual({ status: 'lease_lost', ...NONE });
    expect(await history(e, id)).toEqual([]);
  });

  test('arguments are checked before anything: the name rule, the seq and the lease arguments (22023)', async ({ db }) => {
    const { e, id, l } = await running(db);
    for (const [seq, name] of [
      [0, '-x'],
      [0, ''],
      [0, 'x'.repeat(129)],
      [0, 'a b'],
      [-1, 'x'],
    ] as const) {
      expect([seq, name, (await sqlError(patched(e, l, seq, name)))?.code]).toEqual([seq, name, '22023']);
    }
    expect((await sqlError(e.query(PATCHED_SQL, [null, l.epoch, l.lease_token, 0, 'x'])))?.code).toBe('22023');
    expect((await sqlError(e.query(PATCHED_SQL, [l.task_id, 0, l.lease_token, 0, 'x'])))?.code).toBe('22023');
    expect(await patched(e, l, 2147483647, 'x'.repeat(128))).toMatchObject({ status: 'stored', seq: 2147483647 });
    expect(await history(e, id)).toHaveLength(1);
  });
});

test.describe("patched's guard reads what is committed (progress_ms unset, so a checkpoint changes no task row)", () => {
  test('READ COMMITTED: a writer holding the task row lock is waited for, and its checkpoint at k is a conflict', async ({ db, sessions }) => {
    const { e, id, l } = await running(db);
    const writer = await sessionAt(sessions, 'writer', 'read committed');
    const caller = await sessionAt(sessions, 'patched', 'read committed');
    await writer.begin();
    expect(await writer.query(PUT_SQL, stepArgs(l, 1, 'b'))).toEqual([{ status: 'stored', value: { ok: 1 } }]);
    const pending = caller.start(PATCHED_SQL, patchedArgs(l, 1, 'p'));
    await caller.expectBlocked({ by: writer, on: 'transactionid' });
    await writer.commit();
    expect(await pending).toEqual([{ status: 'conflict', seq: 1, kind: 'step', name: 'b' }]);
    expect(await history(e, id)).toEqual([{ seq: 1, kind: 'step', name: 'b', value: { ok: 1 } }]);
  });

  test('READ COMMITTED, the other order: the patch is stored, and the writer that waited for it follows it', async ({ db, sessions }) => {
    const { e, id, l } = await running(db);
    const writer = await sessionAt(sessions, 'writer', 'read committed');
    const caller = await sessionAt(sessions, 'patched', 'read committed');
    await caller.begin();
    expect(await caller.query(PATCHED_SQL, patchedArgs(l, 1, 'p'))).toEqual([{ status: 'stored', seq: 1, kind: 'patch', name: 'p' }]);
    const pending = writer.start(PUT_SQL, stepArgs(l, 1, 'b'));
    await writer.expectBlocked({ by: caller, on: 'transactionid' });
    await caller.commit();
    expect(await pending).toEqual([{ status: 'stored', value: { ok: 1 } }]);
    expect(await history(e, id)).toEqual([
      { seq: -1, kind: 'patch', name: 'p', value: { seq: 1 } },
      { seq: 1, kind: 'step', name: 'b', value: { ok: 1 } },
    ]);
    // The patch committed first: its row is older than the step's.
    const order = await e.query<{ seq: number }>('select seq from ripresa.checkpoints where task_id = $1 order by xmin::text::bigint', [id]);
    expect(order.map((r) => r.seq)).toEqual([-1, 1]);
  });

  for (const level of LEVELS.filter((x) => x !== 'read committed')) {
    test(`${level}: refused with 25000 before it reads anything, so a stale snapshot can't store a patch past a committed checkpoint`, async ({
      db,
      sessions,
    }) => {
      const { e, id, l } = await running(db);
      const caller = await sessionAt(sessions, 'patched', level);
      // The caller's snapshot predates the writer's commit (Astra's probe: without the refusal, the
      // stale read misses the step at k, and the patch and the step both commit).
      await caller.begin();
      await caller.query('select 1');
      expect(await e.putCheckpoint(l, 1, 'step', 'b', { ok: 1 })).toEqual({ status: 'stored', value: { ok: 1 } });
      const err = (await sqlError(caller.query(PATCHED_SQL, patchedArgs(l, 1, 'p')))) as PgError & { detail?: string };
      expect(err?.code).toBe('25000');
      expect(err?.message).toContain(`patched must run at READ COMMITTED, not ${level}`);
      await caller.rollback();
      // Refused with nothing to decide too, and with arguments it would refuse: the level comes first.
      await caller.begin();
      expect((await sqlError(caller.query(PATCHED_SQL, patchedArgs(l, 2, 'q'))))?.code).toBe('25000');
      await caller.rollback();
      await caller.begin();
      expect((await sqlError(caller.query(PATCHED_SQL, patchedArgs(l, -1, '-'))))?.code).toBe('25000');
      await caller.rollback();
      expect(await history(e, id)).toEqual([{ seq: 1, kind: 'step', name: 'b', value: { ok: 1 } }]);
      expect((await e.task(id)).state).toBe('running');
      // The same call at READ COMMITTED answers conflict.
      expect(await patched(e, l, 1, 'p')).toEqual({ status: 'conflict', seq: 1, kind: 'step', name: 'b' });
    });
  }
});

test.describe("patched's quarantine and its bound", () => {
  test('a corrupt stored patch quarantines the task; after a lost reply the same call gets quarantined again, any other lease_lost', async ({
    db,
  }) => {
    const { e, id, l } = await running(db);
    expect((await patched(e, l, 1, 'p')).status).toBe('stored');
    await e.query(`update ripresa.checkpoints set value = '{"seq": "one"}' where task_id = $1 and seq = -1`, [id]);
    expect(await patched(e, l, 1, 'p')).toEqual({ status: 'quarantined', ...NONE });
    const t = await e.task(id);
    expect(t.state).toBe('quarantined');
    expect(t.error).toEqual({
      type: 'corrupt_checkpoint',
      message: 'checkpoints[-1].value.seq: must be an integer from 0 to 2147483647',
      seq: -1,
      kind: 'patch',
      name: 'p',
    });
    expect(await e.one('select outcome, operation, response_status from ripresa.attempts where task_id = $1', [id])).toEqual({
      outcome: 'quarantined',
      operation: 'patched',
      response_status: 'quarantined',
    });
    // The reply was lost: the worker repeats the call. The same arguments get the recorded
    // response; other arguments, or another call, lease_lost.
    expect((await patched(e, l, 1, 'p')).status).toBe('quarantined');
    expect((await patched(e, l, 2, 'p')).status).toBe('lease_lost');
    expect((await patched(e, l, 1, 'q')).status).toBe('lease_lost');
    expect((await e.putCheckpoint(l, 1, 'step', 'x', { ok: 1 })).status).toBe('lease_lost');
    expect(await history(e, id)).toEqual([{ seq: -1, kind: 'patch', name: 'p', value: { seq: 'one' } }]);
  });

  test("a run's 1,001st patch raises RP003 (CONSTRAINT max_task_patches), writing nothing; the CHECK holds the rows to -1 to -1000", async ({
    db,
  }) => {
    const { e, id, l } = await running(db);
    await e.query(
      `insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
       select $1, -n, 'patch', 'p' || n, '{"seq": 0}', $2, ripresa.now() from generate_series(1, 999) as n`,
      [id, l.epoch],
    );
    expect(await patched(e, l, 0, 'p1000')).toEqual({ status: 'stored', seq: 0, kind: 'patch', name: 'p1000' });
    for (let i = 0; i < 2; i++) {
      const err = (await sqlError(patched(e, l, 0, 'p1001'))) as PgError & { constraint?: string };
      expect([err?.code, err?.constraint]).toEqual(['RP003', 'max_task_patches']);
    }
    // A recorded id still answers.
    expect((await patched(e, l, 0, 'p7')).status).toBe('exists');
    expect(await e.one('select count(*)::int as n, min(seq) as low from ripresa.checkpoints where task_id = $1', [id])).toEqual({
      n: 1000,
      low: -1000,
    });
    expect((await outline(e, id)).patches.slice(-2)).toEqual(['p999', 'p1000']);
    const insert = (seq: number, kind: string) =>
      sqlError(
        e.query(
          `insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at) values ($1, $2, $3, 'x', '{"seq": 0}', $4, ripresa.now())`,
          [id, seq, kind, l.epoch],
        ),
      );
    expect((await insert(-1001, 'patch'))?.code).toBe('23514');
    expect((await insert(5, 'patch'))?.code).toBe('23514');
    expect((await insert(-1, 'step'))?.code).toBe('23514');
    expect((await e.task(id)).state).toBe('running');
  });
});

test.describe("a run's history, patches included", () => {
  test('replay_outline: the highest seq of 0 or more and the patches in the order taken, read without a lease', async ({ db }) => {
    const { e, id, l } = await running(db);
    expect(await outline(e, id)).toEqual({ last_seq: -1, patches: [] });
    expect((await patched(e, l, 0, 'zeta')).status).toBe('stored');
    expect(await outline(e, id)).toEqual({ last_seq: -1, patches: ['zeta'] });
    for (let seq = 0; seq < 3; seq++) await e.putCheckpoint(l, seq, 'step', `s${seq}`, { ok: seq });
    expect((await patched(e, l, 3, 'alpha')).status).toBe('stored');
    expect(await outline(e, id)).toEqual({ last_seq: 2, patches: ['zeta', 'alpha'] });
    // The lease gone, the outline still reads.
    expect(await e.complete(l, 'done')).toBe('ok');
    expect(await outline(e, id)).toEqual({ last_seq: 2, patches: ['zeta', 'alpha'] });
    expect(await outline(e, '00000000-0000-4000-8000-000000000099')).toEqual({ last_seq: -1, patches: [] });
    expect((await sqlError(e.query('select * from ripresa_v1.replay_outline(null)')))?.code).toBe('22023');
  });

  test("continue_as_new deletes the run's patches with its checkpoints, and the next run takes its patches anew", async ({ db }) => {
    const { e, id, l } = await running(db);
    expect((await patched(e, l, 0, 'p')).status).toBe('stored');
    await e.putCheckpoint(l, 0, 'step', 'a', { ok: 0 });
    expect((await continueAsNew(e, l, { n: 2 })).status).toBe('continued');
    expect(await history(e, id)).toEqual([]);
    expect(await outline(e, id)).toEqual({ last_seq: -1, patches: [] });
    const next = await e.claimOne('q');
    expect(await patched(e, next, 0, 'p')).toEqual({ status: 'stored', seq: 0, kind: 'patch', name: 'p' });
    expect(await history(e, id)).toEqual([{ seq: -1, kind: 'patch', name: 'p', value: { seq: 0 } }]);
  });

  test("retention deletes a finished task's patches with the rest of its history", async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: 0 });
    const id = await e.enqueue('q', 'job', {});
    const l = await e.claimOne('q');
    expect((await patched(e, l, 0, 'p')).status).toBe('stored');
    await e.putCheckpoint(l, 0, 'step', 'a', { ok: 0 });
    expect(await e.complete(l, 'done')).toBe('ok');
    await e.advance(1_000);
    // E17: the tick that publishes the retention fence, then the one whose seal settles it.
    await e.tick(10_000);
    await e.tick(10_000);
    expect(await e.query('select id from ripresa_test.tasks where id = $1', [id])).toEqual([]);
    expect(await e.query('select seq from ripresa.checkpoints where task_id = $1', [id])).toEqual([]);
  });
});
