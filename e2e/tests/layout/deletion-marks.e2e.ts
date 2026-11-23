// The invariant catalog and a task whose deletion has begun (tasks.deleting, B4-R3; contract
// section 8, "Retention"): the final review's slice C. Retention and purge mark only a final task's
// finished row (ripresa.finished or its overflow table, 430_tick_retention.sql and 435_purge.sql),
// so the catalog leaves out of its cardinality and provenance checks only such a task, and S fails a
// mark anywhere else (C2: at 39c776ac a mark on a running task hid its lost attempt from I5, and every
// invariant held). A batch, or a purge passing over rows another session holds, may leave any part
// of a marked task's history: its checkpoints go first, so a child wait's result can outlive its
// outcome (C1: I3 check 5 failed), and a held checkpoint can outlive its attempt (I2, I2r) or the
// patches below it (I10). The same rows on a task that isn't marked still fail.

import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';
import { patched } from '../versioning/helpers.ts';
import { receive, send, spawn, waitTasks } from '../waits/helpers.ts';
import { place, settlePublished } from './helpers.ts';

test.describe('the catalog and a task whose deletion has begun', () => {
  test('a deleting mark on a task that is not final fails S, and I5 still finds its missing attempt (final review C2)', async ({ db, invariants }) => {
    invariants.optOut('marks a running task deleting by UPDATE and deletes one of its attempts, neither of which the engine does', ['I5', 'S']);
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    const first = await e.claimOne('q');
    expect(await e.release(first)).toBe('ok');
    const second = await e.claimOne('q');
    expect(second.epoch).toBe('2');
    await invariants.expectHold();

    // The mark alone, on the live running task: S finds it (at 39c776ac nothing did).
    await e.query('update ripresa.tasks set deleting = true where id = $1', [id]);
    let report = await invariants.check();
    expect(report.failures.map((r) => [r.id, r.rows.map((row) => row.task_id)])).toEqual([['S', [id]]]);

    // Its first attempt deleted too: I5 finds it whatever the mark says (at 39c776ac every invariant held).
    await e.query('delete from ripresa.attempts where task_id = $1 and epoch = 1', [id]);
    report = await invariants.check();
    expect(report.failures.map((r) => r.id).sort()).toEqual(['I5', 'S']);
    expect(report.failures.find((r) => r.id === 'I5')?.rows.map((row) => row.task_id)).toContain(id);
    // The engine still treats it as live.
    expect((await e.renew([second]))[0]?.status).toBe('ok');
    expect((await e.task(id)).state).toBe('running');
  });

  test("a batch that deletes a parent's checkpoints and leaves its child result keeps I3 true, and the same rows on a task not marked fail it (final review C1)", async ({ db, invariants }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: 0 });
    await e.putQueue('cq', { retention_ms: 0 });
    const id = await e.enqueue('q', 'job', {});
    const parent = await e.claimOne('q');
    const child = await spawn(e, parent, 0, 'child', 'job', {}, { queue: 'cq' });
    const c = await e.claimOne('cq');
    expect(c.task_id).toBe(child.child_id as string);
    expect(await e.complete(c, { result: 1 })).toBe('ok');
    expect((await waitTasks(e, parent, 1, 'join', [c.task_id])).status).toBe('resolved');
    // 495 checkpoints in all, one batch's room: the batch deletes them and leaves the rest.
    for (let seq = 2; seq < 495; seq++) {
      expect((await e.putCheckpoint(parent, seq, 'step', `s${seq}`, { ok: seq })).status).toBe('stored');
    }
    expect(await e.complete(parent, 'done')).toBe('ok');
    expect(await e.query("select status from ripresa_v1.purge(array[$1]::uuid[], 'the child first')", [c.task_id])).toEqual([{ status: 'purged' }]);
    expect(await place(e, id)).toMatchObject({ place: 'overflow', state: 'succeeded' });
    await invariants.expectHold();

    expect((await e.tick(60_000)).report.retention).toMatchObject({ fence_published: true, deleted: 0 });
    await settlePublished(db, e);
    expect((await e.tick(60_000)).report.retention).toMatchObject({ deleted: 0, history: 495, errors: 0 });
    const left = `select t.deleting, (select count(*)::int from ripresa_test.checkpoints c where c.task_id = t.id) as checkpoints,
      (select count(*)::int from ripresa_test.attempts a where a.task_id = t.id) as attempts,
      (select count(*)::int from ripresa_test.wait_results r where r.task_id = t.id) as results from ripresa_test.tasks t where t.id = $1`;
    expect(await e.one(left, [id])).toEqual({ deleting: true, checkpoints: 0, attempts: 1, results: 1 });
    // At 39c776ac I3 check 5 reported the result without its outcome.
    await invariants.expectHold();

    // Negative control: the same rows on a task not marked.
    await e.query('update ripresa.finished_overflow set deleting = false where id = $1', [id]);
    const r = (await invariants.check({ only: ['I3'] })).results[0];
    expect(r?.status).toBe('violated');
    expect(r?.rows.map((row) => row.task_id)).toContain(id);
    await e.query('update ripresa.finished_overflow set deleting = true where id = $1', [id]);
  });

  test('a purge passing over held checkpoints leaves a holder row, a resolver row and a patch without their attempts: I2, I2r and I10 hold, and fail on a task not marked', async ({ db, invariants, sessions }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: 86_400_000 });
    const id = await e.enqueue('q', 'job', {});
    const c1 = await e.claimOne('q');
    for (const name of ['p1', 'p2', 'p3']) expect((await patched(e, c1, 0, name)).status).toBe('stored');
    expect(await receive(e, c1, 0, 'approval', 'decision')).toMatchObject({ status: 'waiting' });
    expect((await send(e, id, 'decision', { approved: true })).status).toBe('delivered');
    const c2 = await e.claimOne('q');
    expect(await receive(e, c2, 0, 'approval', 'decision')).toMatchObject({ status: 'exists' });
    expect((await e.putCheckpoint(c2, 1, 'step', 'after', { ok: 1 })).status).toBe('stored');
    expect(await e.complete(c2, 'done')).toBe('ok');
    expect(await place(e, id)).toMatchObject({ place: 'overflow', state: 'succeeded' });
    await invariants.expectHold();

    // Another session holds the last patch, the receive's outcome and the step: the purge deletes the
    // other patches and both attempts, marks the task and leaves it to retention.
    const holder = await sessions.holding('holder', 'select 1 from ripresa.checkpoints where task_id = $1 and seq = any (array[-3, 0, 1]) for update', [id]);
    expect(await e.query("select * from ripresa_v1.purge(array[$1]::uuid[], 'asked')", [id])).toEqual([{ task_id: id, status: 'scheduled' }]);
    await holder.rollback();
    expect(await e.query('select seq, to_jsonb(c) ->> \'written_by\' as by from ripresa_test.checkpoints c where task_id = $1 order by seq', [id]))
      .toEqual([{ seq: -3, by: 'holder' }, { seq: 0, by: 'resolver' }, { seq: 1, by: 'holder' }]);
    expect(await e.query('select epoch from ripresa_test.attempts where task_id = $1', [id])).toEqual([]);
    expect((await e.one<{ t: { deleting: boolean } }>('select ripresa_v1.task_detail($1) as t', [id])).t.deleting).toBe(true);
    // At 39c776ac I2, I2r and I10 reported them.
    await invariants.expectHold();

    // Negative control: the same rows on a task not marked.
    await e.query('update ripresa.finished_overflow set deleting = false where id = $1', [id]);
    const report = await invariants.check({ only: ['I2', 'I2r', 'I10'] });
    expect(report.results.map((x) => [x.id, x.status])).toEqual([['I2', 'violated'], ['I2r', 'violated'], ['I10', 'violated']]);
    await e.query('update ripresa.finished_overflow set deleting = true where id = $1', [id]);
  });

  test("a deleting task's surviving child-wait outcome is still checked for its own shape, with no child result left (RBC1)", async ({ db, invariants, sessions }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    const parent = await e.claimOne('q');
    const child = await spawn(e, parent, 0, 'child', 'job', {}, { queue: 'cq' });
    const c = await e.claimOne('cq');
    expect(c.task_id).toBe(child.child_id as string);
    expect(await e.complete(c, 'child')).toBe('ok');
    expect((await waitTasks(e, parent, 1, 'join', [c.task_id])).status).toBe('resolved');
    expect(await e.complete(parent, 'done')).toBe('ok');
    expect(await e.query("select status from ripresa_v1.purge(array[$1]::uuid[], 'the child first')", [c.task_id])).toEqual([{ status: 'purged' }]);
    await e.tick(60_000); // the final parent's cascade, before the purge
    // The purge passes over the held outcome, deletes the child result and the attempts, and marks the task.
    const holder = await sessions.holding('held-outcome', 'select 1 from ripresa.checkpoints where task_id = $1 and seq = 1 for update', [id]);
    expect(await e.query("select status from ripresa_v1.purge(array[$1]::uuid[], 'asked')", [id])).toEqual([{ status: 'scheduled' }]);
    await holder.rollback();
    expect(await place(e, id)).toMatchObject({ place: 'overflow', state: 'succeeded' });
    expect(await e.one('select deleting from ripresa.finished_overflow where id = $1', [id])).toEqual({ deleting: true });
    expect(await e.query('select * from ripresa_test.wait_results where task_id = $1', [id])).toEqual([]);
    await invariants.expectHold();

    // Outcomes the engine refuses (check_wait_checkpoint, 500_waits.sql): at 1f342e9d I3 passed each
    // of them on the marked task, since no row survived to compare with.
    const original = (await e.one<{ value: unknown }>('select value from ripresa.checkpoints where task_id = $1 and seq = 1', [id])).value;
    const malformed = [
      { mode: 'all', count: -1 },
      { mode: 'all', count: 0 },
      { mode: 'all', count: 1.5 },
      { mode: 'all', count: 1001 },
      { mode: 'all', count: 1, extra: true },
      { mode: 'first', count: 1, index: -1 },
      { mode: 'first', count: 1, index: 0.5 },
      { mode: 'first', count: 1, index: 1000 },
      { mode: 'first', count: 2, index: 0 },
      { mode: 'first', count: 1, index: '0' },
      { mode: 'any', count: 1 },
      [1],
    ];
    const missed: unknown[] = [];
    try {
      for (const value of malformed) {
        await e.query('update ripresa.checkpoints set value = $2 where task_id = $1 and seq = 1', [id, JSON.stringify({ outcome: 'value', value })]);
        const r = (await invariants.check({ only: ['I3'] })).results[0];
        if (r?.status !== 'violated' || !r.rows.some((row) => row.task_id === id)) missed.push(value);
      }
      // Well-formed outcomes with no result left stay legal.
      for (const value of [{ mode: 'all', count: 1 }, { mode: 'all', count: 1000 }, { mode: 'first', count: 1, index: 999 }]) {
        await e.query('update ripresa.checkpoints set value = $2 where task_id = $1 and seq = 1', [id, JSON.stringify({ outcome: 'value', value })]);
        expect([value, (await invariants.check({ only: ['I3'] })).results[0]?.status]).toEqual([value, 'holds']);
      }
    } finally {
      await e.query('update ripresa.checkpoints set value = $2 where task_id = $1 and seq = 1', [id, JSON.stringify(original)]);
    }
    expect(missed).toEqual([]);
    await invariants.expectHold();
  });
});
