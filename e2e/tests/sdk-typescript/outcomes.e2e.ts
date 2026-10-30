// What an attempt's outcome waits for: the step failures the handler survived are checkpointed
// before any outcome is written (a failure, a release), and no outcome is written without them.

import { expect, type TestDb } from '../../fixtures/index.ts';
import { attempts, enqueue, fxSummary, taskEffects, taskRow, taskState, test, waitForEffect } from './support.ts';

const WORKER = ['--queues', 'flow', '--lease', '10000', '--poll', '100'];
/** A worker whose lease is meant to run out: as short as the shared machine allows (STATUS, lease lengths in tests). */
const EXPIRING = ['--queues', 'flow', '--lease', '4000', '--poll', '100'];

async function history(db: TestDb, id: string): Promise<unknown[]> {
  const rows = await db.query<{ seq: number; name: string; value: Record<string, unknown> }>('select seq, name, value from ripresa_v1.checkpoints($1) order by seq', [id]);
  return rows.map((c) => [c.seq, c.name, Object.keys(c.value)]);
}

test.describe('typescript sdk: outcomes', () => {
  test('a result the value profile refuses fails the task only once the step failures it survived are checkpointed', { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    await typescript.worker(WORKER);
    const id = await enqueue(db, 'flow', 'survive_then_bad_result', {});
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('failed');
    expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'failed' }]); // not retried
    expect(await history(db, id)).toEqual([[0, 'a', ['error']]]); // re-review R3-2: was empty

    // Resumed, the replay throws the step's failure again instead of running the step.
    expect((await db.one<{ s: string }>('select ripresa_v1.resume($1) as s', [id])).s).toBe('resumed');
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect(await fxSummary(fx, id)).toEqual({ 'a/done@1': 1 });
  });

  test("a task whose survived step failures can't be checkpointed isn't released at shutdown: its lease runs out", { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    // put_checkpoint fails once, with an internal error, when it records a step failure.
    await db.query('create sequence public.injected_flush_failures');
    await db.query('alter function ripresa_v1.put_checkpoint(uuid, bigint, uuid, int, text, text, jsonb) rename to put_checkpoint_unwrapped');
    await db.query(`
      create function ripresa_v1.put_checkpoint(p_task_id uuid, p_epoch bigint, p_lease_token uuid, p_seq int, p_kind text, p_name text, p_value jsonb)
      returns table (status text, value jsonb) language plpgsql security definer set search_path = pg_catalog, ripresa, pg_temp as $$
      begin
        if p_value ? 'error' and nextval('public.injected_flush_failures') = 1 then
          raise exception 'injected failed checkpoint flush' using errcode = 'XX000';
        end if;
        return query select * from ripresa_v1.put_checkpoint_unwrapped(p_task_id, p_epoch, p_lease_token, p_seq, p_kind, p_name, p_value);
      end $$`);
    const a = await typescript.worker([...EXPIRING, '--grace', '0'], { name: 'ts-stopping' });
    const id = await enqueue(db, 'flow', 'survive_then_fail', { wait: true });
    await waitForEffect(fx, id, 'survived', { attempt: 1 });
    a.signal('SIGTERM');
    expect((await a.waitForExit({ timeoutMs: 15_000 })).code).toBe(0);
    expect(a.output()).toMatch(/checkpointing its step failures failed \(.*injected failed checkpoint flush.*\); not handing it back without them/);
    expect(a.output()).not.toMatch(/released for another worker/); // re-review R3-2: released, history empty

    await typescript.worker(WORKER, { name: 'ts-next' });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'lost' }, { epoch: 2, outcome: 'succeeded' }]);
  });

  // STATUS, SDK round 3: a suspension or an outcome aborts the attempt's other tracked work, stops
  // renewing for it, and is written once that work has settled. Before, a sleep waited for the step
  // (5 s, renewed) and a completion left it running unrenewed until the process exited (70).
  test("a sleep aborts a step the handler didn't await, is written once it settled, and the replay runs it again", { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    await typescript.worker(WORKER);
    const id = await enqueue(db, 'flow', 'left_running', { then: 'sleep' });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');

    expect(await taskRow(db, id)).toMatchObject({ result: 'bg' });
    expect(await fxSummary(fx, id)).toEqual({ 'bg/start@1': 1, 'bg/aborted@1': 1, 'bg/start@2': 1 });
    const aborted = await waitForEffect(fx, id, 'bg', { phase: 'aborted' });
    expect(aborted.detail).toBe('Abandoned');
    const rows = await db.query<{ seq: number; name: string; created_at: Date }>('select seq, name, created_at from ripresa.checkpoints where task_id = $1 order by seq', [id]);
    expect(rows.map((c) => [c.seq, c.name])).toEqual([[0, 'bg'], [1, 'sleep']]);
    expect(aborted.at.getTime()).toBeLessThanOrEqual((rows[1]?.created_at as Date).getTime());
    expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'suspended' }, { epoch: 2, outcome: 'succeeded' }]);
  });

  test("a completion aborts a step the handler didn't await and is written once it settled", { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    const worker = await typescript.worker(WORKER);
    const id = await enqueue(db, 'flow', 'left_running', { then: 'return' });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');

    expect(await taskRow(db, id)).toMatchObject({ result: 'returned' });
    expect(await fxSummary(fx, id)).toEqual({ 'bg/start@1': 1, 'bg/aborted@1': 1 });
    expect((await waitForEffect(fx, id, 'bg', { phase: 'aborted' })).detail).toBe('Abandoned');
    expect(await history(db, id)).toEqual([]);
    expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'succeeded' }]);
    expect(worker.running).toBe(true);
  });

  test('a race of a sleep and a step that settles only when aborted is refused, and the task finishes (re-review R3-6)', { timeout: 60_000 }, async ({ db, typescript }) => {
    // Accepted, the race held the task without bound: running, its lease renewed, no checkpoint.
    await typescript.worker(WORKER);
    const id = await enqueue(db, 'flow', 'race_stuck', {});
    await expect.poll(() => taskState(db, id), { timeout: 15_000 }).toBe('succeeded');
    expect((await taskRow(db, id)).result).toMatch(/^ValueProfileError: ctx\.race calls\[0\]: is a sleep/);
    expect((await history(db, id)).filter((c) => (c as unknown[])[1] === 'ripresa:race')).toEqual([]);
  });

  test("errors the SDK makes are stored with the shared snake_case types, and replay as the SDK's classes", { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    await typescript.worker(WORKER);
    const id = await enqueue(db, 'flow', 'sdk_types', {});
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('failed');

    // STATUS, SDK round 3: step_timeout in the step's record, value_profile as the task's error.
    const record = (await db.one<{ value: { error: Record<string, unknown> } }>('select value from ripresa_v1.checkpoints($1) where seq = 0', [id])).value.error;
    expect(record).toMatchObject({ type: 'step_timeout', class: 'StepTimeoutError', message: 'step attempt timed out after 50 ms' });
    expect((await taskRow(db, id)).error).toMatchObject({
      type: 'value_profile', message: expect.stringMatching(/^ctx\.race: takes a non-empty array/),
    });
    expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'suspended' }, { epoch: 2, outcome: 'failed' }]);
    // The class's own name, on the first run and on the replay.
    const caught = (await taskEffects(fx, id)).filter((e) => e.effect.endsWith('/caught')).map((e) => [e.attempt, e.detail]);
    expect(caught).toEqual([[1, { name: 'StepTimeoutError', timeout: true }], [2, { name: 'StepTimeoutError', timeout: true }]]);
  });
});
