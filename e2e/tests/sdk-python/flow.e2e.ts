// Control flow and replay in the Python SDK: suspensions that user code can't swallow (Absurd's
// e13 "swallow" probe, research/opus/bench/e13_misc.py), nondeterminism, step retries and
// timeouts, absolute sleeps, paged replays, and step identities by sequence number.

import { expect, test } from '../../fixtures/index.ts';
import { enqueue, fxSummary, seconds, taskEffects, taskRow, taskState } from './support.ts';

const WORKER = ['--queues', 'flow', '--lease', '10', '--concurrency', '2', '--poll', '0.1'];

test.describe('python sdk: control flow', () => {
  for (const task of ['swallow', 'swallow_sync']) {
    test(`except Exception around ctx.sleep can't fail the task or run the next step early (${task})`, { timeout: 60_000 }, async ({ db, fx, python }) => {
      await python.worker(WORKER);
      const id = await enqueue(db, 'flow', task, { secs: 2 });

      await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');

      // No "swallowed" effect: the suspension went past `except Exception`. t0 ran once, before.
      expect(await fxSummary(fx, id)).toEqual({ 't0/done@1': 1, 'after/done@2': 1 });
      const effects = await taskEffects(fx, id);
      const t0 = effects.find((e) => e.effect.endsWith('/t0'));
      const after = effects.find((e) => e.effect.endsWith('/after'));
      if (!t0 || !after) throw new Error('missing effects');
      expect(seconds(t0.at, after.at)).toBeGreaterThan(1.99);
      expect(await taskRow(db, id)).toMatchObject({ failures: 0, result: 'done' });
    });
  }

  test('after a suspension, every further durable call raises without running anything', { timeout: 60_000 }, async ({ db, fx, python }) => {
    await python.worker(WORKER);
    const id = await enqueue(db, 'flow', 'swallow_base', { secs: 1 });

    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');

    // The handler caught BaseException around the sleep and called a step: the step didn't run
    // in attempt 1. It ran once, in attempt 2, after the sleep.
    expect(await fxSummary(fx, id)).toEqual({ 't0/done@1': 1, 'caught/done@1': 1, 'after/done@2': 1 });
    expect(await taskRow(db, id)).toMatchObject({ failures: 0, result: 'done' });
  });

  test('a replay that meets another step at a seq quarantines the task with the difference', { timeout: 60_000 }, async ({ db, python }) => {
    const worker = await python.worker(WORKER);
    const id = await enqueue(db, 'flow', 'diverge', { secs: 0.2 });

    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('quarantined');

    expect((await taskRow(db, id)).error).toMatchObject({
      type: 'nondeterminism',
      seq: 0,
      replayed: { kind: 'step', name: 'b' },
      recorded: { kind: 'step', name: 'a' },
    });
    // The difference by seq, kind and name: the recorded value stays out of the error.
    expect((await taskRow(db, id)).error).not.toHaveProperty('recorded.value');
    expect((await taskRow(db, id)).error?.message).toBe("replay diverged at seq 0: the code ran step 'b', the history has step 'a' there");
    // Exactly the contract's members ("Changing workflow code (E11)", Nondeterminism's reason).
    expect(Object.keys((await taskRow(db, id)).error ?? {}).sort()).toEqual(['message', 'recorded', 'replayed', 'seq', 'type']);
    await worker.waitForLine(/ERROR ripresa\.worker: task \S+ quarantined: replay diverged at seq 0/);
    const attempts = await db.query<{ outcome: string }>('select outcome from ripresa_test.attempts where task_id = $1 order by epoch', [id]);
    expect(attempts.map((a) => a.outcome)).toEqual(['suspended', 'quarantined']);
  });

  for (const page of [500, 1]) {
    test(`a replay that returns before the end of its history is quarantined, not completed (page ${page})`, { timeout: 60_000 }, async ({ db, python }) => {
      const worker = await python.worker([...WORKER, '--page', String(page)]);
      const id = await enqueue(db, 'flow', 'shrink', { secs: 0.2 });
      await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('quarantined');
      expect((await taskRow(db, id)).error).toMatchObject({
        type: 'nondeterminism',
        seq: 1,
        replayed: { kind: 'return' },
        recorded: { kind: 'step', name: 'b' },
        message: "replay diverged at seq 1: the handler returned, the history has step 'b' there",
      });
      expect((await taskRow(db, id)).result).toBeNull();
      await worker.waitForLine(/ERROR ripresa\.worker: task \S+ quarantined: replay diverged at seq 1: the handler returned/);
    });
  }

  test('a payload the handler type rejects quarantines that task alone; the rest of the batch runs', { timeout: 60_000 }, async ({ db, python }) => {
    const worker = await python.worker(['--queues', 'basic', '--concurrency', '2', '--poll', '0.1']);
    // One claim takes both: the dataclass payload misses its fields, the other one is fine.
    const bad = await enqueue(db, 'basic', 'typed', { order_id: 'o-1' });
    const good = await enqueue(db, 'basic', 'add_async', { a: 2, b: 3 });

    await expect.poll(() => taskState(db, bad), { timeout: 15_000 }).toBe('quarantined');
    await expect.poll(() => taskState(db, good), { timeout: 15_000 }).toBe('succeeded');
    expect((await taskRow(db, bad)).error).toMatchObject({ type: 'undecodable_checkpoint', message: expect.stringMatching(/payload.*missing field 'cents'/) });
    expect((await taskRow(db, good)).result).toMatchObject({ sum: 5 });
    await worker.waitForLine(/ERROR ripresa\.worker: task \S+ quarantined: can't decode the payload/);
  });

  test('diagnostics name the field, never the value: no payload or checkpoint value in errors or logs', { timeout: 60_000 }, async ({ db, python }) => {
    const worker = await python.worker(['--queues', 'basic', '--concurrency', '2', '--poll', '0.1']);
    const dataclass = await enqueue(db, 'basic', 'typed', { order_id: 'o-1', cents: 'secret-4242', placed: 'secret-date' });
    const pydantic = await enqueue(db, 'basic', 'receipt_in', { order_id: 'o-2', total: 'secret-7777', lines: [] });
    for (const id of [dataclass, pydantic]) await expect.poll(() => taskState(db, id), { timeout: 15_000 }).toBe('quarantined');
    expect((await taskRow(db, dataclass)).error?.message).toMatch(/payload\.(cents: expected int, got str|placed: not an ISO 8601 datetime)/);
    // A validator's message can quote the payload: its location and error type only, by default.
    expect((await taskRow(db, pydantic)).error?.message).toMatch(/payload: total: int_parsing/);
    for (const id of [dataclass, pydantic]) expect(JSON.stringify((await taskRow(db, id)).error)).not.toContain('secret');
    expect(worker.output()).not.toContain('secret');
  });

  test('a step retries in-process by its own policy, and its timeout fails an attempt', { timeout: 60_000 }, async ({ db, fx, python }) => {
    const worker = await python.worker(WORKER);
    const id = await enqueue(db, 'flow', 'retrying', {}, { max_attempts: 1 });

    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');

    expect(await taskRow(db, id)).toMatchObject({ failures: 0, result: { flaky: 3, timed_out: true } });
    expect(await fxSummary(fx, id)).toEqual({ 'flaky/done@1': 3, 'hangs/start@1': 2 });
    expect(worker.output()).toMatch(/step 'flaky' failed \(attempt 1 of 3\): ConnectionError: attempt 1 failed; retrying in 0\.10 s/);
    expect(worker.output()).toMatch(/step 'hangs' failed \(attempt 1 of 2\): StepTimeout/);
  });

  test('sleep_until wakes at the absolute time on the database clock', { timeout: 60_000 }, async ({ db, fx, python }) => {
    await python.worker(WORKER);
    const { at } = await db.one<{ at: Date }>("select clock_timestamp() + interval '2 seconds' as at");
    const id = await enqueue(db, 'flow', 'until', { at: at.toISOString() });

    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');

    const after = (await taskEffects(fx, id)).find((e) => e.effect.endsWith('/after'));
    expect(after?.at.getTime()).toBeGreaterThanOrEqual(at.getTime());
    expect(await fxSummary(fx, id)).toEqual({ 'before/done@1': 1, 'after/done@2': 1 });
  });

  test('a replay prefetches checkpoints in pages and runs none of them again', { timeout: 60_000 }, async ({ db, fx, python }) => {
    const worker = await python.worker([...WORKER, '--page', '50', '--debug']);
    const id = await enqueue(db, 'flow', 'many_steps', { n: 120 });

    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');

    expect(await taskRow(db, id)).toMatchObject({ result: { total: 7140, last: 1 } });
    expect(await fxSummary(fx, id)).toEqual({ 's/done@1': 120, 'last/done@2': 1 });
    // 121 checkpoints (120 steps and the sleep) replayed in pages of 50: 50, 50, 21. The first
    // attempt loaded none: nothing can be recorded before it (section 6, item 10).
    const pages = [...worker.output().matchAll(new RegExp(`task ${id}: loaded (\\d+) checkpoints after seq (-?\\d+)`, 'g'))];
    expect(pages.map((m) => `${m[1]}@${m[2]}`)).toEqual(['50@-1', '50@49', '21@99']);
  });

  // Section 6 item 10: an SDK may skip loading for an attempt at epoch 1, since no checkpoint can
  // exist before a task's first attempt (catalog I2 and I2r). ripresa_v1.checkpoints is wrapped by
  // one that logs each call with the task's epoch at the time.
  test('a first attempt makes no checkpoints call; the attempt after its sleep loads its history', { timeout: 60_000 }, async ({ db, fx, python }) => {
    await db.query('create table public.checkpoint_calls (task_id uuid, epoch bigint, after_seq int, at timestamptz not null default clock_timestamp())');
    await db.query('alter function ripresa_v1.checkpoints(uuid, int, int) rename to checkpoints_real');
    await db.query(
      `create function ripresa_v1.checkpoints(p_task_id uuid, p_after_seq int default -1, p_limit int default 1000)
       returns table (seq int, kind text, name text, value jsonb, created_at timestamptz) language plpgsql as $$
       begin
         insert into public.checkpoint_calls (task_id, epoch, after_seq)
           values (p_task_id, (select t.epoch from ripresa.tasks as t where t.id = p_task_id), p_after_seq);
         return query select * from ripresa_v1.checkpoints_real(p_task_id, p_after_seq, p_limit);
       end $$`,
    );
    try {
      await python.worker(WORKER);
      const id = await enqueue(db, 'flow', 'nap', { secs: 0.3 });
      await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
      expect(await fxSummary(fx, id)).toEqual({ 'before/done@1': 1, 'after/done@2': 1 });
      const calls = await db.query<{ epoch: string; after_seq: number }>('select epoch, after_seq from public.checkpoint_calls where task_id = $1 order by at', [id]);
      expect(calls.map((c) => `epoch ${c.epoch} after ${c.after_seq}`)).toEqual(['epoch 2 after -1']);
    } finally {
      await db.query('drop function ripresa_v1.checkpoints(uuid, int, int)');
      await db.query('alter function ripresa_v1.checkpoints_real(uuid, int, int) rename to checkpoints');
      await db.query('drop table public.checkpoint_calls');
    }
  });

  test('repeated step names get distinct identities, across a replay', { timeout: 60_000 }, async ({ db, fx, python }) => {
    await python.worker(WORKER);
    const id = await enqueue(db, 'flow', 'repeat', { secs: 0.3 });

    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');

    // Two x steps, a sleep (seq 2) that forces a replay, then a third x.
    expect((await taskRow(db, id)).result).toEqual([1, 2, 3]);
    const keys = (await taskEffects(fx, id)).map((e) => e.detail);
    expect(keys).toEqual([`${id}:0:x`, `${id}:1:x`, `${id}:3:x`]);
    const checkpoints = await db.query<{ seq: number; kind: string; name: string }>(
      'select seq, kind, name from ripresa_v1.checkpoints($1)',
      [id],
    );
    expect(checkpoints.map((c) => `${c.seq}:${c.kind}:${c.name}`)).toEqual(['0:step:x', '1:step:x', '2:sleep:sleep', '3:step:x']);
  });

  // A16 (docs/spec/research-faults.md): Absurd's occurrence suffix names the second x "x#2", so a
  // step really named x#2 gets the second x's value, [1, 2, 2] (research/astra-report.md:39).
  test('steps named literally x, x and x#2 return 1, 2 and 3 across a replay, with three checkpoints of those names and three distinct idempotency keys', { timeout: 60_000 }, async ({ db, fx, python }) => {
    await python.worker(WORKER);
    const id = await enqueue(db, 'flow', 'suffix', { secs: 0.3 });

    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');

    expect((await taskRow(db, id)).result).toEqual([1, 2, 3]);
    // x and x ran in attempt 1; after the sleep's replay, x#2 ran in attempt 2, and nothing ran twice.
    expect(await fxSummary(fx, id)).toEqual({ 'x/done@1': 2, 'x#2/done@2': 1 });
    const keys = (await taskEffects(fx, id)).map((e) => e.detail);
    expect(keys).toEqual([`${id}:0:x`, `${id}:1:x`, `${id}:3:x#2`]);
    expect(new Set(keys).size).toBe(3);
    const checkpoints = await db.query<{ seq: number; kind: string; name: string; value: unknown }>(
      'select seq, kind, name, value from ripresa_v1.checkpoints($1)',
      [id],
    );
    expect(checkpoints.filter((c) => c.kind === 'step').map((c) => [c.seq, c.name, c.value])).toEqual([
      [0, 'x', { ok: 1 }],
      [1, 'x', { ok: 2 }],
      [3, 'x#2', { ok: 3 }],
    ]);
    expect(checkpoints.map((c) => `${c.seq}:${c.kind}:${c.name}`)).toEqual(['0:step:x', '1:step:x', '2:sleep:sleep', '3:step:x#2']);
  });
});
