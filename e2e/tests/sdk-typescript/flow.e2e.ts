// Control flow and replay in the TypeScript SDK: a suspension user code catches, sequence numbers in
// program order, nondeterminism, step failures, retries and timeouts, paged prefetch, absolute sleeps.

import { expect } from '../../fixtures/index.ts';
import { attempts, enqueue, fxSummary, sleep, taskEffects, taskRow, taskState, test, waitForEffect } from './support.ts';

const WORKER = ['--queues', 'flow', '--lease', '10000', '--concurrency', '4', '--poll', '100', '--page', '7'];

test.describe('typescript sdk: control flow', () => {
  for (const mode of ['swallow', 'convert', 'return'] as const) {
    test(`try/catch around ctx.sleep can't turn the suspension into a failure or run the next step early (${mode})`, { timeout: 60_000 }, async ({ db, fx, typescript }) => {
      await typescript.worker(WORKER);
      const id = await enqueue(db, 'flow', 'swallow', { ms: 1500, mode });
      const t0 = await waitForEffect(fx, id, 't0');

      // The first attempt suspended, whatever the handler did with the signal afterwards.
      await expect.poll(async () => (await attempts(db, id))[0]?.outcome, { timeout: 10_000 }).toBe('suspended');
      await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');

      const expected: Record<string, number> = { 't0/done@1': 1, 'caught/done@1': 1, 'after/done@2': 1 };
      if (mode === 'swallow') expected['caught-after/done@1'] = 1; // the next durable call threw too, running nothing
      expect(await fxSummary(fx, id)).toEqual(expected);
      const effects = await taskEffects(fx, id);
      expect(effects.find((e) => e.effect.endsWith('/caught'))?.detail).toEqual({ name: 'Suspended' });
      if (mode === 'swallow') expect(effects.find((e) => e.effect.endsWith('/caught-after'))?.detail).toEqual({ name: 'Suspended' });
      // The step after the sleep ran only once the sleep was over, on the database clock.
      const after = effects.find((e) => e.effect.endsWith('/after'));
      expect((after?.at.getTime() ?? 0) - t0.at.getTime()).toBeGreaterThan(1400);
      expect(await taskRow(db, id)).toMatchObject({ failures: 0, result: 'done', error: null });
      expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'suspended' }, { epoch: 2, outcome: 'succeeded' }]);
    });
  }

  test('repeated step names get distinct identities: step x three times returns 1, 2, 3', { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    await typescript.worker(WORKER);
    const id = await enqueue(db, 'flow', 'repeat', { ms: 300 });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');

    expect(await taskRow(db, id)).toMatchObject({ result: [1, 2, 3] });
    expect(await fxSummary(fx, id)).toEqual({ 'x/done@1': 2, 'x/done@2': 1 });
    const keys = (await taskEffects(fx, id)).map((e) => e.detail);
    expect(keys).toEqual([`${id}:0:x`, `${id}:1:x`, `${id}:3:x`]);
    const checkpoints = await db.query<{ seq: number; kind: string; name: string; value: unknown }>(
      'select seq, kind, name, value from ripresa_v1.checkpoints($1)', [id],
    );
    expect(checkpoints.map((c) => [c.seq, c.kind, c.name, c.value])).toEqual([
      [0, 'step', 'x', { ok: 1 }],
      [1, 'step', 'x', { ok: 2 }],
      [2, 'sleep', 'sleep', { wake_at: expect.stringMatching(/Z$/) }],
      [3, 'step', 'x', { ok: 3 }],
    ]);
  });

  // A16 (docs/spec/research-faults.md): Absurd's occurrence suffix names the second x "x#2", so a
  // step really named x#2 gets the second x's value, [1, 2, 2] (research/astra-report.md:39).
  test('steps named literally x, x and x#2 return 1, 2 and 3 across a replay, with three checkpoints of those names and three distinct idempotency keys', { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    await typescript.worker(WORKER);
    const id = await enqueue(db, 'flow', 'suffix', { ms: 300 });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');

    expect(await taskRow(db, id)).toMatchObject({ result: [1, 2, 3] });
    // x and x ran in attempt 1; after the sleep's replay, x#2 ran in attempt 2, and nothing ran twice.
    expect(await fxSummary(fx, id)).toEqual({ 'x/done@1': 2, 'x#2/done@2': 1 });
    expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'suspended' }, { epoch: 2, outcome: 'succeeded' }]);
    const keys = (await taskEffects(fx, id)).map((e) => e.detail);
    expect(keys).toEqual([`${id}:0:x`, `${id}:1:x`, `${id}:3:x#2`]);
    expect(new Set(keys).size).toBe(3);
    const checkpoints = await db.query<{ seq: number; kind: string; name: string; value: unknown }>(
      'select seq, kind, name, value from ripresa_v1.checkpoints($1)', [id],
    );
    expect(checkpoints.filter((c) => c.kind === 'step').map((c) => [c.seq, c.name, c.value])).toEqual([
      [0, 'x', { ok: 1 }],
      [1, 'x', { ok: 2 }],
      [3, 'x#2', { ok: 3 }],
    ]);
    expect(checkpoints.map((c) => `${c.seq}:${c.kind}:${c.name}`)).toEqual(['0:step:x', '1:step:x', '2:sleep:sleep', '3:step:x#2']);
  });

  test('a replay that meets another step at a seq quarantines the task naming seq, kind and name, never values', { timeout: 60_000 }, async ({ db, typescript }) => {
    const worker = await typescript.worker(WORKER);
    const id = await enqueue(db, 'flow', 'diverge', { ms: 200, secret: 'RV_SECRET_123' });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('quarantined');

    const row = await taskRow(db, id);
    expect(row.error).toEqual({
      type: 'nondeterminism',
      message: 'replay diverged at seq 0: the code ran step "b", the history has step "a"',
      seq: 0,
      replayed: { kind: 'step', name: 'b' },
      recorded: { kind: 'step', name: 'a' },
    });
    expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'suspended' }, { epoch: 2, outcome: 'quarantined' }]);
    await worker.waitForLine(/ERROR ripresa\.worker: task \S+ quarantined: replay diverged at seq 0/);
    expect(worker.output()).not.toContain('RV_SECRET_123'); // the step's value is in the history only
  });

  test('a replay that returns before the end of its history is quarantined, also past the loaded pages', { timeout: 60_000 }, async ({ db, typescript }) => {
    await typescript.worker(WORKER); // pages of 7 checkpoints
    const none = await enqueue(db, 'flow', 'skip', { steps: 1, replay: 0 });
    const paged = await enqueue(db, 'flow', 'skip', { steps: 9, replay: 7 });
    for (const id of [none, paged]) await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('quarantined');

    expect((await taskRow(db, none)).error).toEqual({
      type: 'nondeterminism',
      message: 'replay diverged at seq 0: the handler returned, the history has step "s0" there and later',
      seq: 0,
      replayed: { kind: 'return' },
      recorded: { kind: 'step', name: 's0' },
    });
    // Seqs 0-6 were replayed from the first page; seq 7 is on the next page, read ahead at the return.
    expect((await taskRow(db, paged)).error).toMatchObject({ seq: 7, recorded: { kind: 'step', name: 's7' } });
    for (const id of [none, paged]) {
      expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'suspended' }, { epoch: 2, outcome: 'quarantined' }]);
    }
  });

  test('with debugValues, the quarantine reason previews the value the replay met', { timeout: 60_000 }, async ({ db, typescript }) => {
    await typescript.worker([...WORKER, '--debug-values']);
    const id = await enqueue(db, 'flow', 'diverge', { ms: 200, secret: 'RV_SECRET_123' });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('quarantined');
    expect((await taskRow(db, id)).error).toMatchObject({ recorded: { kind: 'step', name: 'a', value: { ok: { secret: 'RV_SECRET_123' } } } });
  });

  test('a step failure the handler moved past replays as the same error, without running the step again', { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    await typescript.worker(WORKER);
    const id = await enqueue(db, 'flow', 'caught', { ms: 200 });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');

    // Run again, x would succeed and the handler would take the other branch: the replay must not.
    // A registered class replays as itself; an unregistered one is a StepError on both runs.
    const z = { name: 'StepError', message: 'nope', type: 'Unregistered', isStepError: true, isUnregistered: false };
    expect(await taskRow(db, id)).toMatchObject({ result: { x: 'declined:R01', z }, failures: 0 });
    expect(await fxSummary(fx, id)).toEqual({ 'x/done@1': 1, 'seen/done@1': 1, 'seen/done@2': 1, 'y/done@2': 1 });
    const seen = (await taskEffects(fx, id)).filter((e) => e.effect.endsWith('/seen')).map((e) => e.detail);
    expect(seen).toEqual([{ x: 'declined:R01', z }, { x: 'declined:R01', z }]);
    const values = await db.query<{ seq: number; value: Record<string, unknown> }>('select seq, value from ripresa_v1.checkpoints($1) order by seq', [id]);
    expect(values[0]?.value).toMatchObject({
      error: { type: 'PaymentDeclined', class: 'PaymentDeclined', message: 'card declined', properties: [['name', '"PaymentDeclined"'], ['code', '"R01"']] },
    });
    expect(values[1]?.value).toMatchObject({
      error: { type: 'StepError', class: 'StepError', message: 'nope', properties: [['name', '"StepError"'], ['type', '"Unregistered"']] },
    });
  });

  test('every kind of step failure replays as the handler first saw it: primitives, built-ins with cause and errors, StepError', { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    const worker = await typescript.worker(WORKER);
    const id = await enqueue(db, 'flow', 'thrown', {});
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');

    const seen = (await taskEffects(fx, id)).filter((e) => e.effect.endsWith('/seen')).map((e) => [e.attempt, e.detail]);
    expect(seen.map(([attempt]) => attempt)).toEqual([1, 2]);
    expect(seen[1]?.[1]).toEqual(seen[0]?.[1]); // the replay saw exactly what the first run saw
    const [primitive, text, nothing, aggregate, cause, unregistered, symbol, dated, order] = seen[0]?.[1] as Array<Record<string, unknown>>;
    expect(order).toEqual({ keys: ['b', 'aa', 'name'] }); // jsonb's key order, on both runs
    expect(primitive).toEqual({ typeof: 'number', value: 42 });
    expect(text).toEqual({ typeof: 'string', value: 'plain text' });
    expect(nothing).toEqual({ typeof: 'object', value: null });
    expect(aggregate).toMatchObject({
      class: 'AggregateError', message: 'many', stepError: false,
      errors: [{ class: 'TypeError', message: 't' }, { typeof: 'number', value: 7 }],
      cause: { class: 'PaymentDeclined', code: 'R05', keys: ['name', 'code'] },
    });
    expect(cause).toMatchObject({ class: 'RangeError', message: 'out', cause: { typeof: 'number', value: 17 } });
    expect(unregistered).toMatchObject({ class: 'StepError', name: 'StepError', type: 'Unregistered', message: 'nope', stepError: true });
    expect(symbol).toMatchObject({ class: 'StepError', type: 'symbol', message: 's', stepError: true });
    expect(dated).toMatchObject({ class: 'StepError', type: 'Error', message: 'when', stepError: true });
    expect(await taskRow(db, id)).toMatchObject({ state: 'succeeded', result: seen[0]?.[1] });
    expect(worker.output()).toMatch(/step "unregistered" \(seq 5\) failed with Unregistered, which a replay can't rebuild: its class Unregistered isn't registered \(registerError\)/);
  });

  test('a recorded failure whose class this worker does not register quarantines the task as nondeterminism', { timeout: 60_000 }, async ({ db, typescript }) => {
    const first = await typescript.worker(WORKER, { name: 'ts-registers', env: { E2E_REGISTER_GONE: '1' } });
    const id = await enqueue(db, 'flow', 'gone', { ms: 3000 });
    await expect.poll(async () => (await attempts(db, id))[0]?.outcome, { timeout: 10_000 }).toBe('suspended');
    first.signal('SIGTERM');
    await first.waitForExit({ timeoutMs: 15_000 });

    await typescript.worker(WORKER, { name: 'ts-forgets' });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('quarantined');
    const row = await taskRow(db, id);
    expect(row.error).toMatchObject({ type: 'nondeterminism', seq: 0, replayed: { kind: 'step', name: 'fails' } });
    expect(row.error?.message).toMatch(/can't rebuild the failure recorded for step "fails": its class Gone isn't registered/);
  });

  test('a step failure the handler survived is checkpointed before the handler fails, the one it throws is not', { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    await typescript.worker(WORKER);
    const id = await enqueue(db, 'flow', 'survive_then_fail', {});
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');

    expect(await taskRow(db, id)).toMatchObject({ result: 'a failed', failures: 1 });
    expect(await fxSummary(fx, id)).toEqual({ 'a/done@1': 1, 'survived/done@1': 1 }); // replayed, not run again
    const history = await db.query<{ seq: number; name: string; value: Record<string, unknown> }>('select seq, name, value from ripresa_v1.checkpoints($1) order by seq', [id]);
    expect(history.map((c) => [c.seq, c.name, Object.keys(c.value)])).toEqual([[0, 'a', ['error']]]);
    expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'failed' }, { epoch: 2, outcome: 'succeeded' }]);
  });

  test('a step failure the handler survived is checkpointed before its task is released at shutdown', { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    const a = await typescript.worker([...WORKER, '--grace', '0'], { name: 'ts-stopping' });
    const id = await enqueue(db, 'flow', 'survive_then_fail', { wait: true });
    await waitForEffect(fx, id, 'survived', { attempt: 1 });
    a.signal('SIGTERM');
    expect((await a.waitForExit({ timeoutMs: 15_000 })).code).toBe(0);
    expect(a.output()).toMatch(/released for another worker \(shutdown\)/);

    await typescript.worker(WORKER, { name: 'ts-next' });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({ result: 'a failed', failures: 0 });
    expect(await fxSummary(fx, id)).toEqual({ 'a/done@1': 1, 'survived/done@1': 1 });
    const history = await db.query<{ seq: number; name: string; value: Record<string, unknown> }>('select seq, name, value from ripresa_v1.checkpoints($1) order by seq', [id]);
    expect(history.map((c) => [c.seq, c.name, Object.keys(c.value)])).toEqual([[0, 'a', ['error']]]);
  });

  test('a step failure that propagates is not checkpointed: the retry runs the step again', { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    await typescript.worker(['--queues', 'basic', '--lease', '10000', '--poll', '100']);
    const id = await enqueue(db, 'basic', 'fails', {}, { max_attempts: 2, retry: { kind: 'fixed', delay_ms: 0 } });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('failed');
    expect(await fxSummary(fx, id)).toEqual({ 'fails/done@1': 1, 'fails/done@2': 1 });
    expect(await db.query('select seq from ripresa_v1.checkpoints($1)', [id])).toEqual([]);
  });

  test('steps started together are numbered in call order, and every failure the handler survives replays', { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    await typescript.worker(WORKER);
    const together = await enqueue(db, 'flow', 'together', {});
    const settled = await enqueue(db, 'flow', 'settled', {});
    await expect.poll(() => taskState(db, together), { timeout: 20_000 }).toBe('succeeded');
    await expect.poll(() => taskState(db, settled), { timeout: 20_000 }).toBe('succeeded');

    // A caught failure before Promise.all([first, second]) doesn't let second overtake first.
    expect(await taskRow(db, together)).toMatchObject({ result: [1, 2], error: null });
    const history = await db.query<{ seq: number; name: string }>('select seq, name from ripresa_v1.checkpoints($1) order by seq', [together]);
    expect(history.map((c) => [c.seq, c.name])).toEqual([[0, 'bad'], [1, 'first'], [2, 'second'], [3, 'sleep']]);
    // Two failures at once are both checkpointed: the replay sees both again, running neither step.
    expect(await taskRow(db, settled)).toMatchObject({ result: ['rejected', 'rejected'], error: null });
    expect(await fxSummary(fx, settled)).toEqual({ 'a/done@1': 1, 'b/done@1': 1 });
    const values = await db.query<{ seq: number; value: Record<string, unknown> }>('select seq, value from ripresa_v1.checkpoints($1) order by seq', [settled]);
    expect(values.map((c) => Object.keys(c.value))).toEqual([['error'], ['error'], ['ok'], ['wake_at']]);
  });

  test("a step still running at a sleep is waited for and recorded first (STATUS, suspending calls drain), and the replay doesn't run it again; awaited later or never, it never ends the worker", { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    const worker = await typescript.worker(WORKER);
    const healthy = await enqueue(db, 'flow', 'repeat', { ms: 1500 });
    const awaited = await enqueue(db, 'flow', 'left_behind', { awaitIt: true });
    const never = await enqueue(db, 'flow', 'left_behind', {});
    for (const id of [awaited, never, healthy]) await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');

    expect(worker.running).toBe(true); // no unhandled rejection ended the process
    expect(worker.output()).not.toMatch(/unhandled|Unhandled|uncaught/);
    expect(await taskRow(db, healthy)).toMatchObject({ result: [1, 2, 3] });
    expect(await taskRow(db, awaited)).toMatchObject({ result: 'caught' });
    expect(await taskRow(db, never)).toMatchObject({ result: 'done' });
    // The sleep aborted nothing: it waited for the step, whose failure the handler survived (it
    // went on to sleep), so the failure was checkpointed before the sleep. The replay raised it
    // again from the history: awaited, it was caught; never awaited, it was left unobserved.
    const history = async (id: string): Promise<unknown[]> => (await db.query<{ seq: number; name: string; value: Record<string, unknown> }>(
      'select seq, name, value from ripresa_v1.checkpoints($1) order by seq', [id],
    )).map((c) => [c.seq, c.name, Object.keys(c.value)]);
    for (const id of [awaited, never]) {
      expect(await history(id)).toEqual([[0, 'long', ['error']], [1, 'sleep', ['wake_at']]]);
      expect(await fxSummary(fx, id)).toEqual({ 'long/start@1': 1 });
      expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'suspended' }, { epoch: 2, outcome: 'succeeded' }]);
    }
  });

  test("Promise.race: the losing step still running at the sleep is waited for and recorded before the sleep, and the replay doesn't run it again", { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    await typescript.worker(WORKER);
    const id = await enqueue(db, 'flow', 'race', {});
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    await sleep(1_000); // a stray body would write by now

    // The slow step ignores its signal, and nothing aborted it: the sleep waited for it to finish
    // and be recorded (STATUS, suspending calls drain), so the replay ran neither step again.
    expect(await fxSummary(fx, id)).toEqual({ 'slow/done@1': 1, 'fast/done@1': 1 });
    const history = await db.query<{ seq: number; name: string; created_at: Date }>('select seq, name, created_at from ripresa_test.checkpoints where task_id = $1 order by seq', [id]);
    expect(history.map((c) => [c.seq, c.name])).toEqual([[0, 'slow'], [1, 'fast'], [2, 'sleep']]);
    expect((history[0]?.created_at as Date).getTime()).toBeLessThanOrEqual((history[2]?.created_at as Date).getTime());
  });

  test('a handler that fails while a step still runs aborts it, and writes the failure only once it has settled', { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    // The lease isn't renewed for b once the handler has failed (abandoned.e2e.ts): b has the rest
    // of the current lease, at least 2/3 of 10 s minus a renewal interval, and needs 600 ms.
    await typescript.worker(WORKER);
    const id = await enqueue(db, 'flow', 'straggler', { ms: 600 });
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');

    // Attempt 1 failed with a; the failure aborted b (STATUS, SDK round 3), which ignores its signal:
    // the failure was written once b had run to its end, unrecorded, so attempt 2 ran b again.
    expect(await taskRow(db, id)).toMatchObject({ result: ['a', 'b'], failures: 1 });
    const order = (await taskEffects(fx, id)).map((e) => `${e.effect.slice(id.length + 1)}/${e.phase}@${e.attempt}`);
    expect(order.indexOf('b/end@1')).toBeLessThan(order.indexOf('a/done@2'));
    expect(await fxSummary(fx, id)).toEqual({ 'a/done@1': 1, 'b/start@1': 1, 'b/end@1': 1, 'a/done@2': 1, 'b/start@2': 1, 'b/end@2': 1 });
    expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'failed' }, { epoch: 2, outcome: 'succeeded' }]);
  });

  test('step retries and timeouts run in-process and are logged', { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    const worker = await typescript.worker(WORKER);
    const id = await enqueue(db, 'flow', 'retrying', {});
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');

    expect(await taskRow(db, id)).toMatchObject({ result: { flaky: 3, timedOut: true }, failures: 0 });
    expect(await fxSummary(fx, id)).toEqual({ 'flaky/done@1': 3, 'hangs/start@1': 2 });
    expect(worker.output()).toMatch(/WARN ripresa\.worker: task \S+: step "flaky" failed \(attempt 1 of 3\): Error: attempt 1 failed; retrying in 100 ms/);
    expect(worker.output()).toMatch(/step "hangs" failed \(attempt 1 of 2\): StepTimeoutError: step attempt timed out after 300 ms/);
    expect(worker.output()).toMatch(/retrying in 100 ms \{[^\n]*\}\n +at .*tasks\.ts:\d+/); // then the stack's frames
  });

  test('a replay prefetches checkpoints in pages and runs each completed step once', { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    await typescript.worker(WORKER);
    const id = await enqueue(db, 'flow', 'many_steps', { n: 25 });
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');

    expect(await taskRow(db, id)).toMatchObject({ result: { total: 300, last: 1 } });
    expect(await fxSummary(fx, id)).toEqual({ 's/done@1': 25, 'last/done@2': 1 });
  });

  test('a sleep replayed before its wake time suspends again until that same time (cancelled while asleep, then resumed)', { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    await typescript.worker(WORKER);
    const id = await enqueue(db, 'flow', 'repeat', { ms: 4000 }); // x, x, sleep 4 s, x
    await expect.poll(async () => (await attempts(db, id))[0]?.outcome, { timeout: 10_000 }).toBe('suspended');
    const wake = async (): Promise<string> => (await db.one<{ w: string }>("select value->>'wake_at' as w from ripresa_v1.checkpoints($1) where kind = 'sleep'", [id])).w;
    const wakeAt = await wake();

    // An administrator cancels the sleeping task, then resumes it: it runs again at once.
    expect((await db.one<{ s: string }>('select ripresa_v1.cancel($1) as s', [id])).s).toBe('cancelled');
    expect((await db.one<{ s: string }>('select ripresa_v1.resume($1) as s', [id])).s).toBe('resumed');
    await expect.poll(async () => (await attempts(db, id)).map((a) => a.outcome), { timeout: 10_000 }).toEqual(['suspended', 'suspended']);
    // Asleep again until the recorded wake time, not for another 4 s from the replay.
    const again = await db.one<{ state: string; run_at: Date }>('select state, run_at from ripresa_test.tasks where id = $1', [id]);
    expect(again.state).toBe('scheduled');
    expect(again.run_at.getTime()).toBe(Date.parse(wakeAt));
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');

    expect(await wake()).toBe(wakeAt);
    expect(await taskRow(db, id)).toMatchObject({ result: [1, 2, 3] });
    expect(await fxSummary(fx, id)).toEqual({ 'x/done@1': 2, 'x/done@3': 1 });
    const last = (await taskEffects(fx, id)).at(-1);
    expect(last?.at.getTime()).toBeGreaterThanOrEqual(Date.parse(wakeAt));
    expect((await attempts(db, id)).map((a) => a.outcome)).toEqual(['suspended', 'suspended', 'succeeded']);
  });

  test('sleepUntil wakes at an absolute time on the database clock', { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    await typescript.worker(WORKER);
    const at = (await db.one<{ at: string }>("select ripresa.iso(clock_timestamp() + interval '2 seconds') as at")).at;
    const id = await enqueue(db, 'flow', 'until', { at });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');

    const after = await waitForEffect(fx, id, 'after');
    expect(after.at.getTime()).toBeGreaterThanOrEqual(Date.parse(at));
    expect(await fxSummary(fx, id)).toEqual({ 'before/done@1': 1, 'after/done@2': 1 });
  });
});
