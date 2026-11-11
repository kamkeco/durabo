// Replay in the Python SDK, from the re-review: durable calls take their sequence numbers when they
// are made, in program order, not when their coroutines first run (asyncio.as_completed schedules
// them in any order, and the unchanged code was quarantined on replay).

import type { TestDb } from '../../fixtures/index.ts';
import { expect, test } from '../../fixtures/index.ts';
import { enqueue, fxSummary, taskRow, taskState, waitForEffect } from './support.ts';

const WORKER = ['--queues', 'flow', '--lease', '10', '--concurrency', '2', '--poll', '0.1'];

interface CheckpointRow {
  readonly seq: number;
  readonly kind: string;
  readonly name: string;
  readonly value: unknown;
}

function checkpoints(db: TestDb, id: string): Promise<CheckpointRow[]> {
  return db.query<CheckpointRow>('select seq, kind, name, value from ripresa_v1.checkpoints($1) order by seq', [id]);
}

test.describe('python sdk: replay', () => {
  test('steps awaited through asyncio.as_completed keep the numbers of their calls across a replay', { timeout: 60_000 }, async ({ db, fx, python }) => {
    await python.worker(WORKER);
    const ids = await Promise.all([1, 2, 3].map(() => enqueue(db, 'flow', 'completed_any_order', { secs: 0.3 })));
    for (const id of ids) {
      await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
      expect(await taskRow(db, id)).toMatchObject({ result: [...'abcdefgh'], epoch: '2', failures: 0 });
      // Every step ran once, in epoch 1; epoch 2 replayed them after the sleep.
      expect(await fxSummary(fx, id)).toEqual(Object.fromEntries([...'abcdefgh'].map((n) => [`${n}/done@1`, 1])));
      const rows = await checkpoints(db, id);
      expect(rows.map((c) => `${c.seq} ${c.kind} ${c.name}`)).toEqual([
        '0 step fails',
        ...[...'abcdefgh'].map((n, i) => `${i + 1} step ${n}`),
        '9 sleep sleep',
      ]);
      for (const [i, n] of [...'abcdefgh'].entries()) expect(rows[i + 1]?.value).toEqual({ ok: n });
    }
  });

  test('durable calls inside a step function and step names starting ripresa: are refused before taking a number', { timeout: 60_000 }, async ({ db, python }) => {
    await python.worker(WORKER);
    const inside = (what: string, step: string) =>
      `RipresaError: ${what} can't be called inside the function of step '${step}': durable calls belong to the handler, and a replay returns the step's checkpoint without running its function`;

    const id = await enqueue(db, 'flow', 'nested_durable', {});
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect((await taskRow(db, id)).result).toEqual({
      async: inside('ctx.step', 'outer_async'),
      sync: inside('ctx.sleep', 'outer_sync'),
      reserved: 'ValueProfileError(step name)',
      next: 'ran',
    });
    expect((await checkpoints(db, id)).map((c) => `${c.seq} ${c.name}`)).toEqual(['0 outer_async', '1 outer_sync', '2 next']);

    const sync = await enqueue(db, 'flow', 'nested_durable_sync', {});
    await expect.poll(() => taskState(db, sync), { timeout: 20_000 }).toBe('succeeded');
    expect((await taskRow(db, sync)).result).toEqual({ sync: inside('ctx.step', 'outer_sync'), reserved: 'ValueProfileError(step name)', next: 'ran' });
    expect((await checkpoints(db, sync)).map((c) => `${c.seq} ${c.name}`)).toEqual(['0 outer_sync', '1 next']);
  });

  // Astra's audit, PYA-S2: a step took a number with a negative, zero, NaN, infinite, boolean or
  // string timeout (a transaction already refused them); both are refused at the call, on both facades.
  test('a step or transaction timeout that is not a positive finite number of seconds is refused before taking a number', { timeout: 60_000 }, async ({ db, python }) => {
    await python.worker(WORKER);
    for (const task of ['bad_timeouts', 'bad_timeouts_sync']) {
      const id = await enqueue(db, 'flow', task, {});
      await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
      expect((await taskRow(db, id)).result).toEqual(Array(12).fill('ValueProfileError(timeout)'));
      expect((await checkpoints(db, id)).map((c) => `${c.seq} ${c.name}`)).toEqual(['0 after']);
    }
  });
});

test.describe('python sdk: ctx.race', () => {
  test('the winner is recorded as ripresa:race and a replay waits for it; a failed winner raises', { timeout: 60_000 }, async ({ db, fx, python }) => {
    await python.worker(WORKER);
    const id = await enqueue(db, 'flow', 'race', { secs: 0.3 });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    const refusal = (field: string) => `ValueProfileError(${field})`;
    expect(await taskRow(db, id)).toMatchObject({
      epoch: '2',
      result: { winner: 'fast', loser: 'slow', failed: 'caught boom', refused: { empty: refusal('ctx.race'), foreign: refusal('ctx.race calls[0]') } },
    });
    // Every step ran once, in epoch 1; the losers ran on and checkpointed as usual.
    expect(await fxSummary(fx, id)).toEqual({ 'slow/done@1': 1, 'fast/done@1': 1, 'late/done@1': 1, 'boom/done@1': 1 });
    const rows = await checkpoints(db, id);
    expect(rows.map((c) => `${c.seq} ${c.kind} ${c.name}`)).toEqual([
      '0 step slow', '1 step fast', '2 step ripresa:race', '3 step late', '4 step boom', '5 step ripresa:race', '6 sleep sleep',
    ]);
    expect(rows[2]?.value).toEqual({ ok: 1 });
    expect(rows[4]?.value).toMatchObject({ error: { type: 'ValueError', message: 'boom' } });
    expect(rows[5]?.value).toEqual({ ok: 0 });
  });

  test('calls that suspend the run are refused at the race, before it takes a number', { timeout: 60_000 }, async ({ db, python }) => {
    // Two sleeps in a race waited for each other forever, renewing the lease (review 3, R3-5).
    await python.worker(WORKER);
    const id = await enqueue(db, 'flow', 'race_sleeps', {});
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    const refused = (i: number) =>
      `ctx.race calls[${i}]: suspends the run (ctx.sleep, ctx.sleep_until, ctx.receive, ctx.wait_all, ctx.wait_first): a race takes only calls that settle within the attempt (ctx.step, ctx.race); to race a timeout, give the step or the wait a timeout instead`;
    expect(await taskRow(db, id)).toMatchObject({ epoch: '1', result: { sleeps: refused(0), mixed: refused(1), quick: 'ran', next: 'ran' } });
    // The sleeps took 0, 1 and 3 when called; the refused races took none.
    expect((await checkpoints(db, id)).map((c) => `${c.seq} ${c.kind} ${c.name}`)).toEqual(['2 step quick', '4 step next']);
  });

  test('a recorded winner the replaying code no longer passes is nondeterminism', { timeout: 60_000 }, async ({ db, python }) => {
    await python.worker(WORKER);
    const id = await enqueue(db, 'flow', 'race_shrinks', {});
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('quarantined');
    const row = await taskRow(db, id);
    // The exact reason (core contract, "Changing workflow code (E11)"): equal replayed and recorded, the
    // failed check in the message, no other member.
    expect(row.error).toEqual({
      type: 'nondeterminism',
      seq: 2,
      replayed: { kind: 'step', name: 'ripresa:race' },
      recorded: { kind: 'step', name: 'ripresa:race' },
      message: "replay diverged at seq 2 (step 'ripresa:race'): the race recorded call 1 as its winner, and the code passes 1 calls",
    });
  });
});

test.describe('python sdk: stored values', () => {
  test("a step's value on the first run is its stored form, the same as on replay", { timeout: 60_000 }, async ({ db, python }) => {
    await python.worker(WORKER);
    const id = await enqueue(db, 'flow', 'stored_form', {});
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    const seen = {
      keys: ['a', 'e', 'bb', 'ccc', 'neg'],
      inner: ['y', 'zz'],
      repr: "{'a': [2, 0.0], 'e': 1.5e-07, 'bb': 1, 'ccc': {'y': 2, 'zz': 1}, 'neg': 0.0}",
    };
    expect(await taskRow(db, id)).toMatchObject({ epoch: '2', result: { first: seen, replay: seen } });
  });
});

test.describe('python sdk: exact step failures', () => {
  test('a survived failure looks the same on replay, or is a StepError on both runs; hostile exceptions too', { timeout: 60_000 }, async ({ db, fx, python }) => {
    await python.worker(WORKER);
    const id = await enqueue(db, 'flow', 'exact_failures', { secs: 0.3 });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    const row = await taskRow(db, id);
    expect(row.epoch).toBe('2');
    const { first, replay } = row.result as { first: Record<string, Record<string, unknown>>; replay: Record<string, Record<string, unknown>> };
    expect(replay).toEqual(first);
    const stepError = (type: string) => ({ type: 'ripresa._errors.StepError', exact: true, step_error: true, str: expect.stringContaining(`${type}: `) });
    expect(first.tuple_args).toMatchObject({ ...stepError('builtins.ValueError'), str: "builtins.ValueError: ('x', 'y')" });
    expect(first.neg_zero).toMatchObject({ ...stepError('builtins.ValueError'), str: 'builtins.ValueError: -0.0' });
    expect(first.hostile_args).toMatchObject({ ...stepError('tasks_replay.BrokenArgs'), str: 'tasks_replay.BrokenArgs: (the exception could not be read)' });
    expect(first.hostile_str).toMatchObject(stepError('tasks_replay.BrokenStr'));
    expect(first.open_missing).toMatchObject({ type: 'builtins.FileNotFoundError', exact: true, filename: "'/nonexistent/ripresa-e2e'", step_error: false });
    expect(first.chained).toMatchObject({ type: 'builtins.ValueError', exact: true, str: 'outer', cause: "KeyError: 'missing'", context_is_cause: true, step_error: false });
    // Review 3, R3-3: a constructor that can't build the exception again gave the replay a look-alike
    // subclass, and an implicit context was lost on the replay. Now: exactly the class on both runs
    // (built without __init__), and the context kept, also when the handler is handling another
    // exception at the replay.
    expect(first.hostile_rebuild).toMatchObject({ type: 'tasks_replay.BrokenRebuild', exact: true, str: 'r', step_error: false });
    const implicit = { type: 'builtins.ValueError', exact: true, str: 'outer', cause: null, context: "KeyError: 'inner'", context_is_cause: false, suppress_context: false, step_error: false };
    expect(first.implicit_context).toMatchObject(implicit);
    expect(first.context_in_handler).toMatchObject(implicit);
    // Each step ran once, in epoch 1, and each failure was checkpointed: epoch 2 raised them again.
    const names = ['tuple_args', 'neg_zero', 'open_missing', 'chained', 'hostile_args', 'hostile_str', 'hostile_rebuild', 'implicit_context', 'context_in_handler'];
    expect(await fxSummary(fx, id)).toEqual(Object.fromEntries(names.map((n) => [`${n}/done@1`, 1])));
    const rows = await checkpoints(db, id);
    expect(rows.slice(0, names.length).map((c) => `${c.seq} ${c.name}`)).toEqual(names.map((n, i) => `${i} ${n}`));
    expect(rows[4]?.value).toMatchObject({ error: { type: 'StepError', module: 'ripresa._errors', args: ['tasks_replay.BrokenArgs', '(the exception could not be read)'] } });
    expect(rows[2]?.value).toMatchObject({ error: { type: 'FileNotFoundError', slots: expect.arrayContaining([['filename', '/nonexistent/ripresa-e2e']]) } });
    expect(rows[3]?.value).toMatchObject({ error: { type: 'ValueError', cause: { type: 'KeyError', args: ['missing'] }, context: 'cause', suppress_context: true } });
    expect(rows[7]?.value).toMatchObject({ error: { type: 'ValueError', context: { type: 'KeyError', args: ['inner'] } } });
  });
});

test.describe('python sdk: engine answers', () => {
  test("a sleep the engine answers 'quarantined' stops the handler like any quarantine", { timeout: 60_000 }, async ({ db, fx, python, invariants }) => {
    invariants.optOut('stores a sleep checkpoint with a malformed wake time directly, to see it quarantined', ['I4']);
    const worker = await python.worker(WORKER);
    const id = await enqueue(db, 'flow', 'sleep_corrupt', { hold: 1.5 });
    await waitForEffect(fx, id, 'started');
    // The sleep's seq (0) now holds a sleep whose stored value is corrupt.
    await db.query(
      `insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
       values ($1, 0, 'sleep', 'sleep', '{"wake_at": "not a time"}', 1, now())`,
      [id],
    );
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('quarantined');
    expect((await taskRow(db, id)).error).toMatchObject({ type: 'corrupt_checkpoint', seq: 0, kind: 'sleep' });
    await worker.waitForLine(/quarantined by the engine: the checkpoint of sleep 'sleep' at seq 0 is corrupt/);
    // The handler caught nothing: the step after the sleep never ran, not even its unfenced effect.
    expect(await fxSummary(fx, id)).toEqual({ 'started/done@1': 1 });
    expect(worker.output()).not.toMatch(/unexpected control flow|sleep returned/);
  });

  test("a step whose checkpoint the engine answers 'quarantined' stops the handler like any quarantine", { timeout: 60_000 }, async ({ db, fx, python }) => {
    const worker = await python.worker(WORKER);
    const id = await enqueue(db, 'flow', 'checkpoint_corrupt', { hold: 1.5 });
    await waitForEffect(fx, id, 'started');
    // The step's seq (0) now holds a step whose stored value is no step envelope.
    await db.query(
      `insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
       values ($1, 0, 'step', 'slow', '{"not": "an envelope"}', 1, now())`,
      [id],
    );
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('quarantined');
    expect((await taskRow(db, id)).error).toMatchObject({ type: 'corrupt_checkpoint', seq: 0, kind: 'step' });
    await worker.waitForLine(/quarantined by the engine: the checkpoint at seq 0 is corrupt/);
    // The handler caught nothing: the effect after the step never ran.
    expect(await fxSummary(fx, id)).toEqual({ 'started/done@1': 1 });
    expect(worker.output()).not.toMatch(/put_checkpoint returned/);
  });

  test("a replayed sleep the engine answers 'elapsed' is over: the attempt goes on", { timeout: 60_000 }, async ({ db, fx, python }) => {
    const worker = await python.worker(WORKER);
    const id = await enqueue(db, 'flow', 'sleep_elapsed', { secs: 5, hold: 6 });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('scheduled');
    // Due at once, before its wake time, as after an early resume: epoch 2 replays the sleep after
    // that time, by when the engine's clock says it is over.
    await db.query('update ripresa.tasks set run_at = now() where id = $1', [id]);
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({ result: 2, epoch: '2', failures: 0 });
    expect(await fxSummary(fx, id)).toEqual({ 'started/done@1': 1, 'started/done@2': 1 });
    await worker.waitForLine(/sleep 'sleep' at seq 0 is over \(the engine says it woke at /);
  });
});

// Astra's audit, PYA-B2: a stored value is read back exactly or not at all. Each task makes a durable
// call of one kind, records an effect, and waits for "go"; the test then corrupts what the call stored
// (its checkpoint in the prefetched history, or the child's row its wait recorded) and sends "go". The
// replay must quarantine the task as undecodable, naming no value, before the handler sees the value:
// no effect in that attempt. Before the fix each finished `succeeded`, with the handler's effects.
// PY-1 (conformance round 8's t-frac): a fraction beyond the bound whose nearest double is the bound
// itself, given as raw JSON text (a string here), is quarantined too, never rounded into range; at
// f9ba44e each of those finished `succeeded`, the handler seeing 9007199254740991.
const nested = (depth: number): unknown => (depth === 0 ? 0 : [nested(depth - 1)]);
const CORRUPT: readonly (readonly [string, string, unknown])[] = [
  ['a step holding an integer beyond 2^53 - 1', 'step', { ok: 9007199254740992 }],
  ['a step 65 containers deep, its envelope counted', 'step', { ok: nested(64) }],
  ['a sleep with a member beside wake_at', 'sleep', { wake_at: '2000-01-01T00:00:00Z', extra: 1 }],
  ['a sleep dated 1960', 'sleep', { wake_at: '1960-01-01T00:00:00Z' }],
  ['a receive outcome holding an integer beyond 2^53 - 1', 'receive', { outcome: 'value', value: 9007199254740992 }],
  ["a child's recorded result holding an integer beyond 2^53 - 1", 'child', { n: 9007199254740992 }],
  ['a step holding a fraction beyond 2^53 - 1 that a double rounds back into range', 'step', '{"ok": 9007199254740991.4}'],
  ['a receive outcome holding such a fraction', 'receive', '{"outcome": "value", "value": -9007199254740991.4}'],
  ["a child's recorded result holding such a fraction", 'child', '{"n": 9007199254740991.4}'],
];
const LEAKS = /9007199254740991|9007199254740992|2000-01-01|1960/;

test.describe('python sdk: stored values read back', () => {
  for (const [what, kind, corrupt] of CORRUPT) {
    test(`${what} is quarantined as undecodable before the handler sees it`, { timeout: 60_000 }, async ({ db, fx, python, invariants }) => {
      invariants.optOut('stores values outside the profile straight into the rows, to see them quarantined', ['I4', 'I8', 'I8w']);
      await python.worker(WORKER);
      const id = await enqueue(db, 'flow', 'stored_corrupt', { kind });
      const target = JSON.stringify({ task_id: id });
      if (kind === 'receive') await db.query("select * from ripresa_v1.send($1::jsonb, 'first', '1')", [target]);
      await waitForEffect(fx, id, 'saw');
      await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('waiting');
      const before = await fxSummary(fx, id);
      const text = typeof corrupt === 'string' ? corrupt : JSON.stringify(corrupt);
      if (kind === 'child') {
        expect((await db.query('update ripresa.wait_results set result = $2::jsonb where task_id = $1 returning idx', [id, text])).length).toBe(1);
      } else {
        const name = kind === 'receive' ? 'first' : 'saved';
        const changed = await db.query('update ripresa.checkpoints set value = $4::jsonb where task_id = $1 and kind = $2 and name = $3 returning seq', [id, kind, name, text]);
        expect(changed.length).toBe(1);
      }
      await db.query("select * from ripresa_v1.send($1::jsonb, 'go', '1')", [target]);
      await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('quarantined');
      const error = (await taskRow(db, id)).error as Record<string, unknown>;
      expect(error).toMatchObject({ type: 'undecodable_checkpoint' });
      expect(JSON.stringify(error)).not.toMatch(LEAKS);
      expect(await fxSummary(fx, id)).toEqual(before);
    });
  }

  for (const [what, n] of [['an integer beyond 2^53 - 1', '9007199254740992'], ['a fraction beyond it that a double rounds back into range (t-frac)', '9007199254740991.4']] as const) {
    test(`a payload holding ${what} is quarantined as undecodable before the handler starts`, { timeout: 60_000 }, async ({ db, fx, python, invariants }) => {
      invariants.optOut('stores a payload outside the profile straight into its row, to see it quarantined', ['I4', 'I8', 'I8w']);
      const id = await enqueue(db, 'flow', 'stored_corrupt', { kind: 'step' });
      await db.query(`update ripresa.tasks set payload = ('{"kind": "step", "n": ' || $2 || '}')::jsonb where id = $1`, [id, n]);
      await python.worker(WORKER);
      await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('quarantined');
      const error = (await taskRow(db, id)).error as Record<string, unknown>;
      expect(error).toMatchObject({ type: 'undecodable_checkpoint' });
      expect(JSON.stringify(error)).not.toMatch(LEAKS);
      expect(await fxSummary(fx, id)).toEqual({});
    });
  }

  // Astra's PY12-B2: at da65435 the guard took abs(Decimal(text)), which rounds in the application's
  // decimal context. At its default precision, 28 digits, a fraction beyond the bound with more
  // significant digits rounded back to the bound and decoded as 9007199254740991.0 in every read
  // path, both signs; at precision 2 so did ±9007199254740991.4. Now the test is exact whatever the
  // context. Each worker runs inside decimal.localcontext(): unchanged, precision 2, ROUND_FLOOR.
  const BEYOND = ['9007199254740991.0000000000001', '-9007199254740991.0000000000001', '9007199254740991.4', '-9007199254740991.4'];
  for (const context of ['unchanged', 'prec2', 'floor'] as const) {
    test(`fractions beyond 2^53 - 1 with 29 significant digits, and .4, both signs, are quarantined as undecodable in every read path (decimal context: ${context})`, { timeout: 120_000 }, async ({ db, fx, python, invariants }) => {
      invariants.optOut('stores values outside the profile straight into the rows, to see them quarantined', ['I4', 'I8', 'I8w']);
      const cases: { id: string; kind: string; n: string }[] = [];
      for (const n of BEYOND) {
        const id = await enqueue(db, 'flow', 'stored_corrupt', { kind: 'step' });
        await db.query(`update ripresa.tasks set payload = ('{"kind": "step", "n": ' || $2 || '}')::jsonb where id = $1`, [id, n]);
        cases.push({ id, kind: 'payload', n });
        for (const kind of ['step', 'receive', 'child']) {
          const stored = await enqueue(db, 'flow', 'stored_corrupt', { kind });
          if (kind === 'receive') await db.query("select * from ripresa_v1.send($1::jsonb, 'first', '1')", [JSON.stringify({ task_id: stored })]);
          cases.push({ id: stored, kind, n });
        }
      }
      const flags = context === 'unchanged' ? [] : ['--decimal-context', context];
      await python.worker(['--queues', 'flow', '--lease', '10', '--concurrency', '8', '--poll', '0.1', ...flags]);
      const before = new Map<string, Record<string, number>>();
      for (const { id, kind, n } of cases.filter((c) => c.kind !== 'payload')) {
        await waitForEffect(fx, id, 'saw', { timeoutMs: 30_000 });
        await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('waiting');
        before.set(id, await fxSummary(fx, id));
        if (kind === 'child') {
          expect((await db.query('update ripresa.wait_results set result = $2::jsonb where task_id = $1 returning idx', [id, `{"n": ${n}}`])).length).toBe(1);
        } else {
          const text = kind === 'step' ? `{"ok": ${n}}` : `{"outcome": "value", "value": ${n}}`;
          const name = kind === 'receive' ? 'first' : 'saved';
          const changed = await db.query('update ripresa.checkpoints set value = $4::jsonb where task_id = $1 and kind = $2 and name = $3 returning seq', [id, kind, name, text]);
          expect(changed.length).toBe(1);
        }
        await db.query("select * from ripresa_v1.send($1::jsonb, 'go', '1')", [JSON.stringify({ task_id: id })]);
      }
      for (const { id, kind, n } of cases) {
        await expect.poll(() => taskState(db, id), { timeout: 30_000, message: `${kind} holding ${n}` }).toBe('quarantined');
        const error = (await taskRow(db, id)).error as Record<string, unknown>;
        expect(error, `${kind} holding ${n}`).toMatchObject({ type: 'undecodable_checkpoint' });
        expect(JSON.stringify(error)).not.toMatch(LEAKS);
        expect(await fxSummary(fx, id), `${kind} holding ${n}: no effect after the corruption`).toEqual(before.get(id) ?? {});
      }
    });
  }
});

test.describe('python sdk: StepError retryability', () => {
  test('a NonRetryable a replay could not raise again stays non-retryable as a StepError', { timeout: 60_000 }, async ({ db, fx, python }) => {
    await python.worker(WORKER);
    const id = await enqueue(db, 'flow', 'local_nonretryable', {}, { max_attempts: 3, retry: { kind: 'fixed', delay_ms: 0 } });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('failed');
    expect(await taskRow(db, id)).toMatchObject({ epoch: '1', failures: 1, error: { type: 'StepError' } });
    expect(await fxSummary(fx, id)).toEqual({ 'stop/done@1': 1 });
  });

  test('errors the SDK makes are stored with the shared snake_case types, and replay as its own classes', { timeout: 60_000 }, async ({ db, python }) => {
    await python.worker(WORKER);
    const ok = await enqueue(db, 'flow', 'sdk_errors', { secs: 0.2 });
    const failing = await enqueue(db, 'flow', 'sdk_errors', { secs: 0.2, fail: true }, { max_attempts: 1 });

    await expect.poll(() => taskState(db, ok), { timeout: 20_000 }).toBe('succeeded');
    // Epoch 2 caught both again, rebuilt from their records as the SDK's classes.
    expect(await taskRow(db, ok)).toMatchObject({ epoch: '2', result: { timeout: 'StepTimeout', profile: 'ValueProfileError' } });
    const rows = await checkpoints(db, ok);
    expect(rows[0]?.value).toMatchObject({ error: { type: 'step_timeout', module: 'ripresa._errors', message: 'step timed out after 0.1 s' } });
    expect(rows[1]?.value).toMatchObject({ error: { type: 'value_profile', module: 'ripresa._errors' } });

    await expect.poll(() => taskState(db, failing), { timeout: 20_000 }).toBe('failed');
    expect((await taskRow(db, failing)).error).toMatchObject({ type: 'step_timeout', message: 'step timed out after 0.1 s', module: 'ripresa._errors' });
  });
});
