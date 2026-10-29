// ctx.race in the TypeScript SDK: the winner is decided once and checkpointed as `ripresa:race`, so
// a replay, where every recorded call resolves at once, waits for the same winner.

import { expect, type TestDb, test } from '../../fixtures/index.ts';
import { attempts, enqueue, fxSummary, taskEffects, taskRow, taskState } from './support.ts';

const WORKER = ['--queues', 'flow', '--lease', '2000', '--concurrency', '4', '--poll', '100'];

async function history(db: TestDb, id: string): Promise<unknown[]> {
  const rows = await db.query<{ seq: number; kind: string; name: string; value: unknown }>(
    'select seq, kind, name, value from ripresa_v1.checkpoints($1) order by seq', [id],
  );
  return rows.map((c) => [c.seq, c.kind, c.name, c.value]);
}

test.describe('typescript sdk: ctx.race', () => {
  test('the replay waits for the recorded winner, though the loser resolves first then', { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    await typescript.worker(WORKER);
    const id = await enqueue(db, 'flow', 'ctx_race', {});
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');

    // Both runs saw the fast step's value; on the replay the slow step resolved first.
    const seen = (await taskEffects(fx, id)).filter((e) => e.effect.endsWith('/seen')).map((e) => [e.attempt, e.detail]);
    expect(seen).toEqual([[1, 2], [2, 2]]);
    expect(await taskRow(db, id)).toMatchObject({ result: 2, failures: 0, error: null });
    // The race's seq comes after its calls'; the loser ran once, before the sleep handed the task back.
    expect(await history(db, id)).toEqual([
      [0, 'step', 'slow', { ok: 1 }],
      [1, 'step', 'fast', { ok: 2 }],
      [2, 'step', 'ripresa:race', { ok: 1 }],
      [3, 'sleep', 'sleep', { wake_at: expect.stringMatching(/Z$/) }],
    ]);
    expect(await fxSummary(fx, id)).toEqual({ 'slow/done@1': 1, 'fast/done@1': 1, 'seen/done@1': 1, 'seen/done@2': 1 });
    expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'suspended' }, { epoch: 2, outcome: 'succeeded' }]);
  });

  test('a winner that failed: the race throws its error, on the replay too', { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    await typescript.worker(WORKER);
    const id = await enqueue(db, 'flow', 'ctx_race', { failFast: true });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');

    const seen = (await taskEffects(fx, id)).filter((e) => e.effect.endsWith('/seen')).map((e) => [e.attempt, e.detail]);
    expect(seen).toEqual([[1, 'TypeError: fast failed'], [2, 'TypeError: fast failed']]);
    const steps = (await history(db, id)) as Array<[number, string, string, Record<string, unknown>]>;
    expect(steps.map(([seq, kind, name, value]) => [seq, kind, name, Object.keys(value)])).toEqual([
      [0, 'step', 'slow', ['ok']],
      [1, 'step', 'fast', ['error']],
      [2, 'step', 'ripresa:race', ['ok']],
      [3, 'sleep', 'sleep', ['wake_at']],
    ]);
    expect(steps[2]?.[3]).toEqual({ ok: 1 });
    expect(await fxSummary(fx, id)).toEqual({ 'slow/done@1': 1, 'fast/done@1': 1, 'seen/done@1': 1, 'seen/done@2': 1 });
  });

  test('a replay that passes fewer calls than the recorded winner needs is quarantined as nondeterminism', { timeout: 60_000 }, async ({ db, typescript }) => {
    await typescript.worker(WORKER);
    const id = await enqueue(db, 'flow', 'ctx_race', { shrink: true });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('quarantined');

    expect(await taskRow(db, id)).toMatchObject({
      error: {
        type: 'nondeterminism',
        message: 'replay diverged at seq 2: the race recorded call 1 as its winner, and the code passes 1 calls',
        seq: 2,
        replayed: { kind: 'step', name: 'ripresa:race' },
      },
    });
  });

  test('reserved step names, empty races and promises of no durable call are refused before taking a seq', { timeout: 60_000 }, async ({ db, typescript }) => {
    await typescript.worker(WORKER);
    const id = await enqueue(db, 'flow', 'race_refusals', {});
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');

    const refused = (await taskRow(db, id)).result as string[];
    expect(refused).toHaveLength(6);
    expect(refused[0]).toMatch(/^ValueProfileError: .*step name.*"ripresa:" are reserved for the SDK/);
    expect(refused[1]).toMatch(/^ValueProfileError: .*ctx\.race.*non-empty array/);
    expect(refused[2]).toMatch(/^ValueProfileError: .*calls\[0\].*durable call/);
    expect(refused[3]).toMatch(/^ValueProfileError: .*ctx\.race.*non-empty array/);
    expect(refused[4]).toMatch(/^RipresaError: ctx\.(race|step) can't be called inside a step's function/);
    expect(refused[5]).toMatch(/^ValueProfileError: ctx\.race calls\[1\]: is calls\[0\] again/); // as in the Python SDK
    // The inner step and race of the refused nesting took no seq either, nor did any refusal.
    expect(await history(db, id)).toEqual([
      [0, 'step', 'outer', { error: expect.anything() }],
      [1, 'step', 'twice', { ok: 2 }],
      [2, 'step', 'after', { ok: 'after' }],
    ]);
  });

  // Re-review R3-6. A sleep suspends the run instead of settling in it: raced, two sleeps made the
  // race's winner wait for both, across attempts, and a sleep beside a step re-ran the code after
  // the race once the losing sleep suspended. The race is refused at the call instead.
  for (const mode of ['sleeps', 'step'] as const) {
    test(`a race over a sleep is refused at the call, before it takes a seq (${mode})`, { timeout: 60_000 }, async ({ db, fx, typescript }) => {
      await typescript.worker(WORKER);
      const id = await enqueue(db, 'flow', 'race_suspending', { mode });
      await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');

      const refusal = /^ValueProfileError: ctx\.race calls\[0\]: is a sleep, which suspends the run instead of settling in it: .*timeoutMs/;
      expect((await taskRow(db, id)).result).toMatch(refusal);
      // Every attempt was refused alike; none decided a winner.
      const raced = (await taskEffects(fx, id)).filter((e) => e.effect.endsWith('/raced')).map((e) => e.detail);
      expect(raced.length).toBeGreaterThan(0);
      for (const detail of raced) expect(detail).toMatch(refusal);
      // The refused race took no seq: `after` follows the race's two calls.
      expect(await history(db, id)).toEqual([
        [0, 'sleep', 'nap', { wake_at: expect.stringMatching(/Z$/) }],
        mode === 'sleeps' ? [1, 'sleep', 'longer', { wake_at: expect.stringMatching(/Z$/) }] : [1, 'step', 'other', { ok: 'step' }],
        [2, 'step', 'after', { ok: expect.stringMatching(refusal) }],
      ]);
      if (mode === 'step') expect(await fxSummary(fx, id)).toMatchObject({ 'other/done@1': 1 });
    });
  }
});
