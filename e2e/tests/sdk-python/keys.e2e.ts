// Idempotency keys name their run (contract section 6, item 20): a task that continues as new keeps
// its id and numbers its durable calls from 0 again, so `<task id>:<seq>:<name>` alone would hand
// every run the first run's key. From run 2 the key is `<task id>:r<run>:<seq>:<name>`, and the run
// comes from claim's `run` column, which a worker never reads as 1 when it's missing.

import { mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import { attempts, enqueue, taskEffects, taskRow, taskState, unwrapClaim, wrapClaimDropping } from './support.ts';

const PARENTS = ['--queues', 'waits', '--concurrency', '4', '--poll', '0.2'];

/** What the step `charge` records: its key, ctx.idempotency_key('charge') inside its function and right before it. */
interface Started {
  readonly run: number;
  readonly key: string;
  readonly ctx: string;
  readonly before: string;
}

test.describe('python sdk: idempotency keys across runs', () => {
  test("review 7's rv_again: three runs of continue_as_new give three distinct keys, each the run's own", { timeout: 60_000 }, async ({ db, fx, python }) => {
    const id = await enqueue(db, 'waits', 'again', { n: 0, keys: [] });
    await python.worker(PARENTS, { name: 'py-again' });
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
    const result = (await taskRow(db, id)).result as { keys: string[]; run: number; next: string };
    expect(result.keys).toEqual([`${id}:0:charge`, `${id}:r2:0:charge`, `${id}:r3:0:charge`]);
    expect(result.run).toBe(3);
    // Section 6 item 20: the key a handler asks for uses the step's own seq inside its function, the
    // next seq outside it (the step's right before it, the next call's after it).
    expect(result.next).toBe(`${id}:r3:1:charge`);
    const started = (await taskEffects(fx, id)).map((e) => e.detail as Started);
    expect(started).toEqual(result.keys.map((key, i) => ({ run: i + 1, key, ctx: key, before: key })));
    expect((await attempts(db, id)).map((a) => a.outcome)).toEqual(['succeeded', 'succeeded', 'succeeded']);
  });

  test('within run 2, a worker killed while the step runs: the retried step gets the same key', { timeout: 90_000 }, async ({ db, fx, python }) => {
    const hold = join(mkdtempSync(join(tmpdir(), 'ripresa-keys-')), 'go');
    const id = await enqueue(db, 'waits', 'again', { n: 0, keys: [], hold });
    const first = await python.worker([...PARENTS, '--lease', '4'], { name: 'py-again-killed' });
    await expect.poll(async () => (await taskEffects(fx, id)).length, { timeout: 30_000, interval: 20 }).toBe(2);
    await first.kill();
    writeFileSync(hold, '');
    await python.worker(PARENTS, { name: 'py-again-takeover' });
    await expect.poll(() => taskState(db, id), { timeout: 40_000 }).toBe('succeeded');
    const started = (await taskEffects(fx, id)).map((e) => [e.attempt, e.detail as Started] as const);
    expect(started).toEqual([
      [1, { run: 1, key: `${id}:0:charge`, ctx: `${id}:0:charge`, before: `${id}:0:charge` }],
      [2, { run: 2, key: `${id}:r2:0:charge`, ctx: `${id}:r2:0:charge`, before: `${id}:r2:0:charge` }],
      [3, { run: 2, key: `${id}:r2:0:charge`, ctx: `${id}:r2:0:charge`, before: `${id}:r2:0:charge` }],
      [4, { run: 3, key: `${id}:r3:0:charge`, ctx: `${id}:r3:0:charge`, before: `${id}:r3:0:charge` }],
    ]);
    expect((await taskRow(db, id)).result).toMatchObject({ keys: [`${id}:0:charge`, `${id}:r2:0:charge`, `${id}:r3:0:charge`] });
    expect((await attempts(db, id)).map((a) => a.outcome)).toEqual(['succeeded', 'lost', 'succeeded', 'succeeded']);
  });

  // The worker refuses the batch and stops, but gives every task of it back first, so no attempt is
  // charged: with max_attempts 1, each task still runs on a correct worker (decided, as TypeScript
  // round 9 does).
  test('a claimed row without run (an engine older than this SDK) is refused as a protocol mismatch naming the column: the batch is released, its attempts end released, the worker stops, and the tasks run on a correct worker without losing an attempt', { timeout: 90_000 }, async ({ db, fx, python }) => {
    const ids: string[] = [];
    for (let i = 0; i < 3; i += 1) ids.push(await enqueue(db, 'basic', 'add_async', { a: i, b: 1 }, { max_attempts: 1 }));
    await wrapClaimDropping(db, ['run']);
    const worker = await python.worker(['--queues', 'basic', '--concurrency', '4'], { name: 'py-no-run' });
    const exit = await worker.waitForExit({ timeoutMs: 30_000 });
    expect(exit.code).not.toBe(0);
    expect(worker.output()).toMatch(/claim refused: a claimed row has no run column: the engine is older than this SDK, and idempotency keys name the task's run \(contract section 6, item 20\); upgrade the engine; the worker stops/);
    expect(worker.output()).toMatch(/ProtocolMismatch: a claimed row has no run column/);
    for (const id of ids) {
      expect(worker.output()).toMatch(new RegExp(`task ${id} released: this worker refused the claim that took it \\(attempt 1 ends released, not charged\\)`));
      expect(await taskEffects(fx, id)).toEqual([]);
      expect(await taskState(db, id)).toBe('ready');
      expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'released' }]);
    }
    await unwrapClaim(db);
    await python.worker(['--queues', 'basic', '--concurrency', '4'], { name: 'py-with-run' });
    for (const [i, id] of ids.entries()) {
      await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toMatch(/^(succeeded|failed|quarantined)$/);
      expect(await taskRow(db, id)).toMatchObject({ state: 'succeeded', result: { sum: i + 1 }, epoch: '2', failures: 0 });
      expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'released' }, { epoch: 2, outcome: 'succeeded' }]);
    }
  });
});
