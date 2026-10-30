// Idempotency keys name their run (contract section 6; review 7's B1): a task that continues as
// new keeps its id and numbers its durable calls from 0 again, so `<task id>:<seq>:<name>` alone
// would hand every run the first run's key. From run 2 the key is `<task id>:r<run>:<seq>:<name>`.

import { mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { expect } from '../../fixtures/index.ts';
import { attempts, enqueue, taskEffects, taskRow, taskState, test } from './support.ts';

const PARENTS = ['--queues', 'waits', '--concurrency', '4'];

interface Started {
  readonly run: number;
  readonly key: string;
  readonly ctx: string;
}

test.describe('typescript sdk: idempotency keys across runs', () => {
  test("review 7's rv_again: three runs of continueAsNew give three distinct keys, each the run's own", { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    const id = await enqueue(db, 'waits', 'again', { n: 0, keys: [] });
    await typescript.worker(PARENTS, { name: 'ts-again' });
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
    const result = (await taskRow(db, id)).result as { keys: string[]; run: number };
    expect(result.keys).toEqual([`${id}:0:charge`, `${id}:r2:0:charge`, `${id}:r3:0:charge`]);
    expect(result.run).toBe(3);
    const started = (await taskEffects(fx, id)).map((e) => e.detail as Started);
    expect(started).toEqual(result.keys.map((key, i) => ({ run: i + 1, key, ctx: key })));
    expect((await attempts(db, id)).map((a) => a.outcome)).toEqual(['succeeded', 'succeeded', 'succeeded']);
  });

  test('within run 2, a worker killed while the step runs: the retried step gets the same key', { timeout: 90_000 }, async ({ db, fx, typescript }) => {
    const hold = join(mkdtempSync(join(tmpdir(), 'ripresa-keys-')), 'go');
    const id = await enqueue(db, 'waits', 'again', { n: 0, keys: [], hold });
    const first = await typescript.worker([...PARENTS, '--lease', '4000'], { name: 'ts-again-killed' });
    await expect.poll(async () => (await taskEffects(fx, id)).length, { timeout: 30_000, interval: 20 }).toBe(2);
    await first.kill();
    writeFileSync(hold, '');
    await typescript.worker(PARENTS, { name: 'ts-again-takeover' });
    await expect.poll(() => taskState(db, id), { timeout: 40_000 }).toBe('succeeded');
    const started = (await taskEffects(fx, id)).map((e) => [e.attempt, e.detail as Started] as const);
    expect(started).toEqual([
      [1, { run: 1, key: `${id}:0:charge`, ctx: `${id}:0:charge` }],
      [2, { run: 2, key: `${id}:r2:0:charge`, ctx: `${id}:r2:0:charge` }],
      [3, { run: 2, key: `${id}:r2:0:charge`, ctx: `${id}:r2:0:charge` }],
      [4, { run: 3, key: `${id}:r3:0:charge`, ctx: `${id}:r3:0:charge` }],
    ]);
    expect((await taskRow(db, id)).result).toMatchObject({ keys: [`${id}:0:charge`, `${id}:r2:0:charge`, `${id}:r3:0:charge`] });
    expect((await attempts(db, id)).map((a) => a.outcome)).toEqual(['succeeded', 'lost', 'succeeded', 'succeeded']);
  });
});
