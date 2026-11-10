// The run number (contract section 6, an idempotency key names its run): `ripresa.tasks.run` is 1
// for a new task, and only continue_as_new adds one to it; the claim returns it. Retries, a lost
// lease and resume keep it. Virtual time (ripresa.fake_now) throughout.

import { expect, test } from '../../fixtures/index.ts';
import { type Claimed, Engine, type Lease } from './helpers.ts';

type WithRun = Claimed & { run: number };

async function continueAsNew(e: Engine, l: Lease): Promise<string> {
  const sql = 'select status from ripresa_v1.continue_as_new($1, $2, $3, $4, $5)';
  return (await e.one<{ status: string }>(sql, [l.task_id, l.epoch, l.lease_token, JSON.stringify({ next: true }), '{}'])).status;
}

test.describe('runs', () => {
  test('claim returns run 1 for a new task and n + 1 after n continuations; a retry, a lost lease and resume keep it', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', { n: 0 }, { max_attempts: 10, retry: { kind: 'fixed', delay_ms: 0 } });
    const claim = async (): Promise<WithRun> => (await e.claimOne()) as WithRun;
    const stored = async (): Promise<number> => (await e.one<{ run: number }>('select run from ripresa.tasks where id = $1', [id])).run;

    let c = await claim();
    expect(c.run).toBe(1);
    expect(await stored()).toBe(1);

    expect(await continueAsNew(e, c)).toBe('continued');
    c = await claim();
    expect([c.epoch, c.run]).toEqual(['2', 2]);

    // A retry.
    expect((await e.fail(c)).status).toBe('retry_scheduled');
    await e.tick();
    c = await claim();
    expect([c.epoch, c.failures, c.run]).toEqual(['3', 1, 2]);

    // A lost lease, reaped by tick: charged to the recovery budget, not to failures (revised OI-14).
    await e.advance(10_001);
    await e.tick();
    await e.tick();
    expect((await e.attempts(id)).at(-1)?.outcome).toBe('lost');
    c = await claim();
    expect([c.epoch, c.failures, c.run]).toEqual(['4', 1, 2]);

    // Failed for good, then resumed.
    expect((await e.fail(c, undefined, false)).status).toBe('failed');
    expect((await e.one<{ s: string }>('select ripresa_v1.resume($1) as s', [id])).s).toBe('resumed');
    c = await claim();
    expect([c.epoch, c.failures, c.run]).toEqual(['5', 0, 2]);

    // Two more continuations: three in all, run 4.
    expect(await continueAsNew(e, c)).toBe('continued');
    c = await claim();
    expect(c.run).toBe(3);
    expect(await continueAsNew(e, c)).toBe('continued');
    c = await claim();
    expect(c.run).toBe(4);
    expect(await stored()).toBe(4);
    expect(await e.complete(c, 'done')).toBe('ok');

    // Another task in the same queue starts at run 1.
    await e.enqueue('q', 'job', { n: 1 });
    expect((await claim()).run).toBe(1);
  });
});
