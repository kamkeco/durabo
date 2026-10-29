// Histories the engine returns in an unexpected form: a sleep checkpoint without a wake time, and a
// put_checkpoint that reports `stored` without the stored value.

import { expect, test } from '../../fixtures/index.ts';
import { attempts, enqueue, fxSummary, taskEffects, taskRow, taskState, waitForEffect } from './support.ts';

const WORKER = ['--queues', 'flow', '--lease', '2000', '--poll', '100'];

test.describe('typescript sdk: unexpected histories', () => {
  test('step failures replay as native errors, and those JSON would change (-0, getters, shared objects) are StepErrors on both runs', { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    await typescript.worker(WORKER);
    const id = await enqueue(db, 'flow', 'failure_shapes', {});
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');

    const step = (message: string): Record<string, unknown> => ({ name: 'StepError', message, native: true, negativeZero: false, hasList: false, alias: null });
    const expected = [
      { name: 'Error', message: 'plain', native: true, negativeZero: false, hasList: false, alias: null },
      step('negative zero'),
      step('array getter'),
      step('aliases'),
      // Re-review R3-1: accepted as exact, these were rebuilt differently on the replay.
      step('aggregate getter'),
      step('shared with its cause'),
      // Re-review R4-1: an errors list held twice was accepted, and the replay rebuilt two lists.
      step('shared errors list'),
      step('errors list shared with its cause'),
      step('errors list held by its cause'),
    ];
    const seen = (await taskEffects(fx, id)).filter((e) => e.effect.endsWith('/seen')).map((e) => [e.attempt, e.detail]);
    expect(seen).toEqual([[1, expected], [2, expected]]);
  });

  test("a claimed row's `now`, when the engine reports one, is the claim's database time a replayed sleep is compared with", { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    // Without `now` (this engine), lease_expires_at minus the lease is used: flow.e2e.ts covers it.
    // Wrap claim to add `now`, an hour late: a replayed sleep then counts as over at once.
    const sig = await db.one<{ args: string; result: string }>(
      "select pg_get_function_identity_arguments(p.oid) as args, pg_get_function_result(p.oid) as result from pg_proc p where p.oid = 'ripresa_v1.claim'::regproc",
    );
    const names = sig.args.split(',').map((a) => a.trim().split(' ')[0]).join(', ');
    await db.query(`alter function ripresa_v1.claim(${sig.args}) rename to claim_unwrapped`);
    await db.query(`create function ripresa_v1.claim(${sig.args}) returns ${sig.result.replace(/\)$/, ', now timestamptz)')}
      language sql security definer set search_path = pg_catalog, ripresa, pg_temp
      as $$ select c.*, clock_timestamp() + interval '1 hour' from ripresa_v1.claim_unwrapped(${names}) c $$`);
    await typescript.worker(WORKER);
    const id = await enqueue(db, 'flow', 'repeat', { ms: 60_000 }); // x, x, sleep 60 s, x
    await expect.poll(async () => (await attempts(db, id))[0]?.outcome, { timeout: 10_000 }).toBe('suspended');

    // Cancelled while asleep and resumed: the replay finds the wake time before the claim's `now`.
    expect((await db.one<{ s: string }>('select ripresa_v1.cancel($1) as s', [id])).s).toBe('cancelled');
    expect((await db.one<{ s: string }>('select ripresa_v1.resume($1) as s', [id])).s).toBe('resumed');
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect(await fxSummary(fx, id)).toEqual({ 'x/done@1': 2, 'x/done@2': 1 });
    expect((await attempts(db, id)).map((a) => a.outcome)).toEqual(['suspended', 'succeeded']);
  });

  // Engine answers (the engine core): a replayed sleep answered `elapsed` is over, and a
  // put_checkpoint answered `quarantined` stops the attempt.
  test('a replayed sleep the engine answers elapsed is over: the handler goes on', { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    // The claim's `now` an hour early: the SDK thinks the stored wake time is ahead and calls sleep
    // again, and the engine, whose clock says it's past, answers elapsed.
    const sig = await db.one<{ args: string; result: string }>(
      "select pg_get_function_identity_arguments(p.oid) as args, pg_get_function_result(p.oid) as result from pg_proc p where p.oid = 'ripresa_v1.claim'::regproc",
    );
    const names = sig.args.split(',').map((a) => a.trim().split(' ')[0]).join(', ');
    const id = await enqueue(db, 'flow', 'repeat', { ms: 1000 }); // x, x, sleep 1 s, x
    const first = await typescript.worker(WORKER, { name: 'ts-first' });
    await expect.poll(async () => (await attempts(db, id))[0]?.outcome, { timeout: 10_000 }).toBe('suspended');
    await first.terminate({ timeoutMs: 15_000 });
    await db.query(`alter function ripresa_v1.claim(${sig.args}) rename to claim_unwrapped`);
    await db.query(`create function ripresa_v1.claim(${sig.args}) returns ${sig.result.replace(/\)$/, ', now timestamptz)')}
      language sql security definer set search_path = pg_catalog, ripresa, pg_temp
      as $$ select c.*, clock_timestamp() - interval '1 hour' from ripresa_v1.claim_unwrapped(${names}) c $$`);
    const second = await typescript.worker(WORKER, { name: 'ts-second' });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect(await fxSummary(fx, id)).toEqual({ 'x/done@1': 2, 'x/done@2': 1 });
    expect((await attempts(db, id)).map((a) => a.outcome)).toEqual(['suspended', 'succeeded']);
    expect(second.output()).toMatch(/sleep "sleep" at seq 2 is over \(the engine says it woke at /);
  });

  test("a put_checkpoint the engine answers quarantined (a corrupt stored checkpoint) stops the attempt", { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    const worker = await typescript.worker(WORKER);
    const id = await enqueue(db, 'flow', 'slow_first_step', { ms: 1500 });
    await waitForEffect(fx, id, 's', { phase: 'start' });
    // Written behind the run's back while its step runs: the step's write meets it (`exists`).
    await db.query("insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at) values ($1, 0, 'step', 's', '{\"bad\": 1}', 1, now())", [id]);
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('quarantined');
    expect((await taskRow(db, id)).error).toMatchObject({ type: 'corrupt_checkpoint', seq: 0, kind: 'step', name: 's' });
    await worker.waitForLine(/quarantined by the engine: the checkpoint at seq 0 is corrupt/);
    expect(worker.output()).not.toMatch(/put_checkpoint returned quarantined|failed on attempt/);
    expect(await fxSummary(fx, id)).toEqual({ 's/start@1': 1 });
  });

  test('a sleep checkpoint without a valid wake time quarantines the task instead of counting as elapsed', { timeout: 60_000 }, async ({ db, typescript }) => {
    // Missing, unparsable, and (re-review R3-3) parseable by Date.parse without being the engine's
    // form: "0" reads as the year 2000, a day February lacks rolls over, no offset reads as local time.
    const values = [
      {}, { wake_at: 'soon' }, { wake_at: '0' }, { wake_at: '2026-02-30T00:00:00Z' }, { wake_at: '2020-01-01T00:00:00' },
      { wake_at: '2020-01-01T00:00:00Z', extra: 1 }, { wake_at: 0 },
    ];
    const ids: string[] = [];
    for (let i = 0; i < values.length; i += 1) ids.push(await enqueue(db, 'flow', 'nap', { ms: 1500 }));
    await typescript.worker(WORKER);
    for (const id of ids) await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('scheduled');
    for (const [i, id] of ids.entries()) {
      await db.query('update ripresa.checkpoints set value = $2::jsonb where task_id = $1 and seq = 0', [id, JSON.stringify(values[i])]);
    }

    for (const id of ids) {
      await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('quarantined');
      expect((await taskRow(db, id)).error?.message).toMatch(/^can't decode the checkpoint 0 \(sleep "sleep"\)/);
      expect((await taskRow(db, id)).error?.type).toBe('undecodable_checkpoint'); // STATUS, SDK round 3
    }
  });

  test("a put_checkpoint that doesn't return the stored value: the first run reads it back, so it sees the replay's key order", { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    // Rename the engine's function and wrap it, nulling the value it returns with `stored`.
    await db.query('alter function ripresa_v1.put_checkpoint(uuid, bigint, uuid, int, text, text, jsonb) rename to put_checkpoint_unwrapped');
    await db.query(`
      create function ripresa_v1.put_checkpoint(p_task_id uuid, p_epoch bigint, p_lease_token uuid, p_seq int, p_kind text, p_name text, p_value jsonb)
      returns table (status text, value jsonb) language sql security definer set search_path = pg_catalog, ripresa, pg_temp as $$
        select o.status, case when o.status = 'stored' then null else o.value end
        from ripresa_v1.put_checkpoint_unwrapped(p_task_id, p_epoch, p_lease_token, p_seq, p_kind, p_name, p_value) o
      $$`);
    await typescript.worker(WORKER);
    const id = await enqueue(db, 'flow', 'key_order', {});
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');

    // jsonb orders keys by length, then bytes: both runs see b, aa, name.
    const seen = (await taskEffects(fx, id)).filter((e) => e.effect.endsWith('/keys')).map((e) => [e.attempt, e.detail]);
    expect(seen).toEqual([[1, ['b', 'aa', 'name']], [2, ['b', 'aa', 'name']]]);
    expect((await taskRow(db, id)).result).toEqual(['b', 'aa', 'name']);
  });
});
