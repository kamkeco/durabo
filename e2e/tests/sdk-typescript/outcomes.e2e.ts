// What an attempt's outcome waits for: the step failures the handler survived are checkpointed
// before any outcome is written (a failure, a release), and no outcome is written without them.

import { expect, type TestDb, test } from '../../fixtures/index.ts';
import { attempts, enqueue, fxSummary, taskState, waitForEffect } from './support.ts';

const WORKER = ['--queues', 'flow', '--lease', '2000', '--poll', '100'];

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
    const a = await typescript.worker([...WORKER, '--grace', '0'], { name: 'ts-stopping' });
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
});
