// Failures that must not be retried stay so: a NonRetryableError that reaches the handler as a
// StepError, and a result the engine refuses at completion.

import { expect, test } from '../../fixtures/index.ts';
import { attempts, enqueue, fxSummary, taskRow, taskState } from './support.ts';

const WORKER = ['--queues', 'basic', '--lease', '2000', '--poll', '100'];
const THRICE = { max_attempts: 3, retry: { kind: 'fixed', delay_ms: 0 } };

test.describe('typescript sdk: retryability', () => {
  test("a NonRetryableError a replay can't rebuild becomes a StepError that isn't retried either", { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    await typescript.worker(WORKER);
    const subclass = await enqueue(db, 'basic', 'unlisted', {}, THRICE);
    const dated = await enqueue(db, 'basic', 'unlisted', { date: true }, THRICE);
    for (const id of [subclass, dated]) {
      await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('failed');
      expect(await taskRow(db, id)).toMatchObject({ failures: 1, error: { type: 'StepError', message: 'declined' } });
      expect(await fxSummary(fx, id)).toEqual({ 'pay/done@1': 1 });
      expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'failed' }]);
    }
  });

  test('a result the engine refuses at completion fails the task without a retry, instead of letting its lease expire', { timeout: 60_000 }, async ({ db, typescript }) => {
    // complete() refuses results holding REFUSE_ME with 22023, as for a value outside the profile.
    await db.query('alter function ripresa_v1.complete(uuid, bigint, uuid, jsonb) rename to complete_unwrapped');
    await db.query(`
      create function ripresa_v1.complete(p_task_id uuid, p_epoch bigint, p_lease_token uuid, p_result jsonb)
      returns text language plpgsql security definer set search_path = pg_catalog, ripresa, pg_temp as $$
      begin
        if p_result::text like '%REFUSE_ME%' then raise exception 'result refused by the test' using errcode = '22023'; end if;
        return ripresa_v1.complete_unwrapped(p_task_id, p_epoch, p_lease_token, p_result);
      end $$`);
    await typescript.worker(WORKER);
    const id = await enqueue(db, 'basic', 'loud', { secret: 'REFUSE_ME', succeed: true }, THRICE);
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('failed');

    expect(await taskRow(db, id)).toMatchObject({ failures: 1, error: { type: 'ValueProfileError', message: expect.stringMatching(/result refused by the test/) } });
    expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'failed' }]);
  });
});
