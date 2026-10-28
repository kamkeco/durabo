// Error reports never fail. A handler's exception is reported as an error object in the engine's
// error profile: NUL and lone surrogates become U+FFFD, and the object is cut to 64 KiB of jsonb
// text (UTF-8, escapes included), with a marker. Before, `fail` refused such reports and the task
// only failed once its lease had expired, as `lease_expired`, after using up its attempts. A result
// the value profile refuses fails the task at once, without retrying it.

import { expect, test } from '../../fixtures/index.ts';
import { enqueue, fxSummary, taskRow, taskState } from './support.ts';

const WORKER = ['--queues', 'basic', '--lease', '5', '--poll', '0.1'];
const FIVE_ATTEMPTS = { max_attempts: 5, retry: { kind: 'fixed', delay_ms: 0 } };

test.describe('python sdk: error reports', () => {
  for (const [kind, message] of [
    ['nul', 'nul\uFFFDerror'],
    ['surrogate', 'lone \uFFFD surrogate'],
  ] as const) {
    test(`an exception whose message holds a ${kind} fails the task with a cleaned error`, { timeout: 60_000 }, async ({ db, fx, python }) => {
      const worker = await python.worker(WORKER);
      const id = await enqueue(db, 'basic', 'bad_error', { kind }, FIVE_ATTEMPTS);
      await expect.poll(() => taskState(db, id), { timeout: 15_000 }).toBe('failed');
      expect(await taskRow(db, id)).toMatchObject({ failures: 1, epoch: '1', error: { type: 'NonRetryable', message, module: 'ripresa._errors' } });
      expect(await fxSummary(fx, id)).toEqual({ 'bad_error/done@1': 1 });
      expect(worker.output()).not.toMatch(/reporting it failed too|refused its error report/);
    });
  }

  test('an exception with a 160 KB message fails the task with its error cut to 64 KiB', { timeout: 60_000 }, async ({ db, fx, python }) => {
    const worker = await python.worker(WORKER);
    const id = await enqueue(db, 'basic', 'bad_error', { kind: 'emoji' }, FIVE_ATTEMPTS);
    await expect.poll(() => taskState(db, id), { timeout: 15_000 }).toBe('failed');
    const row = await taskRow(db, id);
    expect(row).toMatchObject({ failures: 1, epoch: '1', error: { type: 'NonRetryable' } });
    expect(row.error?.message).toMatch(/^(😀)+…$/u);
    const { bytes } = await db.one<{ bytes: number }>('select octet_length(error::text) as bytes from ripresa.tasks where id = $1', [id]);
    expect(bytes).toBeGreaterThan(60_000);
    expect(bytes).toBeLessThanOrEqual(65_536);
    expect(await fxSummary(fx, id)).toEqual({ 'bad_error/done@1': 1 });
    expect(worker.output()).not.toMatch(/reporting it failed too|refused its error report/);
  });

  for (const floats of [false, true]) {
    test(`a result over the value profile fails the task without a retry (${floats ? 'numbers jsonb writes out in full' : 'strings'})`, { timeout: 60_000 }, async ({ db, fx, python }) => {
      await python.worker(WORKER);
      const id = await enqueue(db, 'basic', 'big_result', { floats }, FIVE_ATTEMPTS);
      await expect.poll(() => taskState(db, id), { timeout: 15_000 }).toBe('failed');
      expect(await taskRow(db, id)).toMatchObject({ failures: 1, epoch: '1', error: { type: 'ValueProfileError' } });
      // Checked before the round trip; numbers jsonb writes out in full are measured that way only
      // from the value-profile fix on, and until then the engine's refusal fails the task the same way.
      expect((await taskRow(db, id)).error?.message).toMatch(
        floats ? /^result: (\d+ bytes as JSON, more than 1048576|the engine refused it: result: must be at most 1048576 bytes as JSON text)$/ : /^result: \d+ bytes as JSON, more than 1048576$/,
      );
      expect(await fxSummary(fx, id)).toEqual({ 'big_result/done@1': 1 });
    });
  }
});
