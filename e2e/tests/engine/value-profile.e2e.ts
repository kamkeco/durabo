// The value profile (contract section 4): every public function rejects what an SDK couldn't
// process with SQLSTATE 22023, and whatever it accepts, claims, transitions and tick process.

import { expect, test } from '../../fixtures/index.ts';
import { CAPS, Engine, WORKER_A, nested, sqlError } from './helpers.ts';

const j = JSON.stringify;
const ID = '00000000-0000-4000-8000-0000000000aa';
const TOKEN = '00000000-0000-4000-8000-0000000000bb';
const LEASE = { task_id: ID, epoch: 1, lease_token: TOKEN };
const BOOM = { type: 'E', message: 'm' };

const ENQ = 'select * from ripresa_v1.enqueue($1, $2, $3, $4)';
const MANY = 'select * from ripresa_v1.enqueue_many($1)';
const QUEUE = 'select * from ripresa_v1.put_queue($1, $2)';
const CLAIM = 'select * from ripresa_v1.claim($1, $2, $3, $4, $5)';
const RENEW = 'select * from ripresa_v1.renew($1, $2, $3)';
const COMPLETE = 'select ripresa_v1.complete($1, $2, $3, $4)';
const FAIL = 'select * from ripresa_v1.fail($1, $2, $3, $4, $5)';
const PUT = 'select * from ripresa_v1.put_checkpoint($1, $2, $3, $4, $5, $6, $7)';
const SLEEP = 'select * from ripresa_v1.sleep($1, $2, $3, $4, $5, $6, $7)';
const READ = 'select * from ripresa_v1.checkpoints($1, $2, $3)';
const WORKER = 'select ripresa_v1.register_worker($1, $2)';

const enq = (options: unknown, payload = '{}', queue = 'q', task = 'job') => [queue, task, payload, j(options)];
const many = (n: number) => Array.from({ length: n }, () => ({ queue: 'q', task: 'job', payload: 1 }));

const INVALID: [string, string, unknown[]][] = [
  ['queue name with a space', ENQ, enq({}, '{}', 'has space')],
  ['queue name of 129 characters', ENQ, enq({}, '{}', 'q'.repeat(129))],
  ['queue name starting with a dash', ENQ, enq({}, '{}', '-q')],
  ['empty task name', ENQ, enq({}, '{}', 'q', '')],
  ['non-ASCII task name', ENQ, enq({}, '{}', 'q', 'tâche')],
  ['payload nested 65 deep', ENQ, enq({}, nested(65), 'never')],
  ['payload nested 1000 deep', ENQ, enq({}, nested(1000), 'never')],
  ['payload integer 2^53', ENQ, enq({}, '{"n": 9007199254740992}', 'never')],
  ['payload integer -2^53', ENQ, enq({}, '[-9007199254740992]', 'never')],
  ['payload number 1e400', ENQ, enq({}, '[1e400]', 'never')],
  ['payload number 1e20', ENQ, enq({}, '[1e20]', 'never')],
  ['payload 2^53 written as a fraction', ENQ, enq({}, '[9007199254740992.0]', 'never')],
  ['payload fraction just above 2^53 - 1', ENQ, enq({}, '[9007199254740991.5]', 'never')],
  ['payload fraction below -(2^53 - 1)', ENQ, enq({}, '{"a": [-9007199254740991.01]}', 'never')],
  ['payload large fraction', ENQ, enq({}, '[123456789012345678901234567890.5]', 'never')],
  ['payload fraction beyond a double', ENQ, enq({}, `[${'9'.repeat(400)}.5]`, 'never')],
  ['payload over 1 MiB', ENQ, enq({}, j('x'.repeat(1_048_577)), 'never')],
  ['options not an object', ENQ, ['q', 'job', '{}', '[]']],
  ['unknown option', ENQ, enq({ bogus: 1 })],
  ['run_at infinity', ENQ, enq({ run_at: 'infinity' })],
  ['run_at -infinity', ENQ, enq({ run_at: '-infinity' })],
  ['run_at before 1970', ENQ, enq({ run_at: '1969-12-31T23:59:59Z' })],
  ['run_at after 9999-12-31', ENQ, enq({ run_at: '9999-12-31T00:00:01Z' })],
  ['run_at in year 10000', ENQ, enq({ run_at: '10000-01-01T00:00:00Z' })],
  ['run_at without an offset', ENQ, enq({ run_at: '2030-01-01T00:00:00' })],
  ['run_at not a timestamp', ENQ, enq({ run_at: 'tomorrow' })],
  ['run_at a number', ENQ, enq({ run_at: 1893456000000 })],
  ['run_at and delay_ms', ENQ, enq({ run_at: '2030-01-01T00:00:00Z', delay_ms: 1 })],
  ['negative delay', ENQ, enq({ delay_ms: -1 })],
  ['delay over 100 years', ENQ, enq({ delay_ms: 3_153_600_000_001 })],
  ['fractional delay', ENQ, enq({ delay_ms: 1.5 })],
  ['delay as a string', ENQ, enq({ delay_ms: '100' })],
  ['priority 32768', ENQ, enq({ priority: 32768 })],
  ['priority -32769', ENQ, enq({ priority: -32769 })],
  ['max_attempts 0', ENQ, enq({ max_attempts: 0 })],
  ['max_attempts 100000', ENQ, enq({ max_attempts: 100_000 })],
  ['handler_version 0', ENQ, enq({ handler_version: 0 })],
  ['handler_version 2^31', ENQ, enq({ handler_version: 2_147_483_648 })],
  ['unknown retry kind', ENQ, enq({ retry: { kind: 'sometimes' } })],
  ['fixed retry without a delay', ENQ, enq({ retry: { kind: 'fixed' } })],
  ['retry delay over 7 days', ENQ, enq({ retry: { kind: 'fixed', delay_ms: 604_800_001 } })],
  ['retry factor 11', ENQ, enq({ retry: { kind: 'exponential', base_ms: 1, factor: 11 } })],
  ['retry factor 0.5', ENQ, enq({ retry: { kind: 'exponential', base_ms: 1, factor: 0.5 } })],
  ['retry jitter 1.5', ENQ, enq({ retry: { kind: 'exponential', base_ms: 1, jitter: 1.5 } })],
  ['retry max_ms over 7 days', ENQ, enq({ retry: { kind: 'exponential', base_ms: 1, max_ms: 604_800_001 } })],
  ['retry with an unknown key', ENQ, enq({ retry: { kind: 'none', extra: 1 } })],
  ['retry not an object', ENQ, enq({ retry: 'none' })],
  ['empty idempotency key', ENQ, enq({ idempotency_key: '' })],
  ['idempotency key over 512 bytes', ENQ, enq({ idempotency_key: 'é'.repeat(257) })],
  ['idempotency key a number', ENQ, enq({ idempotency_key: 5 })],
  ['header value a number', ENQ, enq({ headers: { a: 1 } })],
  ['nested header', ENQ, enq({ headers: { a: { b: 'c' } } })],
  ['headers an array', ENQ, enq({ headers: ['a'] })],
  ['headers over 16 KiB', ENQ, enq({ headers: { a: 'x'.repeat(16_400) } })],
  ['negative start deadline', ENQ, enq({ deadlines: { start_ms: -1 } })],
  ['total deadline over 100 years', ENQ, enq({ deadlines: { total_ms: 3_153_600_000_001 } })],
  ['unknown deadline', ENQ, enq({ deadlines: { idle_ms: 1 } })],
  ['deadlines not an object', ENQ, enq({ deadlines: 5 })],
  ['enqueue_many items not an array', MANY, ['{}']],
  ['enqueue_many with 1001 items', MANY, [j(many(1001))]],
  ['enqueue_many item not an object', MANY, ['[1]']],
  ['enqueue_many item with an unknown key', MANY, [j([{ queue: 'q', task: 'job', payload: 1, extra: 1 }])]],
  ['enqueue_many item without a queue', MANY, [j([{ task: 'job', payload: 1 }])]],
  ['enqueue_many item with a deep payload', MANY, [`[{"queue": "never", "task": "job", "payload": ${nested(65)}}]`]],
  ['put_queue bad name', QUEUE, ['bad name', '{}']],
  ['put_queue unknown option', QUEUE, ['q', j({ visibility_ms: 1 })]],
  ['put_queue paused not a boolean', QUEUE, ['q', j({ paused: 'yes' })]],
  ['put_queue retention over 100 years', QUEUE, ['q', j({ retention_ms: 3_153_600_000_001 })]],
  ['put_queue retention 1e300', QUEUE, ['q', '{"retention_ms": 1e300}']],
  ['put_queue default_max_attempts 1001', QUEUE, ['q', j({ default_max_attempts: 1001 })]],
  ['put_queue invalid default_retry', QUEUE, ['q', j({ default_retry: { kind: 'fixed', delay_ms: -1 } })]],
  ['put_queue default_lease_ms 999', QUEUE, ['q', j({ default_lease_ms: 999 })]],
  ['put_queue default_lease_ms 3600001', QUEUE, ['q', j({ default_lease_ms: 3_600_001 })]],
  ['claim without a worker', CLAIM, [null, 'q', j(CAPS), 10, 10_000]],
  ['claim bad queue', CLAIM, [WORKER_A, 'q q', j(CAPS), 10, 10_000]],
  ['claim capabilities not an array', CLAIM, [WORKER_A, 'q', '{}', 10, 10_000]],
  ['claim capability without a version', CLAIM, [WORKER_A, 'q', j([{ task: 'job' }]), 10, 10_000]],
  ['claim capability version 0', CLAIM, [WORKER_A, 'q', j([{ task: 'job', version: 0 }]), 10, 10_000]],
  ['claim capability bad task', CLAIM, [WORKER_A, 'q', j([{ task: '', version: 1 }]), 10, 10_000]],
  ['claim capability unknown key', CLAIM, [WORKER_A, 'q', j([{ task: 'job', version: 1, x: 1 }]), 10, 10_000]],
  ['claim 1001 capabilities', CLAIM, [WORKER_A, 'q', j(Array(1001).fill(CAPS[0])), 10, 10_000]],
  ['claim limit 0', CLAIM, [WORKER_A, 'q', j(CAPS), 0, 10_000]],
  ['claim limit 1001', CLAIM, [WORKER_A, 'q', j(CAPS), 1001, 10_000]],
  ['claim limit null', CLAIM, [WORKER_A, 'q', j(CAPS), null, 10_000]],
  ['claim lease 999 ms', CLAIM, [WORKER_A, 'q', j(CAPS), 1, 999]],
  ['claim lease 3600001 ms', CLAIM, [WORKER_A, 'q', j(CAPS), 1, 3_600_001]],
  ['renew without a worker', RENEW, [null, j([LEASE]), 10_000]],
  ['renew leases not an array', RENEW, [WORKER_A, '{}', 10_000]],
  ['renew bad task_id', RENEW, [WORKER_A, j([{ ...LEASE, task_id: 'x' }]), 10_000]],
  ['renew epoch 0', RENEW, [WORKER_A, j([{ ...LEASE, epoch: 0 }]), 10_000]],
  ['renew fractional epoch', RENEW, [WORKER_A, j([{ ...LEASE, epoch: 1.5 }]), 10_000]],
  ['renew without a token', RENEW, [WORKER_A, j([{ task_id: ID, epoch: 1 }]), 10_000]],
  ['renew unknown key', RENEW, [WORKER_A, j([{ ...LEASE, worker: 1 }]), 10_000]],
  ['renew the same task twice', RENEW, [WORKER_A, j([LEASE, LEASE]), 10_000]],
  ['renew 1001 leases', RENEW, [WORKER_A, j(Array(1001).fill(LEASE)), 10_000]],
  ['renew lease_ms null', RENEW, [WORKER_A, j([LEASE]), null]],
  ['renew lease_ms 999', RENEW, [WORKER_A, j([LEASE]), 999]],
  ['complete without a task', COMPLETE, [null, 1, TOKEN, '1']],
  ['complete epoch 0', COMPLETE, [ID, 0, TOKEN, '1']],
  ['complete without a token', COMPLETE, [ID, 1, null, '1']],
  ['complete deep result', COMPLETE, [ID, 1, TOKEN, nested(65)]],
  ['complete result 2^53', COMPLETE, [ID, 1, TOKEN, '9007199254740992']],
  ['complete result over 1 MiB', COMPLETE, [ID, 1, TOKEN, j('x'.repeat(1_048_577))]],
  ['fail error not an object', FAIL, [ID, 1, TOKEN, '"boom"', true]],
  ['fail error without a type', FAIL, [ID, 1, TOKEN, j({ message: 'm' }), true]],
  ['fail error message not a string', FAIL, [ID, 1, TOKEN, j({ type: 'E', message: 5 }), true]],
  ['fail error over 64 KiB', FAIL, [ID, 1, TOKEN, j({ ...BOOM, stack: 'x'.repeat(65_536) }), true]],
  ['fail error nested too deep', FAIL, [ID, 1, TOKEN, `{"type": "E", "message": "m", "d": ${nested(70)}}`, true]],
  ['fail retryable null', FAIL, [ID, 1, TOKEN, j(BOOM), null]],
  ['release without a token', 'select ripresa_v1.release($1, $2, $3)', [ID, 1, null]],
  ['acknowledge_cancel epoch 0', 'select ripresa_v1.acknowledge_cancel($1, $2, $3)', [ID, 0, TOKEN]],
  ['quarantine reason without a message', 'select ripresa_v1.quarantine($1, $2, $3, $4)', [ID, 1, TOKEN, j({ type: 'E' })]],
  ['put_checkpoint seq -1', PUT, [ID, 1, TOKEN, -1, 'step', 's', '{"ok": 1}']],
  ['put_checkpoint seq null', PUT, [ID, 1, TOKEN, null, 'step', 's', '{"ok": 1}']],
  ['put_checkpoint unknown kind', PUT, [ID, 1, TOKEN, 0, 'teleport', 's', '{"ok": 1}']],
  ['put_checkpoint engine-owned kind sleep', PUT, [ID, 1, TOKEN, 0, 'sleep', 's', '{"wake_at": "2030-01-01T00:00:00Z"}']],
  ['put_checkpoint engine-owned kind patch', PUT, [ID, 1, TOKEN, 0, 'patch', 's', '{"ok": 1}']],
  ['put_checkpoint empty name', PUT, [ID, 1, TOKEN, 0, 'step', '', '{"ok": 1}']],
  ['put_checkpoint name over 255 bytes', PUT, [ID, 1, TOKEN, 0, 'step', 'é'.repeat(128), '{"ok": 1}']],
  ['put_checkpoint value not an envelope', PUT, [ID, 1, TOKEN, 0, 'step', 's', '1']],
  ['put_checkpoint value with ok and error', PUT, [ID, 1, TOKEN, 0, 'step', 's', j({ ok: 1, error: BOOM })]],
  ['put_checkpoint error without a message', PUT, [ID, 1, TOKEN, 0, 'step', 's', j({ error: { type: 'E' } })]],
  ['put_checkpoint deep value', PUT, [ID, 1, TOKEN, 0, 'step', 's', `{"ok": ${nested(64)}}`]],
  ['put_checkpoint value -2^53', PUT, [ID, 1, TOKEN, 0, 'step', 's', '{"ok": -9007199254740992}']],
  ['sleep with wake_at and delay', SLEEP, [ID, 1, TOKEN, 0, 'nap', '2030-01-02T00:00:00Z', 1000]],
  ['sleep with neither', SLEEP, [ID, 1, TOKEN, 0, 'nap', null, null]],
  ['sleep until infinity', SLEEP, [ID, 1, TOKEN, 0, 'nap', 'infinity', null]],
  ['sleep until year 10000', SLEEP, [ID, 1, TOKEN, 0, 'nap', '10000-01-01T00:00:00Z', null]],
  ['sleep a negative delay', SLEEP, [ID, 1, TOKEN, 0, 'nap', null, -1]],
  ['sleep over 100 years', SLEEP, [ID, 1, TOKEN, 0, 'nap', null, 3_153_600_000_001]],
  ['sleep with an empty name', SLEEP, [ID, 1, TOKEN, 0, '', null, 1000]],
  ['checkpoints limit 0', READ, [ID, -1, 0]],
  ['checkpoints limit 1001', READ, [ID, -1, 1001]],
  ['checkpoints after_seq -2', READ, [ID, -2, 10]],
  ['checkpoints without a task', READ, [null, -1, 10]],
  ['tick max_ms 0', 'select * from ripresa_v1.tick(null, 0)', []],
  ['tick max_ms 60001', 'select * from ripresa_v1.tick(null, 60001)', []],
  ['cancel without a task', 'select ripresa_v1.cancel(null)', []],
  ['resume unknown option', 'select ripresa_v1.resume($1, $2)', [ID, j({ force: true })]],
  ['resume empty on_behalf_of', 'select ripresa_v1.resume($1, $2)', [ID, j({ on_behalf_of: '' })]],
  ['register_worker unknown info', WORKER, [WORKER_A, j({ hostname: 'h' })]],
  ['register_worker queues not an array', WORKER, [WORKER_A, j({ queues: 'q' })]],
  ['register_worker bad queue name', WORKER, [WORKER_A, j({ queues: ['bad name'] })]],
  ['register_worker bad capability', WORKER, [WORKER_A, j({ capabilities: [{ task: 'job', version: -1 }] })]],
  ['register_worker negative pid', WORKER, [WORKER_A, j({ pid: -1 })]],
  ['register_worker empty sdk', WORKER, [WORKER_A, j({ sdk: '' })]],
  ['register_worker without a worker', WORKER, [null, '{}']],
  ['heartbeat_worker without a worker', 'select ripresa_v1.heartbeat_worker(null)', []],
  ['heartbeat_worker draining null', 'select ripresa_v1.heartbeat_worker($1, null)', [WORKER_A]],
];

test.describe('value profile', () => {
  test('every public function rejects invalid input with 22023 and writes nothing', async ({ db }) => {
    const e = await Engine.open(db);
    await e.enqueue('q', 'job', {});
    for (const [label, sql, params] of INVALID) {
      const err = await sqlError(e.query(sql, params));
      expect({ label, code: err?.code }).toEqual({ label, code: '22023' });
      // The message names the field.
      expect({ label, message: err?.message }).toEqual({ label, message: expect.stringMatching(/^[a-z_.[\]0-9]+: /) });
    }
    const counts = await e.one<{ tasks: string; queues: string[]; workers: string }>(
      `select (select count(*) from ripresa.tasks) as tasks,
              (select array_agg(name order by name) from ripresa.queues) as queues,
              (select count(*) from ripresa.workers) as workers`,
    );
    expect(counts).toEqual({ tasks: '1', queues: ['q'], workers: '0' });
  });

  test("input PostgreSQL can't decode fails before the function runs, with PostgreSQL's own SQLSTATE", async ({ db }) => {
    const e = await Engine.open(db);
    // Typed arguments are decoded before a function body runs, so these never reach the engine's
    // checks: SDKs validate them client-side and map these codes to their value-profile error.
    const DECODING: [string, string, unknown[], string][] = [
      ['JSON text with \\u0000', ENQ, ['q', 'job', '{"a": "\\u0000"}', '{}'], '22P05'],
      ['text that is not JSON', ENQ, ['q', 'job', '{"a": ', '{}'], '22P02'],
      ['a JSON number past numeric', ENQ, ['q', 'job', '[1e-20000]', '{}'], '22003'],
      ['text with a NUL byte', ENQ, ['q', 'job\u0000', '{}', '{}'], '22021'],
      ['a uuid that is not one', COMPLETE, ['x', 1, TOKEN, '1'], '22P02'],
      ['an epoch that is not an integer', COMPLETE, [ID, '1.5', TOKEN, '1'], '22P02'],
      ['an int argument beyond int', CLAIM, [WORKER_A, 'q', j(CAPS), '2147483648', 10_000], '22003'],
      ['a timestamp that is not one', SLEEP, [ID, 1, TOKEN, 0, 'nap', 'not a time', null], '22007'],
      ['a timestamp beyond PostgreSQL', SLEEP, [ID, 1, TOKEN, 0, 'nap', '294277-01-01T00:00:00Z', null], '22008'],
    ];
    for (const [label, sql, params, code] of DECODING) {
      const err = await sqlError(e.query(sql, params));
      expect({ label, code: err?.code }).toEqual({ label, code });
    }
    const { tasks } = await e.one<{ tasks: string }>('select count(*) as tasks from ripresa.tasks');
    expect(tasks).toBe('0');
  });

  test('the tables refuse a stored time outside the profile, whoever writes it', async ({ db }) => {
    const e = await Engine.open(db);
    await e.enqueue('running', 'job', {}, { deadlines: { start_ms: 1000, total_ms: 1000, run_ms: 1000 } });
    const running = await e.claimOne('running');
    await e.enqueue('failed', 'job', {});
    const failed = await e.claimOne('failed');
    expect((await e.fail(failed)).status).toBe('retry_scheduled');

    // [table, column, the task whose row it is]
    const columns: [string, string, string][] = [
      ...['run_at', 'enqueued_at', 'started_at', 'finished_at', 'start_deadline_at', 'total_deadline_at', 'attempt_deadline_at', 'progress_at'].map(
        (column): [string, string, string] => ['tasks', column, running.task_id],
      ),
      ['leases', 'expires_at', running.task_id],
      ['attempts', 'started_at', failed.task_id],
      ['attempts', 'ended_at', failed.task_id],
      ['attempts', 'response_at', failed.task_id],
    ];
    const outside = ['infinity', '-infinity', '294276-12-31 00:00:00+00', '1969-12-31 23:59:59.999999+00', '9999-12-31 00:00:00.000001+00'];
    for (const [table, column, taskId] of columns) {
      const update = `update ripresa.${table} set ${column} = $1 where ${table === 'tasks' ? 'id' : 'task_id'} = $2`;
      for (const value of outside) {
        const err = await sqlError(e.query(update, [value, taskId]));
        expect({ table, column, value, code: err?.code }).toEqual({ table, column, value, code: '23514' });
      }
      // The bounds themselves are in the profile.
      for (const value of ['1970-01-01 00:00:00+00', '9999-12-31 00:00:00+00']) {
        await e.query('begin');
        expect({ table, column, value, error: await sqlError(e.query(update, [value, taskId])) }).toEqual({ table, column, value, error: null });
        await e.query('rollback');
      }
    }
  });

  test('a fake clock outside the profile is rejected', async ({ db }) => {
    const e = await Engine.open(db);
    for (const value of ['infinity', 'not a time', '10000-01-01T00:00:00Z', '1969-12-31T00:00:00Z']) {
      await e.query("select set_config('ripresa.fake_now', $1, false)", [value]);
      const err = await sqlError(e.query('select * from ripresa_v1.tick()'));
      expect({ value, code: err?.code }).toEqual({ value, code: '22023' });
    }
  });

  test('the extremes the profile accepts are claimed, transitioned and ticked without error', async ({ db }) => {
    const e = await Engine.open(db);
    const queue = 'Q'.repeat(128);
    const task = 't'.repeat(128);
    await e.putQueue(queue, {
      retention_ms: 3_153_600_000_000,
      default_max_attempts: 1000,
      default_lease_ms: 3_600_000,
      default_retry: { kind: 'exponential', base_ms: 604_800_000, factor: 10, max_ms: 604_800_000, jitter: 1 },
    });
    const payload = `{"deep": ${nested(63)}, "max": 9007199254740991, "min": -9007199254740991,
      "fraction": 9007199254740990.5, "negative": -9007199254740990.75, "tiny": 1e-300, "subnormal": 5e-324,
      "underflow": 1e-400, "text": ${j('x'.repeat(1_040_000))}}`;
    const max = 3_153_600_000_000;
    const options = {
      priority: 32767,
      handler_version: 2_147_483_647,
      idempotency_key: 'é'.repeat(256),
      headers: { h: 'x'.repeat(16_000) },
      deadlines: { start_ms: max, run_ms: max, total_ms: max, progress_ms: max },
    };
    await e.query(ENQ, [queue, task, payload, j(options)]);
    await e.query(ENQ, [queue, task, '1', j({ run_at: '1970-01-01T00:00:00Z', priority: -32768, handler_version: 2_147_483_647 })]);
    await e.query(ENQ, [queue, task, '2', j({ run_at: '9999-12-31T00:00:00Z', handler_version: 2_147_483_647 })]);
    await e.query(ENQ, [queue, task, '3', j({ delay_ms: max, handler_version: 2_147_483_647 })]);

    const caps = [{ task, version: 2_147_483_647 }];
    const claimed = await e.claim(queue, { caps, limit: 10, leaseMs: 3_600_000 });
    expect(claimed).toHaveLength(2);
    const [big, old] = claimed;
    expect(big?.payload).toMatchObject({ max: 9007199254740991, min: -9007199254740991 });
    expect((await e.renew(claimed, 3_600_000)).map((r) => r.status)).toEqual(['ok', 'ok']);
    const value = `{"ok": ${nested(63)}}`;
    expect(await e.one(PUT, [big?.task_id, 1, big?.lease_token, 2_147_483_647, 'step', 'é'.repeat(127), value])).toMatchObject({
      status: 'stored',
    });
    const failed = await e.fail(big!);
    expect(failed.status).toBe('retry_scheduled');
    expect(await e.sleep(old!, 0, 'end', { wakeAt: '9999-12-31T00:00:00Z' })).toMatchObject({ status: 'suspended' });

    // Within a lease of the end of the range everything still processes: computed times clamp to
    // the bound, so a lease ends there, shorter than asked, and so do retries and sleeps.
    const END = '9999-12-31T00:00:00.000Z';
    await e.setNow('9999-12-30T23:30:00Z');
    const near = await e.tick();
    expect(near.report.promote).toMatchObject({ promoted: 2, errors: 0, quarantined: 0 });
    // The first task's 100-year total deadline passed long ago.
    expect(near.report.deadlines).toMatchObject({ failed: 1, errors: 0, quarantined: 0 });
    for (const n of ['a', 'b', 'c']) await e.query(ENQ, [queue, task, j(n), j({ handler_version: 2_147_483_647 })]);
    const late = await e.claim(queue, { caps, limit: 10, leaseMs: 3_600_000 });
    // Claim order: task 3 fell due first; a, b and c fell due together, so their ids decide, and
    // UUIDv7 ids made in the same millisecond sort at random.
    expect(late[0]?.payload).toBe(3);
    expect(late.slice(1).map((c) => c.payload).sort()).toEqual(['a', 'b', 'c']);
    expect(late.slice(1).map((c) => c.task_id)).toEqual(late.slice(1).map((c) => c.task_id).sort());
    for (const c of late) expect(c.lease_expires_at.toISOString()).toBe(END);
    const renewed = await e.renew(late, 3_600_000);
    expect(renewed.map((r) => [r.status, r.lease_expires_at?.toISOString()])).toEqual(late.map(() => ['ok', END]));
    const [three, a, b, c] = late;
    expect(await e.complete(three!, 'done before the end')).toBe('ok');
    const retried = await e.fail(a!);
    expect(retried.status).toBe('retry_scheduled');
    expect(retried.retry_at!.getTime()).toBeLessThanOrEqual(Date.parse(END));
    expect(await e.sleep(b!, 0, 'nap', { delayMs: 3_600_000 })).toEqual({ status: 'suspended', wake_at: new Date(END) });

    // At the bound itself no lease can be live: one that ends at the bound is over. The running
    // task's lease is lost, and tick reaps it, promotes what falls due at the bound and quarantines
    // nothing. Ready tasks stay ready: there is no time left to run them in.
    await e.setNow(END);
    expect((await e.renew([c!], 3_600_000))[0]?.status).toBe('lost');
    expect(await e.complete(c!, 'too late')).toBe('lease_lost');
    const end = await e.tick();
    expect(end.report.running).toMatchObject({ reaped: 1 });
    expect(end.report.promote).toMatchObject({ promoted: 4 });
    for (const job of ['promote', 'running', 'deadlines', 'retention']) {
      const { errors, quarantined = 0 } = end.report[job] ?? {};
      expect({ job, errors, quarantined }).toEqual({ job, errors: 0, quarantined: 0 });
    }
    const states = await e.query<{ state: string; n: string }>('select state, count(*) as n from ripresa.tasks group by state order by state');
    expect(states).toEqual([
      { state: 'failed', n: '1' },
      { state: 'ready', n: '5' },
      { state: 'succeeded', n: '1' },
    ]);
  });

  test(
    'at the end of the range a claim mints no lease, since none could be live, and ready tasks stay ready',
    { skip: "needs ws/hot-path's claim (200): a claim never mints a lease that is already over" },
    async ({ db }) => {
      const e = await Engine.open(db, '9999-12-31T00:00:00.000Z');
      const id = await e.enqueue('q', 'job', {});
      expect(await e.claim('q', { leaseMs: 1000 })).toEqual([]);
      expect(await e.task(id)).toMatchObject({ state: 'ready', epoch: '0', failures: 0 });
      const { report } = await e.tick();
      expect(report.running).toMatchObject({ errors: 0, quarantined: 0 });
    },
  );

  test('an accepted value survives an SDK round trip: claimed, decoded, encoded and completed as the result', async ({
    db,
  }) => {
    const e = await Engine.open(db);
    // As JSON text, so every decimal reaches the engine exactly as written.
    const payload = `{"max": 9007199254740991, "min": -9007199254740991, "near": 9007199254740990.9,
      "nearNegative": -9007199254740990.9, "fractions": [0.1, 1.5, 4.35, 0.30000000000000004, 99999999999999.99,
      123456789.123456789123456789], "small": [1e-7, 1e-300, 2.2250738585072014e-308, 5e-324, 1e-400],
      "zero": -0, "integral": [1.0, 1e15, 9007199254740990.0], "nested": {"a": [[[0.5, -2.5e-10]]]}}`;
    const id = (await e.one<{ task_id: string }>(ENQ, ['q', 'job', payload, '{}'])).task_id;
    const c = await e.claimOne('q');
    // pg decodes jsonb with JSON.parse, as the TypeScript SDK will; the handler returns its input.
    const encoded = JSON.stringify(c.payload);
    const step = await e.one(PUT, [c.task_id, c.epoch, c.lease_token, 0, 'step', 'echo', `{"ok": ${encoded}}`]);
    expect(step).toMatchObject({ status: 'stored' });
    expect(await e.one(COMPLETE + ' as s', [c.task_id, c.epoch, c.lease_token, encoded])).toEqual({ s: 'ok' });

    // The stored result decodes and encodes to the same text, and is accepted as a payload again.
    const result = (await e.task(id)).result;
    expect(JSON.stringify(result)).toBe(encoded);
    expect(await e.one(ENQ, ['q', 'job', JSON.stringify(result), '{}'])).toMatchObject({ created: true });
  });

  test('a task fails 1000 times with the steepest backoff without overflowing', { timeout: 120_000 }, async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('edge', 'job', {}, {
      max_attempts: 1000,
      retry: { kind: 'exponential', base_ms: 604_800_000, factor: 10, max_ms: 604_800_000, jitter: 0 },
    });
    // One short transaction per step, like a worker: no long transaction holds back the cluster.
    for (let attempt = 1; attempt <= 1000; attempt++) {
      await e.tick();
      const c = await e.claimOne('edge', { leaseMs: 1000 });
      expect(c.failures).toBe(attempt - 1);
      const failed = await e.fail(c);
      if (attempt < 1000) {
        expect(failed.retry_at?.getTime()).toBe(e.now.getTime() + 604_800_000);
        await e.setNow(failed.retry_at as Date);
      } else {
        expect(failed).toEqual({ status: 'failed', retry_at: null });
      }
    }
    expect(await e.task(id)).toMatchObject({ state: 'failed', failures: 1000, epoch: '1000' });
  });
});
