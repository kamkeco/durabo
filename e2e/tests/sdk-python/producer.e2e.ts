// The Python producer API: enqueue in the caller's transaction, the value profile checked before
// the round trip, results, cancellation, and migrate().

import { randomBytes } from 'node:crypto';

import pg from 'pg';

import { ADMIN_URL, urlFor } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import { enqueue, taskRow, taskState } from './support.ts';

function parse(stdout: string): Record<string, unknown> {
  const line = stdout.trim().split('\n').at(-1) ?? '{}';
  return JSON.parse(line) as Record<string, unknown>;
}

async function admin<T>(fn: (client: pg.Client) => Promise<T>, url = ADMIN_URL): Promise<T> {
  const client = new pg.Client({ connectionString: url });
  await client.connect();
  try {
    return await fn(client);
  } finally {
    await client.end();
  }
}

const DECODING: Record<string, string> = {
  '22P02': 'a value is not valid input for its type',
  '22P05': "a value holds a character the database can't store",
  '22021': "a value holds a NUL byte or bytes that aren't valid in the database's encoding",
  '22003': "a number is out of its type's range",
  '22007': 'a date or time is malformed',
  '22008': 'a date or time field is out of range',
};

interface Refusal {
  readonly field: string;
  readonly message: string;
  readonly context: string | null;
  readonly postgres_quotes_it?: boolean;
}

test.describe('python sdk: producers', () => {
  // STATUS, after review 4: PostgreSQL's input-decoding errors quote the offending value, so the
  // SDK raises and logs their SQLSTATE in words of its own, PostgreSQL's message only with
  // debug_values.
  test("a malformed value passed through a caller's connection appears neither in the error nor in the logs: PostgreSQL's input-decoding errors are the SQLSTATE in the SDK's words", { timeout: 60_000 }, async ({ python }) => {
    const run = await python.run('producer.py', ['decoding']);
    expect(run.code).toBe(0);
    const out = parse(run.stdout) as Record<string, Refusal | undefined>;
    for (const [state, words] of Object.entries(DECODING)) {
      for (const where of ['async', 'sync']) {
        expect(out[`${state}/${where}`]).toMatchObject({ field: 'value', message: `value: ${words} (SQLSTATE ${state})`, context: null });
      }
    }
    // Not vacuous: PostgreSQL's own messages quote these values.
    for (const state of ['22P02', '22003', '22007', '22008']) expect(out[`${state}/async`]?.postgres_quotes_it).toBe(true);
    for (const where of ['async', 'sync']) {
      expect(out[`trigger/${where}`]).toMatchObject({ field: 'value', message: `value: ${DECODING['22P02']} (SQLSTATE 22P02)`, context: null });
    }
    const logs = run.process.output();
    expect(logs).toMatch(/ERROR app: 22P02\/async: refused\nTraceback \(most recent call last\):/);
    expect(logs).not.toMatch(/RV_SECRET|98765432109876|25:17:39/);

    const debug = await python.run('producer.py', ['decoding_debug']);
    expect(debug.code).toBe(0);
    const shown = parse(debug.stdout) as Record<string, Refusal | undefined>;
    expect(shown['22P02/async']?.message).toContain('"RV_SECRET_UUID"');
    expect(shown['22008/sync']?.message).toContain('25:17:39');
    expect(shown['trigger/async']?.message).toContain('"RV_SECRET_ROW"');
  });

  test('what the engine refuses past the local checks is a ValueProfileError; serialization failures retry the SDK\'s own calls', { timeout: 120_000 }, async ({ python }) => {
    const run = await python.run('producer.py', ['mapping']);
    expect(run.code).toBe(0);
    const out = parse(run.stdout);
    const mapped = (field: string) => ({ field, sqlstate: true });
    for (const where of ['pool', 'caller']) {
      expect(out[`22P05/${where}`]).toEqual(mapped('value'));
      expect(out[`22023/${where}`]).toEqual(mapped('payload'));
      expect(out[`22P02/${where}`]).toEqual(mapped('value'));
      expect(out[`22021/${where}`]).toEqual(mapped('value'));
      expect(out[`22003/${where}`]).toEqual(mapped('value'));
      expect(out[`22007/${where}`]).toEqual(mapped('value'));
      expect(out[`22008/${where}`]).toEqual(mapped('value'));
    }
    // A trigger raising 22021 and 22003 under Task.enqueue: mapped on every kind of connection.
    for (const state of ['22021', '22003']) {
      for (const where of ['pool', 'caller', 'sync', 'sync-caller']) {
        expect(out[`${state}/trigger/${where}`], `${state} on ${where}`).toEqual(mapped('value'));
      }
    }
    // -0.0 is 0.0 in jsonb: the largest list of them that fits is measured alike on both sides.
    expect(out.minus_zeros).toEqual({ bytes: 1_048_575, limit: 1_048_576 });
    // 2030-01-01T00:00:00+01:00:30, sent in UTC: the engine refuses offsets with seconds.
    expect(out.run_at).toBe('2029-12-31T22:59:30+00:00');
    expect(out.retried).toEqual([3]);
    expect(out.caller).toBe('SerializationFailure');
    expect(run.process.output()).toMatch(/injected serialization failure \(SQLSTATE 40001\); retry 2 of 5/);
  });

  test("enqueue inside the caller's transaction: a rollback leaves no task", { timeout: 60_000 }, async ({ db, python }) => {
    const run = await python.run('producer.py', ['tx']);
    expect(run.code).toBe(0);
    const out = parse(run.stdout) as { rolled_back: string[]; committed: string[] };
    expect(out.rolled_back).toHaveLength(4);
    expect(out.committed).toHaveLength(2);
    for (const id of out.rolled_back) {
      expect(await db.query('select * from ripresa_v1.task($1)', [id])).toEqual([]);
    }
    for (const id of out.committed) {
      expect(await db.one('select state from ripresa_v1.task($1)', [id])).toEqual({ state: 'ready' });
    }
  });

  test('values outside the value profile fail locally, naming the field, before any round trip', { timeout: 120_000 }, async ({ python }) => {
    const run = await python.run('producer.py', ['profile']);
    expect(run.code).toBe(0);
    const out = parse(run.stdout);
    const field = (name: string) => ({ error: 'ValueProfileError', field: name });
    // An object's keys are data (review 3, R3-1): a field names a member by its position.
    expect(out).toEqual({
      nan: field('payload'),
      big_int: field('payload'),
      set: field('payload.<key 0>'),
      deep: field('payload'),
      huge: field('payload'),
      queue: field('queue'),
      idempotency_key: field('idempotency_key'),
      priority: field('priority'),
      delay: field('delay'),
      run_at: field('run_at'),
      headers: field('headers'),
      retry: field('retry.delay'),
      nul: field('payload'),
      nul_key: field('payload'),
      surrogate: field('payload'),
      header_nul: field('headers.<key 0>'),
      header_surrogate: field('headers.<key 0>'),
      big_float: field('payload'),
      expanded_floats: field('payload'),
      idempotency_key_surrogate: field('idempotency_key'),
      delay_tiny_negative: field('delay'),
      delay_huge_float: field('delay'),
      delay_huge_int: field('delay'),
      minus_zeros_over: field('payload'),
      // PY-3 (conformance round 8): every other argument check raises the SDK's own error. At
      // f9ba44e run_at with delay raised a bare ValueError, an unknown option was ignored, and the
      // others raised AttributeError, TypeError or ValueError, or reached for the database.
      run_at_and_delay: field('delay'),
      run_at_and_delay_sync: field('delay'),
      unknown_option: field('options'),
      retry_not_a_policy: field('retry'),
      retry_kind: field('retry.kind'),
      retry_factor: field('retry.factor'),
      retry_seconds: field('retry.delay'), // the member, since round 13 (PY12-S2)
      headers_not_a_mapping: field('headers'),
      enqueue_many_item: field('items[0]'),
      enqueue_many_item_sync: field('items[0]'),
      result_task_id: field('task_id'),
      cancel_task_id: field('task_id'),
      info_task_id_sync: field('task_id'),
      result_timeout: field('timeout'),
      result_timeout_sync: field('timeout'),
      deadline_negative: field('deadlines.start'),
      deadline_nan: field('deadlines.run'),
      deadline_text: field('deadlines.total'),
      deadline_century: field('deadlines.progress'),
      deadlines_mapping: field('deadlines'),
      deadline_sync: field('deadlines.start'),
    });
  });

  // The deadlines enqueue option (contract section 5; Python round 12, item 5): each deadline lands on
  // the task's row, in whole milliseconds, a fraction rounded up. At f9ba44e the option didn't exist:
  // enqueue ignored it, and spawn refused it as an unknown option.
  test('the deadlines option sets each deadline on the row, through enqueue, enqueue_many, the sync facade and ctx.spawn', { timeout: 60_000 }, async ({ db, fx: _fx, python }) => {
    const run = await python.run('producer.py', ['deadlines']);
    expect(run.code, run.process.output()).toBe(0);
    const ids = parse(run.stdout) as Record<string, string>;
    await python.worker(['--queues', 'waits', '--poll', '0.1']);
    const parent = await enqueue(db, 'waits', 'spawn_deadlines', {});
    await expect.poll(() => taskState(db, parent), { timeout: 20_000 }).toBe('succeeded');
    ids.spawned = (await taskRow(db, parent)).result as string;
    const rows = await db.query<{ id: string; start_ms: number | null; total_ms: number | null; run_ms: string | null; progress_ms: string | null }>(
      `select id, (extract(epoch from start_deadline_at - run_at) * 1000)::int as start_ms,
              (extract(epoch from total_deadline_at - enqueued_at) * 1000)::int as total_ms, run_ms, progress_ms
         from ripresa_test.tasks where id = any($1::uuid[])`,
      [Object.values(ids)],
    );
    const by = Object.fromEntries(Object.entries(ids).map(([key, id]) => [key, rows.find((r) => r.id === id)]));
    const every = { start_ms: 1500, total_ms: 60_000, run_ms: '2001', progress_ms: '250' };
    expect(by.every).toMatchObject(every);
    expect(by.spawned).toMatchObject(every);
    expect(by.total).toMatchObject({ start_ms: null, total_ms: 10_000, run_ms: null, progress_ms: null });
    expect(by.start_sync).toMatchObject({ start_ms: 3000, total_ms: null, run_ms: null, progress_ms: null });
    expect(by.none).toMatchObject({ start_ms: null, total_ms: null, run_ms: null, progress_ms: null });
  });

  test('results, idempotency keys, enqueue_many, cancel and info through the API', { timeout: 60_000 }, async ({ python }) => {
    await python.worker(['--queues', 'basic', '--concurrency', '4']);
    const run = await python.run('producer.py', ['api']);
    expect(run.code).toBe(0);
    expect(parse(run.stdout)).toMatchObject({
      many: [{ sum: 3 }, { sum: 7 }],
      idempotency: { same: true, created: [true, false] },
      sync_result: { sum: 42 },
      typed: { class: 'Receipt', total: 42, lines: [21, 21] },
      failed: { type: 'NonRetryable', message: 'this payload can never work' },
      timeout: true,
      cancel: 'cancelled',
      cancelled_state: 'cancelled',
      // TaskInfo reports the recovery budget beside the attempts (revised OI-14).
      counters: { failures: 0, max_attempts: 5, losses: 0, max_losses: 10 },
      result_after_cancel: 'TaskCancelled',
    });
  });

  test("a worker on the application's loop gives back its default executor and SIGTERM handler when it stops", { timeout: 60_000 }, async ({ python }) => {
    const run = await python.run('producer.py', ['hooks']);
    expect(run.code).toBe(0);
    expect(parse(run.stdout)).toEqual({ sum: 3, factory: true, executor: true, sigterm: ['app'] });
  });

  test('migrate installs the engine into an empty database, then refuses another protocol', { timeout: 60_000 }, async ({ python }) => {
    const name = `t_${Date.now()}_pymig${randomBytes(3).toString('hex')}`;
    await admin((c) => c.query(`create database "${name}"`));
    try {
      const url = urlFor(name);
      const first = await python.run('producer.py', ['migrate', url]);
      expect(parse(first.stdout)).toEqual({ installed: true });
      const tables = await admin((c) => c.query("select count(*)::int as n from pg_namespace where nspname in ('ripresa', 'ripresa_v1')"), url);
      expect(tables.rows[0]).toEqual({ n: 2 });
      const second = await python.run('producer.py', ['migrate', url]);
      expect(parse(second.stdout)).toEqual({ installed: false });

      await admin(
        (c) => c.query('create or replace function ripresa_v1.protocol_range() returns table (min int, max int) language sql as $$ select 2, 3 $$'),
        url,
      );
      const third = await python.run('producer.py', ['migrate', url]);
      expect(third.code).toBe(3);
      expect(parse(third.stdout)).toMatchObject({ error: 'ProtocolMismatch' });
    } finally {
      await admin((c) => c.query(`drop database if exists "${name}" with (force)`));
    }
  });

  for (const mode of ['async', 'sync'] as const) {
    test(`migrate reruns the whole migration after a serialization failure in a file, and names the file of an error without its DETAIL (${mode})`, { timeout: 60_000 }, async ({ python }) => {
      const name = `t_${Date.now()}_pymigr${randomBytes(3).toString('hex')}`;
      await admin((c) => c.query(`create database "${name}"`));
      try {
        const run = await python.run('producer.py', ['migrate_retry', urlFor(name), mode]);
        expect(run.code).toBe(0);
        expect(parse(run.stdout)).toEqual({
          installed: true,
          attempts: 3,
          failed: { type: 'RipresaError', message: 'sql/ripresa/000_retry_probe.sql: injected failure (SQLSTATE P0001)', cause: 'None' },
        });
        expect(run.process.output()).not.toMatch(/RV_SECRET/);
      } finally {
        await admin((c) => c.query(`drop database if exists "${name}" with (force)`));
      }
    });
  }

  for (const [what, setup, message] of [
    ['only protocol_range()', ['create schema ripresa_v1', 'create function ripresa_v1.protocol_range() returns table (min int, max int) language sql as $$ select 1, 1 $$'], 'no ripresa.installation table'],
    ['no installation record', ['create schema ripresa', 'create table ripresa.installation (protocol int not null, source_hash text, installed_at timestamptz not null)', 'create schema ripresa_v1', 'create function ripresa_v1.protocol_range() returns table (min int, max int) language sql as $$ select 1, 1 $$'], 'no installation record: the install never finished'],
    ['a record without protocol_range()', ['create schema ripresa', 'create table ripresa.installation (protocol int not null, source_hash text, installed_at timestamptz not null)', 'insert into ripresa.installation values (1, null, now())'], 'no ripresa_v1.protocol_range()'],
  ] as const) {
    test(`migrate refuses a partial install (${what}) and changes nothing`, { timeout: 60_000 }, async ({ python }) => {
      const name = `t_${Date.now()}_pypart${randomBytes(3).toString('hex')}`;
      await admin((c) => c.query(`create database "${name}"`));
      try {
        const url = urlFor(name);
        await admin(async (c) => {
          for (const sql of setup) await c.query(sql);
        }, url);
        const run = await python.run('producer.py', ['migrate', url]);
        expect(run.code).toBe(4);
        const out = parse(run.stdout) as { error: string; message: string };
        expect(out.error).toBe('RipresaError');
        expect(out.message).toContain(`partial or damaged Ripresa install (${message})`);
        expect(out.message).toContain('drop the schemas ripresa and ripresa_v1');
        const functions = await admin((c) => c.query("select count(*)::int as n from pg_proc p join pg_namespace n on n.oid = p.pronamespace where n.nspname = 'ripresa_v1'"), url);
        expect(functions.rows[0]).toEqual({ n: setup.some((sql) => sql.includes('protocol_range')) ? 1 : 0 });
      } finally {
        await admin((c) => c.query(`drop database if exists "${name}" with (force)`));
      }
    });
  }
});
