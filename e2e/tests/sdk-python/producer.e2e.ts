// The Python producer API: enqueue in the caller's transaction, the value profile checked before
// the round trip, results, cancellation, and migrate().

import { randomBytes } from 'node:crypto';

import pg from 'pg';

import { ADMIN_URL, urlFor } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';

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

test.describe('python sdk: producers', () => {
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
    });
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
