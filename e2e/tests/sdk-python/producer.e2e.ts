// The Python producer API: enqueue in the caller's transaction, the value profile checked before
// the round trip, results, cancellation, and migrate().

import { randomBytes } from 'node:crypto';

import pg from 'pg';

import { ADMIN_URL, urlFor } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import { createFx } from './support.ts';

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
    expect(out).toEqual({
      nan: field('payload'),
      big_int: field('payload'),
      set: field('payload.a'),
      deep: field('payload'),
      huge: field('payload'),
      queue: field('queue'),
      idempotency_key: field('idempotency_key'),
      priority: field('priority'),
      delay: field('delay'),
      run_at: field('run_at'),
      headers: field('headers'),
      retry: field('retry.delay'),
    });
  });

  test('results, idempotency keys, enqueue_many, cancel and info through the API', { timeout: 60_000 }, async ({ db, python }) => {
    await createFx(db);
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
});
