// The TypeScript SDK's producer API, run as a separate process the way an application would: enqueue
// inside the caller's transaction, client-side value-profile checks, enqueueMany, results and migrate.

import { cpSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { REPO_ROOT } from '../../fixtures/db.ts';
import { expect } from '../../fixtures/index.ts';
import { enqueue, taskState, test, waitForEffect } from './support.ts';

const lastJson = (stdout: string): unknown => JSON.parse(stdout.trim().split('\n').at(-1) ?? 'null');

test.describe('typescript sdk: producers', () => {
  test("enqueue inside the caller's transaction, then roll back: no task", { timeout: 60_000 }, async ({ db, typescript }) => {
    const run = await typescript.run('producer.ts', ['rollback']);
    expect(run.code).toBe(0);
    const out = lastJson(run.stdout) as { taskId: string; inside: string; outside: string | null; after: string | null };
    expect(out).toMatchObject({ inside: 'ready', outside: null, after: null });
    expect(await db.query('select 1 from ripresa_test.tasks where id = $1', [out.taskId])).toEqual([]);
  });

  test("enqueue inside the caller's transaction, then commit: the task runs", { timeout: 60_000 }, async ({ db, typescript }) => {
    const run = await typescript.run('producer.ts', ['commit']);
    const out = lastJson(run.stdout) as { taskId: string; inside: string; outside: string | null; after: string | null };
    expect(out).toMatchObject({ inside: 'ready', outside: null, after: 'ready' });
    await typescript.worker(['--queues', 'basic']);
    await expect.poll(() => taskState(db, out.taskId), { timeout: 20_000 }).toBe('succeeded');
  });

  test('values outside the value profile fail client-side with the field named, before any round trip', { timeout: 60_000 }, async ({ typescript }) => {
    const out = lastJson((await typescript.run('producer.ts', ['profile'])).stdout) as Array<{ case: string; name?: string; message?: string }>;
    const by = Object.fromEntries(out.map((r) => [r.case, `${r.name}: ${r.message}`]));
    expect(out.every((r) => r.name === 'ValueProfileError')).toBe(true);
    expect(by.bigint).toMatch(/payload\.n: is a BigInt/);
    expect(by['unsafe integer']).toMatch(/payload\.n: is too large: numbers must be within ±\(2\^53 − 1\)/);
    expect(by['huge fraction']).toMatch(/payload\.n: is too large/); // the value itself stays out of the message
    expect(by.NaN).toMatch(/payload\.n: is NaN: numbers must be finite/);
    expect(by.Infinity).toMatch(/payload\[0\]: is Infinity/);
    expect(by.NUL).toMatch(/payload\.s: .*NUL/);
    expect(by['lone surrogate']).toMatch(/payload\.s: contains a lone UTF-16 surrogate/);
    expect(by.Map).toMatch(/payload\.m: is a Map/);
    expect(by.function).toMatch(/payload\.f: is a function/);
    expect(by['invalid Date']).toMatch(/payload\.d: is an invalid Date/);
    expect(by['too deep']).toMatch(/must not nest deeper than 64 levels/);
    expect(by.circular).toMatch(/payload\.self: is a circular reference/);
    expect(by['too big']).toMatch(/payload: must be at most 1048576 bytes as JSON text \(got 1216000\)/);
    expect(by['run_at without offset']).toMatch(/options\.runAt: must be an ISO 8601 timestamp with a UTC offset or Z/);
    expect(by['run_at before 1970']).toMatch(/options\.runAt: must be from 1970-01-01/);
    expect(by['runAt and delayMs']).toMatch(/pass runAt or delayMs, not both/);
    expect(by['bad queue name']).toMatch(/queue: must match/);
    expect(by['idempotency key too long']).toMatch(/options\.idempotencyKey: must be text of 1 to 512 bytes/);
    expect(by.priority).toMatch(/options\.priority: must be an integer from -32768 to 32767/);
    expect(by['header not a string']).toMatch(/options\.headers\.a: must be a string/);
    expect(by['throwing getter']).toMatch(/payload\.o\.x: reading it threw/);
    expect(by['throwing toJSON']).toMatch(/payload\.o: its toJSON method threw/);
    expect(by['throwing proxy']).toMatch(/payload\.o: reading it threw/);
    expect(by['throwing header getter']).toMatch(/options\.headers\.h: reading it threw/);
    expect(by['February 30']).toMatch(/options\.runAt: is not a real date and time/);
    expect(by['hour 24']).toMatch(/options\.runAt: is not a real date and time/);
    expect(by['offset 16 hours']).toMatch(/options\.runAt: has a UTC offset outside ±15:59/);
    expect(by['past the upper bound by a fraction']).toMatch(/options\.runAt: must be from 1970-01-01T00:00:00Z to 9999-12-31T00:00:00Z/);
    expect(by['year 0070']).toMatch(/options\.runAt: must be from 1970-01-01T00:00:00Z/);
  });

  test('engine SQLSTATEs: rejected input is a ValueProfileError; 40001 and 40P01 rerun an SDK-owned call, never a caller\'s transaction', { timeout: 60_000 }, async ({ typescript }) => {
    const out = lastJson((await typescript.run('producer.ts', ['sqlstates'])).stdout) as Array<Record<string, unknown>>;
    expect(out).toHaveLength(18);
    for (const row of out) {
      const code = row.code as string;
      if (code.startsWith('40')) {
        // The SDK's own call is rerun with a fresh transaction; the caller's is theirs to retry.
        const expected = row.via === 'pool' ? { ok: true, calls: 2 } : { name: 'error', sqlstate: code, profile: false, calls: 1 };
        expect(row, `${code} via ${String(row.via)}`).toMatchObject(expected);
      } else {
        expect(row, `${code} via ${String(row.via)}`).toMatchObject({ name: 'ValueProfileError', sqlstate: code, profile: true, calls: 1 });
      }
    }
  });

  test("a value PostgreSQL's decoding quotes, through a caller's connection, is in neither the error nor the logs", { timeout: 60_000 }, async ({ typescript }) => {
    // Coordinator decision: for 22P02 and the other decoding SQLSTATEs the SDK says the SQLSTATE
    // and a fixed description, never PostgreSQL's message, which quotes the value.
    const secret = 'malformed-7f3a-SECRET';
    const run = await typescript.run('producer.ts', ['quoted', secret]);
    const got = lastJson(run.stdout) as Record<string, unknown>;
    expect(got).toMatchObject({ name: 'ValueProfileError', message: 'input: invalid text representation (SQLSTATE 22P02)', sqlstate: '22P02', profile: true, cause: null });
    expect(JSON.stringify(got)).not.toContain(secret);
    expect(run.process.output('err')).not.toContain(secret);
  });

  test('array holes are stored as null and an own __proto__ key stays a key, in payloads and headers', { timeout: 60_000 }, async ({ typescript }) => {
    const out = lastJson((await typescript.run('producer.ts', ['shapes'])).stdout) as Array<{ case: string; payload?: unknown; headers?: unknown; name?: string }>;
    const by = Object.fromEntries(out.map((r) => [r.case, r]));
    expect(by['one hole']).toMatchObject({ payload: [null] });
    expect(by['middle hole']).toMatchObject({ payload: [1, null, 3] });
    expect(by['nested holes']).toMatchObject({ payload: { a: [null, 'x', null] } });
    expect(JSON.stringify(by['__proto__ key']?.payload)).toBe('{"y":2,"__proto__":{"x":1}}');
    expect(JSON.stringify(by['__proto__ header']?.headers)).toBe('{"safe":"s","__proto__":"rv"}');
    // Timestamps at the inclusive bound, and offsets that move the instant across a month or 1970.
    expect(by['the upper bound']).toMatchObject({ runAt: '9999-12-31T00:00:00.000000Z' });
    expect(by['an offset across a month']).toMatchObject({ runAt: '2030-03-01T00:30:00.000000Z' });
    expect(by['an offset across 1970']).toMatchObject({ runAt: '1970-01-01T00:30:00.250000Z' });
  });

  test('the engine accepts what the client checks let through, at the limits', { timeout: 60_000 }, async ({ db }) => {
    // The client's measure of 1e-300 (302 bytes as jsonb text) matches the engine's.
    const row = await db.one<{ n: number }>("select octet_length('[1e-300]'::jsonb::text) as n");
    expect(row.n).toBe(304);
    const max = await db.one<{ ok: unknown }>("select ripresa.check_json('x', '[9007199254740991, -9007199254740991, 0.5]') as ok");
    expect(max.ok).toEqual([9007199254740991, -9007199254740991, 0.5]);
  });

  test('enqueueMany is all or nothing, in order, with idempotency keys', { timeout: 60_000 }, async ({ typescript }) => {
    const out = lastJson((await typescript.run('producer.ts', ['many'])).stdout) as {
      refs: Array<{ taskId: string; created: boolean }>;
      rejected: { name: string; message: string };
      tasks: number;
    };
    expect(out.refs.map((r) => r.created)).toEqual([true, true, false]);
    expect(out.refs[2]?.taskId).toBe(out.refs[0]?.taskId);
    // An item altered after its checks reaches the engine, which rejects the whole batch.
    expect(out.rejected).toMatchObject({ message: expect.stringMatching(/^items\[1\]\.queue: must match/) });
    expect(out.tasks).toBe(2);
  });

  test('result, cancel and info: values, typed errors and timeouts', { timeout: 60_000 }, async ({ typescript }) => {
    await typescript.worker(['--queues', 'basic,slots']);
    const out = lastJson((await typescript.run('producer.ts', ['results'])).stdout);
    expect(out).toEqual({
      sum: { sum: 7 },
      cancel: 'cancelled',
      cancelled: { name: 'TaskCancelledError', message: expect.stringMatching(/was cancelled/) },
      timeout: { name: 'ResultTimeoutError', message: expect.stringMatching(/isn't finished after 300 ms \(state scheduled\)/) },
      info: { state: 'scheduled', queue: 'slots', task: 'hold' },
    });
  });

  test('a serialization failure inside an engine file reruns the whole install', { timeout: 90_000 }, async ({ db, typescript }) => {
    // The engine's files, after one that fails with 40001 the first time (a sequence counts: it
    // isn't rolled back with the install).
    const dir = mkdtempSync(join(tmpdir(), 'ripresa-sql-'));
    try {
      cpSync(join(REPO_ROOT, 'sql', 'ripresa'), dir, { recursive: true });
      writeFileSync(join(dir, '0000_flaky.sql'), "do $$ begin if nextval('public.rv_flaky') = 1 then raise exception 'injected serialization failure' using errcode = '40001'; end if; end $$;\n");
      await db.query('drop schema ripresa_v1 cascade');
      await db.query('drop schema ripresa cascade');
      await db.query('create sequence public.rv_flaky');
      const run = await typescript.run('producer.ts', ['migrate'], { env: { RIPRESA_SQL_DIR: dir } });
      expect(lastJson(run.stdout)).toEqual({ installed: true });
      expect(await db.one('select last_value::int as n from public.rv_flaky')).toEqual({ n: 2 });
      expect(await db.one('select protocol from ripresa.installation')).toEqual({ protocol: 1 });
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  // Re-review R3-5: input an engine file's SQL rejects was a RipresaError with its SQLSTATE only on
  // `cause`. It stays a ValueProfileError with the SQLSTATE, named after the file.
  for (const code of ['22023', '22P02']) {
    test(`input an engine file rejects is a ValueProfileError with its SQLSTATE (${code})`, { timeout: 90_000 }, async ({ db, typescript, invariants }) => {
      invariants.optOut('drops the engine to see a refused install leave none behind: the catalog has no relation left to check');
      const dir = mkdtempSync(join(tmpdir(), 'ripresa-sql-'));
      try {
        cpSync(join(REPO_ROOT, 'sql', 'ripresa'), dir, { recursive: true });
        writeFileSync(join(dir, '0000_rejects.sql'), `do $$ begin raise exception 'injected rejected input' using errcode = '${code}'; end $$;\n`);
        await db.query('drop schema ripresa_v1 cascade');
        await db.query('drop schema ripresa cascade');
        const run = await typescript.run('producer.ts', ['migrate'], { env: { RIPRESA_SQL_DIR: dir } });
        // 22P02's message is PostgreSQL's, which may quote a value: its fixed description instead.
        const problem = code === '22023' ? 'injected rejected input' : 'invalid text representation';
        expect(lastJson(run.stdout)).toEqual({
          error: { name: 'ValueProfileError', message: `sql/ripresa/0000_rejects.sql: input: ${problem} (SQLSTATE ${code})` },
          ripresa: true,
          sqlstate: code,
        });
        // Rolled back whole: nothing installed.
        expect(await db.one("select count(*)::int as n from pg_namespace where nspname in ('ripresa', 'ripresa_v1')")).toEqual({ n: 0 });
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
    });
  }

  test('migrate installs the engine when absent, keeps a compatible one, and refuses others', { timeout: 90_000 }, async ({ db, typescript }) => {
    const migrate = async (): Promise<unknown> => lastJson((await typescript.run('producer.ts', ['migrate'])).stdout);
    expect(await migrate()).toEqual({ installed: false });

    await db.query('drop function ripresa_v1.sleep');
    expect(await migrate()).toMatchObject({ error: { name: 'ProtocolMismatchError', message: expect.stringMatching(/lacks ripresa_v1\.sleep: a partial or foreign install/) } });

    await db.query('delete from ripresa.installation');
    expect(await migrate()).toMatchObject({ error: { message: expect.stringMatching(/ripresa\.installation has no row/) } });

    await db.query('drop schema ripresa_v1 cascade');
    expect(await migrate()).toMatchObject({ error: { message: expect.stringMatching(/only one of the ripresa and ripresa_v1 schemas exists/) } });

    await db.query('drop schema ripresa cascade');
    expect(await migrate()).toEqual({ installed: true });
    expect(await db.one('select protocol, source_hash is not null as hashed from ripresa.installation')).toEqual({ protocol: 1, hashed: true });

    await db.query('create or replace function ripresa_v1.protocol_range() returns table (min int, max int) language sql as $$ select 2, 2 $$');
    expect(await migrate()).toMatchObject({ error: { name: 'ProtocolMismatchError', message: 'the database speaks protocols 2..2; this SDK speaks 1' } });
  });

  test("the password goes in the URL: connect refuses the URL's settings in pg, a password callback included, and PGPASSWORD reaches the lease thread", { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    // Re-review 6, follow-up 3: a `password` callback in `pg` can't reach the lease thread. Nor does
    // node-postgres use `pg.password` at all under a URL, which wins even without a password.
    const run = await typescript.run('producer.ts', ['url-settings'], { env: { PGPASSWORD: undefined } });
    const out = lastJson(run.stdout) as { refused: Array<{ key: string; name: string; message: string }>; nodePostgresPassword: unknown };
    expect(out.refused.map((r) => `${r.key}: ${r.name}`)).toEqual(
      ['password', 'password', 'user', 'host', 'port', 'database'].map((key) => `${key}: ValueProfileError`),
    );
    expect(out.refused[0]?.message).toMatch(
      /^pg\.password: node-postgres takes the URL's password over this setting, even when the URL has none, and a callback couldn't reach the lease thread's connection .*: give the password in the URL, or in PGPASSWORD or ~\/\.pgpass/,
    );
    expect(out.refused[2]?.message).toBe("pg.user: node-postgres takes the URL's user over this setting, even when the URL has none: give it in the URL");
    expect(out.nodePostgresPassword).toBeNull();

    // What to do instead: a worker whose URL has no password, given PGPASSWORD, renews from its lease thread.
    const url = new URL(db.url);
    const password = decodeURIComponent(url.password);
    url.password = '';
    const id = await enqueue(db, 'slots', 'hold', { ms: 30_000 });
    await typescript.worker(['--queues', 'slots', '--lease', '4000'], { env: { RIPRESA_DSN: url.toString(), PGPASSWORD: password } });
    await waitForEffect(fx, id, 'hold', { phase: 'start' });
    const first = await db.one<{ expires_at: Date }>('select expires_at from ripresa.leases where task_id = $1', [id]);
    await expect.poll(async () => (await db.one<{ expires_at: Date }>('select expires_at from ripresa.leases where task_id = $1', [id])).expires_at.getTime(), { timeout: 15_000 })
      .toBeGreaterThan(first.expires_at.getTime());
  });
});
