// The payload boundary of errors PostgreSQL raises itself (review finding 8; contract, "Roles,
// privileges and audit", and the threat model's T15): no SQL function can sanitize them, so the
// contract states exactly what reaches the client and the server log, and what keeps it out.
//
//   - malformed input (here jsonb) fails with 22P02 before any function body runs, and PostgreSQL
//     quotes the offending token in DETAIL and the input in CONTEXT;
//   - a simple-protocol statement carries its values as literals, and log_min_error_statement =
//     error (the default) logs the whole statement when it fails, even with Ripresa's own
//     sanitized 22023;
//   - a CHECK violation puts the whole failing row, payload included, in DETAIL. Engine writes
//     validate first, so this means a bug or corrupt data: here an injected fault.
//
// SDKs bind parameters (extended protocol) and log only SQLSTATE and message; deployments set
// log_error_verbosity = terse and keep log_min_error_statement off error-level statements. The
// test shows each exposure in the client error and the server log, then the same errors in a
// session with those two settings, which keep every canary out of the log.

import { randomBytes } from 'node:crypto';

import type pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';
import { type PgError, sqlError } from './helpers.ts';

/** Where the server's current log file ends: reading starts there. */
async function logEnd(admin: pg.Client): Promise<{ file: string; size: number } | null> {
  const { rows } = await admin.query<{ file: string | null }>('select pg_current_logfile() as file');
  const file = rows[0]?.file;
  if (!file) return null;
  const stat = await admin.query<{ size: string }>('select (pg_stat_file($1)).size::text as size', [file]);
  return { file, size: Number(stat.rows[0]?.size ?? 0) };
}

/** The server log written since `from`, once it contains `marker`. */
async function logSince(admin: pg.Client, from: { file: string; size: number }, marker: string): Promise<string> {
  return waitUntil(
    async () => {
      const { rows } = await admin.query<{ data: Buffer }>(
        'select pg_read_binary_file($1, $2, greatest((pg_stat_file($1)).size - $2, 0)) as data',
        [from.file, from.size],
      );
      const text = rows[0]?.data.toString('utf8') ?? '';
      return text.includes(marker) ? text : undefined;
    },
    `the server log to show ${marker}`,
    { timeoutMs: 15_000, intervalMs: 50 },
  );
}

/** Runs the three errors with canaries tagged `tag`; returns the client errors. */
async function provoke(s: pg.Client, canary: string, tag: string): Promise<PgError[]> {
  // 1. Malformed jsonb, bound as a parameter (extended protocol).
  const malformed = await sqlError(s.query("select * from ripresa_v1.enqueue('q', 'job', $1)", [`{"secret": ${canary}_${tag}_JSON}`]));
  // 2. A simple-protocol statement (no parameters: values are literals), failing validation.
  const simple = await sqlError(
    s.query(`select * from ripresa_v1.enqueue('q', 'job', '{"secret": "${canary}_${tag}_SIMPLE"}', '{"priority": 1000000}')`),
  );
  // 3. A CHECK violation, from the injected fault below.
  const row = await sqlError(s.query("select * from ripresa_v1.enqueue('q', 'job', $1)", [JSON.stringify({ secret: `${canary}_${tag}_ROW` })]));
  return [malformed, simple, row].map((e) => e ?? {});
}

test('PostgreSQL quotes payloads in its own errors and logs; bound parameters and terse logging keep them out of the log', async ({ db }) => {
  const canary = `CANARY${randomBytes(6).toString('hex').toUpperCase()}`;
  const admin = await db.session();
  // The fault: an owner-installed trigger that breaks a CHECK on tasks, as a bug would.
  await admin.query(`create function ripresa.inject_fault() returns trigger language plpgsql as $$
                     begin if new.payload ? 'secret' and new.payload ->> 'secret' like '%_ROW' then new.run_at := 'infinity'; end if;
                     return new; end $$`);
  await admin.query('create trigger zz_inject_fault before insert on ripresa.tasks for each row execute function ripresa.inject_fault()');

  // Default logging: what reaches the client and the server log.
  const start = await logEnd(admin);
  const s = await db.session();
  const [malformed, simple, row] = await provoke(s, canary, 'DEFAULT');
  const all = (e: PgError | undefined) => JSON.stringify({ message: e?.message, detail: e?.detail, hint: e?.hint, where: e?.where });
  expect(malformed?.code).toBe('22P02');
  expect(malformed?.message).not.toContain(canary);
  expect(`${malformed?.detail} ${malformed?.where}`).toContain(`${canary}_DEFAULT_JSON`);
  expect(simple?.code).toBe('22023');
  expect(all(simple)).not.toContain(canary);
  expect(row?.code).toBe('23514');
  expect(row?.message).not.toContain(canary);
  expect(row?.detail).toContain(`${canary}_DEFAULT_ROW`);

  if (start === null) {
    console.log('server log checks skipped: the server has no current log file (logging_collector off)');
    return;
  }
  const marker = `MARKER_${canary}`;
  await sqlError(s.query(`do $$ begin raise exception '${marker}_DEFAULT'; end $$`));
  const defaultLog = await logSince(admin, start, `${marker}_DEFAULT`);
  for (const exposed of [`${canary}_DEFAULT_JSON`, `${canary}_DEFAULT_SIMPLE`, `${canary}_DEFAULT_ROW`]) {
    expect({ exposed, inLog: defaultLog.includes(exposed) }).toEqual({ exposed, inLog: true });
  }

  // The deployment settings the contract recommends, here for one session (both are superuser
  // settings): the same errors leave their messages in the log, and no canary.
  const terse = await db.session();
  await terse.query("set log_error_verbosity = 'terse'");
  await terse.query("set log_min_error_statement = 'panic'");
  const from = (await logEnd(admin)) ?? start;
  const errors = await provoke(terse, canary, 'TERSE');
  expect(errors.map((e) => e.code)).toEqual(['22P02', '22023', '23514']);
  await sqlError(terse.query(`do $$ begin raise exception '${marker}_TERSE'; end $$`));
  const terseLog = await logSince(admin, from, `${marker}_TERSE`);
  const ours = terseLog.split('\n').filter((line) => line.includes(canary));
  expect(ours.filter((line) => !line.includes(marker))).toEqual([]);
  expect(terseLog).toContain('invalid input syntax for type json');
  expect(terseLog).toContain('violates check constraint');
});
