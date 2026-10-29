// The payload boundary of errors PostgreSQL raises itself (review finding 8; contract, "Roles,
// privileges and audit", "Where payloads can still appear", and the threat model's T8): no SQL
// function can sanitize them, so the contract states exactly what reaches the client and the
// server log, and what keeps it out.
//
//   - input PostgreSQL can't decode fails before any function body runs: a jsonb's token is quoted
//     in DETAIL and its input in CONTEXT, and a uuid's or timestamptz's whole value in the message
//     itself (review R4), which SDKs log and terse logging keeps;
//   - a simple-protocol statement carries its values as literals, and log_min_error_statement =
//     error (the default) logs the whole statement when it fails, even with Ripresa's own
//     sanitized 22023;
//   - a CHECK violation puts the whole failing row, payload included, in DETAIL. Engine writes
//     validate first, so this means a bug or corrupt data: here an injected fault.
//
// SDKs bind parameters (extended protocol), validate typed arguments client-side and log only
// SQLSTATE and message; deployments set log_error_verbosity = terse and keep
// log_min_error_statement off error-level statements. The first test is a positive control, not a
// regression test: it shows each exposure in the client error and the server log, then the same
// errors in a session with those two settings, which keep every canary out of the log but the
// messages of undecodable input, and then with log_min_messages above error, which keeps those out
// too. The second checks the contract's table of undecodable input against the server.

import { randomBytes } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';

import type pg from 'pg';

import { REPO_ROOT } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';
import { type PgError, sqlError } from './helpers.ts';

/** A well-formed id, for the arguments a call needs besides the undecodable one. */
const ID = '00000000-0000-7000-8000-000000000000';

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

/** Runs the five errors with canaries tagged `tag`; returns the client errors. */
async function provoke(s: pg.Client, canary: string, tag: string): Promise<PgError[]> {
  // 1. Malformed jsonb, bound as a parameter (extended protocol).
  const malformed = await sqlError(s.query("select * from ripresa_v1.enqueue('q', 'job', $1)", [`{"secret": ${canary}_${tag}_JSON}`]));
  // 2. A simple-protocol statement (no parameters: values are literals), failing validation.
  const simple = await sqlError(
    s.query(`select * from ripresa_v1.enqueue('q', 'job', '{"secret": "${canary}_${tag}_SIMPLE"}', '{"priority": 1000000}')`),
  );
  // 3. A CHECK violation, from the injected fault below.
  const row = await sqlError(s.query("select * from ripresa_v1.enqueue('q', 'job', $1)", [JSON.stringify({ secret: `${canary}_${tag}_ROW` })]));
  // 4 and 5. A uuid and a timestamptz argument given a value they can't decode (review R4).
  const uuid = await sqlError(s.query('select * from ripresa_v1.cancel($1)', [`${canary}_${tag}_UUID`]));
  const time = await sqlError(s.query("select * from ripresa_v1.sleep($1, 1, $2, 0, 'nap', $3)", [ID, ID, `${canary}_${tag}_TIME`]));
  return [malformed, simple, row, uuid, time].map((e) => e ?? {});
}

test('positive control: PostgreSQL quotes payloads in its own errors and logs, and which settings keep them out of the log', async ({ db }) => {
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
  const [malformed, simple, row, uuid, time] = await provoke(s, canary, 'DEFAULT');
  const all = (e: PgError | undefined) => JSON.stringify({ message: e?.message, detail: e?.detail, hint: e?.hint, where: e?.where });
  expect(malformed?.code).toBe('22P02');
  expect(malformed?.message).not.toContain(canary);
  expect(`${malformed?.detail} ${malformed?.where}`).toContain(`${canary}_DEFAULT_JSON`);
  expect(simple?.code).toBe('22023');
  expect(all(simple)).not.toContain(canary);
  expect(row?.code).toBe('23514');
  expect(row?.message).not.toContain(canary);
  expect(row?.detail).toContain(`${canary}_DEFAULT_ROW`);
  // The message itself, which SDKs log, quotes an undecodable uuid or timestamptz whole.
  expect(uuid?.code).toBe('22P02');
  expect(uuid?.message).toContain(`${canary}_DEFAULT_UUID`);
  expect(time?.code).toBe('22007');
  expect(time?.message).toContain(`${canary}_DEFAULT_TIME`);

  if (start === null) {
    console.log('server log checks skipped: the server has no current log file (logging_collector off)');
    return;
  }
  const kinds = ['JSON', 'SIMPLE', 'ROW', 'UUID', 'TIME'];
  const marker = `MARKER_${canary}`;
  await sqlError(s.query(`do $$ begin raise exception '${marker}_DEFAULT'; end $$`));
  const defaultLog = await logSince(admin, start, `${marker}_DEFAULT`);
  for (const exposed of kinds.map((k) => `${canary}_DEFAULT_${k}`)) {
    expect({ exposed, inLog: defaultLog.includes(exposed) }).toEqual({ exposed, inLog: true });
  }
  /** The canaries tagged `tag` in a log, by kind. */
  const inLog = (log: string, tag: string) => kinds.filter((k) => log.includes(`${canary}_${tag}_${k}`));

  // The deployment settings the contract recommends, here for one session (both are superuser
  // settings): the same errors leave their messages in the log, and only the undecodable uuid and
  // timestamptz carry a canary, in their messages.
  const terse = await db.session();
  await terse.query("set log_error_verbosity = 'terse'");
  await terse.query("set log_min_error_statement = 'panic'");
  const from = (await logEnd(admin)) ?? start;
  const errors = await provoke(terse, canary, 'TERSE');
  expect(errors.map((e) => e.code)).toEqual(['22P02', '22023', '23514', '22P02', '22007']);
  await sqlError(terse.query(`do $$ begin raise exception '${marker}_TERSE'; end $$`));
  const terseLog = await logSince(admin, from, `${marker}_TERSE`);
  expect(inLog(terseLog, 'TERSE')).toEqual(['UUID', 'TIME']);
  const ours = terseLog.split('\n').filter((line) => line.includes(canary) && !line.includes(marker));
  expect(ours.every((line) => /invalid input syntax for type (uuid|timestamp with time zone): "CANARY/.test(line))).toBe(true);
  expect(terseLog).toContain('invalid input syntax for type json');
  expect(terseLog).toContain('violates check constraint');

  // Only keeping error messages out of the log altogether keeps those out too: log_min_messages
  // above error (a superuser setting), with the marker logged at LOG level.
  const quiet = await db.session();
  await quiet.query("set log_error_verbosity = 'terse'");
  await quiet.query("set log_min_error_statement = 'panic'");
  await quiet.query("set log_min_messages = 'log'");
  const since = (await logEnd(admin)) ?? start;
  expect((await provoke(quiet, canary, 'QUIET')).map((e) => e.code)).toEqual(['22P02', '22023', '23514', '22P02', '22007']);
  await quiet.query(`do $$ begin raise log '${marker}_QUIET'; end $$`);
  expect(inLog(await logSince(admin, since, `${marker}_QUIET`), 'QUIET')).toEqual([]);
});

/**
 * For each row of the contract's table of undecodable input ("Where payloads can still appear"):
 * calls that bind a value its argument can't decode, and the part of the value to look for.
 */
const UNDECODABLE: Record<string, { sql: string; params: (value: string) => unknown[]; value: string; needle: string }[]> = {
  '`jsonb`': [{ sql: "select * from ripresa_v1.enqueue('q', 'job', $1)", params: (v) => [v], value: '{"secret": CANARY_J}', needle: 'CANARY_J' }],
  '`jsonb` holding `\\u0000`': [
    { sql: "select * from ripresa_v1.enqueue('q', 'job', $1)", params: (v) => [v], value: '{"secret": "CANARY_Z\\u0000"}', needle: 'CANARY_Z' },
  ],
  '`uuid`': [{ sql: 'select * from ripresa_v1.cancel($1)', params: (v) => [v], value: 'CANARY_U', needle: 'CANARY_U' }],
  '`timestamptz`': [
    { sql: "select * from ripresa_v1.sleep($1, 1, $2, 0, 'nap', $3)", params: (v) => [ID, ID, v], value: 'CANARY_T', needle: 'CANARY_T' },
    { sql: "select * from ripresa_v1.sleep($1, 1, $2, 0, 'nap', $3)", params: (v) => [ID, ID, v], value: '294277-01-01 00:00Z', needle: '294277-01-01' },
  ],
  '`bigint`, `int`': [
    { sql: "select * from ripresa_v1.complete($1, $2, $3, '{}')", params: (v) => [ID, v, ID], value: 'CANARY_B', needle: 'CANARY_B' },
    { sql: "select * from ripresa_v1.complete($1, $2, $3, '{}')", params: (v) => [ID, v, ID], value: '99999999999999999999', needle: '99999999999999999999' },
    { sql: 'select * from ripresa_v1.hello($1)', params: (v) => [v], value: 'CANARY_I', needle: 'CANARY_I' },
    { sql: 'select * from ripresa_v1.hello($1)', params: (v) => [v], value: '99999999999', needle: '99999999999' },
  ],
  '`boolean`': [{ sql: 'select * from ripresa_v1.heartbeat_worker($1, $2)', params: (v) => [ID, v], value: 'CANARY_L', needle: 'CANARY_L' }],
};

// Review R4: the contract said PostgreSQL quotes undecodable input in DETAIL and CONTEXT, but for a
// uuid, a timestamp or a number it quotes the whole value in the message, which SDKs log and terse
// logging keeps. The contract's table now says where, and this test holds it to the server.
test('the contract states where PostgreSQL quotes each kind of undecodable input, as the server does', async ({ db }) => {
  const contract = await readFile(join(REPO_ROOT, 'docs', 'design', 'core-contract.md'), 'utf8');
  const lines = contract.split('\n');
  const header = lines.findIndex((l) => l.trim() === '| Argument | SQLSTATE | PostgreSQL quotes the input in |');
  const rows: { argument: string; codes: string[]; places: string[] }[] = [];
  for (let i = header + 2; header >= 0 && lines[i]?.trim().startsWith('|'); i++) {
    const [argument = '', codes = '', places = ''] = (lines[i] ?? '').trim().slice(1, -1).split(' | ').map((c) => c.trim());
    rows.push({
      argument,
      codes: [...codes.matchAll(/`(\w+)`/g)].map((m) => m[1] ?? ''),
      places: [places.includes('the message') && 'message', places.includes('`DETAIL`') && 'detail', places.includes('`CONTEXT`') && 'where'].filter(
        (p): p is string => typeof p === 'string',
      ),
    });
  }
  expect(rows.map((r) => r.argument)).toEqual(Object.keys(UNDECODABLE));

  const s = await db.session();
  // The default, under which a bound parameter's value stays out of CONTEXT (a superuser setting).
  await s.query('set log_parameter_max_length_on_error = 0');
  for (const { argument, codes, places } of rows) {
    const seen = new Set<string>();
    for (const probe of UNDECODABLE[argument] ?? []) {
      const error = (await sqlError(s.query(probe.sql, probe.params(probe.value)))) ?? {};
      seen.add(error.code ?? 'none');
      const quoted = (['message', 'detail', 'where'] as const).filter((f) => (error[f] ?? '').includes(probe.needle));
      expect({ argument, value: probe.value, quoted }).toEqual({ argument, value: probe.value, quoted: places });
    }
    expect({ argument, codes: [...seen].sort() }).toEqual({ argument, codes: [...codes].sort() });
  }
});
