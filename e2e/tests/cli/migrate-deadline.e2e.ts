// CLI Astra review 2, S7: one deadline bounds every call of the migration lock's acquisition
// (STATUS, "Every acquisition call runs under statement_timeout set to the time left"; contract,
// "The loop", call 2). Each test measures the CLI's exit against --lock-wait-ms, allowing 150 ms,
// from a moment after the deadline started (the first call seen running, or the first answer's
// line): the owner's takeover of a holder that won't end, which the engine waits for inside
// migrate_lock; a held wait; and the call after an own-login takeover, which the engine holds the
// same way. A holder that won't end blocks writing to a COPY program that ignores SIGINT and
// SIGTERM and doesn't read until a file exists on the server; every test makes the program return
// and waits until that backend is gone before removing the file, so none is left blocked (one
// would hold up every DROP DATABASE on the server).

import { randomUUID } from 'node:crypto';

import pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';
import { withLoginRoles as migratorLogins } from '../migrations/helpers.ts';
import { withScratch } from '../security/helpers.ts';
import { cli, startCli } from './helpers.ts';

const ALLOWANCE_MS = 150;
const CLI_SESSIONS = "select count(*)::int as n from pg_stat_activity where datname = current_database() and application_name in ('ripresa-cli', 'ripresa-migrate', 'ripresa-stop')";
const KEYS = "select l.objid::int as key, l.pid from pg_locks as l where l.locktype = 'advisory' and l.granted and l.classid = ripresa.lock_space()::oid and l.database = (select oid from pg_database where datname = current_database()) order by 1";

type Rows = Array<Record<string, unknown>>;
type Query = (text: string, values?: unknown[]) => Promise<Rows>;

/** Blocks writing to a COPY program until `release` exists on the server; SIGTERM doesn't end it before. */
const blocking = (release: string): string =>
  `copy (select repeat('x', 1000) from generate_series(1, 2000)) to program 'trap "" INT TERM; while [ ! -e ${release} ]; do sleep 0.1; done'`;

/** Waits until session `pid` runs `like`. */
async function running(query: Query, pid: number | null, like: string, intervalMs = 50): Promise<void> {
  await waitUntil(async () => ((await query(`select 1 from pg_stat_activity where datname = current_database() and state = 'active' and query like $1 and ${pid === null ? "application_name = 'ripresa-migrate'" : `pid = ${pid}`}`, [like])).length > 0 ? true : undefined),
    `never saw ${like}`, { timeoutMs: 60_000, intervalMs });
}

/** The program returns, the blocked backend ends, then the file goes. */
async function unblock(query: Query, release: string): Promise<void> {
  await query(`copy (select 1) to '${release}'`).catch(() => undefined);
  await waitUntil(async () => ((await query('select 1 from pg_stat_activity where pid <> pg_backend_pid() and query like $1', [`%${release}%`])).length === 0 ? true : undefined),
    'the blocked backend never ended', { timeoutMs: 30_000, intervalMs: 50 }).catch(() => undefined);
  await query(`copy (select 1) to program 'rm -f ${release}'`).catch(() => undefined);
}

/** How far past `limit` ms the exit came, 0 when within it. */
const late = (ms: number, limit: number): number => (ms <= limit ? 0 : Math.round(ms - limit));

async function connected(url: string, name: string): Promise<{ client: pg.Client; pid: number }> {
  const client = new pg.Client({ connectionString: url, application_name: name });
  client.on('error', () => {});
  await client.connect();
  return { client, pid: (await client.query<{ pid: number }>('select pg_backend_pid() as pid')).rows[0]?.pid as number };
}

test('CLI Astra review 2, S7: the owner\'s takeover of a holder that doesn\'t end stops at --lock-wait-ms: the call the engine holds is canceled at the deadline, and the CLI exits 6 with its session gone', { timeout: 120_000 }, async ({ db, procs }) => {
  const query: Query = async (text, values = []) => (await db.query(text, values)) as Rows;
  const release = `/tmp/ripresa-e2e-${randomUUID()}`;
  const holder = await connected(db.directUrl, 'e2e-holder');
  try {
    expect((await holder.client.query('select status from ripresa.migrate_lock()')).rows).toEqual([{ status: 'acquired' }]);
    const blocked = holder.client.query(blocking(release)).catch((e: unknown) => e);
    await running(query, holder.pid, 'copy %');
    const proc = await startCli(procs, db, ['migrate', '--takeover', '--lock-wait-ms', '1000', '--json']);
    await running(query, null, '%migrate_lock%', 10);
    const seen = performance.now();
    const exit = await proc.waitForExit({ timeoutMs: 30_000 });
    const ms = performance.now() - seen;
    const sessions = (await query(CLI_SESSIONS))[0]?.n;
    const keys = await query(KEYS);
    await proc.settle(5_000);
    // At 7a19862 the engine waited 5 s for the holder, twice, and the CLI exited about 10 s later.
    expect({ code: exit.code, late: late(ms, 1_000 + ALLOWANCE_MS), sessions, keys }).toEqual({ code: 6, late: 0, sessions: 0, keys: [{ key: 70, pid: holder.pid }, { key: 71, pid: holder.pid }] });
    const error = (JSON.parse(proc.output('err')) as { error: { kind: string; message: string; fix: string } }).error;
    expect(error.kind).toBe('held');
    expect(error.message).toMatch(/^the migration lock at [^\n]+ wasn't taken within --lock-wait-ms \(1000 ms\): migrate_lock hadn't answered by then \(with --takeover the engine waits there for the session of the owner it ends\), so it was canceled$/);
    expect(error.fix).toContain('find the session that holds it');
    // The engine's takeover had signaled the holder: it ends once its program returns, and the lock is free.
    await unblock(query, release);
    expect(String(await blocked)).toMatch(/terminating connection due to administrator command|COPY program|Connection terminated/);
    expect(await query(KEYS)).toEqual([]);
  } finally {
    await unblock(query, release);
    await holder.client.end().catch(() => undefined);
  }
});

test('CLI Astra review 2, S7: a held wait stops at --lock-wait-ms, making no call once no time is left, and names the holder from the last answer; --takeover with --lock-wait-ms 0 is refused', { timeout: 120_000 }, async ({ db, procs }) => {
  const query: Query = async (text, values = []) => (await db.query(text, values)) as Rows;
  const other = await connected(db.directUrl, 'e2e-other');
  try {
    expect((await other.client.query('select status from ripresa.migrate_lock()')).rows).toEqual([{ status: 'acquired' }]);
    const proc = await startCli(procs, db, ['migrate', '--lock-wait-ms', '1200']);
    await proc.waitForLine(/waiting for the migration lock: session \d+ of the owner/, { timeoutMs: 60_000 });
    const seen = performance.now();
    const exit = await proc.waitForExit({ timeoutMs: 30_000 });
    const ms = performance.now() - seen;
    const sessions = (await query(CLI_SESSIONS))[0]?.n;
    await proc.settle(5_000);
    expect({ code: exit.code, late: late(ms, 1_200 + ALLOWANCE_MS), sessions }).toEqual({ code: 6, late: 0, sessions: 0 });
    expect(proc.output('err')).toMatch(new RegExp(`^ripresa: the migration lock at [^\\n]+ is held: session ${other.pid} of the owner holds Ripresa's migration lock`));
    const refused = await cli(procs, db, ['migrate', '--takeover', '--lock-wait-ms', '0']);
    expect({ code: refused.code, said: refused.stderr.includes('--takeover needs time to end the session that holds the migration lock') }).toEqual({ code: 2, said: true });
  } finally {
    await other.client.query('select ripresa.migrate_unlock()').catch(() => undefined);
    await other.client.end().catch(() => undefined);
  }
});

test('CLI Astra review 2, S7: the call after an own-login takeover stops at --lock-wait-ms when the engine holds it ending a session of the owner, and the CLI releases the key it took', { timeout: 120_000 }, async ({ procs }) => {
  await withScratch(async (scratch) => {
    await scratch.install();
    const admin = await scratch.session();
    const query: Query = async (text, values = []) => (await admin.query(text, values)).rows as Rows;
    const release = `/tmp/ripresa-e2e-${randomUUID()}`;
    await migratorLogins(scratch, ['member'], async ({ member }) => {
      await admin.query(`grant "${scratch.owner}" to "${member?.name}"`);
      // The owner logs in too, and may write to a program (the scratch owner is the test's own role).
      await admin.query(`alter role "${scratch.owner}" login password 'e17'`);
      await admin.query(`grant pg_execute_server_program to "${scratch.owner}"`);
      const ownerUrl = new URL(scratch.directUrl);
      ownerUrl.username = scratch.owner;
      ownerUrl.password = 'e17';
      // A session of this login, its role set to the owner, holds the migration key (70); a session
      // of the owner holds the maintenance key (71), blocked in its COPY.
      const stuck = await connected(member?.url as string, 'e17-stuck');
      const holder = await connected(ownerUrl.toString(), 'e2e-holder');
      try {
        await stuck.client.query("select set_config('role', $1, false)", [scratch.owner]);
        await stuck.client.query('select pg_advisory_lock(ripresa.lock_space(), ripresa.migration_lock_key())');
        await stuck.client.query('reset role');
        await holder.client.query('select pg_advisory_lock(ripresa.lock_space(), ripresa.maintenance_lock_key())');
        const blocked = holder.client.query(blocking(release)).catch((e: unknown) => e);
        await running(query, holder.pid, 'copy %');
        const proc = await startCli(procs, null, ['migrate', '--role', scratch.owner, '--takeover', '--lock-wait-ms', '1500'], { url: member?.url as string });
        await proc.waitForLine(new RegExp(`ending session ${stuck.pid} of this login role`), { timeoutMs: 60_000 });
        const seen = performance.now();
        const exit = await proc.waitForExit({ timeoutMs: 30_000 });
        const ms = performance.now() - seen;
        const sessions = (await query(CLI_SESSIONS))[0]?.n;
        const keys = await query(KEYS);
        await proc.settle(5_000);
        // At 7a19862 the call after the takeover waited about 10 s in the engine for the owner's session.
        // Since E17's round 7 (fb06773) the engine waits about 1 s and answers held, saying it asked
        // that session to end: the CLI asks again until --lock-wait-ms, then exits 6 with that answer.
        expect({ code: exit.code, late: late(ms, 1_500 + ALLOWANCE_MS), sessions, keys, stuck: (await query('select 1 from pg_stat_activity where pid = $1', [stuck.pid])).length })
          .toEqual({ code: 6, late: 0, sessions: 0, keys: [{ key: 71, pid: holder.pid }], stuck: 0 });
        expect(proc.output('err')).toContain(`is held: session ${holder.pid} of the owner holds Ripresa's maintenance lock (advisory key (`);
        expect(proc.output('err')).toContain(`and was asked to end (pg_terminate_backend), but was still there 1 s later, likely blocked in a write or a program that ignores the signal: it ends once that returns. Ask again, within your deadline, to take over once it is gone; session ${stuck.pid}, which held it before, was ended\n`);
        await unblock(query, release);
        expect(String(await blocked)).toMatch(/terminating connection due to administrator command|COPY program|Connection terminated/);
      } finally {
        await unblock(query, release);
        await stuck.client.end().catch(() => undefined);
        await holder.client.end().catch(() => undefined);
      }
    });
  });
});
