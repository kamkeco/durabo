// The suite itself: a clear failure when PostgreSQL is unreachable, stale database cleanup,
// DURABO_E2E_KEEP_DB, and the evidence a failing test carries.

import { randomBytes } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';

import pg from 'pg';

import { ADMIN_URL, cleanupStaleDatabases, createTestDb, leaseDatabase, POOLER_URL, STALE_AFTER_MS, urlFor } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import { runWithEvidence } from '../../support/evidence.ts';
import { E2E_DIR, SCRIPTS_DIR } from '../../support/paths.ts';
import { rejection } from '../../support/wait.ts';

const PREFLIGHT = join(E2E_DIR, 'support', 'preflight.ts');
const KEEP_DB = join(SCRIPTS_DIR, 'keep-db.ts');
const POOLER_URLS = join(SCRIPTS_DIR, 'pooler-urls.ts');
const TICKER = join(SCRIPTS_DIR, 'ticker.ts');

function quote(name: string): string {
  return `"${name.replaceAll('"', '""')}"`;
}

async function withAdmin<T>(fn: (admin: pg.Client) => Promise<T>): Promise<T> {
  const admin = new pg.Client({ connectionString: ADMIN_URL });
  await admin.connect();
  try {
    return await fn(admin);
  } finally {
    await admin.end();
  }
}

async function existing(names: readonly string[]): Promise<string[]> {
  return withAdmin(async (admin) => {
    const { rows } = await admin.query<{ datname: string }>('select datname from pg_database where datname = any($1) order by 1', [names]);
    return rows.map((row) => row.datname);
  });
}

async function connectedTo(name: string): Promise<number> {
  return withAdmin(async (admin) => {
    const { rows } = await admin.query<{ n: number }>('select count(*)::int as n from pg_stat_activity where datname = $1', [name]);
    return rows[0]?.n ?? -1;
  });
}

test('the preflight stops the run in one clear line when PostgreSQL is unreachable', async ({ network, procs }) => {
  // A proxy in reset mode is a server that refuses every connection.
  const refusing = await network.proxy({ url: ADMIN_URL, mode: 'reset' });
  const preflight = await procs.node('preflight', PREFLIGHT, ['--no-cleanup'], { env: { DURABO_TEST_ADMIN_URL: refusing.url } });
  expect(await preflight.waitForExit({ timeoutMs: 20_000 })).toEqual({ code: 2, signal: null });
  const message = preflight.output('err');
  expect(message).toMatch(/^e2e: cannot reach the test PostgreSQL at postgres(?:ql)?:\/\/durabo:\*\*\*@127\.0\.0\.1:\d+\/postgres: .+\. check DURABO_TEST_ADMIN_URL\.$/);
  expect(message).not.toContain(':durabo@');
});

test('the preflight names the server when it is reachable', async ({ procs }) => {
  const preflight = await procs.node('preflight', PREFLIGHT, ['--no-cleanup']);
  expect(await preflight.waitForExit({ timeoutMs: 20_000 })).toEqual({ code: 0, signal: null });
  expect(preflight.output('out')).toMatch(/^e2e: PostgreSQL \d+\.\d+.* at postgres(?:ql)?:\/\/.+$/);
});

/**
 * The staleness threshold of these tests' own cleanups, far below every other cleanup's
 * (STALE_AFTER_MS). Every worktree's runs share the server, and each cleans up before it starts, as
 * does a run that builds a template: what these tests make stale only by their own threshold, no
 * other cleanup takes before theirs does.
 */
const OWN_STALE_MS = 10 * 60_000;

test('stale test databases and unused templates are dropped; fresh, busy and current ones stay', async ({ db }) => {
  expect(2 * OWN_STALE_MS).toBeLessThan(STALE_AFTER_MS);
  const tag = randomBytes(4).toString('hex');
  const old = Date.now() - 2 * OWN_STALE_MS;
  const names = {
    staleDb: `t_${old}_${tag}a1`,
    busyDb: `t_${old}_${tag}a2`,
    freshDb: `t_${Date.now()}_${tag}a3`,
    staleTemplate: `durabo_tpl_${tag}b1`,
    freshTemplate: `durabo_tpl_${tag}b2`,
    unmarkedTemplate: `durabo_tpl_${tag}b3`,
  };
  const all = Object.values(names);
  const busy = new pg.Client({ connectionString: db.url.replace(`/${db.name}`, `/${names.busyDb}`) });
  try {
    await withAdmin(async (admin) => {
      for (const name of all) await admin.query(`create database ${quote(name)}`);
      for (const name of [names.staleTemplate, names.freshTemplate, names.unmarkedTemplate]) {
        await admin.query(`alter database ${quote(name)} with is_template true allow_connections false`);
      }
      await admin.query(`comment on database ${quote(names.staleTemplate)} is 'durabo e2e template; last used ${new Date(old).toISOString()}'`);
      await admin.query(`comment on database ${quote(names.freshTemplate)} is 'durabo e2e template; last used ${new Date().toISOString()}'`);
    });
    await busy.connect();

    // Another run's cleanup takes none of them.
    expect(await cleanupStaleDatabases({ only: (name) => name.includes(tag) && name !== names.unmarkedTemplate, wait: true })).toEqual([]);
    const dropped = await cleanupStaleDatabases({ olderThanMs: OWN_STALE_MS, only: (name) => name.includes(tag), wait: true });
    expect(dropped.sort()).toEqual([names.staleTemplate, names.staleDb].sort());
    expect((await existing(all)).sort()).toEqual([names.freshTemplate, names.unmarkedTemplate, names.busyDb, names.freshDb].sort());
    // A template no run marked starts its clock now, so it goes only after a full stale period.
    const note = await withAdmin(async (admin) => {
      const { rows } = await admin.query<{ note: string }>("select shobj_description(oid, 'pg_database') as note from pg_database where datname = $1", [names.unmarkedTemplate]);
      return rows[0]?.note ?? '';
    });
    expect(note).toMatch(/^durabo e2e template; last used \d{4}-\d\d-\d\dT/);
  } finally {
    await busy.end().catch(() => {});
    await withAdmin(async (admin) => {
      for (const name of all) {
        await admin.query(`alter database ${quote(name)} with is_template false`).catch(() => {});
        await admin.query(`drop database if exists ${quote(name)} with (force)`);
      }
    });
  }
});

test('unqualified names in a test database mean public, not the schema named like the test role', async ({ db, procs }) => {
  // The engine's schema is named like the role (durabo), which "$user" in the default path finds.
  await db.query('create schema if not exists durabo');
  expect(await db.query('show search_path')).toEqual([{ search_path: 'public' }]);
  await db.query('create table orders (id int)');
  const where = "select n.nspname from pg_class c join pg_namespace n on n.oid = c.relnamespace where c.relname = 'orders'";
  expect(await db.query(where)).toEqual([{ nspname: 'public' }]);
  // Processes under test get the same default.
  const worker = await procs.node('worker', join(SCRIPTS_DIR, 'pg-query.ts'), ['show search_path'], { env: { DATABASE_URL: db.url } });
  expect(await worker.waitForExit({ timeoutMs: 20_000 })).toEqual({ code: 0, signal: null });
  expect(JSON.parse(worker.output('out'))).toEqual([{ search_path: 'public' }]);
});

test("the stale cleanup keeps an idle database whose run is alive, and drops a crashed run's", async () => {
  // A live test database nobody is connected to: its test is idle, or a fault cut its sessions.
  const live = await createTestDb();
  // A test database a crashed run left behind.
  const crashed = `t_${Date.now() - 60_000}_${randomBytes(4).toString('hex')}`;
  try {
    await withAdmin((admin) => admin.query(`create database ${quote(crashed)}`));
    expect(await connectedTo(live.name)).toBe(0);
    expect(await connectedTo(crashed)).toBe(0);
    // olderThanMs 0 makes both old enough: only the lease tells them apart.
    const only = (name: string): boolean => name === live.name || name === crashed;
    expect(await cleanupStaleDatabases({ olderThanMs: 0, only, wait: true })).toEqual([crashed]);
    expect(await existing([live.name, crashed])).toEqual([live.name]);
    expect(await live.query('select 1 as ok')).toEqual([{ ok: 1 }]);
  } finally {
    await live.drop();
    await withAdmin((admin) => admin.query(`drop database if exists ${quote(crashed)} with (force)`));
  }
});

test('a template a live run holds a lease on stays, however old its last-used mark', async () => {
  expect(2 * OWN_STALE_MS).toBeLessThan(STALE_AFTER_MS);
  const tag = randomBytes(4).toString('hex');
  const old = new Date(Date.now() - 2 * OWN_STALE_MS).toISOString();
  const [leased, abandoned] = [`durabo_tpl_${tag}e1`, `durabo_tpl_${tag}e2`];
  const only = (name: string): boolean => name.includes(tag);
  let release: (() => Promise<void>) | undefined;
  try {
    await withAdmin(async (admin) => {
      for (const name of [leased, abandoned]) {
        await admin.query(`create database ${quote(name)}`);
        await admin.query(`alter database ${quote(name)} with is_template true allow_connections false`);
        await admin.query(`comment on database ${quote(name)} is 'durabo e2e template; last used ${old}'`);
      }
    });
    // Another run's cleanup takes neither, even unleased.
    expect(await cleanupStaleDatabases({ only, wait: true })).toEqual([]);
    // What createTestDb holds on its template from ensureTemplate's check until its clone is dropped.
    release = await leaseDatabase(leased);
    expect(await cleanupStaleDatabases({ olderThanMs: OWN_STALE_MS, only, wait: true })).toEqual([abandoned]);
    expect(await existing([leased, abandoned])).toEqual([leased]);

    await release();
    release = undefined;
    expect(await cleanupStaleDatabases({ olderThanMs: OWN_STALE_MS, only, wait: true })).toEqual([leased]);
  } finally {
    await release?.();
    await withAdmin(async (admin) => {
      for (const name of [leased, abandoned]) {
        await admin.query(`alter database ${quote(name)} with is_template false`).catch(() => {});
        await admin.query(`drop database if exists ${quote(name)} with (force)`);
      }
    });
  }
});

test('db.keep(name) keeps the test database renamed out of the cleanup\'s reach, ending what is still connected to it', async ({ procs }) => {
  const as = `kept_${Date.now()}`;
  const run = await procs.node('keep-db', KEEP_DB, [as]);
  try {
    expect(await run.waitForExit({ timeoutMs: 30_000 })).toEqual({ code: 0, signal: null });
    expect(run.output('out')).toMatch(new RegExp(`^kept test database t_\\d{13}_[0-9a-f]+ as ${as}: postgres(?:ql)?://\\S+$`, 'm'));
    expect(await existing([as])).toEqual([as]);
    // The test's database itself, with what the test left in it.
    const kept = new pg.Client({ connectionString: urlFor(as) });
    await kept.connect();
    try {
      expect((await kept.query("select to_regclass('public.kept_here') is not null as here")).rows).toEqual([{ here: true }]);
    } finally {
      await kept.end();
    }
  } finally {
    await withAdmin((admin) => admin.query(`drop database if exists ${quote(as)} with (force)`));
  }
});

test('DURABO_E2E_KEEP_DB=1 keeps the test database and prints its name', async ({ procs }) => {
  const run = await procs.node('keep-db', KEEP_DB, [], { env: { DURABO_E2E_KEEP_DB: '1' } });
  expect(await run.waitForExit({ timeoutMs: 30_000 })).toEqual({ code: 0, signal: null });
  const kept = /^kept test database (t_\d{13}_[0-9a-f]+) \(DURABO_E2E_KEEP_DB=1\): postgres(?:ql)?:\/\/\S+$/m.exec(run.output('out'))?.[1];
  expect(kept).toBeDefined();
  try {
    expect(await existing([kept as string])).toEqual([kept]);
  } finally {
    await withAdmin((admin) => admin.query(`drop database if exists ${quote(kept as string)} with (force)`));
  }
});

test('with DURABO_TEST_POOLER_URL, only processes under test go through the pooler', async ({ db, network, procs }) => {
  if (POOLER_URL === undefined) {
    expect(db.directUrl).toBe(db.url); // no pooler in this run
  } else {
    // This run goes through a pooler: db.url reaches the test database through it, directUrl doesn't.
    const [viaPooler, pooler, direct, admin] = [db.url, POOLER_URL, db.directUrl, ADMIN_URL].map((url) => new URL(url));
    expect([viaPooler?.hostname, viaPooler?.port, viaPooler?.pathname]).toEqual([pooler?.hostname, pooler?.port, `/${db.name}`]);
    expect([direct?.hostname, direct?.port, direct?.pathname]).toEqual([admin?.hostname, admin?.port, `/${db.name}`]);
    const client = new pg.Client({ connectionString: db.url, connectionTimeoutMillis: 10_000 });
    client.on('error', () => {});
    await client.connect();
    try {
      expect((await client.query<{ name: string }>('select current_database() as name')).rows).toEqual([{ name: db.name }]);
    } finally {
      await client.end();
    }
  }
  // A pass-through proxy stands in for the pooler, so we can count what goes through it.
  const pooler = await network.proxy({ name: 'pooler', url: ADMIN_URL });
  const env = { DURABO_TEST_POOLER_URL: pooler.url };
  const run = await procs.node('pooler-urls', POOLER_URLS, [], { env });
  expect(await run.waitForExit({ timeoutMs: 30_000 })).toEqual({ code: 0, signal: null });
  const seen = JSON.parse(run.output('out')) as { name: string; url: string; directUrl: string; workerSaw: string };
  const url = new URL(seen.url);
  expect([url.hostname, url.port, url.pathname]).toEqual([pooler.host, String(pooler.port), `/${seen.name}`]);
  expect(new URL(seen.directUrl).port).toBe(new URL(ADMIN_URL).port || '5432');
  expect(seen.workerSaw).toBe(seen.name);
  // Administration, the pool and the session (with its advisory lock) all went direct.
  expect(pooler.stats.accepted).toBe(1);

  const preflight = await procs.node('preflight', PREFLIGHT, ['--no-cleanup'], { env });
  expect(await preflight.waitForExit({ timeoutMs: 20_000 })).toEqual({ code: 0, signal: null });
  const address = `${new URL(pooler.url).protocol}//durabo:***@127.0.0.1:${pooler.port}/postgres`;
  expect(preflight.output('out')).toContain(`processes under test connect through ${address}`);
  pooler.reset();
  const refused = await procs.node('preflight-refused', PREFLIGHT, ['--no-cleanup'], { env });
  expect(await refused.waitForExit({ timeoutMs: 20_000 })).toEqual({ code: 2, signal: null });
  expect(refused.output('err')).toContain(`e2e: cannot reach the pooler at ${address}`);
  expect(refused.output('err')).toContain('Check DURABO_TEST_POOLER_URL.');
});

test("a failing test's error carries what every fixture saw", async (fixtures) => {
  const { db, procs, network, sessions, clock, fx } = fixtures;
  // A slow ticker: nothing here may count on it having ticked by the time the scenario fails.
  const talker = await procs.node('talker', TICKER, ['--interval', '1000'], { ready: 'ready', env: { TICKER_GREETING: 'hello from talker' } });
  const proxy = await network.proxy({ name: 'pg-a' });
  proxy.blackhole();
  await db.query('create table public.t (id int primary key)');
  await db.query('insert into public.t values (1)');
  const holder = await sessions.holding('holder', 'select * from public.t for update');
  const waiter = await sessions.open('waiter');
  void waiter.start('select * from public.t for update');
  await waiter.expectBlocked({ by: holder });
  await clock.set('2030-01-01T00:00:00Z');
  await fx.record('charge:1');
  // The evidence shows the output so far: wait for the tick it should show, however long it takes.
  await talker.waitForLine(/^tick /);

  const error = await rejection(
    runWithEvidence(fixtures, async () => {
      throw new Error('the scenario failed');
    }),
  );
  const message = error.message;
  expect(message).toMatch(/^the scenario failed\n\n── evidence ──\n/);
  expect(message).toMatch(/process talker \(pid \d+, .*ticker\.ts --interval 1000\): running/);
  expect(message).toMatch(/out\| tick \d+ \d+/);
  expect(message).toContain('proxy pg-a 127.0.0.1:');
  expect(message).toContain(': blackhole, 0 open');
  expect(message).toContain('session waiter (pid');
  expect(message).toMatch(/now: active, waiting on Lock\/transactionid, blocked by \d+/);
  expect(message).toContain('virtual clock: 2030-01-01T00:00:00.000Z');
  expect(message).toContain('fx ledger: 1 entry');

  // Logs too long for the message are in a file it names.
  const dir = /full process logs: (\S+)/.exec(message)?.[1] as string;
  expect(readFileSync(join(dir, 'talker.log'), 'utf8')).toContain('greeting hello from talker');
  await holder.rollback();
});
