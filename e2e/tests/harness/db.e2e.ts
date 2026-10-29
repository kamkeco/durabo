// The db fixture under faults: aborted statements whose cancel can't get through, connections a
// test leaves checked out when its database is dropped, and a run that loses its leases.

import { join } from 'node:path';

import pg from 'pg';

import { ADMIN_URL, cleanupStaleDatabases, urlFor } from '../../fixtures/db.ts';
import { expect, test, type TestDb } from '../../fixtures/index.ts';
import { SCRIPTS_DIR } from '../../support/paths.ts';
import { rejection, waitUntil, within } from '../../support/wait.ts';

async function asAdmin<R extends pg.QueryResultRow = Record<string, unknown>>(sql: string, params: unknown[] = []): Promise<R[]> {
  const admin = new pg.Client({ connectionString: ADMIN_URL });
  await admin.connect();
  try {
    return (await admin.query<R>(sql, params)).rows;
  } finally {
    await admin.end();
  }
}

/** The oid of database `name`, or undefined when there is none. */
async function oidOf(name: string): Promise<string | undefined> {
  return (await asAdmin<{ oid: string }>('select oid::int8 as oid from pg_database where datname = $1', [name]))[0]?.oid;
}

/** Waits until `count` statements on `table` wait for a lock, watching from `observer`. */
async function waitForBlockedReads(observer: pg.Client, table: string, count: number): Promise<void> {
  await waitUntil(
    async () => {
      const { rows } = await observer.query<{ n: number }>(
        "select count(*)::int as n from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock' and query like $1",
        [`select count(*) from ${table}%`],
      );
      return rows[0]?.n === count ? true : undefined;
    },
    `${count} reads of ${table} should wait for its lock`,
  );
}

/** Eight reads of a table another session holds locked: every connection of the pool, stuck. */
async function exhaustPool(db: TestDb, signals: readonly (AbortSignal | undefined)[] = []) {
  const reads = Array.from({ length: 8 }, (_, i) => db.query('select count(*) from public.locked', [], { signal: signals[i] }));
  return Promise.allSettled(reads);
}

test('aborted statements whose cancel cannot connect are stopped from the admin database, wave after wave', async ({ db, sessions }) => {
  await db.query('create table public.locked (id int)');
  const holder = await sessions.holding('holder', 'lock table public.locked in access exclusive mode');
  const observer = await db.session();
  const backendsOfWave = async (wave: number): Promise<number> =>
    (await asAdmin<{ n: number }>('select count(*)::int as n from pg_stat_activity where datname = $1 and query like $2', [db.name, `%/* wave ${wave} */`]))[0]?.n ?? -1;
  for (let wave = 1; wave <= 5; wave += 1) {
    const controllers = Array.from({ length: 8 }, () => new AbortController());
    const reads = Promise.allSettled(
      controllers.map((controller) => db.query(`select count(*) from public.locked /* wave ${wave} */`, [], { signal: controller.signal })),
    );
    await waitUntil(
      async () => {
        const { rows } = await observer.query<{ n: number }>(
          "select count(*)::int as n from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock' and query like $1",
          [`%/* wave ${wave} */`],
        );
        return rows[0]?.n === 8 ? true : undefined;
      },
      `the eight reads of wave ${wave} should wait for the lock`,
    );
    // From now on no new connection to this database: every cancel's connection is refused.
    await asAdmin(`alter database "${db.name}" allow_connections false`);
    let outcomes: PromiseSettledResult<unknown>[];
    try {
      for (const controller of controllers) controller.abort(new Error(`abandoned wave ${wave}`));
      outcomes = await within(reads, 30_000, `the eight aborted reads of wave ${wave}`);
    } finally {
      await asAdmin(`alter database "${db.name}" allow_connections true`);
    }
    // Gone from the server, not just from the pool: no wave leaves backends behind.
    expect(await backendsOfWave(wave)).toBe(0);
    expect(db.pool.totalCount).toBe(0);
    // Cancelled from the admin database instead: each ends with the cancel's error.
    expect(outcomes.map((outcome) => (outcome.status === 'rejected' ? (outcome.reason as { code?: string }).code : 'fulfilled'))).toEqual(Array(8).fill('57014'));
  }
  expect(await within(db.one('select 1 as ok'), 5_000, 'a query after the aborted ones')).toEqual({ ok: 1 });
  await holder.rollback();
});

test('a statement abandoned before its outcome comes back rejects as outcome-unknown, though it committed', async ({ db, sessions }) => {
  await db.query('create table public.written (n int)');
  // The pool's one connection, its replies withheld from now on.
  const client = await db.pool.connect();
  (client as unknown as { connection: { stream: { pause(): void } } }).connection.stream.pause();
  client.release();
  const controller = new AbortController();
  const insert = db.query('insert into public.written values (1) returning n', [], { signal: controller.signal });
  const observer = await sessions.open('observer');
  await waitUntil(async () => ((await observer.query('select n from public.written')).length === 1 ? true : undefined), 'the insert should commit');
  const reason = new Error('given up');
  controller.abort(reason);
  const error = (await rejection(within(insert, 15_000, 'the abandoned insert'))) as Error & { outcomeUnknown?: boolean; cause?: unknown };
  expect(error.outcomeUnknown).toBe(true);
  expect(error.cause).toBe(reason);
  expect(error.message).toContain('given up (the statement was abandoned before its outcome came back');
  // The rejection is no evidence of rollback: the row is there.
  expect(await observer.query('select n from public.written')).toEqual([{ n: 1 }]);
  expect(await db.one('select count(*)::int as n from public.written')).toEqual({ n: 1 });
});

test('an aborted statement whose backend cannot be stopped at all poisons its database, teardown included', async ({ procs, network }) => {
  // The owner reaches the server only through this proxy: its admin connections and its database's.
  const proxy = await network.proxy({ name: 'admin', url: ADMIN_URL });
  const owner = await procs.node('owner', LEASE_OWNER, [], { ready: 'ready', stdin: true, env: { RIPRESA_TEST_ADMIN_URL: proxy.url } });
  const name = /^ready (\S+)$/m.exec(owner.output('out'))?.[1] as string;
  const locker = new pg.Client({ connectionString: urlFor(name) });
  locker.on('error', () => {});
  try {
    await locker.connect();
    await locker.query('create table public.locked (id int)');
    await locker.query('begin');
    await locker.query('lock table public.locked in access exclusive mode');
    owner.write('read\n');
    await owner.waitForLine('reading');
    await waitUntil(
      async () =>
        (
          await asAdmin<{ n: number }>(
            "select count(*)::int as n from pg_stat_activity where datname = $1 and wait_event_type = 'Lock' and query like '%/* owner read */%'",
            [name],
          )
        )[0]?.n === 1
          ? true
          : undefined,
      "the owner's read should wait for the lock",
    );
    // Neither its cancel nor the admin database reaches the server now.
    proxy.blackhole();
    owner.write('abort\n');
    const poisoned = new RegExp(`^error e2e: an aborted statement on test database ${name} may still be running: `);
    const aborted = await owner.waitForLine(/^(ok|error .*)$/, { timeoutMs: 20_000 });
    expect(aborted.text).toMatch(poisoned);
    owner.write('query\n');
    const queried = await owner.waitForLine(/^(ok|error .*)$/, { after: aborted.seq + 1 });
    expect(queried.text).toMatch(poisoned);
    // Healed, teardown drops the database (which ends that backend), and fails all the same.
    proxy.pass();
    owner.write('drop\n');
    const dropped = await owner.waitForLine(/^(dropped|error .*)$/, { after: queried.seq + 1 });
    expect(dropped.text).toMatch(poisoned);
    expect(await owner.waitForExit()).toEqual({ code: 0, signal: null });
    expect(await databaseExists(name)).toBe(false);
  } finally {
    proxy.pass();
    await locker.end().catch(() => {});
    if (owner.running) await owner.kill();
    await asAdmin(`drop database if exists "${name}" with (force)`);
  }
});

test('a statement aborted while it waits for a pool connection rejects at once and takes none', async ({ db, sessions }) => {
  await db.query('create table public.locked (id int)');
  const holder = await sessions.holding('holder', 'lock table public.locked in access exclusive mode');
  const observer = await db.session();
  const reads = exhaustPool(db);
  await waitForBlockedReads(observer, 'public.locked', 8);
  const controller = new AbortController();
  const ninth = db.query('select 1', [], { signal: controller.signal });
  await waitUntil(() => (db.pool.waitingCount === 1 ? true : undefined), 'the ninth query should wait for a connection');
  const started = Date.now();
  controller.abort(new Error('given up'));
  const error = await rejection(within(ninth, 5_000, 'the aborted ninth query'));
  expect(error.message).toBe('given up');
  expect(Date.now() - started).toBeLessThan(1_000);

  await holder.rollback();
  expect((await reads).map((outcome) => outcome.status)).toEqual(Array(8).fill('fulfilled'));
  // The connection the ninth query would have had went back to the pool.
  await waitUntil(
    () => (db.pool.waitingCount === 0 && db.pool.idleCount === db.pool.totalCount ? true : undefined),
    () => `every pool connection should be idle: ${db.pool.totalCount} in all, ${db.pool.idleCount} idle, ${db.pool.waitingCount} waiting`,
  );
  expect(await db.one('select 1 as ok')).toEqual({ ok: 1 });
});

test('dropping a database with pool connections still checked out neither crashes nor hangs', async ({ procs }) => {
  // A connection error nobody listens for ends the process: in a child, it can't end the runner.
  const child = await procs.node('leaky-drop', join(SCRIPTS_DIR, 'leaky-drop.ts'), [], { ready: 'ready' });
  const name = /^ready (\S+)$/m.exec(child.output('out'))?.[1] as string;
  const exit = await child.waitForExit({ timeoutMs: 20_000 }).catch((error: Error) => error.message);
  expect(exit, child.tail()).toEqual({ code: 0, signal: null });
  expect(child.output('out')).toMatch(/^dropped in \d+ ms\ndone$/m);
  expect(Number(/^dropped in (\d+) ms$/m.exec(child.output('out'))?.[1])).toBeLessThan(5_000);
  const admin = new pg.Client({ connectionString: ADMIN_URL });
  await admin.connect();
  try {
    expect((await admin.query('select 1 from pg_database where datname = $1', [name])).rowCount).toBe(0);
  } finally {
    await admin.end();
  }
});

const LEASE_OWNER = join(SCRIPTS_DIR, 'lease-owner.ts');

/** The backends holding a lease on database `name`: shared locks (15016, hashtext(name)), see fixtures/db.ts. */
async function leaseHolders(name: string): Promise<number[]> {
  const admin = new pg.Client({ connectionString: ADMIN_URL });
  await admin.connect();
  try {
    const { rows } = await admin.query<{ pid: number }>(
      `select pid from pg_locks
        where locktype = 'advisory' and mode = 'ShareLock' and granted and objsubid = 2
          and classid = 15016 and objid = hashtext($1)::oid
          and database = (select oid from pg_database where datname = current_database())`,
      [name],
    );
    return rows.map((row) => row.pid);
  } finally {
    await admin.end();
  }
}

/** Ends the lease connection holding database `name`'s lease (a paused owner's), and waits until the lease is gone. */
async function cutLeaseConnection(name: string): Promise<void> {
  const holders = await leaseHolders(name);
  expect(holders).toHaveLength(1);
  await asAdmin(`select pg_terminate_backend(${holders[0]})`);
  await waitUntil(async () => ((await leaseHolders(name)).length === 0 ? true : undefined), `the lease on ${name} should be gone`);
}

async function databaseExists(name: string): Promise<boolean> {
  const admin = new pg.Client({ connectionString: ADMIN_URL });
  await admin.connect();
  try {
    return (await admin.query('select 1 from pg_database where datname = $1', [name])).rowCount === 1;
  } finally {
    await admin.end();
  }
}

test("the stale cleanup keeps a live run's idle database while that run's lease connection is cut", async ({ procs }) => {
  const owner = await procs.node('owner', LEASE_OWNER, [], { ready: 'ready', stdin: true });
  const name = /^ready (\S+)$/m.exec(owner.output('out'))?.[1] as string;
  try {
    // The owner is alive but stopped dead, and its leases went with its lease connection.
    owner.pause();
    await cutLeaseConnection(name);
    // Old enough (olderThanMs 0), idle and unleased: only the owner's being alive keeps it.
    expect(await cleanupStaleDatabases({ olderThanMs: 0, only: (n) => n === name, wait: true })).toEqual([]);
    expect(await databaseExists(name)).toBe(true);

    // Back, the owner takes its lease again, finds its database as it was, and goes on.
    owner.resume();
    await waitUntil(async () => ((await leaseHolders(name)).length === 1 ? true : undefined), 'the owner should take its lease back');
    owner.write('query\n');
    const queried = await owner.waitForLine(/^(ok|error .*)$/);
    expect(queried.text).toBe('ok');
    owner.write('drop\n');
    expect((await owner.waitForLine(/^(dropped|error .*)$/, { after: queried.seq + 1 })).text).toBe('dropped');
    expect(await owner.waitForExit()).toEqual({ code: 0, signal: null });
    expect(owner.output('err')).not.toContain('lost the lease');
  } finally {
    if (owner.running) await owner.kill();
    await asAdmin(`drop database if exists "${name}" with (force)`);
  }
});

test('a teardown whose lease connection is cut between its check and its drop never drops the replacement', async ({ procs }) => {
  const dropper = await procs.node('dropper', join(SCRIPTS_DIR, 'drop-race.ts'), [], { ready: 'holding the drop', stdin: true });
  const name = /^ready (\S+)$/m.exec(dropper.output('out'))?.[1] as string;
  try {
    // Its checks passed and its DROP not sent yet, the owner is stopped dead, and its lease
    // connection cut.
    dropper.pause();
    await cutLeaseConnection(name);
    // A cleanup that can't see the owner alive (its comment names another host, as from inside a
    // container) collects the idle database, and another is created under its name.
    await asAdmin(`comment on database "${name}" is 'ripresa e2e test database; owner pid ${dropper.pid} on another-host.invalid'`);
    await waitUntil(
      async () => ((await asAdmin('select 1 from pg_stat_activity where datname = $1', [name])).length === 0 ? true : undefined),
      `nobody should be connected to ${name} any more`,
    );
    expect(await cleanupStaleDatabases({ olderThanMs: 0, only: (n) => n === name, wait: true })).toEqual([name]);
    await asAdmin(`create database "${name}"`);
    const replacement = await oidOf(name);

    // Back, the owner sends its DROP: it must fail, loudly, and the replacement must stay.
    dropper.resume();
    dropper.write('go\n');
    const outcome = await dropper.waitForLine(/^(dropped|error .*)$/);
    expect(outcome.text).toMatch(new RegExp(`^error e2e: lost the lease on database ${name} .* another created under its name`));
    expect(await dropper.waitForExit()).toEqual({ code: 0, signal: null });
    expect(await oidOf(name)).toBe(replacement);
  } finally {
    if (dropper.running) await dropper.kill();
    await asAdmin(`drop database if exists "${name}" with (force)`);
  }
});

test('a run whose database was replaced while its lease connection was cut fails loudly and leaves it alone', async ({ procs }) => {
  const owner = await procs.node('owner', LEASE_OWNER, [], { ready: 'ready', stdin: true });
  const name = /^ready (\S+)$/m.exec(owner.output('out'))?.[1] as string;
  try {
    owner.pause();
    await cutLeaseConnection(name);
    // Meanwhile a cleanup that can't see the owner (an older harness's, one on another host) drops
    // the idle database, and another is created under its name.
    await asAdmin(`drop database "${name}"`);
    await asAdmin(`create database "${name}"`);

    // Back, the owner takes its lease again, finds another database, and says so.
    owner.resume();
    await owner.waitForLine(`lost the lease on database ${name} when its lease connection was cut, and the database was dropped and another created under its name`);
    owner.write('query\n');
    const queried = await owner.waitForLine(/^(ok|error .*)$/);
    expect(queried.text).toMatch(new RegExp(`^error e2e: lost the lease on database ${name} `));
    owner.write('drop\n');
    const dropped = await owner.waitForLine(/^(dropped|error .*)$/, { after: queried.seq + 1 });
    expect(dropped.text).toMatch(new RegExp(`^error e2e: lost the lease on database ${name} `));
    expect(await owner.waitForExit()).toEqual({ code: 0, signal: null });
    // The database under that name now isn't the owner's, and the owner left it alone.
    expect(await databaseExists(name)).toBe(true);
  } finally {
    if (owner.running) await owner.kill();
    await asAdmin(`drop database if exists "${name}" with (force)`);
  }
});

test('a lost lease ends the pool: an acquisition waiting fails at once, and no later pool use reaches the replacement', async ({ procs }) => {
  const owner = await procs.node('owner', LEASE_OWNER, [], { ready: 'ready', stdin: true });
  const name = /^ready (\S+)$/m.exec(owner.output('out'))?.[1] as string;
  try {
    // Every pool connection checked out, and a ninth acquisition waiting for one.
    owner.write('fill\n');
    const filled = await owner.waitForLine('filled');
    owner.pause();
    await cutLeaseConnection(name);
    await asAdmin(`drop database "${name}" with (force)`);
    await asAdmin(`create database "${name}"`);

    owner.resume();
    await owner.waitForLine(`lost the lease on database ${name} when its lease connection was cut, and the database was dropped and another created under its name`);
    const lost = new RegExp(`error e2e: lost the lease on database ${name} `);
    // Before its connect timeout (10 s): at once.
    const ninth = await owner.waitForLine(/^ninth (ok|error .*)$/, { timeoutMs: 5_000, after: filled.seq + 1 });
    expect(ninth.text).toMatch(lost);
    let after = ninth.seq + 1;
    for (const order of ['pool', 'connect']) {
      owner.write(`${order}\n`);
      const answer = await owner.waitForLine(/^(ok|error .*)$/, { after });
      expect(`${order}: ${answer.text}`).toMatch(new RegExp(`^${order}: ${lost.source}`));
      after = answer.seq + 1;
    }
    owner.write('drop\n');
    expect((await owner.waitForLine(/^(dropped|error .*)$/, { after })).text).toMatch(lost);
    expect(await owner.waitForExit()).toEqual({ code: 0, signal: null });
    // Nothing reached the database that has the name now.
    const replacement = new pg.Client({ connectionString: urlFor(name) });
    await replacement.connect();
    try {
      expect((await replacement.query("select to_regclass('public.foreign_write') as t")).rows).toEqual([{ t: null }]);
    } finally {
      await replacement.end();
    }
  } finally {
    if (owner.running) await owner.kill();
    await asAdmin(`drop database if exists "${name}" with (force)`);
  }
});
