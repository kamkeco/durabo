// The network fixture: fault proxies between clients and PostgreSQL, in pass, blackhole and reset.

import type net from 'node:net';
import { join } from 'node:path';

import pg from 'pg';

import { expect, test, type TestDb } from '../../fixtures/index.ts';
import type { NotificationFaults } from '../../fixtures/network.ts';
import { SCRIPTS_DIR } from '../../support/paths.ts';
import { rejection, sleep, waitUntil, within } from '../../support/wait.ts';

const PG_TICKER = join(SCRIPTS_DIR, 'pg-ticker.ts');

/** Opens clients for one test and closes them all at the end, whatever happened to them. */
async function withClients(fn: (connect: (url: string, options?: pg.ClientConfig) => Promise<pg.Client>) => Promise<void>): Promise<void> {
  const clients: pg.Client[] = [];
  try {
    await fn(async (url, options = {}) => {
      const client = new pg.Client({ connectionString: url, ...options });
      client.on('error', () => {});
      clients.push(client);
      await client.connect();
      return client;
    });
  } finally {
    for (const client of clients) {
      (client as unknown as { connection: { stream: net.Socket } }).connection.stream.destroy();
    }
  }
}

async function backendPid(client: pg.Client): Promise<number> {
  return (await client.query<{ pid: number }>('select pg_backend_pid() as pid')).rows[0]?.pid as number;
}

async function backend(db: TestDb, pid: number): Promise<{ state: string | null } | undefined> {
  // This database's only: on the shared server a pid can be reused by another worktree's backend.
  return (await db.query<{ state: string | null }>('select state from pg_stat_activity where pid = $1 and datname = current_database()', [pid]))[0];
}

function settledFlag(promise: Promise<unknown>): () => boolean {
  let settled = false;
  promise.then(
    () => (settled = true),
    () => (settled = true),
  );
  return () => settled;
}

test('pass forwards a PostgreSQL connection through the proxy', async ({ db, network }) => {
  const proxy = await network.proxy();
  expect(proxy.url).not.toBe(db.url);
  expect(new URL(proxy.url).pathname).toBe(`/${db.name}`);
  await withClients(async (connect) => {
    const client = await connect(proxy.url);
    const { rows } = await client.query<{ name: string }>('select current_database() as name');
    expect(rows[0]?.name).toBe(db.name);
    expect(proxy.connections).toBe(1);
    expect(proxy.stats.accepted).toBe(1);
    expect(proxy.stats.bytesFromTarget).toBeGreaterThan(0);
  });
});

test('blackhole holds traffic in silence and pass delivers it', async ({ db, network }) => {
  const proxy = await network.proxy();
  await withClients(async (connect) => {
    const client = await connect(proxy.url);
    const pid = await backendPid(client);

    proxy.blackhole();
    const query = client.query<{ answer: number }>('select 42 as answer');
    const settled = settledFlag(query);
    await sleep(700);
    expect(settled()).toBe(false);
    // PostgreSQL still has the connection, idle: the query never reached it.
    expect(await backend(db, pid)).toEqual({ state: 'idle' });

    proxy.pass();
    const { rows } = await within(query, 5_000, 'the held query');
    expect(rows).toEqual([{ answer: 42 }]);
  });
});

test('blackhole leaves a new connection hanging, not refused', async ({ network }) => {
  const proxy = await network.proxy({ mode: 'blackhole' });
  await withClients(async (connect) => {
    const error = await rejection(connect(proxy.url, { connectionTimeoutMillis: 500 }));
    expect(error.message).toMatch(/timeout/i);
    expect(proxy.stats.accepted).toBe(1);
    proxy.pass();
    const client = await connect(proxy.url);
    expect((await client.query<{ one: number }>('select 1 as one')).rows).toEqual([{ one: 1 }]);
  });
});

test('a client that gives up during a blackhole leaves its backend holding its transaction until the partition heals', async ({ db, network }) => {
  await db.query('create table public.t (id int primary key)');
  await db.query('insert into public.t values (1)');
  const proxy = await network.proxy();
  await withClients(async (connect) => {
    const client = await connect(proxy.url);
    const pid = await backendPid(client);
    await client.query('begin');
    await client.query('select id from public.t where id = 1 for update');

    proxy.blackhole();
    (client as unknown as { connection: { stream: net.Socket } }).connection.stream.destroy();
    await sleep(500);
    // The server can't know: the backend is still there, in its transaction, holding the row lock.
    expect(await backend(db, pid)).toEqual({ state: 'idle in transaction' });
    const blocked = await rejection(db.query('select id from public.t where id = 1 for update nowait'));
    expect(blocked.message).toContain('could not obtain lock');

    proxy.pass(); // the healed link resets the orphaned connection, and the backend ends
    await waitUntil(async () => ((await backend(db, pid)) === undefined ? true : undefined), `backend ${pid} should end`, {
      timeoutMs: 5_000,
    });
  });
});

test('reset kills open connections with an error and refuses new ones until pass', async ({ db, network }) => {
  const proxy = await network.proxy();
  await withClients(async (connect) => {
    const client = await connect(proxy.url);
    const errors: Error[] = [];
    client.on('error', (error) => errors.push(error));
    const pid = await backendPid(client);

    proxy.reset();
    const error = await waitUntil(() => errors[0], 'the client should see the reset', { timeoutMs: 5_000 });
    expect(error.message).toMatch(/ECONNRESET|EPIPE|terminated|reset/i);
    // A noisy partition: PostgreSQL sees the reset too, and ends the backend.
    await waitUntil(async () => ((await backend(db, pid)) === undefined ? true : undefined), `backend ${pid} should end`, {
      timeoutMs: 5_000,
    });
    expect(proxy.stats.reset).toBe(1);

    const refused = await rejection(connect(proxy.url, { connectionTimeoutMillis: 2_000 }));
    // A reset can reach the client mid-write, as EPIPE.
    expect(refused.message).toMatch(/ECONNRESET|EPIPE|terminated|reset|closed/i);
    expect(proxy.stats.refused).toBe(1);

    proxy.pass();
    const again = await connect(proxy.url);
    expect((await again.query<{ one: number }>('select 1 as one')).rows).toEqual([{ one: 1 }]);
  });
});

/** The notifications `client` hears on `channel`, as they arrive. */
async function listen(client: pg.Client, channel: string): Promise<string[]> {
  const heard: string[] = [];
  client.on('notification', (n) => {
    if (n.channel === channel) heard.push(n.payload ?? '');
  });
  await client.query(`listen ${channel}`);
  return heard;
}

test('a one-way blackhole to the target holds what the client sends while what PostgreSQL sends still arrives', async ({ db, network }) => {
  const proxy = await network.proxy();
  await withClients(async (connect) => {
    const client = await connect(proxy.url);
    const pid = await backendPid(client);
    const heard = await listen(client, 'oneway');

    proxy.blackhole('to-target');
    expect(proxy.mode).toBe('blackhole-to-target');
    const query = client.query<{ answer: number }>('select 42 as answer');
    const settled = settledFlag(query);
    // The other way is open: a notification reaches the client.
    await db.query("notify oneway, 'down'");
    await waitUntil(() => (heard.includes('down') ? true : undefined), 'the notification through the open direction', { timeoutMs: 5_000 });
    expect(settled()).toBe(false);
    expect(await backend(db, pid)).toEqual({ state: 'idle' }); // the query never reached PostgreSQL

    proxy.pass();
    expect((await within(query, 5_000, 'the held query')).rows).toEqual([{ answer: 42 }]);

    // A client that gives up behind it: its close is held too, and the backend lives on until it heals.
    proxy.blackhole('to-target');
    (client as unknown as { connection: { stream: net.Socket } }).connection.stream.destroy();
    await sleep(500);
    expect(await backend(db, pid)).toEqual({ state: 'idle' });
    proxy.pass();
    await waitUntil(async () => ((await backend(db, pid)) === undefined ? true : undefined), `backend ${pid} should end`, { timeoutMs: 5_000 });
  });
});

test('a one-way blackhole from the target lets PostgreSQL run what the client sends, and holds every answer and notification', async ({ db, network }) => {
  await db.query('create table public.t (id int primary key)');
  const proxy = await network.proxy();
  await withClients(async (connect) => {
    const client = await connect(proxy.url);
    const heard = await listen(client, 'oneway');

    proxy.blackhole('from-target');
    const insert = client.query('insert into public.t values (1)');
    const settled = settledFlag(insert);
    // The insert reached the server and committed; its answer didn't come back.
    await waitUntil(async () => ((await db.query('select 1 from public.t where id = 1')).length === 1 ? true : undefined), 'the insert, run by PostgreSQL', {
      timeoutMs: 5_000,
    });
    await db.query("notify oneway, 'held'");
    await sleep(700);
    expect(settled()).toBe(false);
    expect(heard).toEqual([]);

    proxy.pass();
    await within(insert, 5_000, 'the held answer');
    await waitUntil(() => (heard.includes('held') ? true : undefined), 'the held notification', { timeoutMs: 5_000 });
  });
});

test('a mode set on open connections only leaves new ones to the proxy\'s mode', async ({ network }) => {
  const proxy = await network.proxy();
  await withClients(async (connect) => {
    const old = await connect(proxy.url);
    proxy.blackhole('from-target', { openOnly: true });
    expect(proxy.mode).toBe('pass');
    const held = old.query('select 1');
    const settled = settledFlag(held);
    const fresh = await connect(proxy.url, { connectionTimeoutMillis: 5_000 });
    expect((await within(fresh.query<{ two: number }>('select 2 as two'), 5_000, 'the new connection')).rows).toEqual([{ two: 2 }]);
    expect(settled()).toBe(false);
    proxy.pass();
    await within(held, 5_000, 'the query held on the old connection');
  });
});

test('a proxy started with notification faults drops, duplicates and reorders notifications, and nothing else', async ({ db, network }) => {
  // Only the channel `shaped`: a marker on another one shows when everything before it has arrived.
  const channels = /^shaped$/;
  const proxy = await network.proxy({ notifications: { drop: 1, seed: 7, channels } });
  const faults = (f: NotificationFaults) => proxy.setNotificationFaults({ ...f, channels });
  await withClients(async (connect) => {
    const client = await connect(proxy.url);
    const heard = await listen(client, 'shaped');
    const marks = await listen(client, 'marker');
    const notify = (payload: string) => db.query(`select pg_notify('shaped', $1)`, [payload]);
    let mark = 0;
    const settle = async () => {
      mark += 1;
      await db.query(`select pg_notify('marker', $1)`, [String(mark)]);
      await waitUntil(() => (marks.includes(String(mark)) ? true : undefined), `marker ${mark}`, { timeoutMs: 5_000 });
    };

    await notify('dropped');
    await settle();
    expect(heard).toEqual([]);

    faults({ duplicate: 1 });
    await notify('twice');
    await settle();
    expect(heard).toEqual(['twice', 'twice']);

    // Held back, then overtaken by the next one, which passes.
    faults({ reorder: 1, holdMs: 10_000 });
    await notify('first');
    // The proxy reads it a moment after the commit: the odds change only once it has.
    await waitUntil(() => (proxy.notificationStats.reordered === 1 ? true : undefined), 'the first notification, held', { timeoutMs: 5_000 });
    faults({});
    await notify('second');
    await settle();
    expect(heard.slice(2)).toEqual(['second', 'first']);

    // Held with nothing after it: it arrives once its hold runs out.
    faults({ reorder: 1, holdMs: 200 });
    await notify('late');
    await waitUntil(() => (heard.includes('late') ? true : undefined), 'the held notification, after its hold', { timeoutMs: 5_000 });

    // Queries and their answers are untouched throughout.
    expect((await client.query<{ n: number }>('select 7 as n')).rows).toEqual([{ n: 7 }]);
    // The three markers passed, counted apart from the shaped channel's five.
    expect(proxy.notificationStats).toEqual({ seen: 5, passed: 3, dropped: 1, duplicated: 1, reordered: 2, unshaped: 0 });
  });
});

test('each proxy has its own mode', async ({ network }) => {
  const a = await network.proxy({ name: 'a' });
  const b = await network.proxy({ name: 'b' });
  await withClients(async (connect) => {
    const viaA = await connect(a.url);
    const viaB = await connect(b.url);
    a.blackhole();
    const held = viaA.query('select 1');
    const settled = settledFlag(held);
    const { rows } = await within(viaB.query<{ two: number }>('select 2 as two'), 2_000, 'the query through b');
    expect(rows).toEqual([{ two: 2 }]);
    expect(settled()).toBe(false);
    expect([a.mode, b.mode]).toEqual(['blackhole', 'pass']);
    a.pass();
    await within(held, 5_000, 'the query held by a');
  });
});

test('a worker process sees silence through a blackhole and errors through a reset', async ({ network, procs }) => {
  const proxy = await network.proxy();
  const worker = await procs.node('worker', PG_TICKER, ['--interval', '50'], {
    env: { DATABASE_URL: proxy.url },
    ready: /^connected \d+$/,
  });
  await worker.waitForLine(/^tick 3 /);

  proxy.blackhole();
  await sleep(200);
  const quiet = worker.cursor;
  await sleep(800);
  expect(worker.cursor).toBe(quiet); // no tick, and no error either
  expect(worker.running).toBe(true);
  proxy.pass();
  await worker.waitForLine(/^tick /, { after: quiet });

  const beforeReset = worker.cursor;
  proxy.reset();
  await worker.waitForLine(/^error: /, { after: beforeReset });
  proxy.pass();
  const reconnected = await worker.waitForLine(/^connected \d+$/, { after: beforeReset });
  await worker.waitForLine(/^tick /, { after: reconnected.seq });
});
