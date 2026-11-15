// The recording proxy (harness/wire.ts) against PostgreSQL traffic an SDK may legitimately send,
// beyond what the SQL reference runner does. Each case is a review finding's reproduction.

import { spawnSync } from 'node:child_process';
import type { EventEmitter } from 'node:events';
import net from 'node:net';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

import pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import { loadSignatures } from './harness/calls.ts';
import { canonical, type JsonObject } from './harness/json.ts';
import { buildTraces } from './harness/trace.ts';
import { RecordingProxy, type WireCall } from './harness/wire.ts';

const HERE = dirname(fileURLToPath(import.meta.url));

/** The raw protocol connection under a pg.Client, with the client's own message handlers removed. */
interface RawConnection extends EventEmitter {
  parse(m: { text: string; types?: number[] }): void;
  bind(m: { values: unknown[] }): void;
  describe(m: { type: string }): void;
  execute(m: object): void;
  flush(): void;
  sync(): void;
}

/** A TCP relay to PostgreSQL that holds what it is sent for `delay` ms, keeping the order: a slow link. */
async function slowLink(target: { host: string; port: number }): Promise<{ port: number; delay: number; close: () => Promise<void> }> {
  const sockets = new Set<net.Socket>();
  const server = net.createServer((client) => {
    const upstream = net.connect(target);
    sockets.add(client).add(upstream);
    const queue: Array<{ at: number; chunk: Buffer }> = [];
    let timer: NodeJS.Timeout | undefined;
    const drain = (): void => {
      timer = undefined;
      while (queue.length > 0 && queue[0]!.at <= Date.now()) upstream.write(queue.shift()!.chunk);
      if (queue.length > 0) timer = setTimeout(drain, queue[0]!.at - Date.now());
    };
    client.on('data', (chunk: Buffer) => {
      queue.push({ at: Math.max(Date.now() + link.delay, queue.at(-1)?.at ?? 0), chunk });
      if (timer === undefined) drain();
    });
    upstream.on('data', (chunk: Buffer) => client.write(chunk));
    for (const s of [client, upstream]) for (const e of ['error', 'close']) s.on(e, () => (client.destroy(), upstream.destroy()));
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const link = {
    port: (server.address() as net.AddressInfo).port,
    delay: 0,
    close: async (): Promise<void> => {
      for (const s of sockets) s.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
  return link;
}

// The direct mode's clock steps (one SET per session when the clock moves) go to the server itself,
// pooler or not: they read each session's backend, and the pooled mode is the last test's.
test('conformance wire: a clock step returns once every idle connection confirmed the time, and busy ones take it when they are idle (review F3)', async ({ db }) => {
  const u = new URL(db.directUrl);
  // The proxy reaches the server over a link that can be slowed, so a confirmation takes time.
  const link = await slowLink({ host: u.hostname, port: Number(u.port || 5432) });
  const recording = new RecordingProxy({ host: '127.0.0.1', port: link.port });
  await recording.start();
  const routed = (app: string): string => {
    const url = new URL(recording.route(db.directUrl));
    url.searchParams.set('application_name', app);
    return url.toString();
  };
  const direct = new pg.Client({ connectionString: db.directUrl });
  const idle = new pg.Client({ connectionString: routed('wire-idle') });
  const parsed = new pg.Client({ connectionString: routed('wire-parsed') });
  const bound = new pg.Client({ connectionString: routed('wire-bound') });
  const pool = new pg.Pool({ connectionString: routed('wire-pooled'), max: 1 });
  pool.on('error', () => {});
  for (const c of [direct, idle, parsed, bound]) {
    c.on('error', () => {}); // the proxy closing at the end
    await c.connect();
  }
  const last = async (app: string): Promise<unknown> =>
    (await direct.query('select query, state from pg_stat_activity where application_name = $1', [app])).rows[0];
  const fake = async (c: pg.PoolClient): Promise<unknown> => (await c.query("select current_setting('ripresa.fake_now', true) as v")).rows[0].v;
  const at = (s: number): string => `2030-01-01T00:00:0${s}.000Z`;
  let pooled: pg.PoolClient | undefined;
  try {
    await recording.setClock(at(1));
    pooled = await pool.connect();
    await pooled.query('begin'); // a pooled connection inside a transaction
    expect(await fake(pooled)).toBe(at(1));
    // Two cycles left open behind a Flush: the unnamed statement parsed; a portal bound.
    const cons = [parsed, bound].map((c) => (c as unknown as { connection: RawConnection }).connection);
    const rows: unknown[] = [];
    const errors: string[] = [];
    const answered: Array<Promise<unknown>> = [];
    for (const [k, con] of cons.entries()) {
      for (const event of ['parseComplete', 'bindComplete', 'rowDescription', 'dataRow', 'commandComplete', 'readyForQuery', 'errorMessage', 'noData']) {
        con.removeAllListeners(event);
      }
      con.on('dataRow', (m: { fields: unknown[] }) => rows.push(m.fields));
      con.on('errorMessage', (e: { code?: string; message?: string }) => errors.push(`${e.code}: ${e.message}`));
      con.parse({ text: 'select $1::int as n', types: [] });
      if (k === 1) con.bind({ values: ['8'] });
      con.flush();
      await new Promise((resolve) => con.once(k === 0 ? 'parseComplete' : 'bindComplete', resolve));
      answered.push(new Promise((resolve) => con.once('readyForQuery', resolve)));
    }
    link.delay = 300;
    await recording.setClock(at(2));
    // The idle connection confirmed the new time before the clock step returned, slow link or not.
    expect(await last('wire-idle')).toEqual({ query: `set ripresa.fake_now = '${at(2)}'`, state: 'idle' });
    link.delay = 0;
    // The transaction keeps its time until it ends, then takes the new one before its next statement.
    expect(await fake(pooled)).toBe(at(1));
    await pooled.query('commit');
    expect(await fake(pooled)).toBe(at(2));
    pooled.release();
    pooled = undefined;
    // The open cycles finish untouched: nothing was injected into them.
    cons[0]!.bind({ values: ['7'] });
    for (const con of cons) {
      con.describe({ type: 'P' });
      con.execute({});
      con.sync();
    }
    await Promise.all(answered);
    expect({ errors, rows: rows.sort() }).toEqual({ errors: [], rows: [['7'], ['8']] });
    // Idle now, so the clock step waits for them too.
    await recording.setClock(at(2));
    for (const app of ['wire-parsed', 'wire-bound']) expect(await last(app)).toEqual({ query: `set ripresa.fake_now = '${at(2)}'`, state: 'idle' });
  } finally {
    await recording.close();
    await link.close();
    pooled?.release(true);
    for (const c of [idle, parsed, bound, direct]) await c.end().catch(() => {});
    await pool.end().catch(() => {});
  }
});

test('conformance wire: a clock step waits for a statement the server is still running, so nothing on the old time sees what comes next', async ({ db }) => {
  // The 3× reference run lost fencing/stale-renewal once: a claim sent just before a clock step ran
  // on the old time after the step's tick had promoted the task, so its lease was already expired on
  // the new time. A statement in flight now finishes, and its connection takes the new time, before
  // the step returns.
  const recording = new RecordingProxy({ host: new URL(db.directUrl).hostname, port: Number(new URL(db.directUrl).port || 5432) });
  await recording.start();
  const url = new URL(recording.route(db.directUrl));
  url.searchParams.set('application_name', 'wire-in-flight');
  const client = new pg.Client({ connectionString: url.toString() });
  const direct = new pg.Client({ connectionString: db.directUrl });
  client.on('error', () => {});
  await client.connect();
  await direct.connect();
  const at = (s: number): string => `2030-01-01T00:00:0${s}.000Z`;
  const backend = async (): Promise<unknown> =>
    (await direct.query("select query, state from pg_stat_activity where application_name = 'wire-in-flight'")).rows[0];
  try {
    await recording.setClock(at(1));
    const slow = client.query('select pg_sleep(0.5)');
    // A step that returns too early fails the check below, and the client then closes with the
    // statement still running: that rejection mustn't hide the check's message.
    slow.catch(() => {});
    while (((await backend()) as { state?: string } | undefined)?.state !== 'active') await new Promise((r) => setTimeout(r, 5));
    await recording.setClock(at(2));
    expect(await backend()).toEqual({ query: `set ripresa.fake_now = '${at(2)}'`, state: 'idle' });
    await slow;
  } finally {
    await client.end().catch(() => {});
    await direct.end().catch(() => {});
    await recording.close();
  }
});

test("conformance wire: a statement still running past the clock step's wait fails the step, naming the statement (review 3 N3)", async ({ db }) => {
  // The wait for a statement in flight has a bound (3 s; 300 ms here): one that outlasts it runs on
  // the old time, and the scenario must not go on as if the step had completed.
  const recording = new RecordingProxy({ host: new URL(db.directUrl).hostname, port: Number(new URL(db.directUrl).port || 5432) });
  await recording.start();
  const url = new URL(recording.route(db.directUrl));
  url.searchParams.set('application_name', 'wire-outlasts');
  const client = new pg.Client({ connectionString: url.toString() });
  const direct = new pg.Client({ connectionString: db.directUrl });
  client.on('error', () => {});
  await client.connect();
  await direct.connect();
  try {
    await recording.setClock('2030-01-01T00:00:01.000Z');
    const slow = client.query("select pg_sleep(1.5), current_setting('ripresa.fake_now') as at");
    slow.catch(() => {});
    const active = async (): Promise<boolean> =>
      (await direct.query("select 1 from pg_stat_activity where application_name = 'wire-outlasts' and state = 'active'")).rows.length > 0;
    while (!(await active())) await new Promise((r) => setTimeout(r, 5));
    const outcome = await recording.setClock('2030-01-01T00:00:02.000Z', 10_000, 300).then(
      () => 'the step returned',
      (error: Error) => error.message,
    );
    expect(outcome).toMatch(/^a statement was still running 300 ms into the clock step, on the old time: connection \d+: select pg_sleep\(1\.5\), current_setting/);
    // It did run on the old time.
    expect((await slow).rows[0]?.at).toBe('2030-01-01T00:00:01.000Z');
  } finally {
    await client.end().catch(() => {});
    await direct.end().catch(() => {});
    await recording.close();
  }
});

/** A proxy, a client through it with its raw protocol connection, and a direct client for checks. */
async function through(url: string): Promise<{ recording: RecordingProxy; client: pg.Client; direct: pg.Client; con: RawConnection; close: () => Promise<void> }> {
  const u = new URL(url);
  const recording = new RecordingProxy({ host: u.hostname, port: Number(u.port || 5432) });
  await recording.start();
  const client = new pg.Client({ connectionString: recording.route(url) });
  client.on('error', () => {}); // a refused COPY TO closes the connection
  await client.connect();
  const direct = new pg.Client({ connectionString: url });
  await direct.connect();
  const con = (client as unknown as { connection: RawConnection }).connection;
  return {
    recording, client, direct, con,
    close: async () => {
      await client.end().catch(() => {});
      await direct.end().catch(() => {});
      await recording.close();
    },
  };
}

/**
 * Sends raw protocol messages and waits for the ReadyForQuery of every Sync sent. The client's own
 * handlers are removed, so the pg.Client can't run queries afterwards.
 */
async function raw(con: RawConnection, send: () => void): Promise<string[]> {
  for (const event of ['parseComplete', 'bindComplete', 'rowDescription', 'dataRow', 'commandComplete', 'readyForQuery', 'errorMessage', 'noData', 'portalSuspended', 'parameterDescription']) {
    con.removeAllListeners(event);
  }
  const errors: string[] = [];
  con.on('errorMessage', (e: { code?: string }) => errors.push(String(e.code)));
  let readies = 0;
  let wake = (): void => {};
  con.on('readyForQuery', () => {
    readies += 1;
    wake();
  });
  let syncs = 0;
  const sync = con.sync;
  con.sync = () => {
    syncs += 1;
    sync.call(con);
  };
  try {
    send();
  } finally {
    con.sync = sync;
  }
  await new Promise<void>((resolve) => {
    wake = () => {
      if (readies >= syncs) resolve();
    };
    wake();
  });
  return errors;
}

const shape = (c: WireCall): object => ({
  sql: c.sql, done: c.done, ...(c.error ? { error: c.error.code } : {}), ...(c.discarded ? { discarded: true } : {}),
  ...(c.rolledBack ? { rolledBack: true } : {}), rows: c.results.flatMap((r) => r.rows),
});

test('conformance wire: each statement of a multi-statement Query is its own call, with its own answer (review F4)', async ({ db }) => {
  const { recording, client, direct, close } = await through(db.url);
  try {
    await direct.query("select * from ripresa_v1.put_queue('wire', '{}'::jsonb)");
    const results = await client.query(`select task_id from ripresa_v1.enqueue('wire', 'a', '1', '{}');
      select task_id from ripresa_v1.enqueue('wire', 'b', '2', '{}')`) as unknown as pg.QueryResult[];
    const aliases = new Map(results.map((r, k) => [String(r.rows[0].task_id), `t${k + 1}`]));
    const traces = buildTraces(recording.calls, { signatures: await loadSignatures(direct), aliases, knownErrors: new Set() });
    expect([1, 2].map((k) => canonical(traces.get(`t${k}`)?.producer.map((e) => (e as JsonObject).args ?? null) ?? []))).toEqual([
      '[{"options":{},"payload":1,"queue":"wire","task":"a"}]', '[{"options":{},"payload":2,"queue":"wire","task":"b"}]',
    ]);
    // A failing statement: the ones before it in the implicit transaction are undone, the ones after never run.
    await client.query('select 1 as a; select 1/0; select 3').catch(() => {});
    await client.query('begin; select 4 as b; rollback').catch(() => {});
    expect(recording.calls.slice(2).map(shape)).toEqual([
      { sql: 'select 1 as a', done: true, rolledBack: true, rows: [['1']] },
      { sql: 'select 1/0', done: true, error: '22012', rows: [] },
      { sql: 'select 3', done: false, discarded: true, rows: [] },
      { sql: 'begin', done: true, rows: [] },
      { sql: 'select 4 as b', done: true, rolledBack: true, rows: [['4']] },
      { sql: 'rollback', done: true, rows: [] },
    ]);
  } finally {
    await close();
  }
});

test('conformance wire: an error discards the rest of its pipeline, and rolls back what ran before it up to the Sync (review F4)', async ({ db }) => {
  const { recording, con, close } = await through(db.url);
  const second = new pg.Client({ connectionString: recording.route(db.url) });
  try {
    const pipeline = (texts: string[], values: unknown[] = []): void => {
      for (const text of texts) {
        con.parse({ text, types: [] });
        con.bind({ values });
        con.execute({});
      }
      con.sync();
    };
    const errors = await raw(con, () => {
      pipeline(['select 11 as n', 'select 1/0', 'select 77']); // an Execute fails
      pipeline(['select 12 as n']);
      pipeline(['selec 13', 'select 14 as n']); // a Parse fails
      pipeline(['select $1::int as n'], ['x']); // a Bind fails
    });
    expect(errors).toEqual(['22012', '42601', '22P02']);
    expect(recording.calls.map(shape)).toEqual([
      { sql: 'select 11 as n', done: true, rolledBack: true, rows: [['11']] },
      { sql: 'select 1/0', done: true, error: '22012', rows: [] },
      { sql: 'select 77', done: false, discarded: true, rows: [] },
      { sql: 'select 12 as n', done: true, rows: [['12']] },
      { sql: 'selec 13', done: true, error: '42601', rows: [] },
      { sql: 'select 14 as n', done: false, discarded: true, rows: [] },
      { sql: 'select $1::int as n', done: true, error: '22P02', rows: [] },
    ]);
    // Explicit blocks and savepoints, on the simple protocol and another connection.
    await second.connect();
    for (const sql of ['begin', 'select 21 as n', 'savepoint "Sp"', 'select 22 as n', 'rollback to savepoint "Sp"', 'select 23 as n', 'commit']) await second.query(sql);
    expect(recording.calls.filter((c) => /^select 2/.test(c.sql)).map(shape)).toEqual([
      { sql: 'select 21 as n', done: true, rows: [['21']] },
      { sql: 'select 22 as n', done: true, rolledBack: true, rows: [['22']] },
      { sql: 'select 23 as n', done: true, rows: [['23']] },
    ]);
  } finally {
    await second.end().catch(() => {});
    await close();
  }
});

test('conformance wire: Executes that continue a portal are one call with one result (review F4)', async ({ db }) => {
  const { recording, con, close } = await through(db.url);
  try {
    await raw(con, () => {
      con.parse({ text: 'select generate_series(1, 3) as n', types: [] });
      con.bind({ values: [] });
      con.describe({ type: 'P' });
      con.execute({ rows: 1 });
      con.execute({ rows: 0 });
      con.sync();
    });
    expect(recording.calls.map((c) => ({ ...shape(c), columns: c.results.map((r) => r.columns) }))).toEqual([
      { sql: 'select generate_series(1, 3) as n', done: true, rows: [['1'], ['2'], ['3']], columns: [['n']] },
    ]);
  } finally {
    await close();
  }
});

test('conformance wire: binary parameters and results are recorded as PostgreSQL would write them in text (review F4)', async ({ db }) => {
  const { recording, con, close } = await through(db.url);
  try {
    const columns = `$1::int4 as p, 42::int as i, -9007199254740993::int8 as l, 1.5::float8 as f, 1e-7::float8 as e, 1e16::float8 as g,
      0.1::float4 as r, -12.340::numeric as x, 0.00012::numeric as y, true as b, '{"a":1}'::jsonb as j, '{1,NULL,3}'::int[] as arr,
      '{"x y",z}'::text[] as txt, '2030-01-01 02:00:00.123456+02'::timestamptz as t, '2030-01-31'::date as d,
      'f47ac10b-58cc-4372-a567-0e02b2c3d479'::uuid as u, '\\x00ff'::bytea as by, 'hé'::text as s, null::int as z`;
    const int4 = Buffer.alloc(4);
    int4.writeInt32BE(-7);
    await raw(con, () => {
      con.parse({ text: `select ${columns}`, types: [23] });
      con.bind({ values: [int4], binary: true } as never);
      con.describe({ type: 'P' });
      con.execute({});
      con.sync();
    });
    expect(recording.calls[0]!.params).toEqual(['-7']);
    expect(recording.calls[0]!.results[0]!.rows).toEqual([[
      '-7', '42', '-9007199254740993', '1.5', '1e-07', '1e+16', '0.1', '-12.340', '0.00012', 't', '{"a": 1}', '{1,NULL,3}', '{"x y",z}',
      '2030-01-01T00:00:00.123456Z', '2030-01-31', 'f47ac10b-58cc-4372-a567-0e02b2c3d479', '\\x00ff', 'hé', null,
    ]]);
    expect(recording.unsupported).toEqual([]);
    // A binary parameter whose type the client never named nor had described can't be decoded: refused.
    await raw(con, () => {
      con.parse({ text: 'select $1::int4 as p', types: [] });
      con.bind({ values: [int4] } as never);
      con.execute({});
      con.sync();
    });
    expect(recording.unsupported).toEqual([expect.stringMatching(/binary parameter of type \(unnamed\)/)]);
  } finally {
    await close();
  }
});

test('conformance wire: COPY is refused, with a documented error, never recorded as a call without rows (review F4)', async ({ db }) => {
  const { recording, client, direct, close } = await through(db.url);
  try {
    await direct.query('create table wire_copy (a int)');
    const into = await client.query('copy wire_copy from stdin').then(() => 'ok', (e: { code?: string; message?: string }) => `${e.code}: ${e.message}`);
    expect(into).toMatch(/^57014: .*refused by the conformance recording proxy/);
    expect((await direct.query('select count(*)::int as n from wire_copy')).rows[0].n).toBe(0);
    const out = await client.query("copy (select ripresa_v1.protocol_range()) to stdout").then(() => 'ok', () => 'failed');
    expect(out).toBe('failed');
    expect(recording.unsupported).toEqual([expect.stringMatching(/COPY, which the recording proxy refuses/), expect.stringMatching(/COPY, which the recording proxy refuses/)]);
    expect(recording.calls.filter((c) => c.sql.startsWith('copy')).map((c) => c.unsupported !== undefined)).toEqual([true, true]);
  } finally {
    await close();
  }
});

test('conformance wire: a cancel request passes through the recording proxy without stalling it (review F5)', async ({ db }) => {
  const u = new URL(db.url);
  const probe = spawnSync(process.execPath, ['--experimental-transform-types', '--no-warnings', join(HERE, 'harness', 'cancel-probe.ts'), u.hostname, u.port || '5432'],
    { timeout: 15_000, encoding: 'utf8' });
  expect({ status: probe.status, signal: probe.signal, stderr: probe.stderr.slice(0, 500) }).toEqual({ status: 0, signal: null, stderr: '' });
});

test('conformance wire: in pooled mode every cycle that starts outside a transaction carries the clock, so each server connection a transaction pooler hands out runs on it (S5)', async ({ db }) => {
  // Through RIPRESA_TEST_POOLER_URL's PgBouncer when it is set (CI's pgbouncer job), else directly,
  // where the pooled mode is just as right. Behind PgBouncer, a client whose transaction holds one
  // server connection sends the other client's statements to another: a SET sent once per client
  // connection (the direct mode) lands on one of them and misses the next.
  const u = new URL(db.url);
  const recording = new RecordingProxy({ host: u.hostname, port: Number(u.port || 5432) }, { pooled: true });
  await recording.start();
  const a = new pg.Client({ connectionString: recording.route(db.url) });
  const b = new pg.Client({ connectionString: recording.route(db.url) });
  for (const c of [a, b]) {
    c.on('error', () => {});
    await c.connect();
  }
  const at = (s: number): string => `2030-01-01T00:00:0${s}.000Z`;
  const simple = async (c: pg.Client): Promise<unknown> => (await c.query("select current_setting('ripresa.fake_now', true) as v")).rows[0].v;
  const extended = async (c: pg.Client): Promise<unknown> =>
    (await c.query({ text: "select current_setting('ripresa.fake_now', true) as v, $1::text as k", values: ['k'] })).rows[0].v;
  try {
    await recording.setClock(at(1));
    await a.query('begin'); // holds a server connection until it ends
    expect(await simple(a)).toBe(at(1));
    expect({ simple: await simple(b), extended: await extended(b) }).toEqual({ simple: at(1), extended: at(1) });
    await recording.setClock(at(2));
    // A transaction keeps its time until it ends; the next cycle takes the new one.
    expect(await extended(a)).toBe(at(1));
    await a.query('commit');
    expect({ simple: await simple(a), extended: await extended(a) }).toEqual({ simple: at(2), extended: at(2) });
    expect({ simple: await simple(b), extended: await extended(b) }).toEqual({ simple: at(2), extended: at(2) });
    // The SET takes no snapshot, so a BEGIN with its isolation level may follow it in one Query.
    await b.query('begin isolation level repeatable read');
    expect({ at: await simple(b), level: (await b.query('show transaction_isolation')).rows[0].transaction_isolation }).toEqual({ at: at(2), level: 'repeatable read' });
    await b.query('commit');
    // The record holds the clients' own statements and answers, never the carried SET.
    expect(recording.calls.filter((c) => /fake_now\s*=/i.test(c.sql))).toEqual([]);
    const reads = recording.calls.filter((c) => c.sql.startsWith("select current_setting('ripresa.fake_now', true) as v"));
    expect(reads.map((c) => c.results[0]?.rows[0]?.[0])).toEqual([at(1), at(1), at(1), at(1), at(2), at(2), at(2), at(2), at(2)]);
    expect(recording.clockError).toBeUndefined();
  } finally {
    for (const c of [a, b]) await c.end().catch(() => {});
    await recording.close();
  }
});
