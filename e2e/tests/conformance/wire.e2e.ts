// The recording proxy (harness/wire.ts) against PostgreSQL traffic an SDK may legitimately send,
// beyond what the SQL reference runner does. Each case is a review finding's reproduction.

import { spawnSync } from 'node:child_process';
import type { EventEmitter } from 'node:events';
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

test('conformance wire: the virtual clock waits until an open extended-protocol cycle ends (review F3)', async ({ db }) => {
  const u = new URL(db.url);
  const recording = new RecordingProxy({ host: u.hostname, port: Number(u.port || 5432) });
  await recording.start();
  const client = new pg.Client({ connectionString: recording.route(db.url) });
  await client.connect();
  try {
    const con = (client as unknown as { connection: RawConnection }).connection;
    for (const event of ['parseComplete', 'bindComplete', 'rowDescription', 'dataRow', 'commandComplete', 'readyForQuery', 'errorMessage', 'noData']) {
      con.removeAllListeners(event);
    }
    const next = (event: string): Promise<unknown> => new Promise((resolve) => con.once(event, resolve));
    const rows: unknown[] = [];
    const errors: string[] = [];
    con.on('dataRow', (m: { fields: unknown[] }) => rows.push(m.fields));
    con.on('errorMessage', (e: { code?: string; message?: string }) => errors.push(`${e.code}: ${e.message}`));
    // Parse the unnamed statement and flush, then move the clock while the cycle is open.
    con.parse({ text: 'select $1::int as n', types: [] });
    con.flush();
    await next('parseComplete');
    recording.setClock('2030-01-01T00:00:01.000Z');
    await new Promise((resolve) => setTimeout(resolve, 50));
    con.bind({ values: ['7'] });
    con.describe({ type: 'P' });
    con.execute({});
    con.sync();
    await next('readyForQuery');
    expect({ errors, rows }).toEqual({ errors: [], rows: [['7']] });
  } finally {
    await client.end().catch(() => {});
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
