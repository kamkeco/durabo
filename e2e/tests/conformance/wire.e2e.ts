// The recording proxy (harness/wire.ts) against PostgreSQL traffic an SDK may legitimately send,
// beyond what the SQL reference runner does. Each case is a review finding's reproduction.

import { spawnSync } from 'node:child_process';
import type { EventEmitter } from 'node:events';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

import pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import { RecordingProxy } from './harness/wire.ts';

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

test('conformance wire: a cancel request passes through the recording proxy without stalling it (review F5)', async ({ db }) => {
  const u = new URL(db.url);
  const probe = spawnSync(process.execPath, ['--experimental-transform-types', '--no-warnings', join(HERE, 'harness', 'cancel-probe.ts'), u.hostname, u.port || '5432'],
    { timeout: 15_000, encoding: 'utf8' });
  expect({ status: probe.status, signal: probe.signal, stderr: probe.stderr.slice(0, 500) }).toEqual({ status: 0, signal: null, stderr: '' });
});
