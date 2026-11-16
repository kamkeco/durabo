// The settings the SDK's sessions need are in effect, whatever the route (core contract, section 6,
// items 2 and 21; S5): READ COMMITTED, a statement timeout above 0 and at most a third of the
// worker's lease, an idle-in-transaction timeout above 0 and within its bound. The SDK sends them
// as startup options, which a transaction pooler drops (PgBouncer with ignore_startup_parameters =
// options, the only way it accepts them); then the role or the database must carry them, and a
// worker or a producer client that finds them missing refuses to start, with the ALTER ROLE that
// fixes it. Here a proxy that drops the startup packet's `options`, as PgBouncer does, stands in
// for the pooler; the settings go on the test's database (ALTER DATABASE), which acts as a role's
// do, without touching the role every test shares.

import { createConnection, createServer, type Server, type Socket } from 'node:net';

import { expect, test } from '../../fixtures/index.ts';
import type { PythonScripts } from "../../fixtures/python.ts";

const SSL_REQUEST = 80877103;
const GSSENC_REQUEST = 80877104;

interface DroppingProxy {
  readonly url: string;
  /** Startup packets that had `options`, which the proxy took out. */
  readonly dropped: () => number;
  close(): Promise<void>;
}

/** A TCP proxy to `upstream`'s server that removes `options` from each startup packet. */
async function optionsDroppingProxy(upstream: string): Promise<DroppingProxy> {
  const target = new URL(upstream);
  const sockets = new Set<Socket>();
  let dropped = 0;
  const server: Server = createServer((client) => {
    sockets.add(client);
    client.on('close', () => sockets.delete(client));
    client.on('error', () => client.destroy());
    let buf = Buffer.alloc(0);
    const onData = (chunk: Buffer) => {
      buf = Buffer.concat([buf, chunk]);
      while (buf.length >= 8) {
        const length = buf.readInt32BE(0);
        if (buf.length < length) return;
        const code = buf.readInt32BE(4);
        if (code === SSL_REQUEST || code === GSSENC_REQUEST) {
          client.write('N'); // no encryption here, as a pooler without TLS answers
          buf = buf.subarray(length);
          continue;
        }
        // The startup packet: protocol, then name\0value\0 pairs and a final \0.
        const fields = buf.subarray(8, length - 1).toString('utf8').split('\0');
        const kept: string[] = [];
        for (let i = 0; i + 1 < fields.length; i += 2) {
          if (fields[i] === 'options') dropped++;
          else kept.push(fields[i]!, fields[i + 1]!);
        }
        const body = Buffer.from(`${kept.join('\0')}\0\0`, 'utf8');
        const packet = Buffer.alloc(8 + body.length);
        packet.writeInt32BE(packet.length, 0);
        packet.writeInt32BE(code, 4);
        body.copy(packet, 8);
        client.off('data', onData);
        const upstreamSocket = createConnection({ host: target.hostname, port: Number(target.port || 5432) });
        sockets.add(upstreamSocket);
        upstreamSocket.on('close', () => {
          sockets.delete(upstreamSocket);
          client.destroy();
        });
        upstreamSocket.on('error', () => upstreamSocket.destroy());
        client.on('close', () => upstreamSocket.destroy());
        upstreamSocket.write(packet);
        if (buf.length > length) upstreamSocket.write(buf.subarray(length));
        client.pipe(upstreamSocket);
        upstreamSocket.pipe(client);
        return;
      }
    };
    client.on('data', onData);
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const address = server.address();
  if (address === null || typeof address === 'string') throw new Error('the proxy has no port');
  const url = new URL(upstream);
  url.hostname = '127.0.0.1';
  url.port = String(address.port);
  url.searchParams.set('sslmode', 'disable');
  url.searchParams.set('gssencmode', 'disable');
  return {
    url: url.toString(),
    dropped: () => dropped,
    close: async () => {
      for (const s of sockets) s.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

/** A producer client's first call through `url`: its pool opens, and the check runs (session_settings.py). */
async function producerThrough(python: PythonScripts, url: string) {
  const env = { RIPRESA_DSN: url };
  const producer = await python.run('session_settings.py', [], { env, timeoutMs: 60_000 });
  const lines = producer.stdout.trim().split('\n');
  const answer = JSON.parse(lines[lines.length - 1] ?? '{}') as { ok?: boolean; error?: string; message?: string; found?: Record<string, unknown> };
  return { env, producer: answer };
}

test('options dropped on the way and nothing on the role or the database: the worker and the producer client refuse to start, naming the three settings and the ALTER ROLE that fixes them', { timeout: 120_000 }, async ({ db, python }) => {
  const proxy = await optionsDroppingProxy(db.directUrl);
  try {
    // A database default the SDK's own option would override, had it arrived.
    await db.query(`alter database "${db.name}" set default_transaction_isolation = 'repeatable read'`);
    const { env, producer } = await producerThrough(python, proxy.url);
    expect(producer.error, JSON.stringify(producer)).toBe('SessionSettingsError');
    expect(producer.found).toMatchObject({ isolation: 'repeatable read', statement_timeout_ms: 0, idle_in_transaction_ms: 0 });
    expect(producer.message).toContain("default_transaction_isolation is 'repeatable read', not 'read committed'");
    expect(producer.message).toContain('statement_timeout is 0 ms, not 1 to 30000 ms');
    expect(producer.message).toContain('idle_in_transaction_session_timeout is 0 ms, not 1 to 120000 ms');
    expect(producer.message).toMatch(/ALTER ROLE "[^"]+" SET statement_timeout = '30000ms'/);

    const worker = await python.spawn('worker.py', ['--lease', '3', '--no-wake-ups'], { name: 'worker', env });
    const exit = await worker.waitForExit({ timeoutMs: 60_000 });
    const err = worker.output('err');
    expect(exit.code, err).not.toBe(0);
    expect(err).toContain('SessionSettingsError');
    expect(err).toContain('statement_timeout is 0 ms, not 1 to 1000 ms');
    expect(err).toContain('idle_in_transaction_session_timeout is 0 ms, not 1 to 10000 ms');
    // The values for this worker's lease: 0.8 of a third of it, and four times that or 10 s.
    expect(err).toContain("SET statement_timeout = '800ms'");
    expect(err).toContain("SET idle_in_transaction_session_timeout = '10000ms'");
    expect(err).not.toMatch(/ripresa\.worker: worker \S+ started/);
    expect(proxy.dropped()).toBeGreaterThanOrEqual(2);
  } finally {
    await proxy.close();
  }
});

test('options dropped, and the database carrying the settings instead: the worker starts and the producer client enqueues, on the same route', { timeout: 120_000 }, async ({ db, python }) => {
  const proxy = await optionsDroppingProxy(db.directUrl);
  try {
    await db.query(`alter database "${db.name}" set default_transaction_isolation = 'read committed'`);
    await db.query(`alter database "${db.name}" set statement_timeout = '800ms'`);
    await db.query(`alter database "${db.name}" set idle_in_transaction_session_timeout = '10s'`);
    const { env, producer } = await producerThrough(python, proxy.url);
    expect(producer, JSON.stringify(producer)).toEqual({ ok: true });
    const worker = await python.worker(['--lease', '3', '--no-wake-ups'], { env });
    expect(worker.output('err')).not.toContain('SessionSettingsError');
    expect(proxy.dropped()).toBeGreaterThanOrEqual(2);
  } finally {
    await proxy.close();
  }
});

test('a statement_timeout above a third of the lease is refused, and so is an idle-in-transaction timeout above its bound', { timeout: 120_000 }, async ({ db, python }) => {
  const proxy = await optionsDroppingProxy(db.directUrl);
  try {
    await db.query(`alter database "${db.name}" set statement_timeout = '2s'`);
    await db.query(`alter database "${db.name}" set idle_in_transaction_session_timeout = '1min'`);
    const env = { RIPRESA_DSN: proxy.url };
    const worker = await python.spawn('worker.py', ['--lease', '3', '--no-wake-ups'], { name: 'worker', env });
    const exit = await worker.waitForExit({ timeoutMs: 60_000 });
    const err = worker.output('err');
    expect(exit.code, err).not.toBe(0);
    expect(err).toContain('statement_timeout is 2000 ms, not 1 to 1000 ms');
    expect(err).toContain('idle_in_transaction_session_timeout is 60000 ms, not 1 to 10000 ms');
    expect(err).not.toContain('default_transaction_isolation is');
    // The same settings suit a producer client, whose bounds are 30 s and 120 s.
    const { producer } = await producerThrough(python, proxy.url);
    expect(producer, JSON.stringify(producer)).toEqual({ ok: true });
  } finally {
    await proxy.close();
  }
});
