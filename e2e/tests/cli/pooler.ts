// A transaction-pooling pooler for doctor's tests, standing in for PgBouncer in pool_mode =
// transaction (no PgBouncer on the test machine): each client transaction runs on a free server
// connection and goes back to the pool at the ReadyForQuery that ends it outside a transaction.
// Free connections are handed out in turn ('turn'), so a client's transactions move between
// them, or LIFO ('lifo'): the one released last, as PgBouncer does by default
// (server_round_robin = 0), so an idle client gets back the server connection it just used, and
// the next client that comes along gets it too. Either way, as behind PgBouncer, session settings
// don't belong to the client, and a notification for a LISTEN that ran on a server connection now
// idle in the pool is dropped.
//
// Server connections are opened and authenticated by node-postgres with the admin URL's
// credentials, then taken over at the wire level; clients connect without authentication.

import { createServer, type Server, type Socket } from 'node:net';

import pg from 'pg';

const AUTH_OK = Buffer.from([0x52, 0, 0, 0, 8, 0, 0, 0, 0]);

function message(type: string, body: Buffer): Buffer {
  const head = Buffer.alloc(5);
  head.write(type, 0, 'latin1');
  head.writeInt32BE(body.length + 4, 1);
  return Buffer.concat([head, body]);
}

/** Splits a stream of typed protocol messages (type byte, then a length that counts itself). */
class Framer {
  #buf = Buffer.alloc(0);

  push(chunk: Buffer): Buffer[] {
    this.#buf = Buffer.concat([this.#buf, chunk]);
    const out: Buffer[] = [];
    while (this.#buf.length >= 5) {
      const end = 1 + this.#buf.readInt32BE(1);
      if (this.#buf.length < end) break;
      out.push(this.#buf.subarray(0, end));
      this.#buf = this.#buf.subarray(end);
    }
    return out;
  }
}

interface ServerConn {
  readonly socket: Socket;
  readonly params: Buffer[];
  readonly client: pg.Client;
  bound: ((msg: Buffer) => void) | undefined;
  /** When it last went back to the pool, as a count of releases: LIFO takes the highest. */
  released: number;
}

/** How free server connections are handed out: in turn, or the one released last (PgBouncer's default). */
export type PoolerMode = 'turn' | 'lifo';

export interface TransactionPooler {
  /** A URL for `database` through the pooler. */
  url(database: string): string;
  readonly stats: { transactions: number; dropped: number };
  close(): Promise<void>;
}

export async function startTransactionPooler(adminUrl: string, size = 2, mode: PoolerMode = 'turn'): Promise<TransactionPooler> {
  const pools = new Map<string, Promise<ServerConn[]>>();
  const stats = { transactions: 0, dropped: 0 };
  const sockets = new Set<Socket>();
  const turn = new Map<string, number>();
  let releases = 0;

  async function open(database: string): Promise<ServerConn> {
    const url = new URL(adminUrl);
    url.pathname = `/${database}`;
    const client = new pg.Client({ connectionString: url.toString(), application_name: 'e2e-transaction-pooler' });
    client.on('error', () => {});
    const params: Buffer[] = [];
    const connection = (client as unknown as { connection: { stream: Socket; on(e: string, f: (m: { parameterName: string; parameterValue: string }) => void): void } }).connection;
    connection.on('parameterStatus', (m) => params.push(message('S', Buffer.from(`${m.parameterName}\0${m.parameterValue}\0`, 'utf8'))));
    await client.connect();
    const socket = connection.stream;
    socket.removeAllListeners('data');
    const conn: ServerConn = { socket, params, client, bound: undefined, released: 0 };
    const framer = new Framer();
    socket.on('data', (chunk: Buffer) => {
      for (const msg of framer.push(chunk)) {
        if (conn.bound) conn.bound(msg);
        else stats.dropped += 1; // a notification, say, for a client long gone
      }
    });
    return conn;
  }

  function pool(database: string): Promise<ServerConn[]> {
    let p = pools.get(database);
    if (p === undefined) {
      p = Promise.all(Array.from({ length: size }, () => open(database)));
      pools.set(database, p);
    }
    return p;
  }

  async function serve(client: Socket): Promise<void> {
    sockets.add(client);
    client.on('close', () => sockets.delete(client));
    client.on('error', () => {});
    let startup = Buffer.alloc(0);
    let database = '';
    // The untyped startup packets: SSL and GSS requests are refused, then the startup message.
    while (database === '') {
      const chunk: Buffer = await new Promise((resolve, reject) => {
        client.once('data', resolve);
        client.once('close', () => reject(new Error('closed during startup')));
      });
      startup = Buffer.concat([startup, chunk]);
      if (startup.length < 8 || startup.length < startup.readInt32BE(0)) continue;
      const code = startup.readInt32BE(4);
      if (code === 80877103 || code === 80877104) {
        client.write('N');
        startup = startup.subarray(8);
        continue;
      }
      if (code !== 196608) return void client.destroy();
      const fields = startup.subarray(8, startup.readInt32BE(0)).toString('utf8').split('\0');
      for (let i = 0; i + 1 < fields.length; i += 2) if (fields[i] === 'database') database = fields[i + 1] as string;
      if (database === '') return void client.destroy();
    }
    const conns = await pool(database);
    const key = Buffer.alloc(8);
    key.writeInt32BE(process.pid, 0);
    client.write(Buffer.concat([AUTH_OK, ...(conns[0]?.params ?? []), message('K', key), message('Z', Buffer.from('I'))]));
    let bound: ServerConn | undefined;
    const queue: Buffer[] = [];
    // The next free server connection: in turn, so a client's transactions move between them; or
    // LIFO, the one released last.
    const nextFree = (): ServerConn | undefined => {
      if (mode === 'lifo') {
        let last: ServerConn | undefined;
        for (const conn of conns) if (conn.bound === undefined && (last === undefined || conn.released > last.released)) last = conn;
        return last;
      }
      const start = turn.get(database) ?? 0;
      for (let k = 0; k < conns.length; k++) {
        const conn = conns[(start + k) % conns.length] as ServerConn;
        if (conn.bound === undefined) {
          turn.set(database, start + k + 1);
          return conn;
        }
      }
      return undefined;
    };
    const pump = (): void => {
      while (queue.length > 0) {
        if (bound === undefined) {
          const conn = nextFree();
          if (conn === undefined) return void setTimeout(pump, 5);
          bound = conn;
          stats.transactions += 1;
          conn.bound = (reply) => {
            client.write(reply);
            // ReadyForQuery outside a transaction: the server connection goes back to the pool.
            if (reply[0] === 0x5a && reply[5] === 0x49) {
              conn.bound = undefined;
              conn.released = ++releases;
              bound = undefined;
              if (queue.length > 0) setImmediate(pump);
            }
          };
        }
        bound.socket.write(queue.shift() as Buffer);
      }
    };
    const framer = new Framer();
    client.on('data', (chunk: Buffer) => {
      for (const msg of framer.push(chunk)) {
        if (msg[0] === 0x58) return void client.end(); // Terminate: the server connection stays pooled
        queue.push(msg);
      }
      pump();
    });
  }

  const server: Server = createServer((socket) => {
    serve(socket).catch(() => socket.destroy());
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = (server.address() as { port: number }).port;
  return {
    stats,
    url(database: string): string {
      const url = new URL(adminUrl);
      url.host = `127.0.0.1:${port}`;
      url.pathname = `/${database}`;
      return url.toString();
    },
    async close(): Promise<void> {
      for (const s of sockets) s.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
      for (const p of pools.values()) for (const conn of await p.catch(() => [])) conn.socket.destroy();
    },
  };
}
