// The recording proxy: sits between a runner and PostgreSQL, decodes the frontend protocol
// (Query, Parse, Bind, Execute, Sync) and the backend replies (RowDescription, DataRow,
// CommandComplete, ErrorResponse, ReadyForQuery), and records every statement a runner executed
// with its parameters and its answer. Golden traces are built from this record, never from what a
// runner says it did.
//
// It also keeps every runner connection on the suite's virtual clock: when the clock moves, it
// sends `set ripresa.fake_now = '<instant>'` on each connection the next time that connection is
// idle (no transaction, nothing in flight), before forwarding the client's next message, and
// swallows the replies. An SDK can't tell, so any SDK runs on virtual time unchanged.

import net from 'node:net';

export interface WireResult {
  columns: string[];
  rows: Array<Array<string | null>>;
}

export interface WireCall {
  /** Order among every statement this proxy saw, across connections. */
  n: number;
  conn: number;
  /** application_name from the connection's startup packet, when it set one. */
  app: string;
  sql: string;
  params: Array<string | null>;
  results: WireResult[];
  error?: { code: string; message: string };
  /** Whether the server answered (CommandComplete or ErrorResponse). Unanswered calls are dropped. */
  done: boolean;
  /** The transaction status after the call's ReadyForQuery: I, T or E. */
  txStatus?: string;
  /** When it was sent and when its ReadyForQuery arrived, on one clock shared by every connection. */
  sent?: number;
  answered?: number;
  /** The lose_reply fault withheld its answer from the client. */
  replyLost?: boolean;
}

type Expect =
  | { kind: 'parse' | 'bind' | 'close' | 'sync' }
  | { kind: 'describe'; target: string; name: string }
  | { kind: 'execute'; portal: string; call: WireCall }
  | { kind: 'query'; call: WireCall };

const SSL_REQUEST = 80877103;
const GSSENC_REQUEST = 80877104;
/** A CancelRequest: 16 bytes of binary process id and key, on a connection of its own (review F5). */
const CANCEL_REQUEST = 80877102;
const PG_EPOCH_MS = Date.UTC(2000, 0, 1);

/** A NUL-terminated string at `at`, and where the next field starts. Always moves forward. */
function cstring(buf: Buffer, at: number): [string, number] {
  const end = buf.indexOf(0, at);
  if (end < 0) return [buf.toString('utf8', at), Math.max(buf.length, at + 1)];
  return [buf.toString('utf8', at, end), end + 1];
}

/** Decodes a binary-format parameter by type OID; unknown types come back as \x hex. */
function decodeBinary(oid: number, value: Buffer): string {
  switch (oid) {
    case 16: return value[0] === 1 ? 'true' : 'false';
    case 21: return String(value.readInt16BE(0));
    case 23: return String(value.readInt32BE(0));
    case 20: return value.readBigInt64BE(0).toString();
    case 701: return String(value.readDoubleBE(0));
    case 2950: {
      const h = value.toString('hex');
      return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`;
    }
    case 3802: return value.toString('utf8', 1); // jsonb: a version byte, then text
    case 25: case 114: case 705: case 1043: return value.toString('utf8');
    case 1184: case 1114: {
      // Exact to the microsecond, in ripresa.iso()'s form (review F9).
      const micros = value.readBigInt64BE(0);
      const seconds = micros >= 0n ? micros / 1_000_000n : (micros - 999_999n) / 1_000_000n;
      const fraction = String(micros - seconds * 1_000_000n).padStart(6, '0');
      return `${new Date(PG_EPOCH_MS + Number(seconds) * 1000).toISOString().slice(0, 19)}.${fraction}Z`;
    }
    default: return `\\x${value.toString('hex')}`;
  }
}

class Connection {
  readonly #client: net.Socket;
  readonly #server: net.Socket;
  readonly #proxy: RecordingProxy;
  readonly #id: number;
  #cbuf = Buffer.alloc(0);
  #sbuf = Buffer.alloc(0);
  #startup = true;
  #ready = false;
  #app = '';
  #outbox: Buffer[] = [];
  #injecting = false;
  #losing: WireCall | undefined;
  #clock: string | null | undefined = undefined;
  #status = 'I';
  /** A cancel request's connection: bytes pass through unparsed. */
  #raw = false;
  /**
   * An extended-protocol cycle is open: the client sent Parse, Bind, Describe, Execute, Close or
   * Flush since its last Sync. The backend isn't idle then, even with every reply in and the last
   * ReadyForQuery saying idle, and a query injected there would destroy the unnamed statement and
   * portal (review F3), so the clock waits for the Sync.
   */
  #cycleOpen = false;
  #expect: Expect[] = [];
  #statements = new Map<string, { sql: string; oids: number[]; columns?: string[] }>();
  #portals = new Map<string, { sql: string; params: Array<string | null>; columns?: string[] }>();

  constructor(proxy: RecordingProxy, id: number, client: net.Socket, server: net.Socket) {
    this.#proxy = proxy;
    this.#id = id;
    this.#client = client;
    this.#server = server;
    client.on('data', (chunk: Buffer) => this.#fromClient(chunk));
    server.on('data', (chunk: Buffer) => this.#fromServer(chunk));
    const close = (): void => {
      client.destroy();
      server.destroy();
      proxy.forget(this);
    };
    for (const socket of [client, server]) {
      socket.on('error', close);
      socket.on('close', close);
    }
  }

  destroy(): void {
    this.#client.destroy();
    this.#server.destroy();
  }

  /** Called when the virtual clock moves: catch up now if idle, else before the next message. */
  poke(): void {
    this.#pump();
  }

  #fromClient(chunk: Buffer): void {
    if (this.#raw) {
      this.#server.write(chunk);
      return;
    }
    this.#cbuf = Buffer.concat([this.#cbuf, chunk]);
    for (;;) {
      if (this.#startup) {
        if (this.#cbuf.length < 8) return;
        const len = this.#cbuf.readInt32BE(0);
        if (this.#cbuf.length < len) return;
        const msg = this.#cbuf.subarray(0, len);
        this.#cbuf = this.#cbuf.subarray(len);
        const code = msg.readInt32BE(4);
        if (code === SSL_REQUEST || code === GSSENC_REQUEST) {
          this.#client.write('N'); // no encryption between the runner and the proxy
          continue;
        }
        if (code === CANCEL_REQUEST) {
          // Not a session: forward it as it is, and anything after it, without parsing.
          this.#raw = true;
          this.#server.write(Buffer.concat([msg, this.#cbuf]));
          this.#cbuf = Buffer.alloc(0);
          return;
        }
        this.#startup = false;
        for (let at = 8; at < msg.length - 1;) {
          const [key, next] = cstring(msg, at);
          const [value, after] = cstring(msg, next);
          if (key === 'application_name') this.#app = value;
          at = after;
        }
        this.#server.write(msg);
        continue;
      }
      if (this.#cbuf.length < 5) return;
      const len = this.#cbuf.readInt32BE(1);
      if (this.#cbuf.length < len + 1) return;
      const msg = this.#cbuf.subarray(0, len + 1);
      this.#cbuf = this.#cbuf.subarray(len + 1);
      this.#outbox.push(Buffer.from(msg));
      this.#pump();
    }
  }

  /** Forwards queued client messages, first bringing the session's clock up to date when idle. */
  #pump(): void {
    while (!this.#injecting) {
      const target = this.#proxy.clock;
      if (this.#ready && this.#expect.length === 0 && this.#status === 'I' && !this.#cycleOpen && this.#clock !== target) {
        const sql = target === null ? 'reset ripresa.fake_now' : `set ripresa.fake_now = '${target}'`;
        const body = Buffer.from(`${sql}\0`, 'utf8');
        const head = Buffer.alloc(5);
        head.write('Q', 0);
        head.writeInt32BE(body.length + 4, 1);
        this.#injecting = true;
        this.#clock = target;
        this.#server.write(Buffer.concat([head, body]));
        return;
      }
      const msg = this.#outbox.shift();
      if (msg === undefined) return;
      this.#track(msg);
      this.#server.write(msg);
    }
  }

  #track(msg: Buffer): void {
    if (!this.#ready) return; // authentication
    const type = String.fromCharCode(msg[0]!);
    const body = msg.subarray(5);
    if ('PBDECH'.includes(type)) this.#cycleOpen = true;
    else if (type === 'S') this.#cycleOpen = false;
    switch (type) {
      case 'Q': {
        const [sql] = cstring(body, 0);
        this.#expect.push({ kind: 'query', call: this.#proxy.record(this.#id, this.#app, sql, []) });
        break;
      }
      case 'P': {
        const [name, a] = cstring(body, 0);
        const [sql, b] = cstring(body, a);
        const count = body.readInt16BE(b);
        const oids = Array.from({ length: count }, (_, k) => body.readInt32BE(b + 2 + 4 * k));
        this.#statements.set(name, { sql, oids });
        this.#expect.push({ kind: 'parse' });
        break;
      }
      case 'B': {
        const [portal, a] = cstring(body, 0);
        const [name, b] = cstring(body, a);
        const statement = this.#statements.get(name) ?? { sql: `<unknown statement ${name}>`, oids: [] };
        let at = b;
        const nf = body.readInt16BE(at);
        const formats = Array.from({ length: nf }, (_, k) => body.readInt16BE(at + 2 + 2 * k));
        at += 2 + 2 * nf;
        const np = body.readInt16BE(at);
        at += 2;
        const params: Array<string | null> = [];
        for (let k = 0; k < np; k++) {
          const len = body.readInt32BE(at);
          at += 4;
          if (len < 0) {
            params.push(null);
            continue;
          }
          const raw = body.subarray(at, at + len);
          at += len;
          const format = nf === 0 ? 0 : nf === 1 ? formats[0] : formats[k];
          params.push(format === 1 ? decodeBinary(statement.oids[k] ?? 0, raw) : raw.toString('utf8'));
        }
        this.#portals.set(portal, { sql: statement.sql, params, ...(statement.columns ? { columns: statement.columns } : {}) });
        this.#expect.push({ kind: 'bind' });
        break;
      }
      case 'D': {
        const [name] = cstring(body, 1);
        this.#expect.push({ kind: 'describe', target: String.fromCharCode(body[0]!), name });
        break;
      }
      case 'E': {
        const [portal] = cstring(body, 0);
        const bound = this.#portals.get(portal) ?? { sql: `<unknown portal ${portal}>`, params: [] };
        const call = this.#proxy.record(this.#id, this.#app, bound.sql, bound.params);
        if (bound.columns) call.results.push({ columns: bound.columns, rows: [] });
        this.#expect.push({ kind: 'execute', portal, call });
        break;
      }
      case 'C': {
        if (body[0] === 'S'.charCodeAt(0)) this.#statements.delete(cstring(body, 1)[0]);
        this.#expect.push({ kind: 'close' });
        break;
      }
      case 'S':
        this.#expect.push({ kind: 'sync' });
        break;
      default:
        break; // Flush, Terminate, copy data: nothing to answer
    }
  }

  #fromServer(chunk: Buffer): void {
    if (this.#raw) {
      this.#client.write(chunk);
      return;
    }
    this.#sbuf = Buffer.concat([this.#sbuf, chunk]);
    for (;;) {
      if (this.#sbuf.length < 5) return;
      const len = this.#sbuf.readInt32BE(1);
      if (this.#sbuf.length < len + 1) return;
      const msg = this.#sbuf.subarray(0, len + 1);
      this.#sbuf = this.#sbuf.subarray(len + 1);
      const type = String.fromCharCode(msg[0]!);
      if (this.#injecting) {
        if (type === 'A') this.#client.write(msg); // a notification belongs to the client
        if (type === 'E') this.#proxy.clockError = `connection ${this.#id}: ${msg.subarray(5).toString('utf8').replace(/\0/g, ' ')}`;
        if (type === 'Z') {
          this.#injecting = false;
          this.#pump();
        }
        continue;
      }
      const head = this.#expect[0];
      const target = head?.kind === 'execute' || head?.kind === 'query' ? head.call : undefined;
      if (target !== undefined && this.#proxy.takeLostReply(this.#app, target)) this.#losing = target;
      if (this.#losing === undefined) this.#client.write(msg);
      this.#observe(type, msg.subarray(5));
      if (this.#losing !== undefined && type === 'Z') {
        // The server answered and committed; the client never hears it: its connection just dies.
        // A clean close, not a reset: node-postgres never noticed a reset that followed the replies
        // it had already read (ParseComplete, BindComplete, RowDescription), and waited forever
        // (macOS, Node 24, pg 8.23); a close reaches it as "Connection terminated unexpectedly".
        this.#losing.replyLost = true;
        this.#losing = undefined;
        this.#client.destroy();
        this.#server.destroy();
        return;
      }
    }
  }

  #observe(type: string, body: Buffer): void {
    if (!this.#ready) {
      if (type === 'Z') {
        this.#ready = true;
        this.#status = String.fromCharCode(body[0]!);
        this.#pump();
      }
      return;
    }
    const head = this.#expect[0];
    switch (type) {
      case '1': case '2': case '3': case 'n':
        this.#expect.shift();
        break;
      case 'T': {
        const count = body.readInt16BE(0);
        const columns: string[] = [];
        for (let k = 0, at = 2; k < count; k++) {
          const [name, next] = cstring(body, at);
          columns.push(name);
          at = next + 18;
        }
        if (head?.kind === 'describe') {
          this.#expect.shift();
          if (head.target === 'S') {
            const statement = this.#statements.get(head.name);
            if (statement) statement.columns = columns;
          } else {
            const exec = this.#expect.find((e) => e.kind === 'execute' && e.portal === head.name);
            if (exec?.kind === 'execute') exec.call.results = [{ columns, rows: [] }];
          }
        } else if (head?.kind === 'query' || head?.kind === 'execute') {
          head.call.results.push({ columns, rows: [] });
        }
        break;
      }
      case 'D': {
        if (head?.kind !== 'query' && head?.kind !== 'execute') break;
        const count = body.readInt16BE(0);
        const row: Array<string | null> = [];
        for (let k = 0, at = 2; k < count; k++) {
          const len = body.readInt32BE(at);
          at += 4;
          row.push(len < 0 ? null : body.toString('utf8', at, at + len));
          if (len > 0) at += len;
        }
        if (head.call.results.length === 0) head.call.results.push({ columns: [], rows: [] });
        head.call.results.at(-1)!.rows.push(row);
        break;
      }
      case 'C': case 's': case 'I':
        if (head?.kind === 'execute') {
          head.call.done = true;
          head.call.answered ??= this.#proxy.tick();
          this.#expect.shift();
        } else if (head?.kind === 'query') {
          head.call.done = true;
          head.call.answered ??= this.#proxy.tick();
        }
        break;
      case 'E': {
        const fields = new Map<string, string>();
        for (let at = 0; at < body.length && body[at] !== 0;) {
          const code = String.fromCharCode(body[at]!);
          const [value, next] = cstring(body, at + 1);
          fields.set(code, value);
          at = next;
        }
        const error = { code: fields.get('C') ?? '?????', message: fields.get('M') ?? '' };
        if (head?.kind === 'query') {
          head.call.error = error;
          head.call.done = true;
          head.call.answered ??= this.#proxy.tick();
          break;
        }
        // Extended protocol: the server skips everything up to the next Sync.
        while (this.#expect.length > 0 && this.#expect[0]!.kind !== 'sync') {
          const skipped = this.#expect.shift()!;
          if (skipped.kind === 'execute' && !skipped.call.done) {
            skipped.call.error = error;
            skipped.call.done = true;
          }
        }
        break;
      }
      case 'Z': {
        this.#status = String.fromCharCode(body[0]!);
        while (this.#expect.length > 0) {
          const e = this.#expect.shift()!;
          if (e.kind === 'query' || e.kind === 'execute') {
            e.call.txStatus = this.#status;
            e.call.answered ??= this.#proxy.tick();
          }
          if (e.kind === 'sync' || e.kind === 'query') break;
        }
        this.#pump();
        break;
      }
      default:
        break; // notices, notifications, parameter status
    }
  }
}

export class RecordingProxy {
  readonly calls: WireCall[] = [];
  /** The instant every runner session should see, or null for the real clock. */
  clock: string | null = null;
  clockError: string | undefined;
  readonly #server: net.Server;
  readonly #connections = new Set<Connection>();
  readonly #lostReplies: Array<{ app: string; fn: string }> = [];
  #next = 0;
  #port = 0;

  constructor(readonly target: { host: string; port: number }) {
    this.#server = net.createServer((client) => {
      client.setNoDelay(true);
      const server = net.connect({ host: target.host, port: target.port });
      server.setNoDelay(true);
      this.#connections.add(new Connection(this, ++this.#next, client, server));
    });
  }

  async start(): Promise<void> {
    await new Promise<void>((resolve) => this.#server.listen(0, '127.0.0.1', resolve));
    this.#port = (this.#server.address() as net.AddressInfo).port;
  }

  /** `url` with its host and port replaced by the proxy's. */
  route(url: string): string {
    const u = new URL(url);
    u.hostname = '127.0.0.1';
    u.port = String(this.#port);
    return u.toString();
  }

  /** Arms a lost reply: the next `fn` call from application `app` runs, but its answer never arrives. */
  loseReply(app: string, fn: string): void {
    this.#lostReplies.push({ app, fn });
  }

  takeLostReply(app: string, call: WireCall): boolean {
    const k = this.#lostReplies.findIndex((l) => l.app === app && new RegExp(`ripresa_v1"?\\s*\\.\\s*"?${l.fn}\\b`, 'i').test(call.sql));
    if (k < 0) return false;
    this.#lostReplies.splice(k, 1);
    return true;
  }

  setClock(instant: string | null): void {
    this.clock = instant;
    for (const c of this.#connections) c.poke();
  }

  record(conn: number, app: string, sql: string, params: Array<string | null>): WireCall {
    const call: WireCall = { n: this.calls.length, conn, app, sql, params, results: [], done: false, sent: this.tick() };
    this.calls.push(call);
    return call;
  }

  #ticks = 0;

  /** The shared clock of sent and answered calls. */
  tick(): number {
    this.#ticks += 1;
    return this.#ticks;
  }

  forget(connection: Connection): void {
    this.#connections.delete(connection);
  }

  async close(): Promise<void> {
    for (const c of this.#connections) c.destroy();
    await new Promise<void>((resolve) => this.#server.close(() => resolve()));
  }
}
