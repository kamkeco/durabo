// The recording proxy: sits between a runner and PostgreSQL, decodes the frontend protocol
// (Query, Parse, Bind, Execute, Sync) and the backend replies (RowDescription, DataRow,
// CommandComplete, ErrorResponse, ReadyForQuery), and records every statement a runner executed
// with its parameters and its answer. Golden traces are built from this record, never from what a
// runner says it did.
//
// It also keeps every runner connection on the suite's virtual clock: when the clock moves, it
// sends `set ripresa.fake_now = '<instant>'` on each connection the next time that connection is
// idle (no transaction, nothing in flight), before forwarding the client's next message, and
// swallows the replies. An SDK can't tell, so any SDK runs on virtual time unchanged. setClock()
// resolves once every idle connection has confirmed the new time (review F3). Behind a transaction
// pooler (`pooled`), where a session SET reaches only the server connection it ran on, the SET
// travels instead at the head of each cycle that starts outside a transaction, in that cycle's own
// transaction (Connection's #carry).

import net from 'node:net';

import { splitStatements } from './calls.ts';
import { decodeBinary } from './pgbinary.ts';

export interface WireResult {
  columns: string[];
  /** Each column's type OID and format (0 text, 1 binary), when a RowDescription gave them. */
  types?: number[];
  formats?: number[];
  rows: Array<Array<string | null>>;
}

export interface WireCall {
  /** Order among every statement this proxy saw, across connections. */
  n: number;
  conn: number;
  /** application_name from the connection's startup packet, when it set one. */
  app: string;
  /** One statement: a simple Query holding several is recorded as one call per statement (review F4). */
  sql: string;
  params: Array<string | null>;
  results: WireResult[];
  error?: { code: string; message: string };
  /**
   * Whether the server answered (CommandComplete, PortalSuspended, EmptyQueryResponse or
   * ErrorResponse). Unanswered calls are dropped.
   */
  done: boolean;
  /** The server skipped it without running it: an earlier statement of its Query or pipeline failed. */
  discarded?: boolean;
  /**
   * It ran, but its transaction rolled back (an error later in the same implicit transaction, a
   * ROLLBACK, ROLLBACK TO a savepoint before it, a failed COMMIT): it had no effect.
   */
  rolledBack?: boolean;
  /** Traffic the proxy can't record faithfully (COPY, a binary type it can't decode): the scenario fails with this. */
  unsupported?: string;
  /** The transaction status after the call's ReadyForQuery: I, T or E. */
  txStatus?: string;
  /** When it was sent and when its ReadyForQuery arrived, on one clock shared by every connection. */
  sent?: number;
  /** When the proxy read it from the client, `Date.now()`: compared with the runner's events (review 3 N2). */
  sentAt?: number;
  answered?: number;
  /** When its answer passed the proxy, `Date.now()`: the time a runner was told, for TS-4's grace (trace.ts, auditCalls). */
  answeredAt?: number;
  /** The lose_reply fault withheld its answer from the client. */
  replyLost?: boolean;
}

interface Statement {
  sql: string;
  /** Parameter type OIDs: Parse's, replaced by a ParameterDescription's when the client asks for one. */
  oids: number[];
  columns?: string[];
  types?: number[];
}

interface Portal {
  statement: Statement;
  /** Text as PostgreSQL would read it; a binary parameter is decoded once the server confirms the Bind. */
  params: Array<string | null>;
  binary: Array<[number, Buffer]>;
  resultFormats: number[];
  /** A Describe of the portal: its columns with their actual formats. */
  described?: { columns: string[]; types: number[]; formats: number[] };
  /** The call its first Execute recorded; a later Execute of the same portal continues it (review F4). */
  call?: WireCall;
}

type Expect =
  | { kind: 'parse' | 'close' | 'sync' }
  | { kind: 'bind'; portal: Portal }
  | { kind: 'describe'; statement?: Statement | undefined; portal?: Portal | undefined }
  | { kind: 'execute'; portal: Portal; call: WireCall }
  | { kind: 'query'; calls: WireCall[]; at: number };

const SSL_REQUEST = 80877103;
const GSSENC_REQUEST = 80877104;
/** A CancelRequest: 16 bytes of binary process id and key, on a connection of its own (review F5). */
const CANCEL_REQUEST = 80877102;

/** A NUL-terminated string at `at`, and where the next field starts. Always moves forward. */
function cstring(buf: Buffer, at: number): [string, number] {
  const end = buf.indexOf(0, at);
  if (end < 0) return [buf.toString('utf8', at), Math.max(buf.length, at + 1)];
  return [buf.toString('utf8', at, end), end + 1];
}

/** Format codes as a Bind gives them (none: all text; one: all alike; else one per column), for `n` columns. */
function formatsFor(codes: number[], n: number): number[] {
  return Array.from({ length: n }, (_, k) => (codes.length === 0 ? 0 : codes.length === 1 ? codes[0]! : (codes[k] ?? 0)));
}

/** A RowDescription: each column's name, type OID and format. */
function rowDescription(body: Buffer): { columns: string[]; types: number[]; formats: number[] } {
  const out = { columns: [] as string[], types: [] as number[], formats: [] as number[] };
  for (let k = 0, at = 2, count = body.readInt16BE(0); k < count; k++) {
    const [name, next] = cstring(body, at);
    out.columns.push(name);
    out.types.push(body.readInt32BE(next + 6));
    out.formats.push(body.readInt16BE(next + 16));
    at = next + 18;
  }
  return out;
}

function errorFields(body: Buffer): { code: string; message: string } {
  const fields = new Map<string, string>();
  for (let at = 0; at < body.length && body[at] !== 0;) {
    const [value, next] = cstring(body, at + 1);
    fields.set(String.fromCharCode(body[at]!), value);
    at = next;
  }
  return { code: fields.get('C') ?? '?????', message: fields.get('M') ?? '' };
}

/** A frontend message whose body is one string: Query, CopyFail. */
function message(type: string, text: string): Buffer {
  const body = Buffer.from(`${text}\0`, 'utf8');
  const head = Buffer.alloc(5);
  head.write(type, 0);
  head.writeInt32BE(body.length + 4, 1);
  return Buffer.concat([head, body]);
}

/** A call of ripresa_v1.`fn` in SQL text. */
function callPattern(fn: string): RegExp {
  // COMMIT: a transactional step's own (E08), whose answer a scenario can lose (scenario-format.md, lose_reply).
  if (fn === 'COMMIT') return /^\s*(commit|end)\b/i;
  return new RegExp(`ripresa_v1"?\\s*\\.\\s*"?${fn}\\b`, 'i');
}

/** Where a runner learns why the proxy refused its traffic. */
const REFUSED = 'which the recording proxy refuses (conformance/runner-protocol.md, "Connections")';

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
  /** The clock the server confirmed for this session: the injected SET's ReadyForQuery arrived without an error. */
  #acked: string | null | undefined = undefined;
  #injectFailed = false;
  /** Replies of a clock SET carried in the client's own cycle (#carry) still to swallow. */
  #swallow = 0;
  /** A call held by a script's hold_call: the message that starts it waits, unsent, at the head of the outbox. */
  #holding = false;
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
  #statements = new Map<string, Statement>();
  #portals = new Map<string, Portal>();
  /** Calls that ran since the open transaction began: rolled back with it if it rolls back. */
  #tx: WireCall[] = [];
  /** Inside an explicit transaction block (BEGIN answered, no COMMIT or ROLLBACK yet). */
  #block = false;
  #savepoints: Array<{ name: string; at: number }> = [];

  constructor(proxy: RecordingProxy, id: number, client: net.Socket, server: net.Socket) {
    this.#proxy = proxy;
    this.#id = id;
    this.#client = client;
    this.#server = server;
    client.on('data', (chunk: Buffer) => this.#fromClient(chunk));
    server.on('data', (chunk: Buffer) => this.#fromServer(chunk));
    const close = (): void => {
      if (this.#block) this.#settle(true); // the server rolls back a block whose session ended
      client.destroy();
      server.destroy();
      proxy.forget(this);
    };
    for (const socket of [client, server]) {
      socket.on('error', close);
      socket.on('close', close);
    }
  }

  get id(): number {
    return this.#id;
  }

  get app(): string {
    return this.#app;
  }

  /** Lets a held call go on. */
  release(): void {
    if (!this.#holding) return;
    this.#holding = false;
    this.#pump();
  }

  /** The SQL a message starts running, if it starts a statement: a Query, a Parse, or a Bind of a statement parsed in an earlier cycle. */
  #sqlOf(msg: Buffer): string | undefined {
    const type = String.fromCharCode(msg[0]!);
    const body = msg.subarray(5);
    if (type === 'Q') return cstring(body, 0)[0];
    if (type === 'P') return cstring(body, cstring(body, 0)[1])[0];
    if (type === 'B') return this.#statements.get(cstring(body, cstring(body, 0)[1])[0])?.sql;
    return undefined;
  }

  destroy(): void {
    this.#client.destroy();
    this.#server.destroy();
  }

  /** Called when the virtual clock moves: catch up now if idle, else before the next message. */
  poke(): void {
    this.#pump();
  }

  /** The session can take the clock now: authenticated, no transaction, no open extended-protocol cycle, nothing unanswered. */
  #idle(): boolean {
    return this.#ready && this.#expect.length === 0 && this.#status === 'I' && !this.#cycleOpen;
  }

  /**
   * The session is on `target`: it confirmed it, or it is busy (in a transaction, in an open
   * extended-protocol cycle, a request unanswered, still authenticating) and takes it the moment it
   * is idle, before anything it sends next.
   */
  caughtUp(target: string | null): boolean {
    // Behind a pooler every cycle carries the clock it starts on, so whatever is sent next has it.
    if (this.#proxy.pooled) return true;
    return this.#acked === target || (!this.#injecting && !this.#idle());
  }

  /** A request the server hasn't answered yet: a statement that runs on the old time and may see what the script does next. */
  get inFlight(): boolean {
    return !this.#raw && this.#expect.length > 0;
  }

  /** The statement of the request in flight, when it has one: what a clock step names when it can't wait for it (review 3 N3). */
  get inFlightSql(): string | undefined {
    if (!this.inFlight) return undefined;
    for (const e of this.#expect) {
      if (e.kind === 'execute') return e.call.sql;
      if (e.kind === 'query') return (e.calls[e.at] ?? e.calls[0])?.sql;
    }
    return undefined;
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
      if (!this.#proxy.pooled && this.#idle() && this.#clock !== target) {
        this.#injecting = true;
        this.#injectFailed = false;
        this.#clock = target;
        this.#server.write(message('Q', target === null ? 'reset ripresa.fake_now' : `set ripresa.fake_now = '${target}'`));
        return;
      }
      const msg = this.#outbox[0];
      if (msg === undefined || this.#holding) return;
      // Behind a transaction pooler, a message that opens a cycle outside a transaction carries the
      // clock (#carry); one sent before the last cycle's answers are in waits for them, since only
      // they say whether that cycle left a transaction open.
      const carries = this.#carries(msg);
      if (carries && this.#expect.length > 0) return;
      // A held call waits before its first message, so the connection stays idle and on the clock.
      if (this.#ready && this.#proxy.takeHold(this, this.#sqlOf(msg))) {
        this.#holding = true;
        return;
      }
      this.#outbox.shift();
      this.#track(msg);
      this.#server.write(carries && this.#status === 'I' ? this.#carry(msg, target) : msg);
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
        // One call per statement: the server answers each on its own, and skips the rest after an error.
        const [sql] = cstring(body, 0);
        const statements = splitStatements(sql);
        const calls = (statements.length === 0 ? [sql] : statements).map((s) => this.#proxy.record(this.#id, this.#app, s, []));
        this.#expect.push({ kind: 'query', calls, at: 0 });
        break;
      }
      case 'F': {
        // The fast-path function call carries an OID, not SQL the trace could read.
        const call = this.#proxy.record(this.#id, this.#app, '<FunctionCall message>', []);
        this.#proxy.refuse(this.#id, call, `a FunctionCall message, ${REFUSED}`);
        this.#expect.push({ kind: 'query', calls: [call], at: 0 });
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
        const [name, a] = cstring(body, 0);
        const [statementName, b] = cstring(body, a);
        const statement = this.#statements.get(statementName) ?? { sql: `<unknown statement ${statementName}>`, oids: [] };
        let at = b;
        const nf = body.readInt16BE(at);
        const formats = Array.from({ length: nf }, (_, k) => body.readInt16BE(at + 2 + 2 * k));
        at += 2 + 2 * nf;
        const np = body.readInt16BE(at);
        at += 2;
        const portal: Portal = { statement, params: [], binary: [], resultFormats: [] };
        for (let k = 0; k < np; k++) {
          const len = body.readInt32BE(at);
          at += 4;
          if (len < 0) {
            portal.params.push(null);
            continue;
          }
          const raw = Buffer.from(body.subarray(at, at + len));
          at += len;
          const binary = (nf === 0 ? 0 : nf === 1 ? formats[0] : formats[k]) === 1;
          if (binary) portal.binary.push([k, raw]);
          portal.params.push(binary ? null : raw.toString('utf8'));
        }
        portal.resultFormats = Array.from({ length: body.readInt16BE(at) }, (_, k) => body.readInt16BE(at + 2 + 2 * k));
        this.#portals.set(name, portal);
        this.#expect.push({ kind: 'bind', portal });
        break;
      }
      case 'D': {
        const [name] = cstring(body, 1);
        this.#expect.push(body[0] === 0x53 ? { kind: 'describe', statement: this.#statements.get(name) } : { kind: 'describe', portal: this.#portals.get(name) });
        break;
      }
      case 'E': {
        const [name] = cstring(body, 0);
        const portal = this.#portals.get(name) ?? { statement: { sql: `<unknown portal ${name}>`, oids: [] }, params: [], binary: [], resultFormats: [] };
        if (portal.call === undefined) {
          portal.call = this.#proxy.record(this.#id, this.#app, portal.statement.sql, portal.params);
          const { columns, types } = portal.statement;
          const shape = portal.described ?? (columns ? { columns, types: types ?? [], formats: formatsFor(portal.resultFormats, columns.length) } : undefined);
          if (shape !== undefined) portal.call.results.push({ ...shape, rows: [] });
        }
        this.#expect.push({ kind: 'execute', portal, call: portal.call });
        break;
      }
      case 'C': {
        const [name] = cstring(body, 1);
        if (body[0] === 0x53) this.#statements.delete(name);
        else this.#portals.delete(name);
        this.#expect.push({ kind: 'close' });
        break;
      }
      case 'S':
        this.#expect.push({ kind: 'sync' });
        break;
      default:
        break; // Flush, Terminate, CopyData, CopyDone, CopyFail: nothing to answer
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
      if (this.#swallow > 0 && !'NSA'.includes(type)) {
        // A carried clock SET's reply (#carry). Should it fail, the client hears the error, since the
        // server skips its own statements after it, and the clock step reports it.
        if (type !== 'E') {
          this.#swallow -= 1;
          continue;
        }
        this.#swallow = 0;
        this.#proxy.clockError = `connection ${this.#id}: ${msg.subarray(5).toString('utf8').replace(/\0/g, ' ')}`;
      }
      if (this.#injecting) {
        if (type === 'A') this.#client.write(msg); // a notification belongs to the client
        if (type === 'E') {
          this.#injectFailed = true;
          this.#proxy.clockError = `connection ${this.#id}: ${msg.subarray(5).toString('utf8').replace(/\0/g, ' ')}`;
        }
        if (type === 'Z') {
          if (!this.#injectFailed) this.#acked = this.#clock;
          this.#injecting = false;
          this.#pump();
        }
        continue;
      }
      const target = this.#current();
      if (target !== undefined && this.#proxy.takeLostReply(this.#app, target)) this.#losing = target;
      if (type === 'G' || type === 'H' || type === 'W') {
        // COPY: its rows travel as CopyData the trace can't attribute to calls (review F4). COPY FROM
        // STDIN is failed on the runner's behalf, so it gets an error and nothing is written; for
        // COPY TO STDOUT, which may already have run, the connection is closed.
        this.#proxy.refuse(this.#id, target, `COPY, ${REFUSED}`);
        if (type === 'G') {
          this.#server.write(message('f', `COPY is refused by the conformance recording proxy (conformance/runner-protocol.md)`));
          continue;
        }
        this.#client.destroy();
        this.#server.destroy();
        return;
      }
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
      case '1': case '3': case 'n':
        this.#expect.shift();
        break;
      case '2':
        if (head?.kind === 'bind') this.#decodeParams(head.portal);
        this.#expect.shift();
        break;
      case 't': // ParameterDescription: the types the server gave a statement's parameters
        if (head?.kind === 'describe' && head.statement !== undefined) {
          head.statement.oids = Array.from({ length: body.readInt16BE(0) }, (_, k) => body.readInt32BE(2 + 4 * k));
        }
        break;
      case 'T': {
        const shape = rowDescription(body);
        if (head?.kind === 'describe') {
          this.#expect.shift();
          if (head.statement !== undefined) Object.assign(head.statement, { columns: shape.columns, types: shape.types });
          if (head.portal !== undefined) {
            head.portal.described = shape;
            if (head.portal.call?.results.length === 0) head.portal.call.results.push({ ...shape, rows: [] });
          }
        } else if (head?.kind === 'query') {
          this.#current()?.results.push({ ...shape, rows: [] });
        }
        break;
      }
      case 'D': {
        const call = this.#current();
        if (call === undefined) break;
        if (call.results.length === 0) call.results.push({ columns: [], rows: [] });
        const result = call.results.at(-1)!;
        const count = body.readInt16BE(0);
        const formats = result.formats ?? (head?.kind === 'execute' ? formatsFor(head.portal.resultFormats, count) : []);
        const row: Array<string | null> = [];
        for (let k = 0, at = 2; k < count; k++) {
          const len = body.readInt32BE(at);
          at += 4;
          if (len < 0) {
            row.push(null);
            continue;
          }
          const raw = body.subarray(at, at + len);
          at += len;
          if (formats[k] !== 1) {
            row.push(raw.toString('utf8'));
            continue;
          }
          const oid = result.types?.[k];
          const text = oid === undefined ? undefined : decodeBinary(oid, raw);
          if (text === undefined) this.#proxy.refuse(this.#id, call, `a binary result column of type ${oid ?? '(never described)'} the proxy can't decode exactly, ${REFUSED}`);
          row.push(text ?? `\\x${raw.toString('hex')}`);
        }
        result.rows.push(row);
        break;
      }
      case 'C': case 's': case 'I': {
        // CommandComplete, PortalSuspended (an Execute with a row limit; the next one continues it),
        // EmptyQueryResponse: the statement ran.
        const call = this.#current();
        if (call === undefined) {
          if (head?.kind === 'query') this.#proxy.refuse(this.#id, head.calls.at(-1), `a Query the proxy split into fewer statements than the server ran, ${REFUSED}`);
          break;
        }
        call.done = true;
        call.answered ??= this.#proxy.tick();
        call.answeredAt ??= Date.now();
        this.#ran(call, type === 'C' ? cstring(body, 0)[0] : undefined);
        if (head?.kind === 'execute') this.#expect.shift();
        else if (head?.kind === 'query') head.at += 1;
        break;
      }
      case 'E': {
        const error = errorFields(body);
        if (head?.kind === 'query') {
          const call = this.#current();
          if (call !== undefined) Object.assign(call, { error, done: true, answered: call.answered ?? this.#proxy.tick(), answeredAt: call.answeredAt ?? Date.now() });
          for (const skipped of head.calls.slice(head.at + 1)) skipped.discarded = true; // the rest of the Query never ran
          head.at = head.calls.length;
        } else {
          // Extended protocol: the server skips every message up to the next Sync. The statement whose
          // Parse, Bind or Execute failed carries the error; no Execute after it ran (review F4).
          let owner = true;
          while (this.#expect.length > 0 && this.#expect[0]!.kind !== 'sync') {
            const skipped = this.#expect.shift()!;
            if (skipped.kind === 'bind') this.#decodeParams(skipped.portal);
            if (skipped.kind !== 'execute') continue;
            if (owner) Object.assign(skipped.call, { error, done: true, answered: skipped.call.answered ?? this.#proxy.tick(), answeredAt: skipped.call.answeredAt ?? Date.now() });
            else if (!skipped.call.done) skipped.call.discarded = true;
            owner = false;
          }
        }
        if (!this.#block) this.#settle(true); // an implicit transaction rolls back whole
        break;
      }
      case 'Z': {
        this.#status = String.fromCharCode(body[0]!);
        while (this.#expect.length > 0) {
          const e = this.#expect.shift()!;
          for (const call of e.kind === 'query' ? e.calls : e.kind === 'execute' ? [e.call] : []) {
            if (call.discarded === true) continue;
            call.txStatus = this.#status;
            call.answered ??= this.#proxy.tick();
            call.answeredAt ??= Date.now();
          }
          if (e.kind === 'sync' || e.kind === 'query') break;
        }
        // Idle again: the transaction committed, unless a block is still open here (its COMMIT failed).
        // Its portals are gone with it, so a later Execute of one can't continue an old call.
        if (this.#status === 'I') {
          this.#settle(this.#block);
          this.#portals.clear();
        } else this.#block = true;
        this.#pump();
        break;
      }
      default:
        break; // notices, notifications, parameter status, FunctionCallResponse
    }
  }

  /** The call the server is answering now, if any. */
  #current(): WireCall | undefined {
    const head = this.#expect[0];
    if (head?.kind === 'execute') return head.call;
    if (head?.kind === 'query') return head.calls[head.at];
    return undefined;
  }

  /** A statement ran: transaction control moves the transaction's bounds; anything else joins it. */
  #ran(call: WireCall, tag: string | undefined): void {
    const word = (tag ?? '').toUpperCase();
    // A savepoint's name after `verb`: as written when quoted, else folded to lower case.
    const named = (verb: string): string | undefined => {
      const m = new RegExp(`^\\s*${verb}(?:"((?:[^"]|"")+)"|([^\\s;"]+))\\s*;?\\s*$`, 'is').exec(call.sql);
      return m === null ? undefined : m[1] !== undefined ? m[1].replace(/""/g, '"') : m[2]!.toLowerCase();
    };
    if (word === 'BEGIN' || word === 'START TRANSACTION') this.#block = true;
    else if (word === 'COMMIT') this.#settle(false);
    else if (word === 'ROLLBACK') {
      const name = named('rollback\\s+(?:work\\s+|transaction\\s+)?to\\s+(?:savepoint\\s+)?');
      if (name === undefined) {
        this.#settle(true);
        return;
      }
      const k = this.#savepoints.map((s) => s.name).lastIndexOf(name);
      if (k < 0) return;
      for (const undone of this.#tx.splice(this.#savepoints[k]!.at)) undone.rolledBack = true;
      this.#savepoints.length = k + 1;
    } else if (word === 'SAVEPOINT') {
      const name = named('savepoint\\s+');
      if (name !== undefined) this.#savepoints.push({ name, at: this.#tx.length });
    } else if (word === 'RELEASE') {
      const name = named('release\\s+(?:savepoint\\s+)?');
      const k = name === undefined ? -1 : this.#savepoints.map((s) => s.name).lastIndexOf(name);
      if (k >= 0) this.#savepoints.length = k;
    } else if (word.startsWith('PREPARE TRANSACTION')) {
      this.#proxy.refuse(this.#id, call, `two-phase commit, whose outcome is decided on another session, ${REFUSED}`);
      this.#settle(false);
    } else if (!this.#tx.includes(call)) this.#tx.push(call);
  }

  /** The open transaction ended: committed, or rolled back with every call that ran in it. */
  #settle(rolledBack: boolean): void {
    if (rolledBack) for (const call of this.#tx) call.rolledBack = true;
    this.#tx = [];
    this.#block = false;
    this.#savepoints = [];
  }

  /** A Bind's binary parameters, by the types its statement's Parse or ParameterDescription gave. */
  #decodeParams(portal: Portal): void {
    for (const [k, raw] of portal.binary.splice(0)) {
      const oid = portal.statement.oids[k] ?? 0;
      const text = oid === 0 ? undefined : decodeBinary(oid, raw);
      if (text === undefined) this.#proxy.refuse(this.#id, portal.call, `a binary parameter of type ${oid === 0 ? '(unnamed)' : oid} the proxy can't decode exactly, ${REFUSED}`);
      portal.params[k] = text ?? `\\x${raw.toString('hex')}`;
    }
  }

      /**
       * Behind a transaction pooler (RecordingProxy's `pooled`), whether `msg` opens a cycle outside a
       * transaction once the clock has been set: a Query, or the first extended-protocol message after a
       * Sync. Its server connection is whichever the pooler hands out for that transaction, so a SET sent
       * on its own at idle (the direct mode above) would land on one server connection and miss the next.
       */
      #carries(msg: Buffer): boolean {
        if (!this.#proxy.pooled || !this.#ready || !this.#proxy.clockMoved || this.#cycleOpen || this.#block) return false;
        const type = String.fromCharCode(msg[0]!);
        if (!'QPBDECH'.includes(type)) return false;
        return this.#expect.length > 0 || this.#status === 'I';
      }

      /**
       * `msg` with the clock's SET in front of it, in the same transaction, so the pooler runs both on one
       * server connection: a Query's text gets the SET as its first statement; an extended-protocol cycle
       * gets Parse, Bind and Execute of it, unnamed, before its first message (an unnamed statement or
       * portal lasts only until the Sync behind a pooler anyway). A SET runs without a snapshot, so a
       * BEGIN with an isolation level may follow it. Its replies are swallowed (#fromServer).
       */
      #carry(msg: Buffer, target: string | null): Buffer {
        const set = target === null ? 'reset ripresa.fake_now' : `set ripresa.fake_now = '${target}'`;
        if (msg[0] === 0x51) {
          const [sql] = cstring(msg.subarray(5), 0);
          if (sql.trim() === '') return msg;
          this.#swallow = 1; // CommandComplete
          return message('Q', `${set}; ${sql}`);
        }
        const frame = (type: string, body: Buffer): Buffer => {
          const head = Buffer.alloc(5);
          head.write(type, 0);
          head.writeInt32BE(body.length + 4, 1);
          return Buffer.concat([head, body]);
        };
        const parse = frame('P', Buffer.concat([Buffer.from(`\0${set}\0`, 'utf8'), Buffer.alloc(2)]));
        const bind = frame('B', Buffer.concat([Buffer.from('\0\0', 'utf8'), Buffer.alloc(6)]));
        const execute = frame('E', Buffer.concat([Buffer.from('\0', 'utf8'), Buffer.alloc(4)]));
        this.#swallow = 3; // ParseComplete, BindComplete, CommandComplete
        return Buffer.concat([parse, bind, execute, msg]);
      }
}

export class RecordingProxy {
  readonly calls: WireCall[] = [];
  /** Traffic the proxy refused to record (COPY, values it can't decode exactly, FunctionCall): each fails the scenario. */
  readonly unsupported: string[] = [];
  /** The instant every runner session should see, or null for the real clock. */
  clock: string | null = null;
  clockError: string | undefined;
  /** The clock was set to an instant once: from then on, behind a pooler, every cycle carries it. */
  clockMoved = false;
  /**
   * The target is a transaction pooler (RIPRESA_TEST_POOLER_URL; e2e/README.md): a session SET lasts
   * only for the server connection it ran on, so the clock travels in each cycle that starts outside
   * a transaction (Connection's #carry), instead of once per client connection when it moves.
   */
  readonly pooled: boolean;
  readonly #server: net.Server;
  readonly #connections = new Set<Connection>();
  readonly #lostReplies: Array<{ app: string; fn: string }> = [];
  readonly #holds: Array<{ app: string; fn: string; conn?: Connection; every?: boolean }> = [];
  #next = 0;
  #port = 0;

  constructor(readonly target: { host: string; port: number }, options: { pooled?: boolean } = {}) {
    this.pooled = options.pooled === true;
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
    const k = this.#lostReplies.findIndex((l) => l.app === app && callPattern(l.fn).test(call.sql));
    if (k < 0) return false;
    this.#lostReplies.splice(k, 1);
    return true;
  }

  /**
   * Arms a hold (review F6, a deterministic stale-renew gate): the next `fn` call from application
   * `app` waits at the proxy, unsent, with everything after it on its connection, until released.
   * With `every`, so does the first such call on each of its other connections: a call that hangs
   * hangs again when the runner gives up on it and sends it on a new connection.
   */
  holdCall(app: string, fn: string, every = false): void {
    this.#holds.push({ app, fn, ...(every ? { every } : {}) });
  }

  /** Whether `sql`, about to be sent on `conn`, is a call an armed hold catches; if so it is held. */
  takeHold(conn: Connection, sql: string | undefined): boolean {
    if (sql === undefined) return false;
    const hold = this.#holds.find((h) => h.conn === undefined && h.app === conn.app && callPattern(h.fn).test(sql));
    if (hold === undefined) return false;
    hold.conn = conn;
    if (hold.every === true) this.#holds.push({ app: hold.app, fn: hold.fn, every: true }); // armed for the next connection
    return true;
  }

  /** Whether a hold armed for `app` has caught its call. */
  holding(app: string): boolean {
    return this.#holds.some((h) => h.app === app && h.conn !== undefined);
  }

  /**
   * Sends the calls held for `app` on, and disarms its holds; with `fn`, only the holds of that
   * function (round 10, item 3). Every hold goes before any call does, so a call sent on can't be
   * caught again by an `every` hold not yet disarmed. Returns how many held calls it sent on.
   */
  releaseCalls(app: string, fn?: string): number {
    const released = this.#holds.filter((h) => h.app === app && (fn === undefined || h.fn === fn));
    for (const hold of released) this.#holds.splice(this.#holds.indexOf(hold), 1);
    const conns = new Set(released.flatMap((h) => (h.conn === undefined ? [] : [h.conn])));
    for (const conn of conns) conn.release();
    return conns.size;
  }

  /**
   * Moves the virtual clock, and resolves once every connection is on it (review F3): each idle one
   * has confirmed the new time (its SET answered), and each busy one (a transaction, an open
   * extended-protocol cycle, a request unanswered) takes it the moment it is idle, before anything
   * it sends next. Rejects when a connection refused the time or didn't confirm it within `timeoutMs`,
   * and when a statement sent before the step is still running `inFlightMs` into it (review 3 N3):
   * it runs on the old time, so the scenario can't go on as if the step had completed.
   */
  async setClock(instant: string | null, timeoutMs = 10_000, inFlightMs = 3_000): Promise<void> {
    this.clock = instant;
    if (instant !== null) this.clockMoved = true;
    for (const c of this.#connections) c.poke();
    const start = Date.now();
    const deadline = start + timeoutMs;
    for (;;) {
      if (this.clockError !== undefined) throw new Error(`the proxy could not set the clock: ${this.clockError}`);
      // The latest target: a later setClock supersedes this one. A statement the server is still
      // running, sent before the step, runs on the old time and could see what the script does next
      // (a claim taking a task the next tick promotes, with a lease already expired on the new time):
      // wait for its answer too, for up to inFlightMs (one blocked on a lock waits no longer).
      const waitInFlight = Date.now() - start < inFlightMs;
      const running = waitInFlight ? [] : [...this.#connections].filter((c) => c.inFlight);
      if (running.length > 0) {
        const what = running.map((c) => `connection ${c.id}: ${(c.inFlightSql ?? 'a request without a statement').replace(/\s+/g, ' ').slice(0, 200)}`);
        throw new Error(`a statement was still running ${inFlightMs} ms into the clock step, on the old time: ${what.join('; ')}`);
      }
      const behind = [...this.#connections].filter((c) => !c.caughtUp(this.clock) || (waitInFlight && c.inFlight));
      if (behind.length === 0) return;
      if (Date.now() > deadline) throw new Error(`connection(s) ${behind.map((c) => c.id).join(', ')} didn't confirm the clock within ${timeoutMs} ms`);
      await new Promise((resolve) => setTimeout(resolve, 2));
    }
  }

  /** Marks traffic the proxy can't record faithfully: the call (when there is one) and the scenario fail. */
  refuse(conn: number, call: WireCall | undefined, what: string): void {
    if (call !== undefined) call.unsupported ??= what;
    const line = `connection ${conn}: ${what}${call === undefined ? '' : ` (in ${call.sql.slice(0, 80)})`}`;
    if (!this.unsupported.includes(line)) this.unsupported.push(line);
  }

  record(conn: number, app: string, sql: string, params: Array<string | null>): WireCall {
    const call: WireCall = { n: this.calls.length, conn, app, sql, params, results: [], done: false, sent: this.tick(), sentAt: Date.now() };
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
