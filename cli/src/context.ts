// What a command gets: its arguments and flags, typed and checked; its output (a human rendering,
// or one JSON document with --json); and its connections, opened on first use and closed by
// main.ts whatever happens.

import type { Invocation } from './args.ts';
import { connect, type ConnectOptions, type Db, defaultOnBehalfOf, type Settings, settingsFrom } from './db.ts';
import { CliError, usage } from './errors.ts';
import { decodeCursor } from './output.ts';
import { type StopReport, stopSessions } from './stop.ts';

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export class Ctx {
  readonly invocation: Invocation;
  readonly args: readonly string[];
  readonly settings: Settings;
  readonly #open: Db[] = [];
  #main: Promise<Db> | undefined;
  #stopped = false;

  constructor(invocation: Invocation, args: readonly string[], env: NodeJS.ProcessEnv = process.env) {
    this.invocation = invocation;
    this.args = args;
    this.settings = settingsFrom(invocation.url, env);
  }

  get json(): boolean {
    return this.invocation.json;
  }

  str(name: string): string | undefined {
    const v = this.invocation.flags.get(name);
    return typeof v === 'string' ? v : undefined;
  }

  bool(name: string): boolean {
    return this.invocation.flags.get(name) === true;
  }

  int(name: string, min: number, max: number, fallback: number): number {
    const v = this.invocation.flags.get(name);
    if (v === undefined) return fallback;
    if (typeof v !== 'number' || v < min || v > max) throw usage(`--${name} must be an integer from ${min} to ${max}`);
    return v;
  }

  /** A positional argument the spec made required. */
  arg(index: number): string {
    return this.args[index] as string;
  }

  /** A task id argument: a UUID, checked before any round trip. */
  uuid(index: number, what = 'task id'): string {
    const value = this.arg(index);
    if (!UUID.test(value)) throw usage(`${what} ${JSON.stringify(value)} is not a UUID`, 'task ids look like 01a18a70-6b7b-755c-b7fa-d865bff0a949 (`ripresa tasks list` shows them)');
    return value.toLowerCase();
  }

  /** --after, as the JSON text a read function takes, or null for the first page. */
  cursorJson(command: string): string | null {
    const cursor = this.cursor(command);
    return cursor === null ? null : JSON.stringify(cursor);
  }

  /** --after, decoded: the cursor a previous page printed. */
  cursor(command: string): unknown {
    const word = this.str('after');
    if (word === undefined) return null;
    try {
      return decodeCursor(word);
    } catch {
      throw usage(`--after ${JSON.stringify(word)} is not a cursor from \`ripresa ${command}\``, 'pass the cursor the previous page printed, unchanged');
    }
  }

  /** The audit options of an administrative call: on_behalf_of and reason. */
  adminOptions(): Record<string, string> {
    const options: Record<string, string> = {};
    const who = this.str('on-behalf-of') ?? defaultOnBehalfOf();
    if (who !== undefined) options.on_behalf_of = who;
    const reason = this.str('reason');
    if (reason !== undefined) options.reason = reason;
    return options;
  }

  /** The main connection, opened once; `hello` first unless told not to. */
  db(options: ConnectOptions & { hello?: boolean } = {}): Promise<Db> {
    this.#main ??= (async () => {
      const db = await this.open(options);
      if (options.hello !== false) await db.hello();
      return db;
    })();
    return this.#main;
  }

  /** Another connection, closed with the others; none once a signal stopped the command. */
  async open(options: ConnectOptions = {}): Promise<Db> {
    if (this.#stopped) throw new CliError('interrupted', 'the command was stopped by a signal');
    const db = await connect(this.settings, options);
    if (this.#stopped) {
      // Connected after the signal, it has run nothing: closed idle, which the server answers once it has ended it.
      await db.close();
      throw new CliError('interrupted', 'the command was stopped by a signal');
    }
    this.#open.push(db);
    return db;
  }

  /** SIGINT or SIGTERM at `started` (performance.now()): every session stopped and its end confirmed (stop.ts). */
  stop(started: number): Promise<StopReport> {
    this.#stopped = true;
    return stopSessions([...this.#open], this.settings, started);
  }

  out(text: string): void {
    process.stdout.write(`${text}\n`);
  }

  emit(doc: unknown): void {
    process.stdout.write(`${JSON.stringify(doc, null, 2)}\n`);
  }

  async close(): Promise<void> {
    await Promise.all(this.#open.map((db) => db.close()));
  }
}
