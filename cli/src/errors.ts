// Every failure the CLI reports: a message, a fix, and a documented exit code (docs/cli.md). The
// top-level handler (main.ts) turns any error into one of these, so no stack trace ever reaches
// the user.

import { isConnectionError, ProtocolMismatchError, sqlstate, ValueProfileError } from 'ripresa/admin';

import { passFileTrouble } from './pgpass.ts';

export const EXIT = {
  /** Done; `doctor` found no problem. */
  ok: 0,
  /** `doctor` found at least one problem. */
  problems: 1,
  /** The command line is wrong: an unknown command or flag, a missing or invalid argument. */
  usage: 2,
  /** PostgreSQL can't be reached or used: refused, unknown host, authentication, timeout. */
  connection: 3,
  /** The database has no Ripresa engine, a partial one, or one of another protocol. */
  schema: 4,
  /** The connecting role may not do this (SQLSTATE 42501): its Ripresa role mapping. */
  permission: 5,
  /** The task or schedule doesn't exist. */
  notFound: 6,
  /** `migrate`: another session holds the migration lock (6 too: no other command can meet it). */
  held: 6,
  /** The engine refused the action in the target's current state (resume a running task...); a migration step failed. */
  refused: 7,
  /** A bug in the CLI: anything unexpected. */
  internal: 70,
  /** Interrupted (Ctrl-C, SIGINT), once its sessions have ended (stop.ts); or after 5 s, naming those that haven't; or saying it couldn't confirm their end, when the stop's second connection failed. */
  interrupted: 130,
  /** Stopped by SIGTERM, likewise. */
  terminated: 143,
} as const;

export type ExitCode = (typeof EXIT)[keyof typeof EXIT];
export type ErrorKind = 'usage' | 'connection' | 'schema' | 'permission' | 'not_found' | 'held' | 'refused' | 'internal' | 'interrupted' | 'terminated';

const EXIT_OF: Record<ErrorKind, ExitCode> = {
  usage: EXIT.usage,
  connection: EXIT.connection,
  schema: EXIT.schema,
  permission: EXIT.permission,
  not_found: EXIT.notFound,
  held: EXIT.held,
  refused: EXIT.refused,
  internal: EXIT.internal,
  interrupted: EXIT.interrupted,
  terminated: EXIT.terminated,
};

export class CliError extends Error {
  override name = 'CliError';
  readonly kind: ErrorKind;
  readonly fix: string | undefined;
  readonly exit: ExitCode;

  constructor(kind: ErrorKind, message: string, fix?: string) {
    super(message);
    this.kind = kind;
    this.fix = fix;
    this.exit = EXIT_OF[kind];
  }
}

export function usage(message: string, fix = 'run `ripresa help` for the commands and their flags'): CliError {
  return new CliError('usage', message, fix);
}

/** Where the CLI was connecting, for messages: host, port, database and user, never a password. */
export interface Target {
  readonly description: string;
  readonly role: string;
  /** Where the settings came from: --url, RIPRESA_URL, PG* variables or the defaults. */
  readonly source: string;
}

const NETWORK: Record<string, string> = {
  ECONNREFUSED: 'connection refused',
  ENOTFOUND: 'unknown host',
  EAI_AGAIN: 'the host name could not be resolved',
  ETIMEDOUT: 'the connection timed out',
  EHOSTUNREACH: 'host unreachable',
  ENETUNREACH: 'network unreachable',
  ECONNRESET: 'the connection was reset',
  EPIPE: 'the connection was closed',
  ENOENT: 'no such socket',
};

/** A Node error from connecting: ENOENT only counts for a socket path. */
function isNetwork(err: Error): boolean {
  const { code, syscall } = err as { code?: unknown; syscall?: unknown };
  if (typeof code !== 'string' || NETWORK[code] === undefined) return false;
  return code !== 'ENOENT' || syscall === 'connect';
}

function messageOf(err: unknown): string {
  if (err instanceof AggregateError && err.errors.length > 0) return err.errors.map(messageOf).join('; ');
  if (err instanceof Error) {
    const code = (err as { code?: unknown }).code;
    if (isNetwork(err) && typeof code === 'string') return `${NETWORK[code]} (${err.message})`;
    return err.message || err.name;
  }
  return String(err);
}

function networkCode(err: unknown): string | undefined {
  if (err instanceof AggregateError) return err.errors.map(networkCode).find((c) => c !== undefined);
  if (!(err instanceof Error) || !isNetwork(err)) return undefined;
  return (err as { code?: string }).code;
}

const GRANT_FIX = (role: string) =>
  `map the role to a Ripresa role, as the engine's owner: select * from ripresa_v1.configure_grants('{"observer": ["${role}"]}') ` +
  `for reads, or "administrator" to cancel, resume and pause too; \`ripresa doctor\` lists what the role holds`;

/** When an error happened: while connecting, or during a command on a connection already made. */
export type Phase = 'connect' | 'command';

/** Any error, as a CliError with a message and a fix. */
export function toCliError(err: unknown, target?: Target, phase?: Phase): CliError {
  if (err instanceof CliError) return err;
  const where = target === undefined ? '' : ` at ${target.description}`;
  const state = sqlstate(err);
  const text = messageOf(err);
  if (err instanceof ValueProfileError) return usage(`${err.field}: ${err.problem}`, 'correct the value and run the command again');
  // At connect, these come from the settings the URL's options (or PGOPTIONS) pass with -c.
  if (phase === 'connect' && (state === '22023' || state === '22P02' || state === '42704')) {
    return usage(`PostgreSQL refused a setting${where} (settings from ${target?.source ?? 'the defaults'}): ${text}`,
      'check the options parameter of the URL (options=-c name=value) and PGOPTIONS: each must name a setting PostgreSQL knows, with a value it accepts');
  }
  if (err instanceof ProtocolMismatchError || state === 'RP002') {
    return new CliError('schema', `incompatible Ripresa engine${where}: ${text}`, 'use a CLI of the same release as the engine; `ripresa doctor` shows both versions');
  }
  if (state === '3F000' || (state === '42883' && /ripresa(_v1)?\./.test(text))) {
    return new CliError('schema', `no usable Ripresa engine${where}: ${text}`,
      'install the engine with `ripresa migrate` (see what it would do with --dry-run); `ripresa doctor` checks the install');
  }
  if (state === '42501') {
    return new CliError('permission', `permission denied${where}: ${text}`, GRANT_FIX(target?.role ?? '<role>'));
  }
  if (state === '28P01' || /password authentication failed|SASL|client password must be a string/i.test(text)) {
    const file = passFileTrouble();
    return new CliError('connection', `authentication failed${where} for role ${target?.role ?? '?'}: ${text}`,
      `check the user and password in --url or RIPRESA_URL, or PGUSER, PGPASSWORD and ~/.pgpass${file === undefined ? '' : `; the ${file.problem}: ${file.fix}`}`);
  }
  if (state === '28000') {
    return new CliError('connection', `PostgreSQL refused the role${where}: ${text}`, 'check the user name, and that pg_hba.conf lets it connect from this host');
  }
  if (state === '3D000') {
    return new CliError('connection', `no such database${where}: ${text}`, 'check the database name in --url, RIPRESA_URL or PGDATABASE');
  }
  if (state === '57014') {
    return new CliError('connection', `PostgreSQL cancelled the statement${where}: ${text}`,
      'run it again; if it keeps timing out, look for a transaction holding the rows it needs (pg_stat_activity), the server\'s load, and statement_timeout');
  }
  if (state === '55P03') {
    return new CliError('connection', `a lock it needs is held${where}: ${text}`, 'another transaction holds the rows: run it again once that transaction ends (pg_stat_activity shows it)');
  }
  if (state === '25006') {
    return new CliError('connection', `the server${where} is read-only: ${text}`, 'connect to the primary, not a standby');
  }
  // A queue's max_outstanding refused a new task (contract, "Flow control (E09)"): tasks rerun's.
  if (state === 'RP001') {
    return new CliError('refused', `the queue refused the new task${where}: ${text}`,
      'the queue holds as many outstanding tasks as its max_outstanding allows: run the command again once some finish, or raise the limit (ripresa queues set <queue> max_outstanding=<n>)');
  }
  if (state !== undefined && /^(08|53|57P0)/.test(state)) {
    return new CliError('connection', `PostgreSQL${where} is unavailable: ${text}`, 'check the server, then run the command again');
  }
  if (/ssl|tls/i.test(text) && /support|handshake|certificate|self.signed|wrong version/i.test(text)) {
    return new CliError('connection', `TLS failed${where}: ${text}`, 'match sslmode in the URL to the server: sslmode=require needs a server with TLS, sslmode=disable turns it off');
  }
  if (networkCode(err) !== undefined || isConnectionError(err)) {
    if (phase === 'command') {
      return new CliError('connection', `lost the connection to PostgreSQL${where} during the command: ${text}`,
        'check the server and the network in between (a proxy, pooler or firewall may cut connections), then run the command again; an action in flight may have taken effect, which `ripresa tasks show` or `schedules show` tells');
    }
    const source = target === undefined ? '' : ` (settings from ${target.source})`;
    return new CliError('connection', `cannot connect to PostgreSQL${where}${source}: ${text}`,
      'check that PostgreSQL runs there, then pass --url or set RIPRESA_URL (or PGHOST, PGPORT, PGDATABASE, PGUSER)');
  }
  if (state !== undefined) {
    return new CliError('internal', `PostgreSQL reported an error${where} (SQLSTATE ${state}): ${text}`,
      'this is unexpected: report it with the command you ran and `ripresa version`');
  }
  const name = err instanceof Error ? err.name : typeof err;
  return new CliError('internal', `unexpected ${name}: ${text}`, 'this is a bug in the CLI: report it with the command you ran and `ripresa version`');
}
