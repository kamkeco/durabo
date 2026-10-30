// Logging: a small pluggable interface and a console default.
//
// Every lost lease, retry, quarantine, permanent failure and reconnection is logged at warn or
// error, so it reaches stderr with the default logger even when the application configures
// nothing. Pass any object with debug/info/warn/error(message, fields?) to route records elsewhere
// (wrap pino or winston in a few lines). The lease thread can't call it: its records travel to the
// main thread as messages, except the last words before a stuck-handler kill, written to fd 2.

import { describeThrown, isError } from './safe.ts';

export type LogLevel = 'debug' | 'info' | 'warn' | 'error';

/** Structured context of a record: task id, epoch, queue... */
export type LogFields = Readonly<Record<string, unknown>>;

export interface Logger {
  debug(message: string, fields?: LogFields): void;
  info(message: string, fields?: LogFields): void;
  warn(message: string, fields?: LogFields): void;
  error(message: string, fields?: LogFields): void;
}

const RANK: Readonly<Record<LogLevel, number>> = { debug: 10, info: 20, warn: 30, error: 40 };

export interface ConsoleLoggerOptions {
  /** Records below this level are dropped. Default: `RIPRESA_LOG_LEVEL`, or `info`. */
  readonly level?: LogLevel;
  /** The logger's name in each line. Default `ripresa`. */
  readonly name?: string;
  /** Where lines go. Default: process.stderr. */
  readonly write?: (line: string) => void;
}

/**
 * One line per record on stderr: `2026-10-28T13:05:49.360Z WARN ripresa.worker: message {fields}`,
 * then a `stack` field's frames, if any, on the lines after it.
 */
export class ConsoleLogger implements Logger {
  readonly level: LogLevel;
  readonly name: string;
  readonly #write: (line: string) => void;

  constructor(options: ConsoleLoggerOptions = {}) {
    this.level = options.level ?? envLevel() ?? 'info';
    this.name = options.name ?? 'ripresa';
    this.#write = options.write ?? ((line) => process.stderr.write(`${line}\n`));
  }

  child(name: string): ConsoleLogger {
    return new ConsoleLogger({ level: this.level, name: `${this.name}.${name}`, write: this.#write });
  }

  debug(message: string, fields?: LogFields): void {
    this.#log('debug', message, fields);
  }

  info(message: string, fields?: LogFields): void {
    this.#log('info', message, fields);
  }

  warn(message: string, fields?: LogFields): void {
    this.#log('warn', message, fields);
  }

  error(message: string, fields?: LogFields): void {
    this.#log('error', message, fields);
  }

  #log(level: LogLevel, message: string, fields: LogFields | undefined): void {
    if (RANK[level] < RANK[this.level]) return;
    let line = `${new Date().toISOString()} ${level.toUpperCase()} ${this.name}: ${message}`;
    const { stack, ...rest } = fields ?? {};
    if (Object.keys(rest).length > 0) line += ` ${safeJson(rest)}`;
    if (typeof stack === 'string' && stack !== '') line += `\n${stack}`;
    this.#write(line);
  }
}

function envLevel(): LogLevel | undefined {
  const value = process.env.RIPRESA_LOG_LEVEL?.toLowerCase();
  return value === 'debug' || value === 'info' || value === 'warn' || value === 'error' ? value : undefined;
}

function safeJson(fields: LogFields): string {
  try {
    return JSON.stringify(fields, (_key, value: unknown) => {
      if (isError(value)) return describeThrown(value);
      return typeof value === 'bigint' ? value.toString() : value;
    });
  } catch {
    return '{}';
  }
}

/** The running workers' hooks (Worker.asUserCode), each counting a call as running for its attempts. */
const userCodeHooks = new Set<(log: () => void) => void>();

/** Registers a running worker's hook for asUserCode; returns its removal. */
export function addUserCodeHook(hook: (log: () => void) => void): () => void {
  userCodeHooks.add(hook);
  return () => {
    userCodeHooks.delete(hook);
  };
}

/**
 * Runs a call of the application's logger as user code of every worker running in this process: it
 * holds up all their attempts while it runs, whichever App or worker made the record (a worker's
 * logger, an App's producer pool and migrate). With no worker running, it just runs.
 */
export function asUserCode(log: () => void): void {
  let call = log;
  for (const hook of userCodeHooks) {
    const inner = call;
    call = () => hook(inner);
  }
  call();
}

/**
 * The application's logger, run as user code (STATUS: user callbacks are user code): each record
 * goes through `around` (asUserCode), which counts it as running while it's logged. A logger that
 * throws loses that record, and can't break the worker: what it threw is never read, and stderr
 * says so once.
 */
export function userLogger(logger: Logger, around: (log: () => void) => void): Logger {
  let failed = false;
  const at = (level: LogLevel) => (message: string, fields?: LogFields): void => {
    try {
      around(() => logger[level](message, fields));
    } catch {
      if (failed) return;
      failed = true;
      try {
        process.stderr.write(`${new Date().toISOString()} ERROR ripresa: the logger threw; the records it throws on are lost\n`);
      } catch {
        // stderr is gone too
      }
    }
  };
  return { debug: at('debug'), info: at('info'), warn: at('warn'), error: at('error') };
}

/** Names a logger's records (`ripresa.worker`) when it's the console default; others are kept. */
export function childLogger(logger: Logger, name: string): Logger {
  return logger instanceof ConsoleLogger ? logger.child(name) : logger;
}

/**
 * `type: message` of anything thrown, for log lines; never throws (see safe.ts). A PostgreSQL
 * decoding error says its SQLSTATE instead of its message, unless `debugValues` (safe.ts DECODING).
 */
export function describe(err: unknown, debugValues = false): string {
  return describeThrown(err, 1000, debugValues);
}
