// The runner's side of the conformance runner protocol (conformance/runner-protocol.md): JSON
// lines over stdio. The suite writes commands to stdin; the runner writes events to stdout, one
// JSON object per line, and its logs to stderr. Any TypeScript runner can reuse this file; a
// runner in another language implements the same few messages.

export const PROTOCOL = 1;

/**
 * One message as one line: JSON with U+2028 and U+2029 escaped, since JSON allows them raw but
 * line readers in several languages (Node's readline among them) end a line there.
 */
export function frame(message: unknown): string {
  return `${JSON.stringify(message).replace(/\u2028/g, '\\u2028').replace(/\u2029/g, '\\u2029')}\n`;
}

export type Instruction = { op: string; [key: string]: unknown };

export interface WorkerOptions {
  queues: string[];
  concurrency: number;
  lease_ms: number;
  poll_ms: number;
  shutdown_grace_ms: number;
  /** E07 (T26): listen for wake-ups, poll_ms the safety poll; absent: poll-only. */
  wake_ups?: boolean;
}

export interface StartCommand {
  type: 'start';
  protocol: number;
  database_url: string;
  worker: WorkerOptions;
  handlers: Record<string, Instruction[]>;
  /** The unit of the SDK duration API the scenario is for (runner-protocol.md, "Commands"): the reference runner emulates it. */
  duration_unit?: 'ms' | 's';
}

export type Command =
  | StartCommand
  | { type: 'enqueue'; id: number; queue: string; task: string; payload?: unknown; options?: Record<string, unknown>; transaction?: 'commit' | 'rollback' }
  | { type: 'cancel'; id: number; task_id: string }
  /** The producer's send (E06): `target` is {"task_id"} or {"queue", "idempotency_key"}; the payload is tagged. */
  | { type: 'send'; id: number; target: Record<string, unknown>; topic: string; payload?: unknown }
  | { type: 'continue'; id: number }
  | { type: 'stop'; id: number };

/** Where a runner stops to ask the suite whether to go on (the suite may kill it there instead). */
export type KillPoint =
  | 'after_claim' | 'before_step' | 'after_effect' | 'after_checkpoint' | 'before_sleep' | 'after_sleep'
  | 'before_complete' | 'after_complete' | 'before_fail' | 'after_fail'
  /** A keep_going handler, which holds here ignoring every stop until the suite continues it (review B3). */
  | 'keep_going';

export type HandlerOutcome = 'completed' | 'failed' | 'suspended' | 'lease_lost' | 'cancelled' | 'released' | 'quarantined' | 'continued' | 'aborted';

/** A value the value profile excludes, refused before anything is sent. */
export class ValueProfileError extends Error {
  override name = 'ValueProfileError';
}

export class Protocol {
  readonly #waiting = new Map<number, () => void>();
  #next = 0;
  #onCommand: (command: Command) => void = () => {};

  constructor() {
    // Lines end at \n only (see frame()).
    let buffer = '';
    process.stdin.setEncoding('utf8');
    process.stdin.on('data', (chunk: string) => {
      buffer += chunk;
      for (let end = buffer.indexOf('\n'); end >= 0; end = buffer.indexOf('\n')) {
        const line = buffer.slice(0, end);
        buffer = buffer.slice(end + 1);
        this.#receive(line);
      }
    });
    // The suite closing stdin means it is gone: so is the runner.
    process.stdin.on('end', () => process.exit(0));
  }

  #receive(line: string): void {
    if (line.trim() === '') return;
    let command: Command;
    try {
      command = JSON.parse(line) as Command;
    } catch {
      this.emit({ event: 'fatal', message: `not a JSON command: ${line.slice(0, 200)}` });
      return;
    }
    if (command.type === 'continue') {
      const resume = this.#waiting.get(command.id);
      this.#waiting.delete(command.id);
      resume?.();
      return;
    }
    this.#onCommand(command);
  }

  onCommand(handler: (command: Command) => void): void {
    this.#onCommand = handler;
  }

  emit(event: Record<string, unknown>): void {
    process.stdout.write(frame(event));
  }

  /**
   * Reports a kill point and returns once the suite says go on. The suite may kill us instead. A
   * `continue` for a hold that ended without one (untilContinuedOrAborted) finds nothing to resume.
   */
  killPoint(point: KillPoint, fields: { task_id: string; attempt: number; op?: number; name?: string }): Promise<void> {
    const id = ++this.#next;
    return new Promise((resolve) => {
      this.#waiting.set(id, resolve);
      this.emit({ event: 'kill_point', id, point, ...fields });
    });
  }
}

/**
 * Encodes a value in the scenario's tagged encoding (conformance/scenario-format.md, "Values") as
 * JSON text, the way an SDK's codec would: plain JSON stays as it is; {"$int"} and {"$float"} keep
 * their exact digits; {"$timestamp"} becomes the string timestampText() makes; {"$absent"} drops
 * the member; {"$object"} is an object whose keys are taken literally. NaN and the infinities have
 * no JSON form, so they are refused here.
 * Returns undefined for an absent value.
 */
export function encodeTagged(value: unknown, path = 'value'): string | undefined {
  if (value === null || typeof value === 'boolean' || typeof value === 'string') return JSON.stringify(value);
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) throw new ValueProfileError(`${path}: ${value} has no JSON form`);
    return JSON.stringify(value);
  }
  if (Array.isArray(value)) return `[${value.map((v, i) => encodeTagged(v, `${path}[${i}]`) ?? 'null').join(',')}]`;
  if (typeof value !== 'object') throw new ValueProfileError(`${path}: not JSON`);
  const tagged = value as Record<string, unknown>;
  const keys = Object.keys(tagged);
  if (keys.length === 1 && keys[0]!.startsWith('$')) {
    const tag = keys[0]!;
    const inner = tagged[tag];
    switch (tag) {
      case '$int':
        if (typeof inner !== 'string' || !/^-?(0|[1-9][0-9]*)$/.test(inner)) throw new Error(`${path}: bad $int`);
        return inner;
      case '$float': {
        if (typeof inner !== 'string') throw new Error(`${path}: bad $float`);
        if (/^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?$/.test(inner)) return inner;
        throw new ValueProfileError(`${path}: ${inner} has no JSON form`);
      }
      case '$timestamp':
        return JSON.stringify(timestampText(inner, path));
      case '$absent':
        return undefined;
      case '$object':
        return encodeObject(inner as Record<string, unknown>, path, true);
      default:
        throw new Error(`${path}: unknown tag ${tag}`);
    }
  }
  return encodeObject(tagged, path, false);
}

/**
 * A timezone-aware timestamp inside a JSON value, written as every SDK codec writes one (STATUS,
 * timestamps in values): ripresa.iso()'s form, UTC with exactly six fractional digits and Z, such
 * as 2026-10-28T14:51:19.760000Z. It reads back as that string. Exact to the microsecond, with no
 * detour through a double; the input must carry Z or an offset, and land in years 0001 to 9999.
 */
export function timestampText(value: unknown, path: string): string {
  const m = typeof value === 'string'
    ? /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,6}))?(?:Z|([+-])(\d{2}):(\d{2}))$/.exec(value)
    : null;
  const refuse = (): never => {
    throw new ValueProfileError(`${path}: ${String(value)} is not a timestamp with Z or an offset, in years 0001 to 9999`);
  };
  if (m === null) return refuse();
  const [y, mo, d, h, mi, s] = m.slice(1, 7).map(Number) as [number, number, number, number, number, number];
  const local = new Date(0);
  local.setUTCFullYear(y, mo - 1, d);
  local.setUTCHours(h, mi, s, 0);
  const fields = [local.getUTCFullYear(), local.getUTCMonth() + 1, local.getUTCDate(), local.getUTCHours(), local.getUTCMinutes(), local.getUTCSeconds()];
  if (fields.some((f, k) => f !== [y, mo, d, h, mi, s][k])) return refuse(); // 2030-02-30, 24:00, :60
  const offsetMin = m[8] === undefined ? 0 : (m[8] === '-' ? -1 : 1) * (Number(m[9]) * 60 + Number(m[10]));
  if (offsetMin <= -24 * 60 || offsetMin >= 24 * 60) return refuse();
  const utc = new Date(local.getTime() - offsetMin * 60_000);
  const year = utc.getUTCFullYear();
  if (year < 1 || year > 9999) return refuse();
  const two = (n: number): string => String(n).padStart(2, '0');
  return `${String(year).padStart(4, '0')}-${two(utc.getUTCMonth() + 1)}-${two(utc.getUTCDate())}T${two(utc.getUTCHours())}:`
    + `${two(utc.getUTCMinutes())}:${two(utc.getUTCSeconds())}.${(m[7] ?? '').padEnd(6, '0')}Z`;
}

function encodeObject(value: Record<string, unknown>, path: string, literal: boolean): string {
  const members: string[] = [];
  for (const [k, v] of Object.entries(value)) {
    const text = literal ? JSON.stringify(v) : encodeTagged(v, `${path}.${k}`);
    if (text !== undefined) members.push(`${JSON.stringify(k)}:${text}`);
  }
  return `{${members.join(',')}}`;
}

const MAX_DURATION_MS = 3_153_600_000_000; // 100 years (contract section 4)

/**
 * The unit of the SDK duration API the reference runner plays (the start command's duration_unit):
 * a millisecond API refuses a fraction of a millisecond; a seconds API rounds it up to whole
 * milliseconds on the wire, as the Python SDK does (scenario-format.md, "Durations").
 */
let durationUnit: 'ms' | 's' = 'ms';

export function setDurationUnit(unit: unknown): void {
  durationUnit = unit === 's' ? 's' : 'ms';
}

function durationText(value: unknown): string | undefined {
  if (typeof value === 'number') return String(value);
  if (value === null || typeof value !== 'object') return undefined;
  const tagged = value as Record<string, unknown>;
  return typeof tagged.$int === 'string' ? tagged.$int : typeof tagged.$float === 'string' ? tagged.$float : undefined;
}

/** A finite, non-negative fraction of a millisecond rounded up, under a seconds API; anything else as it is. */
function roundedUp(n: number): number {
  return durationUnit === 's' && Number.isFinite(n) && n >= 0 && !Number.isInteger(n) ? Math.ceil(n) : n;
}

/** Enqueue options as the API of the runner's duration unit sends them: under a seconds API, each fractional `*_ms` rounded up. */
export function optionsInUnit(options: Record<string, unknown>): Record<string, unknown> {
  if (durationUnit !== 's') return options;
  const up = (v: unknown): unknown => {
    const n = Number(durationText(v));
    return Number.isFinite(n) && n >= 0 && !Number.isInteger(n) ? Math.ceil(n) : v;
  };
  const out: Record<string, unknown> = { ...options };
  if (out.delay_ms !== undefined) out.delay_ms = up(out.delay_ms);
  if (out.deadlines !== null && typeof out.deadlines === 'object' && !Array.isArray(out.deadlines)) {
    out.deadlines = Object.fromEntries(Object.entries(out.deadlines as Record<string, unknown>).map(([k, v]) => [k, k.endsWith('_ms') ? up(v) : v]));
  }
  return out;
}
const MIN_INSTANT = Date.parse('1970-01-01T00:00:00Z');
const MAX_INSTANT = Date.parse('9999-12-31T00:00:00Z');

/**
 * A duration in milliseconds from the tagged encoding, checked against the value profile here,
 * before the operation takes a sequence number: an integer from 0 to 100 years.
 */
export function durationMs(value: unknown, path: string): number {
  const text = durationText(value);
  const n = roundedUp(Number(text));
  if (text === undefined || !Number.isInteger(n) || n < 0 || n > MAX_DURATION_MS) {
    throw new ValueProfileError(`${path}: must be an integer from 0 to ${MAX_DURATION_MS}, not ${text ?? 'that'}`);
  }
  return n;
}

/** A step or wait name, checked before the operation takes a sequence number: UTF-8 without NUL, 1 to 255 bytes. */
export function operationName(value: unknown, path: string): string {
  const bytes = typeof value === 'string' ? Buffer.byteLength(value, 'utf8') : 0;
  // A lone surrogate is a code point of category Cs to a u-mode regex (String#isWellFormed is ES2024, past the SDK's lib).
  if (typeof value !== 'string' || bytes < 1 || bytes > 255 || value.includes('\u0000') || /\p{Cs}/u.test(value)) {
    throw new ValueProfileError(`${path}: must be UTF-8 text without NUL, 1 to 255 bytes`);
  }
  return value;
}

/** An absolute time: ISO 8601 with Z or an offset, from 1970-01-01 to 9999-12-31 (contract section 4). */
export function instant(value: unknown, path: string): string {
  const text = typeof value === 'string' ? value : '';
  const ms = Date.parse(text);
  if (!/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?(Z|[+-]\d{2}:\d{2})$/.test(text) || Number.isNaN(ms) || ms < MIN_INSTANT || ms > MAX_INSTANT) {
    throw new ValueProfileError(`${path}: must be ISO 8601 with Z or an offset, from 1970-01-01 to 9999-12-31`);
  }
  return text;
}
/**
 * A kill point's hold as the SDK testing observer's ends (runner-protocol.md, "Kill points"; round
 * 10, item 2): when the suite continues it, or when `signal`, the attempt's, aborts first (its lease
 * lost, its cancellation reaching the worker, the worker stopping), whichever comes first. It never
 * rejects for the abort: the caller checks its signal next, as after any kill point.
 */
export function untilContinuedOrAborted(held: Promise<void>, signal: AbortSignal): Promise<void> {
  if (signal.aborted) return Promise.resolve();
  return new Promise<void>((resolve, reject) => {
    const done = (): void => {
      signal.removeEventListener('abort', done);
      resolve();
    };
    signal.addEventListener('abort', done, { once: true });
    held.then(done, (error: unknown) => {
      signal.removeEventListener('abort', done);
      reject(error as Error);
    });
  });
}
