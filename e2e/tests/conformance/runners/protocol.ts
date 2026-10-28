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
}

export interface StartCommand {
  type: 'start';
  protocol: number;
  database_url: string;
  worker: WorkerOptions;
  handlers: Record<string, Instruction[]>;
}

export type Command =
  | StartCommand
  | { type: 'enqueue'; id: number; queue: string; task: string; payload?: unknown; options?: Record<string, unknown> }
  | { type: 'cancel'; id: number; task_id: string }
  | { type: 'continue'; id: number }
  | { type: 'stop'; id: number };

/** Where a runner stops to ask the suite whether to go on (the suite may kill it there instead). */
export type KillPoint =
  | 'after_claim' | 'before_step' | 'after_effect' | 'after_checkpoint' | 'before_sleep' | 'after_sleep'
  | 'before_complete' | 'after_complete' | 'before_fail' | 'after_fail';

export type HandlerOutcome = 'completed' | 'failed' | 'suspended' | 'lease_lost' | 'cancelled' | 'released' | 'quarantined' | 'aborted';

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

  /** Reports a kill point and returns once the suite says go on. The suite may kill us instead. */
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
 * their exact digits; {"$timestamp"} becomes UTC ISO 8601 text with microseconds and Z, as the
 * engine writes timestamps; {"$absent"} drops the member; {"$object"} is an object whose keys are
 * taken literally. NaN and the infinities have no JSON form, so they are refused here.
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
      case '$timestamp': {
        const ms = typeof inner === 'string' ? Date.parse(inner) : Number.NaN;
        if (Number.isNaN(ms)) throw new ValueProfileError(`${path}: ${String(inner)} is not a timestamp`);
        return JSON.stringify(new Date(ms).toISOString().replace(/Z$/, '000Z'));
      }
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

function encodeObject(value: Record<string, unknown>, path: string, literal: boolean): string {
  const members: string[] = [];
  for (const [k, v] of Object.entries(value)) {
    const text = literal ? JSON.stringify(v) : encodeTagged(v, `${path}.${k}`);
    if (text !== undefined) members.push(`${JSON.stringify(k)}:${text}`);
  }
  return `{${members.join(',')}}`;
}

const MAX_DURATION_MS = 3_153_600_000_000; // 100 years (contract section 4)
const MIN_INSTANT = Date.parse('1970-01-01T00:00:00Z');
const MAX_INSTANT = Date.parse('9999-12-31T00:00:00Z');

/**
 * A duration in milliseconds from the tagged encoding, checked against the value profile here,
 * before the operation takes a sequence number: an integer from 0 to 100 years.
 */
export function durationMs(value: unknown, path: string): number {
  let text: string | undefined;
  if (typeof value === 'number') text = String(value);
  else if (value !== null && typeof value === 'object') {
    const tagged = value as Record<string, unknown>;
    text = typeof tagged.$int === 'string' ? tagged.$int : typeof tagged.$float === 'string' ? tagged.$float : undefined;
  }
  const n = Number(text);
  if (text === undefined || !Number.isInteger(n) || n < 0 || n > MAX_DURATION_MS) {
    throw new ValueProfileError(`${path}: must be an integer from 0 to ${MAX_DURATION_MS}, not ${text ?? 'that'}`);
  }
  return n;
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
