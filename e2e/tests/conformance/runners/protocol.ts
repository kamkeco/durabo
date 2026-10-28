// The runner's side of the conformance runner protocol (conformance/runner-protocol.md): JSON
// lines over stdio. The suite writes commands to stdin; the runner writes events to stdout, one
// JSON object per line, and its logs to stderr. Any TypeScript runner can reuse this file; a
// runner in another language implements the same few messages.

import { createInterface } from 'node:readline';

export const PROTOCOL = 1;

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
    const lines = createInterface({ input: process.stdin });
    lines.on('line', (line) => {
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
    });
    // The suite closing stdin means it is gone: so is the runner.
    lines.on('close', () => process.exit(0));
  }

  onCommand(handler: (command: Command) => void): void {
    this.#onCommand = handler;
  }

  emit(event: Record<string, unknown>): void {
    process.stdout.write(`${JSON.stringify(event)}\n`);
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

/** A duration in milliseconds from the tagged encoding, or a ValueProfileError for NaN and infinities. */
export function durationMs(value: unknown, path: string): number | string {
  if (typeof value === 'number') return value;
  if (value !== null && typeof value === 'object') {
    const tagged = value as Record<string, unknown>;
    if (typeof tagged.$int === 'string') return tagged.$int;
    if (typeof tagged.$float === 'string') {
      const n = Number(tagged.$float);
      if (!Number.isFinite(n)) throw new ValueProfileError(`${path}: ${tagged.$float} is not a duration`);
      return tagged.$float;
    }
  }
  throw new ValueProfileError(`${path}: not a duration`);
}
