// Step failures in checkpoints. A step's checkpoint value is an envelope: {"ok": value}, or
// {"error": {...}} for a failure the handler survived (caught and moved past). A replay throws the
// recorded error again without running the step. To keep `instanceof` working on replay, the
// error's name, message and own properties are recorded, and classes registered with
// registerError() are rebuilt as instances of themselves (without calling their constructor); an
// unregistered class replays as an Error with the same name, message and properties.

import { NonRetryableError, ProtocolMismatchError, RipresaError, StepTimeoutError, ValueProfileError } from './errors.ts';
import { encodeJson, type JsonValue, utf8Bytes } from './profile.ts';
import { cleanText, truncate } from './run.ts';

type ErrorClass = abstract new (...args: never[]) => Error;

const registry = new Map<string, ErrorClass>();

/**
 * Lets a replayed step failure be rebuilt as an instance of `cls` (so `instanceof` works), keyed by
 * `name` (default: the class name). Built-in errors and Ripresa's are registered already.
 */
export function registerError(cls: ErrorClass, name: string = cls.name): void {
  registry.set(name, cls);
}

for (const cls of [Error, TypeError, RangeError, SyntaxError, ReferenceError, EvalError, URIError, AggregateError]) registerError(cls);
for (const cls of [RipresaError, NonRetryableError, StepTimeoutError, ValueProfileError, ProtocolMismatchError]) registerError(cls);

const RESERVED = new Set(['name', 'message', 'stack', 'cause']);

/** The checkpoint form of a step failure: `type` (name), `message`, `class`, own `properties`, `stack`. */
export function serializeError(err: unknown, maxBytes = 32_768): { [key: string]: JsonValue } {
  if (!(err instanceof Error)) {
    return { type: 'Error', class: 'Error', message: truncate(cleanText(String(err)), 8000), properties: { thrown: truncate(cleanText(typeof err), 100) } };
  }
  const properties: { [key: string]: JsonValue } = {};
  for (const key of Object.keys(err)) {
    if (RESERVED.has(key)) continue;
    try {
      properties[cleanText(key)] = JSON.parse(encodeJson(key, (err as unknown as Record<string, unknown>)[key], 8192)) as JsonValue;
    } catch {
      // a property JSON can't carry is left out
    }
  }
  const out: { [key: string]: JsonValue } = {
    type: truncate(cleanText(err.name), 200),
    class: truncate(cleanText(err.constructor?.name ?? 'Error'), 200),
    message: truncate(cleanText(err.message), 8000),
    properties,
  };
  if (utf8Bytes(JSON.stringify(out)) > maxBytes / 2) out.properties = {};
  if (typeof err.stack === 'string') {
    const room = maxBytes - utf8Bytes(JSON.stringify(out)) - 64;
    if (room > 0) out.stack = truncate(cleanText(err.stack), Math.min(room, 8000));
  }
  return out;
}

/** The error a replay throws for a recorded step failure. */
export function rebuildError(recorded: unknown): Error {
  const r = (typeof recorded === 'object' && recorded !== null ? recorded : {}) as Record<string, unknown>;
  const type = typeof r.type === 'string' ? r.type : 'Error';
  const message = typeof r.message === 'string' ? r.message : '';
  const cls = (typeof r.class === 'string' ? registry.get(r.class) : undefined) ?? registry.get(type);
  const err: Error = cls !== undefined ? (Object.create(cls.prototype) as Error) : new Error(message);
  Object.defineProperty(err, 'message', { value: message, writable: true, configurable: true, enumerable: false });
  if (err.name !== type) Object.defineProperty(err, 'name', { value: type, writable: true, configurable: true, enumerable: false });
  const properties = r.properties;
  if (typeof properties === 'object' && properties !== null && !Array.isArray(properties)) Object.assign(err, properties);
  const stack = typeof r.stack === 'string' ? r.stack : `${type}: ${message}\n    (replayed from a checkpoint)`;
  Object.defineProperty(err, 'stack', { value: stack, writable: true, configurable: true, enumerable: false });
  return err;
}
