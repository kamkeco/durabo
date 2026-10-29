// Reading thrown values without trusting them. Anything can be thrown, including errors whose
// getters, toString or Symbol.toPrimitive throw, and Proxies whose traps throw (even `instanceof`
// runs one). Every read here is guarded, accepts only primitive strings, and falls back to static
// text without touching the value again.

const encoder = new TextEncoder();

/** `read()`, or `fallback` if it throws. */
export function guard<T>(read: () => T, fallback: T): T {
  try {
    return read();
  } catch {
    return fallback;
  }
}

/** A property, read through getters and traps that may throw; undefined if one does. */
export function prop(value: unknown, key: string): unknown {
  if ((typeof value !== 'object' && typeof value !== 'function') || value === null) return undefined;
  return guard(() => (value as Record<string, unknown>)[key], undefined);
}

/** A string property, or undefined (never a converted object). */
export function textProp(value: unknown, key: string): string | undefined {
  const found = prop(value, key);
  return typeof found === 'string' ? found : undefined;
}

export function isError(value: unknown): value is Error {
  return guard(() => value instanceof Error, false);
}

/** Strings PostgreSQL can store: NUL and lone surrogates replaced. */
export function cleanText(text: string): string {
  return text.replace(/\u0000/g, '\uFFFD').replace(/[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/g, '\uFFFD');
}

/** At most `maxBytes` of UTF-8, cut on a code point, with an ellipsis when cut. */
export function truncate(text: string, maxBytes: number): string {
  if (encoder.encode(text).length <= maxBytes) return text;
  let out = '';
  let bytes = 0;
  for (const ch of text) {
    const size = encoder.encode(ch).length;
    if (bytes + size > maxBytes - 3) break;
    out += ch;
    bytes += size;
  }
  return `${out}…`;
}

/** Bounded, storable text. */
export function bounded(text: string, maxBytes: number): string {
  return truncate(cleanText(text), maxBytes);
}

/**
 * The type of anything thrown: an error's `name`, an object's constructor name, or `typeof`.
 * Never throws; at most 200 bytes.
 */
export function typeOf(value: unknown): string {
  if (value === null) return 'null';
  if (typeof value !== 'object' && typeof value !== 'function') return typeof value;
  const name = textProp(value, 'name');
  if (name !== undefined && name !== '' && typeof value === 'object') return bounded(name, 200);
  const ctor = textProp(prop(value, 'constructor'), 'name');
  return bounded(ctor !== undefined && ctor !== '' ? ctor : typeof value, 200);
}

/**
 * The message of anything thrown: an error's `message`, a primitive's text, a symbol's
 * description; empty for other objects and functions (no toString runs). Never throws.
 */
export function messageOf(value: unknown, maxBytes = 8000): string {
  switch (typeof value) {
    case 'string':
      return bounded(value, maxBytes);
    case 'number':
    case 'boolean':
    case 'bigint':
    case 'undefined':
      return String(value);
    case 'symbol':
      return bounded(guard(() => value.description ?? '', ''), maxBytes);
    default:
      return value === null ? 'null' : bounded(textProp(value, 'message') ?? '', maxBytes);
  }
}

/** `type: message` of anything thrown, for log lines. Never throws. */
export function describeThrown(value: unknown, maxBytes = 1000, debugValues = false): string {
  // PostgreSQL's decoding errors quote the value they couldn't decode: its SQLSTATE instead.
  const code = debugValues ? undefined : textProp(value, 'code');
  const fixed = code === undefined ? undefined : DECODING.get(code);
  if (fixed !== undefined) return `${typeOf(value)}: ${fixed} (SQLSTATE ${code})`;
  const message = messageOf(value, maxBytes);
  return message === '' ? typeOf(value) : `${typeOf(value)}: ${message}`;
}

/**
 * PostgreSQL's input-decoding SQLSTATEs, whose messages quote the value that failed: the SDK's logs
 * and errors carry the SQLSTATE and this fixed description instead of the message, unless
 * debugValues is on (coordinator decision). Other engine errors keep their message.
 */
export const DECODING: ReadonlyMap<string, string> = new Map([
  ['22P02', 'invalid text representation'],
  ['22P05', 'a character the database encoding can\'t represent'],
  ['22021', 'a byte sequence invalid in the database encoding'],
  ['22003', 'a number out of range'],
  ['22007', 'an invalid date or time format'],
  ['22008', 'a date or time field out of range'],
]);

/** How much of a thrown value's message, and of its stack's frames, a log record carries. */
export const LOG_MESSAGE_BYTES = 2000;
const LOG_STACK_BYTES = 4000;

/**
 * A thrown value for the logs: `type: message`, the message cut at 2,000 bytes, and the frames of
 * its stack (without the message the stack repeats) cut at 4,000. A database error's DETAIL, HINT,
 * CONTEXT and query only with `debugValues`: they may quote the values. Never throws.
 */
export function forLog(value: unknown, debugValues: boolean): { text: string; stack?: string } {
  let text = describeThrown(value, LOG_MESSAGE_BYTES, debugValues);
  if (debugValues) {
    for (const key of ['detail', 'hint', 'where', 'internalQuery']) {
      const extra = textProp(value, key);
      if (extra !== undefined && extra !== '') text += `; ${key}: ${bounded(extra, LOG_MESSAGE_BYTES)}`;
    }
  }
  const stack = textProp(value, 'stack');
  const at = stack === undefined ? -1 : stack.search(/^ +at /m);
  return stack === undefined || at < 0 ? { text } : { text, stack: bounded(stack.slice(at), LOG_STACK_BYTES) };
}
