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
export function describeThrown(value: unknown, maxBytes = 1000): string {
  const message = messageOf(value, maxBytes);
  return message === '' ? typeOf(value) : `${typeOf(value)}: ${message}`;
}
