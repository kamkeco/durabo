// The engine's value profile (core contract, section 4), checked client-side so a bad value fails
// with a clear error naming the field before any round trip. The engine checks again on write.
//
// JavaScript values need care on the way to JSON: JSON.stringify writes NaN and Infinity as null,
// drops functions, throws on BigInt, writes an invalid Date as null and integers beyond 2^53 with
// digits that aren't the integer's. encodeJson rejects all of those instead of changing the data.

import { ValueProfileError } from './errors.ts';

/** A JSON value as the engine stores it. */
export type JsonValue = null | boolean | number | string | JsonValue[] | { [key: string]: JsonValue };

export const PROTOCOL = 1;
export const MAX_BATCH = 1000;
export const MAX_JSON_BYTES = 1_048_576;
export const MAX_ERROR_BYTES = 65_536;
export const MAX_HEADERS_BYTES = 16_384;
export const MAX_DEPTH = 64;
export const MAX_DURATION_MS = 3_153_600_000_000;
export const MAX_RETRY_DELAY_MS = 604_800_000;
export const MIN_LEASE_MS = 1_000;
export const MAX_LEASE_MS = 3_600_000;
const MIN_TIME_MS = Date.UTC(1970, 0, 1);
const MAX_TIME_MS = Date.UTC(9999, 11, 31);
const NAME = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
const ISO = /^(\d{4})-(\d{2})-(\d{2})[Tt ](\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,9}))?)?(?:[Zz]|([+-])(\d{2})(?::?(\d{2}))?)$/;
const LONE_SURROGATE = /[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/;
const encoder = new TextEncoder();

export function utf8Bytes(text: string): number {
  return encoder.encode(text).length;
}

/** Queue and task names: `^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`. */
export function checkName(field: string, value: unknown): string {
  if (typeof value !== 'string' || !NAME.test(value)) {
    throw new ValueProfileError(field, 'must match ^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$');
  }
  return value;
}

/** Step names (255 bytes), idempotency keys (512): UTF-8 text without NUL, at least one byte. */
export function checkText(field: string, value: unknown, maxBytes: number): string {
  if (typeof value !== 'string') throw new ValueProfileError(field, 'must be a string');
  checkString(field, value);
  const bytes = utf8Bytes(value);
  if (bytes < 1 || bytes > maxBytes) throw new ValueProfileError(field, `must be text of 1 to ${maxBytes} bytes (got ${bytes})`);
  return value;
}

function checkString(field: string, value: string): void {
  if (value.includes('\u0000')) throw new ValueProfileError(field, 'PostgreSQL text and JSON strings can\'t hold the NUL character');
  if (LONE_SURROGATE.test(value)) throw new ValueProfileError(field, 'contains a lone UTF-16 surrogate, which isn\'t valid UTF-8');
}

export function checkInt(field: string, value: unknown, min: number, max: number): number {
  if (typeof value !== 'number' || !Number.isInteger(value) || value < min || value > max) {
    throw new ValueProfileError(field, `must be an integer from ${min} to ${max}`);
  }
  return value;
}

/** A duration in whole milliseconds, from 0 to 100 years. */
export function checkDuration(field: string, value: unknown): number {
  return checkInt(field, value, 0, MAX_DURATION_MS);
}

/** A lease, in milliseconds: 1 s to 1 h. */
export function checkLease(field: string, value: unknown): number {
  return checkInt(field, value, MIN_LEASE_MS, MAX_LEASE_MS);
}

/**
 * A timestamp for the engine: a valid Date, or ISO 8601 text with a UTC offset or Z (text without
 * one would depend on the session's time zone), from 1970-01-01T00:00:00Z to 9999-12-31T00:00:00Z
 * inclusive, the whole instant compared, fraction and offset included. Text must name a real date
 * and time (no February 30, no hour 24, no second 60) and an offset within ±15:59. Returns UTC ISO
 * 8601 text with Z, keeping any fraction of a second beyond milliseconds.
 */
export function checkTimestamp(field: string, value: unknown): string {
  let ms: number;
  let fraction = '';
  if (read(field, () => value instanceof Date)) {
    ms = read(field, () => (value as Date).getTime());
    if (Number.isNaN(ms)) throw new ValueProfileError(field, 'is an invalid Date');
  } else if (typeof value === 'string') {
    const m = ISO.exec(value);
    if (m === null) throw new ValueProfileError(field, 'must be an ISO 8601 timestamp with a UTC offset or Z');
    const [year, month, day, hour, minute, second] = m.slice(1, 7).map((part) => Number(part ?? '0')) as [number, number, number, number, number, number];
    const date = new Date(0);
    date.setUTCFullYear(year, month - 1, day); // not Date.UTC, which reads years 0-99 as 1900-1999
    date.setUTCHours(hour, minute, second, 0);
    const parts = [date.getUTCFullYear(), date.getUTCMonth() + 1, date.getUTCDate(), date.getUTCHours(), date.getUTCMinutes(), date.getUTCSeconds()];
    if (parts.some((part, i) => part !== [year, month, day, hour, minute, second][i])) {
      throw new ValueProfileError(field, 'is not a real date and time (a day the month doesn\'t have, an hour past 23, a second past 59...)');
    }
    let offsetMinutes = 0;
    if (m[8] !== undefined) {
      const hours = Number(m[9]);
      const minutes = Number(m[10] ?? '0');
      if (hours > 15 || minutes > 59) throw new ValueProfileError(field, 'has a UTC offset outside ±15:59');
      offsetMinutes = (m[8] === '-' ? -1 : 1) * (hours * 60 + minutes);
    }
    ms = date.getTime() - offsetMinutes * 60_000;
    fraction = m[7] ?? '';
  } else {
    throw new ValueProfileError(field, 'must be a Date or an ISO 8601 timestamp with a UTC offset or Z');
  }
  // The whole instant: at the upper bound, any fraction of a second past it is too late.
  if (ms < MIN_TIME_MS || ms > MAX_TIME_MS || (ms === MAX_TIME_MS && /[1-9]/.test(fraction))) {
    throw new ValueProfileError(field, 'must be from 1970-01-01T00:00:00Z to 9999-12-31T00:00:00Z');
  }
  const iso = new Date(ms).toISOString(); // whole seconds here when parsed from text
  return fraction === '' ? iso : `${iso.slice(0, 19)}.${fraction}Z`;
}

/** Headers: an object of string to string, at most 16 KiB as JSON. */
export function checkHeaders(field: string, value: unknown): Record<string, string> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new ValueProfileError(field, 'must be an object of string to string');
  }
  const out: Record<string, string> = {};
  for (const key of read(field, () => Object.keys(value))) {
    const item = read(`${field}.${key}`, () => (value as Record<string, unknown>)[key]);
    if (typeof item !== 'string') throw new ValueProfileError(`${field}.${key}`, 'must be a string');
    own(out, key, item); // an own __proto__ key stays a key
  }
  encodeJson(field, out, MAX_HEADERS_BYTES);
  return out;
}

/** Defines an own enumerable property: assignment would set the prototype for `__proto__`. */
function own(target: object, key: string, value: unknown): void {
  Object.defineProperty(target, key, { value, enumerable: true, writable: true, configurable: true });
}

/** Runs `get` (a getter, a toJSON method, a proxy trap); a throw becomes a ValueProfileError for `path`. */
function read<T>(path: string, get: () => T, what = 'reading it threw (a getter or a proxy trap)'): T {
  try {
    return get();
  } catch (err) {
    if (err instanceof ValueProfileError) throw err;
    throw new ValueProfileError(path, what);
  }
}

/**
 * Encodes `value` as JSON text the engine accepts, or throws a ValueProfileError naming the path
 * to the bad value. Rules: nesting at most 64 containers; strings without NUL or lone
 * surrogates; numbers finite, and integers within ±(2^53 − 1); no BigInt, Map, Set, function or
 * symbol (encode them yourself); a Date must be valid (it becomes ISO 8601 text with Z); and at
 * most `maxBytes` as PostgreSQL writes the jsonb out. `undefined` follows JSON.stringify: absent in
 * an object, null in an array or at the top; so does an array's hole (null). A getter, a toJSON
 * method or a proxy trap that throws is a ValueProfileError too.
 */
export function encodeJson(field: string, value: unknown, maxBytes = MAX_JSON_BYTES): string {
  const state = { extra: 0, seen: new Set<object>(), maxBytes };
  const text = write(field, value, 0, state, '') ?? 'null';
  const bytes = utf8Bytes(text) + state.extra;
  if (bytes > maxBytes) throw new ValueProfileError(field, `must be at most ${maxBytes} bytes as JSON text (got ${bytes})`);
  return text;
}

/** Encodes and parses back: what a reader of the stored value gets. */
export function toJsonValue(field: string, value: unknown, maxBytes = MAX_JSON_BYTES): JsonValue {
  return JSON.parse(encodeJson(field, value, maxBytes)) as JsonValue;
}

interface WriteState {
  /** Bytes PostgreSQL's jsonb text has beyond ours: a space after each ':' and ',', expanded exponents. */
  extra: number;
  seen: Set<object>;
  readonly maxBytes: number;
}

function write(path: string, value: unknown, level: number, state: WriteState, key: string): string | undefined {
  if (value !== null && typeof value === 'object') {
    const subject = value;
    const toJSON = read(path, () => (subject as { toJSON?: unknown }).toJSON);
    if (typeof toJSON === 'function') {
      if (read(path, () => subject instanceof Date && Number.isNaN(subject.getTime()))) throw new ValueProfileError(path, 'is an invalid Date');
      value = read(path, () => (toJSON as (key: string) => unknown).call(subject, key), 'its toJSON method threw');
    }
  }
  switch (typeof value) {
    case 'undefined':
      return undefined;
    case 'boolean':
      return value ? 'true' : 'false';
    case 'string':
      checkString(path, value);
      return JSON.stringify(value);
    case 'number':
      return writeNumber(path, value, state);
    case 'bigint':
      throw new ValueProfileError(path, 'is a BigInt, which JSON can\'t carry exactly: encode it as a string (or a safe integer)');
    case 'function':
    case 'symbol':
      throw new ValueProfileError(path, `is a ${typeof value}, which JSON can't carry`);
    default:
      break;
  }
  if (value === null) return 'null';
  const obj = value as object;
  if (level >= MAX_DEPTH) throw new ValueProfileError(path, `must not nest deeper than ${MAX_DEPTH} levels`);
  const kind = read(path, () => (obj instanceof Map ? 'Map' : obj instanceof Set ? 'Set' : obj instanceof WeakMap ? 'WeakMap' : obj instanceof WeakSet ? 'WeakSet' : null));
  if (kind !== null) throw new ValueProfileError(path, `is a ${kind}, which JSON.stringify would turn into {}: convert it to an object or an array`);
  if (state.seen.has(obj)) throw new ValueProfileError(path, 'is a circular reference');
  state.seen.add(obj);
  try {
    if (read(path, () => Array.isArray(obj))) {
      // Every index, holes included: a hole is null, as JSON.stringify writes it.
      const length = read(path, () => (obj as unknown[]).length);
      if (length > state.maxBytes) throw new ValueProfileError(path, `must be at most ${state.maxBytes} bytes as JSON text`);
      const parts: string[] = [];
      for (let i = 0; i < length; i += 1) {
        const sub = `${path}[${i}]`;
        const item = read(sub, () => (obj as unknown[])[i]);
        parts.push(write(sub, item, level + 1, state, String(i)) ?? 'null');
      }
      state.extra += Math.max(0, parts.length - 1);
      return `[${parts.join(',')}]`;
    }
    const parts: string[] = [];
    for (const k of read(path, () => Object.keys(obj))) {
      const sub = /^[A-Za-z_$][\w$]*$/.test(k) ? `${path}.${k}` : `${path}[${JSON.stringify(k)}]`;
      checkString(sub, k);
      const item = read(sub, () => (obj as Record<string, unknown>)[k]);
      const text = write(sub, item, level + 1, state, k);
      if (text !== undefined) parts.push(`${JSON.stringify(k)}:${text}`);
    }
    state.extra += parts.length + Math.max(0, parts.length - 1);
    return `{${parts.join(',')}}`;
  } finally {
    state.seen.delete(obj);
  }
}

function writeNumber(path: string, value: number, state: WriteState): string {
  if (!Number.isFinite(value)) throw new ValueProfileError(path, `is ${value}: numbers must be finite`);
  if (Math.abs(value) > Number.MAX_SAFE_INTEGER) {
    throw new ValueProfileError(path, 'is too large: numbers must be within ±(2^53 − 1), 9007199254740991; encode larger ones as strings');
  }
  const text = JSON.stringify(value);
  // PostgreSQL writes numbers out in full: 1.5e-7 is stored and shown as 0.00000015.
  const exp = /^(-?)(\d)(?:\.(\d+))?e-(\d+)$/.exec(text);
  if (exp) {
    const digits = 1 + (exp[3]?.length ?? 0);
    const full = (exp[1] ?? '').length + 2 + (Number(exp[4]) - 1) + digits;
    state.extra += full - text.length;
  }
  return text;
}

/** A retry policy for tasks (enqueue options) and for the engine: `delay` after each failure. */
export type RetryPolicy =
  | { readonly kind: 'none' }
  | { readonly kind: 'fixed'; readonly delayMs: number }
  | {
      readonly kind: 'exponential';
      readonly baseMs: number;
      /** 1–10, default 2. */
      readonly factor?: number;
      /** Default 7 days. */
      readonly maxMs?: number;
      /** 0–1: up to this fraction is taken off each delay. Default 0. */
      readonly jitter?: number;
    };

/** The engine's JSON form of a retry policy. */
export function retryPolicyJson(field: string, policy: RetryPolicy): JsonValue {
  switch (policy.kind) {
    case 'none':
      return { kind: 'none' };
    case 'fixed':
      return { kind: 'fixed', delay_ms: checkInt(`${field}.delayMs`, policy.delayMs, 0, MAX_RETRY_DELAY_MS) };
    case 'exponential': {
      const out: { [key: string]: JsonValue } = { kind: 'exponential', base_ms: checkInt(`${field}.baseMs`, policy.baseMs, 0, MAX_RETRY_DELAY_MS) };
      if (policy.factor !== undefined) out.factor = checkFactor(`${field}.factor`, policy.factor, 1, 10);
      if (policy.maxMs !== undefined) out.max_ms = checkInt(`${field}.maxMs`, policy.maxMs, 0, MAX_RETRY_DELAY_MS);
      if (policy.jitter !== undefined) out.jitter = checkFactor(`${field}.jitter`, policy.jitter, 0, 1);
      return out;
    }
    default:
      throw new ValueProfileError(`${field}.kind`, 'must be none, fixed or exponential');
  }
}

export function checkFactor(field: string, value: unknown, min: number, max: number): number {
  if (typeof value !== 'number' || !Number.isFinite(value) || value < min || value > max) {
    throw new ValueProfileError(field, `must be a number from ${min} to ${max}`);
  }
  return value;
}
