// Lossless JSON for the conformance suite: numbers keep their literal text, so 9007199254740993 or
// 1.0 survive a parse, and values compare by meaning (canonical form) rather than by spelling.
// conformance/normalization.md states the rules this file implements.

import { createHash } from 'node:crypto';

/** A JSON number, kept as the text it was written with. */
export class Num {
  constructor(readonly text: string) {}
  toJSON(): never {
    throw new Error('Num reached JSON.stringify: use canonical() instead');
  }
}

export type Json = null | boolean | string | Num | Json[] | JsonObject;
export interface JsonObject {
  [key: string]: Json;
}

export function isObject(value: Json | undefined): value is JsonObject {
  return value !== null && typeof value === 'object' && !Array.isArray(value) && !(value instanceof Num);
}

/** Parses JSON text without losing number precision. Duplicate keys: the last wins, as in jsonb. */
export function parseJson(text: string, source = 'JSON'): Json {
  let i = 0;
  const fail = (what: string): never => {
    throw new Error(`${source}: ${what} at offset ${i}: ${JSON.stringify(text.slice(Math.max(0, i - 20), i + 20))}`);
  };
  const ws = (): void => {
    while (i < text.length && ' \t\n\r'.includes(text[i]!)) i++;
  };
  const value = (): Json => {
    ws();
    const c = text[i];
    if (c === '{') {
      i++;
      const out: JsonObject = Object.create(null) as JsonObject;
      ws();
      if (text[i] === '}') return i++, out;
      for (;;) {
        ws();
        if (text[i] !== '"') fail('expected a key');
        const key = string();
        ws();
        if (text[i++] !== ':') fail('expected :');
        out[key] = value();
        ws();
        const sep = text[i++];
        if (sep === '}') return out;
        if (sep !== ',') fail('expected , or }');
      }
    }
    if (c === '[') {
      i++;
      const out: Json[] = [];
      ws();
      if (text[i] === ']') return i++, out;
      for (;;) {
        out.push(value());
        ws();
        const sep = text[i++];
        if (sep === ']') return out;
        if (sep !== ',') fail('expected , or ]');
      }
    }
    if (c === '"') return string();
    if (text.startsWith('true', i)) return (i += 4), true;
    if (text.startsWith('false', i)) return (i += 5), false;
    if (text.startsWith('null', i)) return (i += 4), null;
    const m = /^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?/.exec(text.slice(i, i + 400));
    if (m === null) return fail('unexpected character');
    i += m[0].length;
    return new Num(m[0]);
  };
  const string = (): string => {
    const start = i;
    i++;
    for (;;) {
      const c = text[i];
      if (c === undefined) fail('unterminated string');
      if (c === '"') break;
      if (c === '\\') i++;
      else if (c! < ' ') fail('control character in string');
      i++;
    }
    i++;
    return JSON.parse(text.slice(start, i)) as string;
  };
  const out = value();
  ws();
  if (i !== text.length) fail('trailing characters');
  return out;
}

/** The shortest exact decimal spelling of a JSON number: 1.0 → 1, 1.50 → 1.5, 1e2 → 100, -0 → 0. */
export function canonicalNumber(text: string): string {
  const m = /^(-?)([0-9]+)(?:\.([0-9]+))?(?:[eE]([+-]?[0-9]+))?$/.exec(text);
  if (m === null) throw new Error(`not a JSON number: ${text}`);
  const negative = m[1] === '-';
  let digits = `${m[2]}${m[3] ?? ''}`;
  let point = m[2]!.length + Number(m[4] ?? 0); // digits before the decimal point
  const lead = /^0*/.exec(digits)![0].length;
  digits = digits.slice(lead);
  point -= lead;
  digits = digits.replace(/0+$/, '');
  if (digits === '') return '0';
  let out: string;
  if (point <= 0) out = `0.${'0'.repeat(-point)}${digits}`;
  else if (point >= digits.length) out = `${digits}${'0'.repeat(point - digits.length)}`;
  else out = `${digits.slice(0, point)}.${digits.slice(point)}`;
  return negative ? `-${out}` : out;
}

/**
 * A JSON string in which every character a reviewer couldn't see or tell apart is escaped:
 * controls, format characters (BOM, bidi marks), line and paragraph separators, combining marks
 * (so "e" + U+0301 doesn't pass for "é"), private-use and unassigned code points.
 */
export function jsonString(text: string): string {
  return JSON.stringify(text).replace(/[\p{Cc}\p{Cf}\p{Zl}\p{Zp}\p{Mn}\p{Co}\p{Cn}]/gu, (ch) =>
    [...ch].map((c) => {
      const units = c.length === 2 ? [c.charCodeAt(0), c.charCodeAt(1)] : [c.charCodeAt(0)];
      return units.map((u) => `\\u${u.toString(16).padStart(4, '0')}`).join('');
    }).join(''));
}

/** Compact JSON with keys in code-point order and numbers in canonical form. */
export function canonical(value: Json): string {
  if (value === null || typeof value === 'boolean') return String(value);
  if (typeof value === 'string') return jsonString(value);
  if (value instanceof Num) return canonicalNumber(value.text);
  if (Array.isArray(value)) return `[${value.map(canonical).join(',')}]`;
  const keys = Object.keys(value).sort();
  return `{${keys.map((k) => `${jsonString(k)}:${canonical(value[k]!)}`).join(',')}}`;
}

/** Converts a plain JS value (from JSON.parse or pg) to Json; numbers must be exact. */
export function fromPlain(value: unknown): Json {
  if (value === null || value === undefined) return null;
  if (typeof value === 'boolean' || typeof value === 'string') return value;
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) throw new Error(`not a JSON number: ${value}`);
    return new Num(String(value));
  }
  if (typeof value === 'bigint') return new Num(value.toString());
  if (value instanceof Num) return value;
  if (Array.isArray(value)) return value.map(fromPlain);
  if (typeof value === 'object') {
    const out: JsonObject = Object.create(null) as JsonObject;
    for (const [k, v] of Object.entries(value)) if (v !== undefined) out[k] = fromPlain(v);
    return out;
  }
  throw new Error(`not JSON: ${typeof value}`);
}

/** Converts Json to a plain JS value; numbers become JS numbers (only for small, exact ones). */
export function toPlain(value: Json): unknown {
  if (value instanceof Num) return Number(value.text);
  if (Array.isArray(value)) return value.map(toPlain);
  if (isObject(value)) return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, toPlain(v)]));
  return value;
}

export function sameJson(a: Json, b: Json): boolean {
  return canonical(a) === canonical(b);
}

/** One golden line: a top-level object keeps the writer's key order (call before args); values inside are canonical. */
export function canonicalLine(value: Json): string {
  if (!isObject(value)) return canonical(value);
  return `{${Object.keys(value).map((k) => `${jsonString(k)}:${canonical(value[k]!)}`).join(',')}}`;
}

/**
 * Golden files: objects are expanded down to `expandDepth`; below it every value is one compact
 * canonical line, and arrays at any expanded level list one item per line. A reviewer sees one
 * changed line per changed transition, attempt, checkpoint or call.
 */
export function formatGolden(value: Json, expandDepth = 3, indent = ''): string {
  const inner = `${indent}  `;
  if (Array.isArray(value)) {
    if (value.length === 0) return '[]';
    return `[\n${value.map((v) => `${inner}${canonicalLine(v)}`).join(',\n')}\n${indent}]`;
  }
  if (isObject(value) && expandDepth > 0) {
    const keys = Object.keys(value);
    if (keys.length === 0) return '{}';
    const lines = keys.map((k) => `${inner}${JSON.stringify(k)}: ${formatGolden(value[k]!, expandDepth - 1, inner)}`);
    return `{\n${lines.join(',\n')}\n${indent}}`;
  }
  return canonical(value);
}

/** Builds an object keeping insertion order (golden field order is fixed by the writer). */
export function obj(entries: Array<[string, Json | undefined]>): JsonObject {
  const out: JsonObject = Object.create(null) as JsonObject;
  for (const [k, v] of entries) if (v !== undefined) out[k] = v;
  return out;
}

/**
 * A scenario's long strings, written short: {"$repeat": {"text": "ab", "times": 3}} is "ababab"
 * (scenario-format.md, "Values"). The suite expands them when it loads a scenario, so runners never
 * see the tag. Throws on a malformed one.
 */
export function expandRepeats(value: Json, path = '$'): Json {
  if (Array.isArray(value)) return value.map((v, i) => expandRepeats(v, `${path}[${i}]`));
  if (!isObject(value)) return value;
  const keys = Object.keys(value);
  if (keys.length === 1 && keys[0] === '$repeat') {
    const r = value.$repeat!;
    const times = isObject(r) && r.times instanceof Num ? Number(r.times.text) : NaN;
    if (!isObject(r) || typeof r.text !== 'string' || r.text === '' || !Number.isSafeInteger(times) || times < 0 || r.text.length * times > 4 * 1048576) {
      throw new Error(`${path}: $repeat takes {"text": a non-empty string, "times": a whole number}, at most 4 Mi characters in all`);
    }
    return r.text.repeat(times);
  }
  return obj(keys.map((k) => [k, expandRepeats(value[k]!, `${path}.${k}`)]));
}

/** Strings longer than this are summarized in histories and traces (normalization.md, "Values", rule 5). */
export const LONG_TEXT = 4096;

/** Values, rule 5: a string longer than LONG_TEXT characters becomes "<long text: N characters, sha256 H>". */
export function summarizeLong(value: Json): Json {
  if (typeof value === 'string') {
    if (value.length <= LONG_TEXT) return value;
    return `<long text: ${[...value].length} characters, sha256 ${createHash('sha256').update(value, 'utf8').digest('hex')}>`;
  }
  if (Array.isArray(value)) return value.map(summarizeLong);
  if (!isObject(value)) return value;
  return obj(Object.keys(value).map((k) => [k, summarizeLong(value[k]!)]));
}

/** Numbers a scenario may write plainly: those a double holds exactly, so every runner reads them alike. */
export function checkPlainNumbers(value: Json, path: string): void {
  if (value instanceof Num) {
    const n = Number(value.text);
    if (!Number.isFinite(n) || canonicalNumber(String(n)) !== canonicalNumber(value.text)) {
      throw new Error(`${path}: ${value.text} isn't exact as a double; write {"$int": "${value.text}"} or {"$float": "${value.text}"}`);
    }
    return;
  }
  if (Array.isArray(value)) value.forEach((v, i) => checkPlainNumbers(v, `${path}[${i}]`));
  else if (isObject(value)) for (const [k, v] of Object.entries(value)) checkPlainNumbers(v, `${path}.${k}`);
}
