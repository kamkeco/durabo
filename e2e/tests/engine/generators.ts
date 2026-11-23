// Value generators shared by the seeded generative tests (generative.e2e.ts, generative-families.e2e.ts):
// JSON values, error objects, retry policies and option objects drawn from both sides of every bound in
// the value profile (core-contract.md section 4), each with whether the profile accepts it.

import { type Rng, nested } from './helpers.ts';

/** Text to send, and whether the value profile accepts it. */
export interface Gen {
  text: string;
  valid: boolean;
  /** Containers nested in a JSON value, for envelopes that add one. */
  depth?: number;
}

export const GOOD_NUMBERS = [
  '0', '-0', '1', '-1', '42', '1.5', '-2.25', '0.1', '1e3', '1E2', '2.5e-3', '-7.25E+2', '9007199254740991',
  '-9007199254740991', '9007199254740990.9', '-9007199254740990.5', '4503599627370495.5', '1e-1000', '1e-400', '5e-324',
  '2.2250738585072014e-308', '123456789.123456789123456789', '0.30000000000000004', '1e15', '99999999999999.99', '1.0',
];
export const BAD_NUMBERS = [
  '9007199254740992', '-9007199254740992', '9007199254740991.5', '9007199254740992.0', '1e16', '1e20',
  '123456789012345678901234567890.5', '1e400', '-1e300',
];
export const STRINGS = ['', 'a', 'é', 'emoji 🎉', 'quote " and \\ backslash', 'tab\tnew\nline', '\u001f', '</script>', 'null', '\u2028', 'x'.repeat(300)];
export const VERSIONS = [1, 2, 2_147_483_647];

export function genString(rng: Rng): string {
  return JSON.stringify(rng.pick(STRINGS) + (rng.chance(0.3) ? String(rng.int(0, 1e6)) : ''));
}

export function genNumber(rng: Rng): string {
  switch (rng.int(0, 3)) {
    case 0:
      return String(rng.int(-9_007_199_254_740, 9_007_199_254_740) * (rng.chance(0.5) ? 1000 : 1));
    case 1:
      return `${rng.int(-999_999, 999_999)}.${rng.int(0, 999_999_999)}e${rng.int(-30, 5)}`;
    default:
      return rng.pick(GOOD_NUMBERS);
  }
}

/** A JSON value in the profile, nested at most `depthLeft` containers deep. */
export function genJson(rng: Rng, depthLeft: number): { text: string; depth: number } {
  const r = rng.next();
  if (depthLeft <= 0 || r < 0.45) {
    const scalar = rng.pick([() => genNumber(rng), () => genString(rng), () => 'true', () => 'false', () => 'null']);
    return { text: scalar(), depth: 0 };
  }
  const items = Array.from({ length: rng.int(0, 4) }, () => genJson(rng, depthLeft - 1));
  const depth = 1 + Math.max(0, ...items.map((i) => i.depth));
  if (r < 0.7) return { text: `[${items.map((i) => i.text).join(', ')}]`, depth };
  const keys = items.map((_, k) => JSON.stringify(`${rng.pick(STRINGS)}${k}`));
  return { text: `{${items.map((i, k) => `${keys[k]}: ${i.text}`).join(', ')}}`, depth };
}

/** A JSON value: in the profile, or with one violation of it. */
export function genValue(rng: Rng): Gen {
  const base = genJson(rng, 4);
  switch (rng.int(0, 11)) {
    case 0:
      return { text: `[${base.text}, ${rng.pick(BAD_NUMBERS)}]`, valid: false };
    case 1:
      return { text: `{"deep": ${nested(64)}}`, valid: false };
    case 2: {
      const depth = rng.int(1, 64);
      return { text: nested(depth), valid: true, depth };
    }
    default:
      return { text: base.text, valid: true, depth: base.depth };
  }
}

/** How many containers a JSON text nests. */
export function jsonDepth(text: string): number {
  let depth = 0;
  let max = 0;
  for (let i = 0; i < text.length; i++) {
    const ch = text[i];
    if (ch === '"') {
      for (i++; text[i] !== '"'; i += text[i] === '\\' ? 2 : 1);
    } else if (ch === '[' || ch === '{') {
      max = Math.max(max, ++depth);
    } else if (ch === ']' || ch === '}') {
      depth--;
    }
  }
  return max;
}

/** An error object: in the profile, or not. */
export function genError(rng: Rng): Gen {
  switch (rng.int(0, 9)) {
    case 0:
      return { text: '"boom"', valid: false };
    case 1:
      return { text: '{"message": "m"}', valid: false };
    case 2:
      return { text: '{"type": "E", "message": 5}', valid: false };
    case 3:
      return { text: `{"type": "E", "message": "m", "n": ${rng.pick(BAD_NUMBERS)}}`, valid: false };
    default:
      return { text: `{"type": ${genString(rng)}, "message": ${genString(rng)}, "data": ${genJson(rng, 3).text}}`, valid: true };
  }
}

export const JITTERS = ['0', '1', '0.5', '0.1', '1e-1000', '1e-323', '5e-324', '0.999999999999999999999999', '1e-7'];

export function genRetry(rng: Rng): Gen {
  switch (rng.int(0, 11)) {
    case 0:
      return { text: '{"kind": "none"}', valid: true };
    case 1:
      return { text: `{"kind": "fixed", "delay_ms": ${rng.pick(['0', '1', '1000', '604800000', '3.0e2'])}}`, valid: true };
    case 2:
      return { text: `{"kind": "fixed", "delay_ms": ${rng.pick(['-1', '604800001', '1.5', '"5"'])}}`, valid: false };
    case 3:
      return { text: `{"kind": "exponential", "base_ms": 1, "factor": ${rng.pick(['0.5', '10.000000000000001', '11'])}}`, valid: false };
    case 4:
      return { text: `{"kind": "exponential", "base_ms": 1, "jitter": ${rng.pick(['1.0000000001', '-0.1', '2'])}}`, valid: false };
    case 5:
      return { text: rng.pick(['{"kind": "sometimes"}', '"none"', '{"kind": "none", "x": 1}']), valid: false };
    default: {
      const parts = ['"kind": "exponential"', `"base_ms": ${rng.pick(['0', '1', '1000', '604800000'])}`];
      if (rng.chance(0.7)) parts.push(`"factor": ${rng.pick(['1', '2', '10', '1.0000000000000000000001', '9.99999999999999999999'])}`);
      if (rng.chance(0.7)) parts.push(`"max_ms": ${rng.pick(['0', '1', '300000', '604800000'])}`);
      if (rng.chance(0.8)) parts.push(`"jitter": ${rng.pick(JITTERS)}`);
      return { text: `{${parts.join(', ')}}`, valid: true };
    }
  }
}

/** [valid values, invalid values] of each option, as JSON text. */
export type OptionTable = Record<string, [string[], string[]]>;

// Each enqueue option, as JSON text.
export const ENQUEUE_OPTIONS: OptionTable = {
  run_at: [
    ['"1970-01-01T00:00:00Z"', '"2030-01-01T00:00:00Z"', '"2030-01-01T00:00:05.5+02:00"', '"2029-12-31 23:59:59.999999-00:30"', '"2100-06-01T12:00:00z"'],
    ['"infinity"', '"2030-01-01T00:00:00"', '"tomorrow"', '"10000-01-01T00:00:00Z"', '"1969-12-31T23:59:59Z"', '5', '"9999-12-31T00:00:00.000001Z"'],
  ],
  delay_ms: [['0', '1', '1000', '60000', '86400000', '3153600000000'], ['-1', '3153600000001', '1.5', '"10"', '1e300']],
  priority: [['0', '-32768', '32767', '5', 'null'], ['32768', '-32769', '0.5', '"1"']],
  max_attempts: [['1', '2', '5', '1000'], ['0', '1001', '2.5']],
  handler_version: [VERSIONS.map(String), ['0', '2147483648', '-1']],
  idempotency_key: [['"k1"', '"k2"', JSON.stringify('é'.repeat(256)), '"🎉"'], ['""', '5', JSON.stringify('é'.repeat(257))]],
  headers: [['{}', '{"traceparent": "00-abc-01"}', '{"a": "", "é": "ü"}'], ['{"a": 1}', '["a"]', '{"a": {"b": "c"}}']],
  deadlines: [
    ['{}', '{"start_ms": 1000}', '{"run_ms": 0, "total_ms": 3153600000000}', '{"progress_ms": 5000, "total_ms": 60000}', '{"run_ms": 2000}'],
    ['{"idle_ms": 1}', '{"run_ms": -1}', '5', '{"total_ms": 3153600000001}'],
  ],
};

/**
 * An option object from `table`, each key drawn with probability `p`: valid, or with one invalid
 * value, an unknown key, or both of run_at and delay_ms. `retryKey` names the key that takes a retry
 * policy, if any.
 */
export function genOptions(rng: Rng, table: OptionTable, retryKey: string | null, p = 0.3): Gen {
  const keys = Object.keys(table).filter(() => rng.chance(p));
  if (retryKey && rng.chance(0.4)) keys.push(retryKey);
  if (keys.includes('run_at') && keys.includes('delay_ms') && rng.chance(0.7)) keys.splice(keys.indexOf('delay_ms'), 1);
  let valid = !(keys.includes('run_at') && keys.includes('delay_ms'));
  const invalidKey = rng.chance(0.15) && keys.length > 0 ? rng.pick(keys) : null;
  const parts = keys.map((key) => {
    if (key === retryKey) {
      const retry = genRetry(rng);
      valid &&= retry.valid;
      return `"${key}": ${retry.text}`;
    }
    const [good, bad] = table[key] as [string[], string[]];
    if (key === invalidKey) valid = false;
    return `"${key}": ${rng.pick(key === invalidKey ? bad : good)}`;
  });
  if (rng.chance(0.03)) {
    parts.push('"bogus": 1');
    valid = false;
  }
  return { text: `{${parts.join(', ')}}`, valid };
}
