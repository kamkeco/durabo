// PostgreSQL's binary wire format, decoded to the text PostgreSQL itself would have sent for the
// same value, so a runner that asks for binary parameters or results records exactly what one
// using text would (review F4). Types the recording proxy can't decode exactly come back as
// undefined: the proxy then marks the call unsupported and the scenario fails, rather than
// recording a value it may have got wrong.

const PG_EPOCH_DAYS = 10_957n; // 2000-01-01 is day 10,957 after 1970-01-01
const INT64_MAX = 0x7fff_ffff_ffff_ffffn;
const INT64_MIN = -0x8000_0000_0000_0000n;

const two = (n: bigint | number): string => String(n).padStart(2, '0');

/** Proleptic Gregorian civil date of a day count since 1970-01-01 (Howard Hinnant's days_from_civil, reversed). */
function civil(days: bigint): { y: bigint; m: bigint; d: bigint } {
  const z = days + 719_468n;
  const era = (z >= 0n ? z : z - 146_096n) / 146_097n;
  const doe = z - era * 146_097n;
  const yoe = (doe - doe / 1_460n + doe / 36_524n - doe / 146_096n) / 365n;
  const doy = doe - (365n * yoe + yoe / 4n - yoe / 100n);
  const mp = (5n * doy + 2n) / 153n;
  const d = doy - (153n * mp + 2n) / 5n + 1n;
  const m = mp < 10n ? mp + 3n : mp - 9n;
  return { y: yoe + era * 400n + (m <= 2n ? 1n : 0n), m, d };
}

/** A date as ISO DateStyle writes it: YYYY-MM-DD, with " BC" before year 1. */
function dateText(daysSince2000: bigint): string {
  const { y, m, d } = civil(daysSince2000 + PG_EPOCH_DAYS);
  const bc = y <= 0n;
  return `${String(bc ? 1n - y : y).padStart(4, '0')}-${two(m)}-${two(d)}${bc ? ' BC' : ''}`;
}

/** Microseconds since 2000-01-01 as an ISO 8601 instant with six fractional digits (Z when `zone`). */
function timestampText(micros: bigint, zone: boolean): string {
  if (micros === INT64_MAX) return 'infinity';
  if (micros === INT64_MIN) return '-infinity';
  const day = (micros >= 0n ? micros : micros - 86_399_999_999n) / 86_400_000_000n;
  const rest = micros - day * 86_400_000_000n;
  const date = dateText(day);
  const bc = date.endsWith(' BC');
  const s = rest / 1_000_000n;
  const time = `${two(s / 3600n)}:${two((s / 60n) % 60n)}:${two(s % 60n)}.${String(rest % 1_000_000n).padStart(6, '0')}`;
  return `${bc ? date.slice(0, -3) : date}T${time}${zone ? 'Z' : ''}${bc ? ' BC' : ''}`;
}

/** A double in PostgreSQL's shortest exact output: fixed notation for decimal exponents -4 to `fixedBelow` - 1, else d.ddde±XX. */
function floatText(v: number, digits: string, exponent: number, fixedBelow: number): string {
  if (Number.isNaN(v)) return 'NaN';
  if (v === Infinity) return 'Infinity';
  if (v === -Infinity) return '-Infinity';
  const sign = v < 0 || Object.is(v, -0) ? '-' : '';
  if (v === 0) return `${sign}0`;
  if (exponent >= -4 && exponent < fixedBelow) {
    if (exponent < 0) return `${sign}0.${'0'.repeat(-exponent - 1)}${digits}`;
    const whole = digits.padEnd(exponent + 1, '0');
    const fraction = digits.slice(exponent + 1);
    return `${sign}${whole.slice(0, exponent + 1)}${fraction === '' ? '' : `.${fraction}`}`;
  }
  const mantissa = digits.length === 1 ? digits : `${digits[0]}.${digits.slice(1)}`;
  return `${sign}${mantissa}e${exponent < 0 ? '-' : '+'}${String(Math.abs(exponent)).padStart(2, '0')}`;
}

/** The shortest digits that read back as `v` (as a double, or as a float4 when `single`), and the decimal exponent. */
function shortest(v: number, single: boolean): { digits: string; exponent: number } {
  let text = Math.abs(v).toExponential();
  if (single) {
    for (let p = 1; p <= 9; p++) {
      const candidate = Math.abs(v).toExponential(p - 1);
      if (Math.fround(Number(candidate)) === Math.fround(Math.abs(v))) {
        text = candidate;
        break;
      }
    }
  }
  const [mantissa, exp] = text.split('e') as [string, string];
  return { digits: mantissa.replace('.', '').replace(/0+$/, '') || '0', exponent: Number(exp) };
}

/** numeric's binary form: digit count, weight, sign, display scale, then base-10,000 digits. */
function numericText(b: Buffer): string | undefined {
  const ndigits = b.readInt16BE(0);
  const weight = b.readInt16BE(2);
  const sign = b.readUInt16BE(4);
  const dscale = b.readInt16BE(6);
  if (sign === 0xc000) return 'NaN';
  if (sign === 0xd000) return 'Infinity';
  if (sign === 0xf000) return '-Infinity';
  if ((sign !== 0x0000 && sign !== 0x4000) || b.length !== 8 + 2 * ndigits) return undefined;
  const groups = Array.from({ length: ndigits }, (_, k) => b.readInt16BE(8 + 2 * k));
  let whole = '';
  for (let w = 0; w <= weight; w++) whole += w === 0 ? String(groups[w] ?? 0) : String(groups[w] ?? 0).padStart(4, '0');
  if (whole === '') whole = '0';
  let fraction = '';
  for (let w = weight + 1; fraction.length < dscale; w++) fraction += String(w >= 0 ? (groups[w] ?? 0) : 0).padStart(4, '0');
  fraction = fraction.slice(0, dscale);
  const negative = sign === 0x4000 && /[1-9]/.test(whole + fraction);
  return `${negative ? '-' : ''}${whole}${dscale > 0 ? `.${fraction}` : ''}`;
}

/** Array types and their element types, for the arrays an SDK might bind. */
const ARRAYS: Record<number, number> = {
  1000: 16, 1001: 17, 1002: 18, 1003: 19, 1005: 21, 1007: 23, 1009: 25, 1014: 1042, 1015: 1043, 1016: 20, 1021: 700,
  1022: 701, 1028: 26, 1115: 1114, 1182: 1082, 1185: 1184, 1231: 1700, 2951: 2950, 3807: 3802, 199: 114,
};

/** An array element as array_out writes it: quoted when it must be, NULL unquoted. */
function element(text: string | null): string {
  if (text === null) return 'NULL';
  if (text !== '' && !/[{}",\\\s]/.test(text) && text.toUpperCase() !== 'NULL') return text;
  return `"${text.replace(/[\\"]/g, (c) => `\\${c}`)}"`;
}

function arrayText(oid: number, b: Buffer): string | undefined {
  const ndim = b.readInt32BE(0);
  const elemOid = b.readInt32BE(8);
  if (ndim === 0) return '{}';
  if (ARRAYS[oid] !== elemOid || ndim < 0 || ndim > 6) return undefined;
  const dims: number[] = [];
  const lower: number[] = [];
  let at = 12;
  for (let k = 0; k < ndim; k++, at += 8) {
    dims.push(b.readInt32BE(at));
    lower.push(b.readInt32BE(at + 4));
  }
  const items: Array<string | null> = [];
  const total = dims.reduce((x, y) => x * y, 1);
  for (let k = 0; k < total; k++) {
    const len = b.readInt32BE(at);
    at += 4;
    if (len < 0) {
      items.push(null);
      continue;
    }
    const text = decodeBinary(elemOid, b.subarray(at, at + len));
    if (text === undefined) return undefined;
    items.push(text);
    at += len;
  }
  if (at !== b.length) return undefined;
  let next = 0;
  const nest = (d: number): string => `{${Array.from({ length: dims[d]! }, () => (d === ndim - 1 ? element(items[next++]!) : nest(d + 1))).join(',')}}`;
  const bounds = lower.some((l) => l !== 1) ? `${lower.map((l, k) => `[${l}:${l + dims[k]! - 1}]`).join('')}=` : '';
  return bounds + nest(0);
}

/**
 * A value in binary format, by type OID, as the text PostgreSQL would send in text format (dates
 * and times in ISO 8601, which the trace reads either way). Undefined when the type isn't one the
 * proxy decodes or the bytes don't fit it.
 */
export function decodeBinary(oid: number, value: Buffer): string | undefined {
  const fixed: Record<number, number> = { 16: 1, 20: 8, 21: 2, 23: 4, 26: 4, 700: 4, 701: 8, 1082: 4, 1083: 8, 1114: 8, 1184: 8, 2950: 16 };
  if (fixed[oid] !== undefined && value.length !== fixed[oid]) return undefined;
  try {
    switch (oid) {
      case 16: return value[0] === 1 ? 't' : value[0] === 0 ? 'f' : undefined;
      case 17: return `\\x${value.toString('hex')}`;
      case 18: case 19: case 25: case 114: case 142: case 705: case 1042: case 1043: {
        const text = value.toString('utf8');
        return Buffer.from(text, 'utf8').equals(value) ? text : undefined;
      }
      case 20: return value.readBigInt64BE(0).toString();
      case 21: return String(value.readInt16BE(0));
      case 23: return String(value.readInt32BE(0));
      case 26: return String(value.readUInt32BE(0));
      case 700: {
        const v = value.readFloatBE(0);
        const { digits, exponent } = shortest(v, true);
        return floatText(v, digits, exponent, 6);
      }
      case 701: {
        const v = value.readDoubleBE(0);
        const { digits, exponent } = shortest(v, false);
        return floatText(v, digits, exponent, 15);
      }
      case 1082: {
        const days = value.readInt32BE(0);
        return days === 0x7fff_ffff ? 'infinity' : days === -0x8000_0000 ? '-infinity' : dateText(BigInt(days));
      }
      case 1083: {
        const us = value.readBigInt64BE(0);
        const s = us / 1_000_000n;
        return `${two(s / 3600n)}:${two((s / 60n) % 60n)}:${two(s % 60n)}.${String(us % 1_000_000n).padStart(6, '0')}`;
      }
      case 1114: return timestampText(value.readBigInt64BE(0), false);
      case 1184: return timestampText(value.readBigInt64BE(0), true);
      case 1700: return numericText(value);
      case 2950: {
        const h = value.toString('hex');
        return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`;
      }
      case 3802: return value[0] === 1 ? decodeBinary(25, value.subarray(1)) : undefined; // a version byte, then text
      default: return ARRAYS[oid] !== undefined ? arrayText(oid, value) : undefined;
    }
  } catch {
    return undefined; // too short for its type
  }
}
