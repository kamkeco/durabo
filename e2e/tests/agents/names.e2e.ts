// The names vectors (conformance/vectors/names.json; agents.md 2.6): the file is consistent with
// itself and with a reference fit_name written here exactly as 2.6 specifies it, and every vector the
// engine can check holds as a checkpoint (step), wait, topic and log name: a valid name accepted,
// stored byte for byte and replayed (exists), two names that differ only in normalization or spaces
// two names, an invalid one refused. A lone surrogate can't reach the engine (a driver sends UTF-8),
// so it is an SDK's to refuse.

import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

import { expect, test } from '../../fixtures/index.ts';
import { type Claimed, Engine, sqlError } from '../engine/helpers.ts';
import { RECEIVE_SQL, send } from '../waits/helpers.ts';
import { append } from './helpers.ts';

interface NameVector {
  id: string;
  class: string;
  name: string;
  bytes: number | null;
  valid: boolean;
  reason?: 'too_long' | 'empty' | 'nul' | 'lone_surrogate';
  engine?: boolean;
}

interface Vectors {
  version: number;
  profile: { min_bytes: number; max_bytes: number };
  names: NameVector[];
  distinct: Array<[string, string]>;
  fit_name: { prefix_max_bytes: number; hash_chars: number; cases: Array<{ id: string; input: string; output: string }> };
}

const VECTORS = JSON.parse(readFileSync(fileURLToPath(new URL('../../../conformance/vectors/names.json', import.meta.url)), 'utf8')) as Vectors;

const BASE32 = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ234567';

/** RFC 4648 base32, unpadded. */
function base32(bytes: Uint8Array): string {
  let out = '';
  let bits = 0;
  let value = 0;
  for (const byte of bytes) {
    value = (value << 8) | byte;
    bits += 8;
    while (bits >= 5) {
      out += BASE32[(value >>> (bits - 5)) & 31];
      bits -= 5;
    }
  }
  if (bits > 0) out += BASE32[(value << (5 - bits)) & 31];
  return out;
}

/**
 * The reference fit_name (agents.md 2.6): the text when its UTF-8 fits in 255 bytes; else its longest
 * prefix of whole code points within 228 bytes, "~", and the first 26 characters of the unpadded
 * base32 SHA-256 of the whole text's UTF-8.
 */
function fitName(text: string): string {
  const utf8 = Buffer.from(text, 'utf8');
  if (utf8.length <= 255) return text;
  const hash = base32(createHash('sha256').update(utf8).digest()).slice(0, 26);
  let prefix = '';
  let used = 0;
  for (const ch of text) {
    const n = Buffer.byteLength(ch, 'utf8');
    if (used + n > 228) break;
    prefix += ch;
    used += n;
  }
  return `${prefix}~${hash}`;
}

const byId = new Map(VECTORS.names.map((v) => [v.id, v]));

test.describe('the names vectors', () => {
  test("the file holds together: byte counts, validity by the profile's rule, distinct pairs, and fit_name's outputs from the reference", () => {
    expect(VECTORS.version).toBe(1);
    expect(VECTORS.profile).toMatchObject({ min_bytes: 1, max_bytes: 255 });
    expect(VECTORS.fit_name).toMatchObject({ prefix_max_bytes: 228, hash_chars: 26 });
    // Each class 2.6 names is here.
    const classes = new Set(VECTORS.names.map((v) => v.class));
    for (const c of ['spaces', 'slashes', 'quotes', 'percent', 'colon', 'hash', 'emoji', 'CJK', 'right-to-left', 'combining marks', 'leading and trailing spaces', 'normalization', 'length', 'NUL', 'lone surrogate']) {
      expect(classes.has(c), c).toBe(true);
    }
    for (const v of VECTORS.names) {
      const wellFormed = v.name.isWellFormed();
      const bytes = Buffer.byteLength(v.name, 'utf8');
      expect(v.bytes, v.id).toBe(wellFormed ? bytes : null);
      const reason = !wellFormed ? 'lone_surrogate' : v.name.includes('\u0000') ? 'nul' : bytes === 0 ? 'empty' : bytes > 255 ? 'too_long' : undefined;
      expect({ valid: v.valid, reason: v.reason }, v.id).toEqual({ valid: reason === undefined, reason });
      expect(v.engine ?? true, v.id).toBe(wellFormed);
    }
    expect(byId.get('ends-in-4-byte-255')!.name.endsWith('\u{1F600}')).toBe(true);
    expect(byId.get('ends-in-4-byte-256')!.name.endsWith('\u{1F600}')).toBe(true);
    expect(byId.get('nfc')!.name.normalize('NFD')).toBe(byId.get('nfd')!.name);
    expect(byId.get('padded')!.name.trim()).toBe(byId.get('unpadded')!.name);
    for (const [a, b] of VECTORS.distinct) expect(Buffer.from(byId.get(a)!.name).equals(Buffer.from(byId.get(b)!.name)), `${a} ${b}`).toBe(false);

    expect(VECTORS.fit_name.cases.length).toBeGreaterThanOrEqual(8);
    const outputs = new Set<string>();
    for (const c of VECTORS.fit_name.cases) {
      expect(c.output, c.id).toBe(fitName(c.input));
      expect(Buffer.byteLength(c.output, 'utf8'), c.id).toBeLessThanOrEqual(255);
      if (Buffer.byteLength(c.input, 'utf8') <= 255) expect(c.output, c.id).toBe(c.input);
      else expect(c.output, c.id).toMatch(/~[A-Z2-7]{26}$/);
      outputs.add(c.output);
    }
    // Two long names that share their first 228 bytes still fit to two names.
    expect(outputs.size).toBe(VECTORS.fit_name.cases.length);
  });

  const usable = VECTORS.names.filter((v) => v.engine !== false);
  const valid = [...usable.filter((v) => v.valid).map((v) => ({ id: v.id, name: v.name })), ...VECTORS.fit_name.cases.map((c) => ({ id: `fit_name ${c.id}`, name: c.output }))];

  test('every valid name is a step, wait, topic and log name: stored byte for byte and replayed', { timeout: 120_000 }, async ({ db }) => {
    const e = await Engine.open(db);
    for (const { id, name } of valid) {
      const task = await e.enqueue('q', 'job', {});
      const c = await e.claimOne();
      expect((await e.putCheckpoint(c, 0, 'step', name, { ok: 1 })).status, id).toBe('stored');
      expect((await e.putCheckpoint(c, 0, 'step', name, { ok: 2 })).status, id).toBe('exists');
      expect((await append(e, c, 1, name, ['x'])).status, id).toBe('stored');
      expect((await append(e, c, 1, name, ['y'])).status, id).toBe('exists');
      const receive = (seq: number) => e.one<{ status: string }>(RECEIVE_SQL, [c.task_id, c.epoch, c.lease_token, seq, name, name, 0]);
      expect((await receive(2)).status, id).toBe('resolved');
      expect((await receive(2)).status, id).toBe('exists');
      const rows = await e.query<{ name: string; hex: string }>("select name, encode(convert_to(name, 'UTF8'), 'hex') as hex from ripresa.checkpoints where task_id = $1 order by seq", [task]);
      const hex = Buffer.from(name, 'utf8').toString('hex');
      expect(rows, id).toEqual([{ name, hex }, { name, hex }, { name, hex }]);
      expect(await e.query<{ log: string }>('select log from ripresa.logs where task_id = $1', [task]), id).toEqual([{ log: name }]);
      // As a topic: a message keeps it byte for byte, except the reserved prefix, which send refuses.
      if (name.startsWith('ripresa:')) {
        expect((await sqlError(send(e, task, name, 1)))?.code, id).toBe('22023');
      } else {
        expect((await send(e, task, name, 1)).status, id).toBe('queued');
        expect(await e.query('select topic from ripresa.messages where task_id = $1', [task]), id).toEqual([{ topic: name }]);
      }
      expect(await e.complete(c)).toBe('ok');
    }
  });

  test('names that differ only in normalization or in spaces are two names; invalid names are refused', async ({ db }) => {
    const e = await Engine.open(db);
    await e.enqueue('q', 'job', {});
    const c: Claimed = await e.claimOne();
    let seq = 0;
    for (const [a, b] of VECTORS.distinct) {
      const [x, y] = [byId.get(a)!.name, byId.get(b)!.name];
      const s = seq;
      expect((await e.putCheckpoint(c, s, 'step', x, { ok: 1 })).status).toBe('stored');
      expect((await e.putCheckpoint(c, s, 'step', y, { ok: 1 })).status, `${a} then ${b}`).toBe('conflict');
      expect((await append(e, c, s + 1, x, [a])).first_position).toBe('0');
      expect((await append(e, c, s + 2, y, [b])).first_position, `${b}'s log is its own`).toBe('0');
      seq += 3;
    }
    for (const v of usable.filter((n) => !n.valid)) {
      const code = v.reason === 'nul' ? '22021' : '22023';
      expect((await sqlError(e.putCheckpoint(c, seq, 'step', v.name, { ok: 1 })))?.code, `${v.id} step`).toBe(code);
      expect((await sqlError(append(e, c, seq, v.name, ['x'])))?.code, `${v.id} log`).toBe(code);
      expect((await sqlError(e.query(RECEIVE_SQL, [c.task_id, c.epoch, c.lease_token, seq, v.name, 't', 0])))?.code, `${v.id} wait`).toBe(code);
      expect((await sqlError(e.query(RECEIVE_SQL, [c.task_id, c.epoch, c.lease_token, seq, 'n', v.name, 0])))?.code, `${v.id} topic`).toBe(code);
    }
    expect((await e.checkpoints(c.task_id)).length).toBe(VECTORS.distinct.length * 3);
  });
});
