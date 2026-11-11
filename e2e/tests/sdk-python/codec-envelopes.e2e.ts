// Codec envelopes in the Python SDK (core contract, "Changing workflow code (E11)", Encodings;
// docs/design/versioning.md, section 2.7): the normative vectors (conformance/vectors/codec-envelopes.json)
// through the SDK's reader and writer (e2e/workers/python/codec_vectors.py); then with a worker: a payload
// or a step value written by a codec the SDK doesn't have, or with a malformed id or envelope, quarantines
// its task as undecodable_checkpoint, naming the id (a malformed one by its kind and length), never the
// data; and values whose top level has a "$codec" member round-trip exactly, stored escaped as plain/1.

import { readFileSync } from 'node:fs';
import { join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { REPO_ROOT } from '../../support/paths.ts';
import { enqueue, taskRow, taskState } from './support.ts';

const Q = 'versioning';

interface Vectors {
  read: Array<{ stored: unknown; outcome: string; value?: unknown; codec?: string }>;
  write: Array<{ plain: unknown; stored: unknown }>;
  layers: {
    key: { id: string; hex: string };
    read: Array<{ reader: string; stored: unknown; outcome: string; value?: unknown; codec?: string; key?: string }>;
    write: Array<{ writer: string; plain: unknown; deterministic?: boolean; stored?: unknown; refused?: boolean }>;
  };
}

async function settled(db: TestDb, id: string, state: string): Promise<void> {
  await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe(state);
}

test.describe('python sdk: codec envelopes (E11)', () => {
  test('the conformance vectors: what the reader makes of each stored value, what the writer stores', { timeout: 60_000 }, async ({ python }) => {
    const vectors = JSON.parse(readFileSync(join(REPO_ROOT, 'conformance', 'vectors', 'codec-envelopes.json'), 'utf8')) as Vectors;
    const done = await python.run('codec_vectors.py');
    expect(done.code, done.process.output()).toBe(0);
    const out = JSON.parse(done.stdout.trim().split('\n').at(-1) ?? '{}') as {
      read: Array<{ stored: unknown; outcome: string; value?: unknown; message?: string }>;
      write: Array<{ plain: unknown; stored: unknown }>;
      layers: { read: Array<{ outcome: string; value?: unknown; message?: string }>; write: Array<{ plain: unknown; stored?: unknown; refused?: boolean; message?: string }> };
    };
    expect(out.read).toHaveLength(vectors.read.length);
    vectors.read.forEach((v, i) => {
      const got = out.read[i];
      expect(got?.outcome, JSON.stringify(v.stored)).toBe(v.outcome);
      if (v.outcome === 'plain') expect(got?.value, JSON.stringify(v.stored)).toEqual(v.value);
      // An unknown id is named; a malformed one only by its kind and length; the data never.
      if (v.outcome === 'unknown_codec') expect(got?.message).toContain(`'${v.codec}'`);
      if (v.outcome === 'malformed_id') expect(got?.message).toMatch(/a malformed codec id \(a (string|JSON \w+) of \d+ bytes\)$/);
      expect(got?.message ?? '').not.toContain('s3cr3t');
    });
    expect(out.write).toEqual(vectors.write);

    // With encryption (versioning.md 2.7, "With E20's encryption"): the codec envelope is the outer
    // layer, the encryption envelope under it, its plaintext never read for a codec envelope.
    expect(out.layers.read).toHaveLength(vectors.layers.read.length);
    vectors.layers.read.forEach((v, i) => {
      const got = out.layers.read[i];
      const what = `${v.reader} reader: ${JSON.stringify(v.stored)}`;
      expect(got?.outcome, what).toBe(v.outcome);
      if (v.outcome === 'plain') expect(got?.value, what).toEqual(v.value);
      if (v.outcome === 'unknown_codec') expect(got?.message, what).toContain(`'${v.codec}'`);
      if (v.outcome === 'undecryptable' && v.key !== undefined) expect(got?.message, what).toContain(`'${v.key}'`);
      // Never the plaintext, nor the ciphertext.
      expect(got?.message ?? '', what).not.toContain('s3cr3t');
      const data = (v.stored as { data?: unknown } | null)?.data;
      if (typeof data === 'string' && data.length > 8) expect(got?.message ?? '', what).not.toContain(data);
    });
    expect(out.layers.write.map((w) => (w.refused ? { plain: w.plain, refused: true } : { plain: w.plain, stored: w.stored })))
      .toEqual(vectors.layers.write.map((w) => (w.refused ? { plain: w.plain, refused: true } : { plain: w.plain, stored: w.stored })));
  });

  test('a value a codec the SDK lacks wrote, or a malformed envelope, quarantines its task naming the id, never the data', { timeout: 90_000 }, async ({ db, python }) => {
    await python.spawn('versioning.py', ['worker', 'new'], { name: 'deploy-new', ready: /ripresa\.worker: worker \S+ started/ });
    const unknown = await enqueue(db, Q, 'echo', { $codec: 'zz/9', data: 's3cr3t' });
    const malformed = await enqueue(db, Q, 'echo', { $codec: 'Plain/1', data: 's3cr3t' });
    const envelope = await enqueue(db, Q, 'echo', { $codec: 'plain/1', data: 's3cr3t', x: 2 });
    // A step value: recorded plain, rewritten while the task waits, as a later SDK's codec would write it.
    const step = await enqueue(db, Q, 'echo', {});
    await expect.poll(() => taskState(db, step), { timeout: 20_000 }).toBe('waiting');
    await db.query(`update ripresa.checkpoints set value = '{"ok": {"$codec": "zz/9", "data": "s3cr3t"}}' where task_id = $1 and seq = 0`, [step]);
    await db.query(`select ripresa_v1.send($1::jsonb, 'go', '{}'::jsonb)`, [JSON.stringify({ task_id: step })]);
    for (const id of [unknown, malformed, envelope, step]) await settled(db, id, 'quarantined');

    const error = async (id: string): Promise<unknown> => (await taskRow(db, id)).error;
    expect(await error(unknown)).toEqual({ type: 'undecodable_checkpoint', message: "can't decode the payload: payload: written by codec 'zz/9', which this SDK doesn't have" });
    expect(await error(malformed)).toEqual({ type: 'undecodable_checkpoint', message: "can't decode the payload: payload: a malformed codec id (a string of 7 bytes)" });
    expect(await error(envelope)).toEqual({ type: 'undecodable_checkpoint', message: `can't decode the payload: payload: a malformed codec envelope (not exactly the members "$codec" and "data")` });
    expect(await error(step)).toEqual({ type: 'undecodable_checkpoint', message: "can't decode the checkpoint 0 (step 'value'): step 'value': written by codec 'zz/9', which this SDK doesn't have" });
    for (const id of [unknown, malformed, envelope, step]) expect(JSON.stringify(await error(id))).not.toContain('s3cr3t');
  });

  test('values whose top level has a "$codec" member round-trip exactly, stored escaped as plain/1', { timeout: 60_000 }, async ({ db, python }) => {
    await python.spawn('versioning.py', ['worker', 'new'], { name: 'deploy-new', ready: /ripresa\.worker: worker \S+ started/ });
    const done = await python.run('versioning.py', ['roundtrip'], { name: 'roundtrip' });
    expect(done.code, done.process.output()).toBe(0);
    const out = JSON.parse(done.stdout.trim().split('\n').at(-1) ?? '{}') as { task_id: string; result: unknown };
    // What the handler and the producer saw: the application's own objects, exactly.
    expect(out.result).toEqual({ $codec: 'zz/9', data: [{ $codec: 'anything' }, { $codec: 'plain/1', data: 1 }] });
    // What the database holds: each escaped once.
    const row = await db.one<{ payload: unknown; result: unknown }>('select payload, result from ripresa_test.tasks where id = $1', [out.task_id]);
    expect(row.payload).toEqual({ $codec: 'plain/1', data: { $codec: 'anything' } });
    expect(row.result).toEqual({ $codec: 'plain/1', data: { $codec: 'zz/9', data: [{ $codec: 'anything' }, { $codec: 'plain/1', data: 1 }] } });
    const value = await db.one<{ value: unknown }>('select value from ripresa_test.checkpoints where task_id = $1 and seq = 0', [out.task_id]);
    expect(value.value).toEqual({ ok: { $codec: 'plain/1', data: { $codec: 'plain/1', data: 1 } } });
  });
});
