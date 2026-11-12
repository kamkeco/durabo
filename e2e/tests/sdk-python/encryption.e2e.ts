// The encryption hook (E20's scope: "SDK codecs can encrypt payloads, results and checkpoints end to
// end, with key rotation"; Python round 13, Part 3 item 5). App(encryption=AesGcmSiv(keys,
// current=...)) stores every payload, result, step and transaction value and message as
// {"encrypted": "ripresa/1", "key", "data"}, decrypts with the key a value names, and quarantines a
// task holding a value its keys can't decrypt. e2e/workers/python/secret_values.py runs the
// workload. Before round 13 the SDK had no encryption: every value was stored as written.

import { randomBytes } from 'node:crypto';

import type { TestDb } from '../../fixtures/index.ts';
import { expect, test } from '../../fixtures/index.ts';
import type { PythonScripts } from '../../fixtures/python.ts';
import type { ManagedProcess } from '../../support/processes.ts';
import { fxSummary, taskRow, taskState } from './support.ts';

const KEYS = 'k1=first';
const ROTATED = 'k1=first,k2=second';
const ENVELOPE = { encrypted: 'ripresa/1', key: expect.stringMatching(/^k[0-9]$/), data: expect.stringMatching(/^[A-Za-z0-9+/]+=*$/) };

function last(stdout: string): Record<string, unknown> {
  return JSON.parse(stdout.trim().split('\n').at(-1) ?? '{}') as Record<string, unknown>;
}

async function script(python: PythonScripts, keys: string, current: string, ...args: string[]): Promise<Record<string, unknown>> {
  const run = await python.run('secret_values.py', [keys, current, ...args], { name: `secret-values-${args[0] ?? ''}`, timeoutMs: 90_000 });
  expect(run.code, run.process.output()).toBe(0);
  return last(run.stdout);
}

async function enqueue(python: PythonScripts, keys: string, current: string, queue: string, task: string, marker: string): Promise<string> {
  return String((await script(python, keys, current, 'enqueue', queue, task, marker)).task_id);
}

function worker(python: PythonScripts, keys: string, current: string, queue: string, env: Record<string, string> = {}): Promise<ManagedProcess> {
  return python.spawn('secret_values.py', [keys, current, 'work', queue], { name: `worker-${queue}`, env, ready: /ripresa\.worker: worker \S+ started/ });
}

/** Every row, in every table of the schema ripresa, whose text holds `marker`. */
async function rowsHolding(db: TestDb, marker: string): Promise<string[]> {
  const tables = await db.query<{ t: string }>("select format('%I.%I', schemaname, tablename) as t from pg_tables where schemaname = 'ripresa' order by 1");
  expect(tables.length).toBeGreaterThan(10);
  const found: string[] = [];
  for (const { t } of tables) {
    for (const r of await db.query<{ row: string }>(`select x::text as row from ${t} as x where strpos(x::text, $1) > 0`, [marker])) found.push(`${t}: ${r.row}`);
  }
  return found;
}

const keyOf = (value: unknown): string | undefined => (value as { key?: string } | null)?.key;

test.describe('python sdk: the encryption hook (E20)', () => {
  test('every payload, result, step and transaction value and message is stored encrypted and reads back; the marker is in no row of the schema', { timeout: 180_000 }, async ({ db, python }) => {
    const MARKER = `MARKER-${randomBytes(8).toString('hex')}`;
    // The worker also declares enc_every, every second, with the marker in its payload.
    await worker(python, KEYS, 'k1', 'enc', { MARKER });
    const flow = await enqueue(python, KEYS, 'k1', 'enc', 'enc_flow', MARKER);
    const again = await enqueue(python, KEYS, 'k1', 'enc', 'enc_again', MARKER);
    const control = await enqueue(python, KEYS, 'k1', 'enc', 'enc_control', MARKER);
    for (const id of [flow, again, control]) await expect.poll(() => taskState(db, id), { timeout: 90_000 }).toBe('succeeded');
    await expect.poll(async () => (await db.query("select 1 from ripresa_test.tasks where task = 'enc_tick' and state = 'succeeded'")).length, { timeout: 30_000 }).toBeGreaterThan(0);

    // The round trip: what the producer reads with its keys is what the handlers returned.
    expect(await script(python, KEYS, 'k1', 'result', flow)).toEqual({
      value: {
        secret: MARKER,
        step: { step: MARKER },
        tx: { tx: MARKER },
        child: { child: MARKER },
        note: { secret: MARKER, from: 'child' },
        hello: { secret: MARKER, from: 'producer' },
      },
    });
    expect(await script(python, KEYS, 'k1', 'result', again)).toEqual({ value: { again: MARKER, round: 2 } });
    const controlled = (await script(python, KEYS, 'k1', 'result', control)).value as { race: unknown; charge: unknown };
    expect([JSON.stringify({ first: MARKER }), JSON.stringify({ second: MARKER })]).toContain(JSON.stringify(controlled.race));
    expect(controlled.charge).toEqual({ charge: MARKER });
    expect(await taskRow(db, flow)).toMatchObject({ failures: 1 }); // its first attempt failed, and the retry replayed both steps

    // What the database holds: envelopes, in every place a value goes.
    const tasks = await db.query<{ task: string; payload: unknown; result: unknown }>('select task, payload, result from ripresa_test.tasks order by task');
    expect(new Set(tasks.map((t) => t.task))).toEqual(new Set(['enc_flow', 'enc_child', 'enc_again', 'enc_control', 'enc_tick']));
    for (const t of tasks) {
      expect(t.payload, t.task).toEqual(ENVELOPE);
      if (t.result !== null) expect(t.result, t.task).toEqual(ENVELOPE);
    }
    // Every checkpoint of every kind the SDK writes (Python round 14, Part 2 item 5): a value of the
    // application's is an envelope; all else is the SDK's control metadata, of the forms the README's
    // residue lists ("Encryption") and the contract's item 22.
    const checkpoints = await db.query<{ kind: string; name: string; value: Record<string, unknown> }>('select kind, name, value from ripresa_test.checkpoints order by task_id, seq');
    const kinds = new Set<string>();
    for (const c of checkpoints) {
      const what = `${c.kind} ${c.name}`;
      kinds.add(c.name.startsWith('ripresa:') ? c.name : c.kind);
      if (c.name === 'ripresa:race') expect(c.value, what).toEqual({ ok: expect.any(Number) });
      else if (c.name === 'ripresa:started') expect(c.value, what).toEqual({ ok: { step: 'charge', epoch: 1 } });
      else if (c.kind === 'step' || c.kind === 'transaction') expect(c.value, what).toEqual({ ok: ENVELOPE });
      else if (c.kind === 'receive') expect(c.value, what).toEqual({ outcome: 'value', value: ENVELOPE });
      else if (c.kind === 'wait') expect(c.value, what).toEqual({ outcome: 'value', value: { mode: 'all', count: 1 } });
      else if (c.kind === 'spawn') expect(c.value, what).toEqual({ task_id: expect.any(String), created: true });
      else if (c.kind === 'send') expect(c.value, what).toEqual({ task_id: expect.any(String), delivery: expect.stringMatching(/^(delivered|queued)$/) });
      else if (c.kind === 'sleep') expect(c.value, what).toEqual({ wake_at: expect.any(String) });
      else throw new Error(`a checkpoint the README's residue doesn't list: ${what} ${JSON.stringify(c.value)}`);
    }
    expect([...kinds].sort()).toEqual(['receive', 'ripresa:race', 'ripresa:started', 'send', 'sleep', 'spawn', 'step', 'transaction', 'wait']);
    // The race's loser checkpoints too, unless the completion aborted it first: either way, as an envelope.
    const named = checkpoints.map((c) => `${c.kind} ${c.name}`).filter((n) => !n.startsWith('step ripresa:') && n !== 'step second');
    expect(named.sort()).toEqual(['receive hello', 'receive note', 'send note', 'sleep sleep', 'spawn enc_child', 'step charge', 'step first', 'step remember', 'transaction record', 'wait wait']);
    const schedule = await db.one<{ payload: unknown }>("select spec -> 'payload' as payload from ripresa.schedules where name = 'enc_every'");
    expect(schedule.payload).toEqual(ENVELOPE);
    expect(await rowsHolding(db, MARKER)).toEqual([]);
  });

  test('a key rotation: values the old key encrypted are still read once the current key changes, and a schedule is re-encrypted once', { timeout: 180_000 }, async ({ db, python }) => {
    const MARKER = `MARKER-${randomBytes(8).toString('hex')}`;
    const first = await worker(python, KEYS, 'k1', 'enc');
    const id = await enqueue(python, KEYS, 'k1', 'enc', 'enc_wait', MARKER);
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('waiting'); // its payload and its step "before" under k1
    await first.kill();

    // k2 is current now; k1 stays, to read what it encrypted.
    await worker(python, ROTATED, 'k2', 'enc');
    expect(await script(python, ROTATED, 'k2', 'send', id, 'go', MARKER)).toEqual({ delivery: 'delivered' });
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
    const expected = { before: { before: MARKER }, go: { secret: MARKER }, after: { after: MARKER } };
    expect(await script(python, ROTATED, 'k2', 'result', id)).toEqual({ value: expected });

    // Each value names the key that encrypted it.
    const row = await db.one<{ payload: unknown; result: unknown }>('select payload, result from ripresa_test.tasks where id = $1', [id]);
    expect([keyOf(row.payload), keyOf(row.result)]).toEqual(['k1', 'k2']);
    const checkpoints = await db.query<{ name: string; value: Record<string, unknown> }>('select name, value from ripresa_test.checkpoints where task_id = $1 order by seq', [id]);
    expect(checkpoints.map((c) => `${c.name} ${keyOf(c.value.ok ?? c.value.value)}`)).toEqual(['before k1', 'go k2', 'after k2']);
    // k2's result reads with k2 alone; without k2 it can't be.
    expect(await script(python, 'k2=second', 'k2', 'result', id)).toEqual({ value: expected });
    expect(await script(python, KEYS, 'k1', 'result', id)).toEqual({
      error: 'CodecError',
      message: "result: encrypted with key 'k2', which this application's keys don't include",
    });

    // A schedule's payload is encrypted deterministically: unchanged stays unchanged, and the new
    // current key updates it once.
    expect(await script(python, KEYS, 'k1', 'declare', MARKER)).toEqual({ statuses: { enc_every: 'created' } });
    expect(await script(python, KEYS, 'k1', 'declare', MARKER)).toEqual({ statuses: { enc_every: 'unchanged' } });
    expect(await script(python, ROTATED, 'k2', 'declare', MARKER)).toEqual({ statuses: { enc_every: 'updated' } });
    expect(await script(python, ROTATED, 'k2', 'declare', MARKER)).toEqual({ statuses: { enc_every: 'unchanged' } });
    const spec = await db.one<{ payload: unknown }>("select spec -> 'payload' as payload from ripresa.schedules where name = 'enc_every'");
    expect(keyOf(spec.payload)).toBe('k2');
    expect(await rowsHolding(db, MARKER)).toEqual([]);
  });

  test('a value the keys cannot decrypt quarantines its task as undecodable, before any handler effect: a wrong key, an unknown key, a changed ciphertext, plaintext', { timeout: 180_000 }, async ({ db, fx, python }) => {
    const MARKER = `MARKER-${randomBytes(8).toString('hex')}`;
    const wrong = await enqueue(python, 'k1=another', 'k1', 'enc_a', 'enc_simple', MARKER);
    const unknown = await enqueue(python, 'k7=first', 'k7', 'enc_a', 'enc_simple', MARKER);
    const plain = await enqueue(python, '-', '-', 'enc_a', 'enc_simple', MARKER);
    const right = await enqueue(python, KEYS, 'k1', 'enc_a', 'enc_simple', MARKER);
    const changed = await enqueue(python, KEYS, 'k1', 'enc_a', 'enc_wait', MARKER);
    await worker(python, KEYS, 'k1', 'enc_a');
    await expect.poll(() => taskState(db, right), { timeout: 30_000 }).toBe('succeeded');
    await expect.poll(() => taskState(db, changed), { timeout: 30_000 }).toBe('waiting');
    // One base64 character of the step's ciphertext changed, then the receive woken: the replay reads it.
    const altered = await db.query(
      `update ripresa.checkpoints set value = jsonb_set(value, '{ok,data}', to_jsonb(overlay(value #>> '{ok,data}'
         placing case when substr(value #>> '{ok,data}', 20, 1) = 'A' then 'B' else 'A' end from 20 for 1)))
       where task_id = $1 and name = 'before' returning seq`,
      [changed],
    );
    expect(altered).toHaveLength(1);
    const effects = await fxSummary(fx, changed);
    expect(await script(python, KEYS, 'k1', 'send', changed, 'go', MARKER)).toEqual({ delivery: 'delivered' });

    const cases: [string, string][] = [
      [wrong, "can't decode the payload: payload: doesn't decrypt with key 'k1'"],
      [unknown, "can't decode the payload: payload: encrypted with key 'k7', which this application's keys don't include"],
      [plain, "can't decode the payload: payload: not encrypted, and this application reads encrypted values only"],
      [changed, "can't decode the checkpoint 0 (step 'before'): step 'before': doesn't decrypt with key 'k1'"],
    ];
    for (const [id, message] of cases) {
      await expect.poll(() => taskState(db, id), { timeout: 30_000, message }).toBe('quarantined');
      const error = (await taskRow(db, id)).error as { type: string; message: string };
      expect(error.type).toBe('undecodable_checkpoint');
      expect(error.message).toContain(message);
      expect(JSON.stringify(error)).not.toContain(MARKER);
    }
    for (const id of [wrong, unknown, plain]) expect(await fxSummary(fx, id)).toEqual({}); // no handler ran
    // The resumed handler started again, and its first durable call read the changed step: nothing after it ran.
    expect(await fxSummary(fx, changed)).toEqual({ ...effects, 'run/done@2': 1 });
    expect((await db.query<{ name: string }>('select name from ripresa_test.checkpoints where task_id = $1 order by seq', [changed])).map((c) => c.name)).toEqual(['before', 'go']);

    // Without encryption an envelope is refused; with read_plaintext, both kinds are read.
    const sealed = await enqueue(python, KEYS, 'k1', 'enc_b', 'enc_simple', MARKER);
    const open = await enqueue(python, '-', '-', 'enc_b', 'enc_simple', MARKER);
    const legacy = await enqueue(python, '-', '-', 'enc_c', 'enc_simple', MARKER);
    const current = await enqueue(python, KEYS, 'k1', 'enc_c', 'enc_simple', MARKER);
    await worker(python, '-', '-', 'enc_b');
    await worker(python, KEYS, 'k1', 'enc_c', { READ_PLAINTEXT: '1' });
    for (const id of [open, legacy, current]) await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
    await expect.poll(() => taskState(db, sealed), { timeout: 30_000 }).toBe('quarantined');
    expect((await taskRow(db, sealed)).error).toMatchObject({
      type: 'undecodable_checkpoint',
      message: "can't decode the payload: payload: encrypted with key 'k1', and this application has no encryption hook",
    });
    expect(await script(python, KEYS, 'k1', 'result', current)).toEqual({ value: { simple: MARKER } });
  });

  test("the engine's size limit applies to the ciphertext: a payload whose JSON fits in 1 MiB but whose envelope doesn't is refused before the round trip, naming the field", { timeout: 120_000 }, async ({ db, python }) => {
    const size = 800_000; // about 800 KB of JSON; as base64 with a nonce and a tag, about 1.07 MB
    expect(await script(python, '-', '-', 'big', String(size))).toMatchObject({ task_id: expect.any(String) });
    const refused = await script(python, KEYS, 'k1', 'big', String(size));
    expect(refused).toMatchObject({ error: 'ValueProfileError', field: 'payload' });
    expect(String(refused.message)).toMatch(/encrypted, it takes 10[0-9]{5} bytes as JSON, more than the 1048576 allowed/);
    expect(await script(python, KEYS, 'k1', 'big', String(size / 2))).toMatchObject({ task_id: expect.any(String) });
    expect((await db.query("select 1 from ripresa_test.tasks where queue = 'enc_big'")).length).toBe(2);
  });

  // A step's checkpoint is {"ok": value}, 8 bytes more, and the engine checks the whole: a step's or a
  // transactional step's value, or its envelope, may take 1,048,568 bytes. Each pair of sizes is the
  // largest stored and the smallest refused, with and without encryption (with key k1, the envelope of
  // n characters takes 51 + 4 * ceil((n + 30) / 3) bytes: 786,357 gives 1,048,567, 786,358 gives
  // 1,048,571). Before, a value 1 to 8 bytes over passed the SDK's 1 MiB check and the engine refused
  // its checkpoint ("value: ..."): the step's function had run, nothing was recorded, and the attempt
  // could make no durable call after it.
  test("a step's and a transactional step's value is checked inside its {\"ok\": ...} envelope, its ciphertext too, before the round trip: async and sync handlers; an encrypted result over 1 MiB fails its task without a retry", { timeout: 180_000 }, async ({ db, python }) => {
    const stored = (n: number) => ({ step: { stored: n }, transaction: { stored: n }, after: 'goes on' });
    const refused = (message: string) => ({
      step: { field: "step 'big'", message: `step 'big': ${message}` },
      transaction: { field: "transaction 'big'", message: `transaction 'big': ${message}` },
      after: 'goes on',
    });

    await worker(python, '-', '-', 'enc_size_plain');
    const plain = await script(python, '-', '-', 'sizes', 'enc_size_plain', 'enc_big=1048566', 'enc_big=1048567', 'enc_big_sync=1048566', 'enc_big_sync=1048567');
    const over = refused('a step\'s value is stored as {"ok": value}, so it may take at most 1048568 bytes as JSON and 63 levels: 1048577 bytes as JSON, more than 1048576');
    expect(plain).toEqual({ results: { 'enc_big=1048566': stored(1048566), 'enc_big=1048567': over, 'enc_big_sync=1048566': stored(1048566), 'enc_big_sync=1048567': over } });

    await worker(python, KEYS, 'k1', 'enc_size');
    const sealed = await script(python, KEYS, 'k1', 'sizes', 'enc_size', 'enc_big=786357', 'enc_big=786358', 'enc_big_sync=786357', 'enc_big_sync=786358', 'enc_big_result=800000');
    const sealedOver = refused('encrypted, it takes 1048571 bytes as JSON, more than the 1048568 allowed');
    expect(sealed).toEqual({
      results: {
        'enc_big=786357': stored(786357),
        'enc_big=786358': sealedOver,
        'enc_big_sync=786357': stored(786357),
        'enc_big_sync=786358': sealedOver,
        // 800,000 characters as an envelope: 51 + 4 * ceil(800,030 / 3) bytes.
        'enc_big_result=800000': { failed: { type: 'value_profile', message: 'result: encrypted, it takes 1066759 bytes as JSON, more than the 1048576 allowed' } },
      },
    });
    expect(await db.one("select failures, epoch from ripresa_test.tasks where task = 'enc_big_result'")).toEqual({ failures: 1, epoch: '1' });

    // What was stored fills its checkpoint to the byte: 1,048,576 bytes plain, 1,048,575 encrypted.
    const rows = await db.query<{ task: string; kind: string; bytes: number }>(
      "select t.task, c.kind, octet_length(c.value::text) as bytes from ripresa_test.checkpoints c join ripresa_test.tasks t on t.id = c.task_id where c.name = 'big' and c.value ? 'ok'",
    );
    expect(rows.map((r) => `${r.task} ${r.kind} ${r.bytes}`).sort()).toEqual(
      ['enc_big', 'enc_big_sync'].flatMap((t) => [`${t} step 1048575`, `${t} step 1048576`, `${t} transaction 1048575`, `${t} transaction 1048576`]).sort(),
    );
  });

  // PY13-B1 (Astra's focused review of Python round 13): App.enqueue sealed with the handle's App, and
  // both enqueue_many facades sent each item's payload as the App that made it had sealed it, so
  // App(encryption=...) given a plain App's handle or item stored plaintext, and returned a reference
  // reading with the wrong codec. A handle, an item, a task reference and a Child belong to the App
  // that made them: another App's is refused, naming the argument, before any database call. The
  // other App encrypts (key k-other) when the receiving one doesn't, and doesn't when it does.
  test("an App enqueues only its own tasks: another App's handle, item or reference is refused, naming it, before any database call, and a mixed batch writes nothing; both facades, encrypted receiving plain and plain receiving encrypted", { timeout: 180_000 }, async ({ db, python }) => {
    const POLICY = 'each App stores its values under its own encryption policy';
    const task = { field: 'task', message: `task: belongs to another App: enqueue it with the App that registered it (${POLICY})` };
    const item = (i: number) => ({ field: `items[${i}]`, message: `items[${i}]: belongs to another App: enqueue it with the App whose task made it (${POLICY})` });
    const target = { field: 'target', message: `target: belongs to another App: send to it with the App that made it (${POLICY})` };
    const notAnId = { field: 'task_id', message: 'task_id: must be a task id (a UUID)' }; // refs never reach another App's reads
    type Cross = { refused: unknown; unopened: boolean[]; transaction: string; foreign: string[]; foreign_state: string[]; own: string[]; parent: string; spawned: { child: string } };

    for (const [keys, queue] of [[KEYS, 'enc_cross_a'], ['-', 'enc_cross_b']] as const) {
      const MARKER = `MARKER-${randomBytes(8).toString('hex')}`;
      const out = (await script(python, keys, 'k1', 'cross', queue, MARKER)) as unknown as Cross;
      expect(out.refused, keys).toEqual({
        enqueue: task,
        enqueue_many: item(0),
        'sync enqueue_many': item(0),
        mixed: item(1),
        'sync mixed': item(1),
        'by hand': { field: 'items[0]', message: 'items[0]: must be an item Task.item made' },
        'mixed in a transaction': item(1),
        send: target,
        'sync send': target,
        result: notAnId,
        info: notAnId,
        cancel: notAnId,
        'sync result': notAnId,
      });
      // Before any database call: neither of the App's pools was opened, and the caller's transaction never began.
      expect(out.unopened, keys).toEqual([true, true]);
      expect(out.transaction, keys).toBe('IDLE');
      expect(out.foreign_state, keys).toEqual(['ready', 'ready']); // the other App's references work through it
      // A Child belongs to the App whose worker spawned it: the other App's send refuses it, its own's queues the message.
      expect(out.spawned, keys).toEqual({ child: expect.any(String), other: target, own: 'queued' });

      // What was written: the App's own four tasks, the other App's two, the parent and its child; nothing a refused call made.
      const rows = await db.query<{ id: string; payload: unknown }>('select id, payload from ripresa_test.tasks where queue like $1', [`${queue}%`]);
      const ownWrites = [...out.own, out.parent, out.spawned.child];
      expect(rows.map((r) => r.id).sort(), keys).toEqual([...ownWrites, ...out.foreign].sort());
      const payload = (id: string) => rows.find((r) => r.id === id)?.payload;
      if (keys === KEYS) {
        // Encrypted, receiving a plain App's: everything it wrote is an envelope, and the marker is in no row of the schema.
        for (const id of ownWrites) expect(payload(id), id).toEqual({ ...ENVELOPE, key: 'k1' });
        for (const id of out.foreign) expect(payload(id), id).toEqual({ other: 'own' });
        expect(await rowsHolding(db, MARKER)).toEqual([]);
      } else {
        // Plain, receiving an encrypted App's: it stores plaintext, as it's configured to, and the other App's
        // key is in that App's own two tasks alone.
        for (const id of out.own) expect(payload(id), id).toEqual({ secret: MARKER });
        for (const id of out.foreign) expect(payload(id), id).toEqual({ ...ENVELOPE, key: 'k-other' });
        expect((await rowsHolding(db, 'k-other')).length).toBe(2);
      }
    }
  });
});
