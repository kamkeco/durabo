// The message log (contract section "Durable AI agents (E22)", agents.md 2.2): log_append's
// answers, fencing, replay and bounds; the reads; and the logs surviving continue_as_new and resume.

import { expect, test } from '../../fixtures/index.ts';
import { Engine, sqlError } from '../engine/helpers.ts';
import { checkpointAt, continueAsNew } from '../waits/helpers.ts';
import { append, entries, head, logRows, stored, tail } from './helpers.ts';

const at = (first: number, count: number) => ({ first_position: String(first), count });

test.describe('the message log', () => {
  test('appends take dense positions, record them (not the values) as a log checkpoint, and read back in order', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    const c = await e.claimOne();
    expect(await head(e, id, 'chat')).toBe(0);
    expect(await tail(e, id, 'chat')).toEqual([]);
    expect(await append(e, c, 0, 'chat', [{ role: 'user', text: 'hi' }, { role: 'assistant', text: 'hello' }])).toEqual({ status: 'stored', ...at(0, 2) });
    expect(await append(e, c, 1, 'chat', ['third'])).toEqual({ status: 'stored', ...at(2, 1) });
    // Another log of the same task numbers its own positions.
    expect(await append(e, c, 2, 'notes 📝', [1, 2, 3])).toEqual({ status: 'stored', ...at(0, 3) });
    expect(await checkpointAt(e, id, 0)).toEqual({ kind: 'log', name: 'chat', value: { from: 0, count: 2 } });
    expect(await checkpointAt(e, id, 2)).toEqual({ kind: 'log', name: 'notes 📝', value: { from: 0, count: 3 } });

    const all = await entries(e, id, 'chat');
    expect(all.map((r) => [Number(r.position), r.run, r.seq, r.value])).toEqual([
      [0, 1, 0, { role: 'user', text: 'hi' }],
      [1, 1, 0, { role: 'assistant', text: 'hello' }],
      [2, 1, 1, 'third'],
    ]);
    expect(all[0]!.created_at).toEqual(e.now);
    expect((await entries(e, id, 'chat', 0, 1)).map((r) => r.value)).toEqual([{ role: 'assistant', text: 'hello' }]);
    expect((await tail(e, id, 'chat', 2)).map((r) => r.value)).toEqual([{ role: 'assistant', text: 'hello' }, 'third']);
    expect((await tail(e, id, 'chat', 1000)).length).toBe(3);
    expect(await head(e, id, 'chat')).toBe(3);
    expect(await head(e, id, 'notes 📝')).toBe(3);
    expect(await head(e, id, 'unknown')).toBe(0);
    expect(await logRows(e, id)).toEqual({ entries: 6, logs: 2, counts: 2 });
    // put_checkpoint doesn't write the engine's kind.
    expect((await sqlError(e.putCheckpoint(c, 5, 'log', 'chat', { from: 0, count: 1 })))?.code).toBe('22023');
  });

  test('a repeat after a lost answer gets exists at the original positions, and the original values stay, even when its entries differ', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    const c = await e.claimOne();
    expect(await append(e, c, 0, 'chat', [{ v: 'original' }])).toEqual({ status: 'stored', ...at(0, 1) });
    expect(await append(e, c, 1, 'chat', ['next'])).toEqual({ status: 'stored', ...at(1, 1) });
    expect(await append(e, c, 0, 'chat', [{ v: 'changed' }, { v: 'more' }])).toEqual({ status: 'exists', ...at(0, 1) });
    expect(await stored(e, id, 'chat')).toEqual([[0, { v: 'original' }], [1, 'next']]);
    // Another operation at the seq, or the same append under another log's name: conflict.
    expect(await append(e, c, 0, 'other', ['x'])).toEqual({ status: 'conflict', first_position: null, count: null });
    expect((await e.putCheckpoint(c, 0, 'step', 'chat', { ok: 1 })).status).toBe('conflict');
    expect(await e.putCheckpoint(c, 3, 'step', 's', { ok: 1 })).toMatchObject({ status: 'stored' });
    expect(await append(e, c, 3, 'chat', ['x'])).toEqual({ status: 'conflict', first_position: null, count: null });
    expect(await logRows(e, id)).toEqual({ entries: 2, logs: 1, counts: 1 });
  });

  test("a stale attempt's append is refused (lease_lost) and stores nothing", async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    const c1 = await e.claimOne();
    expect((await append(e, c1, 0, 'chat', ['a'])).status).toBe('stored');
    expect(await e.release(c1)).toBe('ok');
    const c2 = await e.claimOne();
    expect(await append(e, c1, 1, 'chat', ['stale'])).toEqual({ status: 'lease_lost', first_position: null, count: null });
    // An expired lease is lost too, even before anyone claims the task.
    await e.advance(11_000);
    expect((await append(e, c2, 1, 'chat', ['late'])).status).toBe('lease_lost');
    expect(await stored(e, id, 'chat')).toEqual([[0, 'a']]);
    expect(await checkpointAt(e, id, 1)).toBeUndefined();
  });

  test('a corrupt log checkpoint quarantines the task, and a repeat of that call gets quarantined again', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    const c = await e.claimOne();
    expect((await append(e, c, 0, 'chat', ['a'])).status).toBe('stored');
    await e.query("update ripresa.checkpoints set value = '{\"from\": -1, \"count\": 1}' where task_id = $1 and seq = 0", [id]);
    expect((await append(e, c, 0, 'chat', ['a'])).status).toBe('quarantined');
    const t = await e.task(id);
    expect(t.state).toBe('quarantined');
    expect(t.error).toMatchObject({ type: 'corrupt_checkpoint', seq: 0, kind: 'log', name: 'chat' });
    expect((await append(e, c, 0, 'chat', ['a'])).status).toBe('quarantined');
    expect((await append(e, c, 0, 'chat', ['b'])).status).toBe('lease_lost');
  });

  test('arguments outside the profile are refused with 22023 before anything is written', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    const c = await e.claimOne();
    const big = 'x'.repeat(1_048_576);
    const cases: Array<[string, unknown, RegExp]> = [
      ['', ['a'], /^log: /],
      ['x'.repeat(256), ['a'], /^log: /],
      ['chat', [], /^entries: /],
      ['chat', Array.from({ length: 101 }, (_, i) => i), /^entries: /],
      ['chat', [big], /^entries\[0\]: /],
      ['chat', Array.from({ length: 9 }, () => 'y'.repeat(1_000_000)), /^entries: .*8388608/],
      ['chat', [1, 2 ** 53], /^entries\[1\]: /],
    ];
    for (const [log, value, message] of cases) {
      const err = await sqlError(e.query('select * from ripresa_v1.log_append($1, $2, $3, 0, $4, $5::jsonb)', [c.task_id, c.epoch, c.lease_token, log, JSON.stringify(value)]));
      expect(err, `${log.slice(0, 10)} ${JSON.stringify(value).slice(0, 30)}`).toMatchObject({ code: '22023', message: expect.stringMatching(message) });
    }
    const notArray = await sqlError(e.query('select * from ripresa_v1.log_append($1, $2, $3, 0, $4, $5::jsonb)', [c.task_id, c.epoch, c.lease_token, 'chat', '{"a": 1}']));
    expect(notArray?.code).toBe('22023');
    // 255 bytes, the last character 4 bytes, is a name; 100 entries is an append.
    const name = 'n'.repeat(251) + '😀';
    expect(await append(e, c, 0, name, Array.from({ length: 100 }, (_, i) => i))).toEqual({ status: 'stored', ...at(0, 100) });
    for (const [sql, args] of [
      ['select * from ripresa_v1.log_entries($1, $2, $3, $4)', [id, 'chat', -2, 10]],
      ['select * from ripresa_v1.log_entries($1, $2, $3, $4)', [id, 'chat', -1, 1001]],
      ['select * from ripresa_v1.log_tail($1, $2, $3)', [id, 'chat', 0]],
      ['select * from ripresa_v1.log_head($1, $2)', [null, 'chat']],
      ['select * from ripresa_v1.log_head($1, $2)', [id, '']],
    ] as const) {
      expect((await sqlError(e.query(sql, [...args])))?.code, `${sql} ${JSON.stringify(args)}`).toBe('22023');
    }
    expect(await logRows(e, id)).toEqual({ entries: 100, logs: 1, counts: 1 });
  });

  test("RP003 at the queue's max_log_entries, naming it, with nothing written", async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', {});
    await e.query("update ripresa.queues set max_log_entries = 5 where name = 'q'");
    const id = await e.enqueue('q', 'job', {});
    const c = await e.claimOne();
    expect(await append(e, c, 0, 'chat', [1, 2, 3])).toEqual({ status: 'stored', ...at(0, 3) });
    const err = (await sqlError(append(e, c, 1, 'chat', [4, 5, 6]))) as { code?: string; constraint?: string; message?: string };
    expect(err).toMatchObject({ code: 'RP003', constraint: 'max_log_entries', message: expect.stringContaining('at most 5 entries per log') });
    expect(await checkpointAt(e, id, 1)).toBeUndefined();
    // The bound is per log, and an append that reaches it exactly is stored.
    expect(await append(e, c, 1, 'chat', [4, 5])).toEqual({ status: 'stored', ...at(3, 2) });
    expect((await sqlError(append(e, c, 2, 'chat', [6])))?.code).toBe('RP003');
    expect(await append(e, c, 2, 'other', [1, 2, 3, 4, 5])).toEqual({ status: 'stored', ...at(0, 5) });
    expect(await head(e, id, 'chat')).toBe(5);
    // Out of range settings are refused by the column's check.
    expect((await sqlError(e.query("update ripresa.queues set max_log_entries = 0 where name = 'q'")))?.code).toBe('23514');
    expect((await sqlError(e.query("update ripresa.queues set max_log_entries = 10000001 where name = 'q'")))?.code).toBe('23514');
    expect((await e.one<{ m: number }>("select max_log_entries as m from ripresa.queues where name = 'q'")).m).toBe(5);
    expect((await e.one<{ d: string }>("select column_default as d from information_schema.columns where table_schema = 'ripresa' and table_name = 'queues' and column_name = 'max_log_entries'")).d).toBe('100000');
  });

  test('continue_as_new and resume keep the logs: positions continue, and the new run appends after them', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    const c1 = await e.claimOne();
    expect((await append(e, c1, 0, 'chat', ['turn 1'])).status).toBe('stored');
    expect((await continueAsNew(e, c1, { turn: 2 })).status).toBe('continued');
    expect(await checkpointAt(e, id, 0)).toBeUndefined();
    expect(await logRows(e, id)).toEqual({ entries: 1, logs: 1, counts: 1 });

    const c2 = await e.claimOne();
    expect(await head(e, id, 'chat')).toBe(1);
    expect(await append(e, c2, 0, 'chat', ['turn 2'])).toEqual({ status: 'stored', ...at(1, 1) });
    expect((await entries(e, id, 'chat')).map((r) => [Number(r.position), r.run, r.seq, r.value])).toEqual([
      [0, 1, 0, 'turn 1'],
      [1, 2, 0, 'turn 2'],
    ]);
    expect((await e.fail(c2, { type: 'Boom', message: 'boom' }, false)).status).toBe('failed');
    expect(await logRows(e, id)).toEqual({ entries: 2, logs: 1, counts: 1 });

    expect((await e.one<{ s: string }>('select ripresa_v1.resume($1) as s', [id])).s).toBe('resumed');
    const c3 = await e.claimOne();
    expect(await append(e, c3, 1, 'chat', ['after resume'])).toEqual({ status: 'stored', ...at(2, 1) });
    expect(await stored(e, id, 'chat')).toEqual([[0, 'turn 1'], [1, 'turn 2'], [2, 'after resume']]);
    expect(await logRows(e, id)).toEqual({ entries: 3, logs: 1, counts: 1 });
  });
});
