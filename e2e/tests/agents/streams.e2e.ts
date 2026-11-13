// Streams (contract section "Durable AI agents (E22)", agents.md 2.3): positions from the head that
// no trim removes, Astra's ring-wrap sequence at each isolation level (B1), each chunk's stream
// identity and the restart rule it feeds (S3), the head across continue_as_new, resume and a full
// ring, concurrent appenders against a reconnecting and a REPEATABLE READ reader, the ring's gap
// reported with first_position, fencing, and the bounds.

import { expect, test } from '../../fixtures/index.ts';
import { type Claimed, Engine, sqlError } from '../engine/helpers.ts';
import { LEVELS, type Level, continueAsNew, sessionAt } from '../waits/helpers.ts';
import { type Chunk, STREAM_APPEND_SQL, type StreamAppended, streamAppend, streamArgs, streamRead, streamStored } from './helpers.ts';

const at = (first: number, last: number) => ({ status: 'stored', first_position: String(first), last_position: String(last) });

async function started(e: Engine, keep?: number): Promise<{ id: string; c: Claimed }> {
  await e.putQueue('q', {});
  if (keep !== undefined) await e.query("update ripresa.queues set stream_keep = $1 where name = 'q'", [keep]);
  const id = await e.enqueue('q', 'job', {});
  return { id, c: await e.claimOne() };
}

/**
 * The SDK reader's rule (agents.md 2.3, contract SDK rule 5): a call is (run, seq); a chunk of a later
 * try of a call than the last one yielded for it ((epoch, try) greater) yields 'restart' first, and a
 * chunk of an earlier try is dropped.
 */
function render(chunks: Chunk[]): string[] {
  const last = new Map<string, [number, number]>();
  const out: string[] = [];
  for (const c of chunks) {
    const call = `${c.run}:${c.seq}`;
    const tryOf: [number, number] = [Number(c.epoch), c.try];
    const prev = last.get(call);
    if (prev && (tryOf[0] < prev[0] || (tryOf[0] === prev[0] && tryOf[1] < prev[1]))) continue;
    if (prev && (tryOf[0] > prev[0] || tryOf[1] > prev[1])) out.push('restart');
    last.set(call, tryOf);
    out.push(String(c.value));
  }
  return out;
}

test.describe('streams', () => {
  for (const level of LEVELS) {
    test(`${level}: Astra's ring wrap: a stale appender after positions 1 to 4 committed and 0 to 2 were trimmed stores 5, through 40001 and a retry above READ COMMITTED`, async ({ db, sessions }) => {
      const e = await Engine.open(db);
      const { id, c } = await started(e, 2);
      expect(await streamAppend(e, c, 0, 1, ['p0'])).toEqual(at(0, 0));
      const stale = await sessionAt(sessions, 'stale', level);
      await stale.begin();
      expect((await streamRead(stale, id)).map((r) => Number(r.position))).toEqual([0]);
      for (let p = 1; p <= 4; p++) expect(await streamAppend(e, c, p, 1, [`p${p}`])).toEqual(at(p, p));
      expect(await streamStored(e, id)).toEqual({ chunks: [[3, 'p3'], [4, 'p4']], head: 5 });
      if (level === 'read committed') {
        expect(await stale.query(STREAM_APPEND_SQL, streamArgs(c, 5, 1, ['p5']))).toEqual([at(5, 5)]);
        await stale.commit();
      } else {
        expect((await sqlError(stale.query(STREAM_APPEND_SQL, streamArgs(c, 5, 1, ['p5']))))?.code).toBe('40001');
        await stale.rollback();
        expect(await streamAppend(stale, c, 5, 1, ['p5'])).toEqual(at(5, 5));
      }
      expect(await streamStored(e, id)).toEqual({ chunks: [[4, 'p4'], [5, 'p5']], head: 6 });
      for (const r of [e, stale]) expect((await streamRead(r, id, 4, 100)).map((x) => [Number(x.position), x.value])).toEqual([[5, 'p5']]);
    });

    test(`${level}: an append whose snapshot predates another append in flight waits for it and takes the next positions`, async ({ db, sessions }) => {
      const e = await Engine.open(db);
      const { id, c } = await started(e);
      const a = await sessionAt(sessions, 'a', level);
      const b = await sessionAt(sessions, 'b', level);
      expect(await streamAppend(e, c, 0, 1, ['x'])).toEqual(at(0, 0));
      await b.begin();
      await b.query('select 1');
      await a.begin();
      expect(await a.query(STREAM_APPEND_SQL, streamArgs(c, 0, 1, ['a1', 'a2']))).toEqual([at(1, 2)]);
      const pending = b.start<StreamAppended>(STREAM_APPEND_SQL, streamArgs(c, 1, 1, ['b1']));
      await b.expectBlocked({ by: a, on: 'transactionid' });
      await a.commit();
      if (level === 'read committed') {
        expect(await pending).toEqual([at(3, 3)]);
        await b.commit();
      } else {
        expect((await sqlError(Promise.resolve(pending)))?.code).toBe('40001');
        await b.rollback();
        expect(await streamAppend(b, c, 1, 1, ['b1'])).toEqual(at(3, 3));
      }
      expect((await streamStored(e, id)).chunks).toEqual([[0, 'x'], [1, 'a1'], [2, 'a2'], [3, 'b1']]);
    });
  }

  test("each chunk carries its stream identity (run, seq, epoch, try): a step's second try, the next attempt, and a new run's call with the same seq", async ({ db }) => {
    const e = await Engine.open(db);
    const { id, c } = await started(e);
    expect(await streamAppend(e, c, 0, 1, ['a1', 'a2'])).toEqual(at(0, 1));
    // The step's first try failed; its second, in the same attempt, streams again.
    expect(await streamAppend(e, c, 0, 2, ['b1'])).toEqual(at(2, 2));
    // A crash: the next attempt (a later epoch) runs the call again from try 1, then the next call.
    expect(await e.release(c)).toBe('ok');
    const c2 = await e.claimOne();
    expect(await streamAppend(e, c2, 0, 1, ['c1'])).toEqual(at(3, 3));
    expect(await streamAppend(e, c2, 1, 1, ['c2'])).toEqual(at(4, 4));
    // continue_as_new: run 2's seq 0 is another call.
    expect((await continueAsNew(e, c2, {})).status).toBe('continued');
    const c3 = await e.claimOne();
    expect(await streamAppend(e, c3, 0, 1, ['d1'])).toEqual(at(5, 5));

    const rows = await streamRead(e, id);
    expect(rows.map((r) => [Number(r.position), r.run, r.seq, Number(r.epoch), r.try])).toEqual([
      [0, 1, 0, 1, 1],
      [1, 1, 0, 1, 1],
      [2, 1, 0, 1, 2],
      [3, 1, 0, 2, 1],
      [4, 1, 1, 2, 1],
      [5, 2, 0, 3, 1],
    ]);
    expect(rows.every((r) => r.first_position === '0')).toBe(true);
    expect(rows[0]!.created_at).toEqual(e.now);
    expect(Object.keys(rows[0]!)).toEqual(['position', 'run', 'seq', 'epoch', 'try', 'value', 'created_at', 'first_position']);
    // The restart rule on these inputs: one restart for the second try, one for the next attempt,
    // none for the new run's call.
    expect(render(rows)).toEqual(['a1', 'a2', 'restart', 'b1', 'restart', 'c1', 'c2', 'd1']);
    // Read in pages from a cursor, the same chunks.
    const paged: Chunk[] = [];
    for (let cursor = -1; ; ) {
      const page = await streamRead(e, id, cursor, 2);
      if (page.length === 0) break;
      paged.push(...page);
      cursor = Number(page[page.length - 1]!.position);
    }
    expect(paged).toEqual(rows);
  });

  test('the head continues across continue_as_new, resume and a full ring: positions never restart', async ({ db }) => {
    const e = await Engine.open(db);
    const { id, c } = await started(e, 3);
    expect(await streamAppend(e, c, 0, 1, ['r1 a', 'r1 b'])).toEqual(at(0, 1));
    expect((await continueAsNew(e, c, {})).status).toBe('continued');
    expect(await streamStored(e, id)).toEqual({ chunks: [[0, 'r1 a'], [1, 'r1 b']], head: 2 });
    const c2 = await e.claimOne();
    expect(await streamAppend(e, c2, 0, 1, ['r2 a', 'r2 b'])).toEqual(at(2, 3));
    expect(await streamStored(e, id)).toEqual({ chunks: [[1, 'r1 b'], [2, 'r2 a'], [3, 'r2 b']], head: 4 });
    expect((await e.fail(c2, { type: 'Boom', message: 'boom' }, false)).status).toBe('failed');
    expect((await e.one<{ s: string }>('select ripresa_v1.resume($1) as s', [id])).s).toBe('resumed');
    const c3 = await e.claimOne();
    // The ring is full: each append keeps the newest three, and positions go on from the head.
    expect(await streamAppend(e, c3, 0, 1, ['x4'])).toEqual(at(4, 4));
    expect(await streamAppend(e, c3, 1, 1, ['x5', 'x6', 'x7', 'x8', 'x9'])).toEqual(at(5, 9));
    expect(await streamStored(e, id)).toEqual({ chunks: [[7, 'x7'], [8, 'x8'], [9, 'x9']], head: 10 });
    const rows = await streamRead(e, id);
    expect(rows.map((r) => [Number(r.position), r.run, Number(r.epoch), r.first_position])).toEqual([
      [7, 2, 3, '7'],
      [8, 2, 3, '7'],
      [9, 2, 3, '7'],
    ]);
    // A ring larger than one append keeps it whole; lowering stream_keep trims on the next append.
    await e.query("update ripresa.queues set stream_keep = 1 where name = 'q'");
    expect(await streamAppend(e, c3, 2, 1, ['x10'])).toEqual(at(10, 10));
    expect(await streamStored(e, id)).toEqual({ chunks: [[10, 'x10']], head: 11 });
  });

  test('stream_keep lowered from 10,000 to 10 over a full ring: each append deletes at most its chunks plus 1,000, first_position the oldest kept after each, the ring at 10 in the end', { timeout: 120_000 }, async ({ db }) => {
    const e = await Engine.open(db);
    const { id, c } = await started(e);
    for (let s = 0; s < 10; s++) {
      expect(await streamAppend(e, c, s, 1, Array.from({ length: 1000 }, (_, i) => s * 1000 + i))).toEqual(at(s * 1000, s * 1000 + 999));
    }
    // One more: the ring is full at 10,000 and the append pushes out its own one chunk.
    expect(await streamAppend(e, c, 10, 1, [10_000])).toEqual(at(10_000, 10_000));
    const count = async () => (await e.one<{ n: number }>('select count(*)::int as n from ripresa.stream_chunks where task_id = $1', [id])).n;
    expect(await count()).toBe(10_000);
    expect(Number((await streamRead(e, id, -1, 1))[0]!.first_position)).toBe(1);

    await e.query("update ripresa.queues set stream_keep = 10 where name = 'q'");
    let first = 1;
    let head = 10_001;
    let stored = 10_000;
    const sizes = [1, 500, 1, 1, 1000, 1, 1, 1, 1, 1, 3, 2];
    for (const [k, n] of sizes.entries()) {
      expect(await streamAppend(e, c, 11 + k, 1, Array.from({ length: n }, (_, i) => head + i))).toEqual(at(head, head + n - 1));
      head += n;
      const want = Math.max(first, Math.min(head - 10, first + n + 1000));
      const after = await count();
      // Deleted: what was stored plus the append's chunks, less what is left.
      expect(stored + n - after, `append ${k} of ${n}`).toBeLessThanOrEqual(n + 1000);
      expect(stored + n - after, `append ${k} of ${n}`).toBe(want - first);
      first = want;
      stored = after;
      expect(stored).toBe(head - first);
      const page = await streamRead(e, id, -1, 2);
      expect(Number(page[0]!.first_position), `append ${k}`).toBe(first);
      expect(Number(page[0]!.position)).toBe(first);
      // A reader behind the ring sees the gap from first_position; one inside it reads on in order.
      const inside = await streamRead(e, id, head - 3, 10);
      expect(inside.map((r) => Number(r.position))).toEqual([head - 2, head - 1]);
    }
    // Drained: the ring holds the newest 10, and stays at 10.
    expect(stored).toBe(10);
    expect(await streamStored(e, id)).toEqual({ chunks: Array.from({ length: 10 }, (_, i) => [head - 10 + i, head - 10 + i]), head });
  });

  test("a reader whose cursor fell behind the ring reports the gap from first_position, and a cursor at the end reads nothing", async ({ db }) => {
    const e = await Engine.open(db);
    const { id, c } = await started(e, 5);
    expect(await streamAppend(e, c, 0, 1, [0, 1, 2, 3])).toEqual(at(0, 3));
    const first = await streamRead(e, id, -1, 3);
    expect(first.map((r) => Number(r.position))).toEqual([0, 1, 2]);
    const cursor = 2;
    expect(await streamAppend(e, c, 1, 1, [4, 5, 6, 7, 8, 9, 10, 11])).toEqual(at(4, 11));
    const next = await streamRead(e, id, cursor, 100);
    const firstPosition = Number(next[0]!.first_position);
    expect(firstPosition).toBe(7);
    // The gap cursor + 1 .. first_position - 1, which the ring trimmed, then the rest in order.
    expect([cursor + 1, firstPosition - 1]).toEqual([3, 6]);
    expect(next.map((r) => [Number(r.position), r.value])).toEqual([[7, 7], [8, 8], [9, 9], [10, 10], [11, 11]]);
    expect(await streamRead(e, id, 11)).toEqual([]);
    expect(await streamRead(e, id, 9_007_199_254_740_991)).toEqual([]);
    // A task that never streamed, or an unknown one, reads nothing.
    expect(await streamRead(e, await e.enqueue('q', 'job', {}))).toEqual([]);
    expect(await streamRead(e, '00000000-0000-4000-8000-000000000001')).toEqual([]);
  });

  test("a stale attempt's append is refused (lease_lost) and writes nothing, the head included", async ({ db }) => {
    const e = await Engine.open(db);
    const { id, c } = await started(e);
    expect(await streamAppend(e, c, 0, 1, ['a'])).toEqual(at(0, 0));
    expect(await e.release(c)).toBe('ok');
    const lost = { status: 'lease_lost', first_position: null, last_position: null };
    // Released and not yet claimed again, then claimed by the next attempt.
    expect(await streamAppend(e, c, 1, 1, ['stale'])).toEqual(lost);
    const c2 = await e.claimOne();
    expect(await streamAppend(e, c, 1, 1, ['stale'])).toEqual(lost);
    // An expired lease is lost too, before anyone claims the task; a token not the task's is lost.
    await e.advance(11_000);
    expect(await streamAppend(e, c2, 1, 1, ['late'])).toEqual(lost);
    expect(await streamAppend(e, { ...c2, lease_token: '00000000-0000-4000-8000-000000000002' }, 1, 1, ['x'])).toEqual(lost);
    expect(await streamStored(e, id)).toEqual({ chunks: [[0, 'a']], head: 1 });
    // A task that never streamed gets no head from a refused append.
    const other = await e.enqueue('q', 'job', {});
    expect(await streamAppend(e, { task_id: other, epoch: 1, lease_token: c.lease_token }, 0, 1, ['x'])).toEqual(lost);
    expect(await streamStored(e, other)).toEqual({ chunks: [], head: null });
    // No checkpoint: an append isn't a durable operation.
    expect(await e.query('select seq from ripresa.checkpoints where task_id = $1', [id])).toEqual([]);
  });

  test('arguments outside the bounds are refused with 22023 before anything is written', async ({ db }) => {
    const e = await Engine.open(db);
    const { id, c } = await started(e);
    const sql = 'select * from ripresa_v1.stream_append($1, $2, $3, $4, $5, $6::jsonb)';
    const cases: Array<[number, number, string, RegExp]> = [
      [0, 1, '[]', /^chunks: /],
      [0, 1, '{"a": 1}', /^chunks: /],
      [0, 1, '"x"', /^chunks: /],
      [0, 1, JSON.stringify(Array.from({ length: 1001 }, (_, i) => i)), /^chunks: /],
      [0, 1, JSON.stringify(['x'.repeat(65_535)]), /^chunks\[0\]: .*65536/],
      [0, 1, JSON.stringify(Array.from({ length: 17 }, () => 'y'.repeat(65_000))), /^chunks: .*1048576/],
      [0, 1, JSON.stringify([1, 2 ** 53]), /^chunks\[1\]: /],
      [-1, 1, '["a"]', /^seq: /],
      [0, 0, '["a"]', /^try: /],
    ];
    for (const [seq, tryNo, chunks, message] of cases) {
      const err = await sqlError(e.query(sql, [c.task_id, c.epoch, c.lease_token, seq, tryNo, chunks]));
      expect(err, `${seq} ${tryNo} ${chunks.slice(0, 30)}`).toMatchObject({ code: '22023', message: expect.stringMatching(message) });
    }
    for (const args of [[null, c.epoch, c.lease_token], [c.task_id, 0, c.lease_token], [c.task_id, c.epoch, null]]) {
      expect((await sqlError(e.query(sql, [...args, 0, 1, '["a"]'])))?.code).toBe('22023');
    }
    // At the bounds: a chunk of 65,536 bytes as JSON text; 1,000 chunks.
    expect(await streamAppend(e, c, 0, 1, ['x'.repeat(65_534)])).toEqual(at(0, 0));
    expect(await streamAppend(e, c, 0, 1, Array.from({ length: 1000 }, (_, i) => i))).toEqual(at(1, 1000));
    for (const [after, limit] of [[-2, 10], [-1, 0], [-1, 1001], [2 ** 53, 10]] as const) {
      expect((await sqlError(e.query('select * from ripresa_v1.stream_read($1, $2, $3)', [id, after, limit])))?.code, `${after} ${limit}`).toBe('22023');
    }
    expect((await sqlError(e.query('select * from ripresa_v1.stream_read($1)', [null])))?.code).toBe('22023');
    expect((await streamRead(e, id, -1, 1000)).length).toBe(1000);
    expect((await streamStored(e, id)).head).toBe(1001);
  });

  test("stream_keep is a queue setting: 10,000 by default, 1 to 1,000,000", async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', {});
    expect((await e.one<{ k: number }>("select stream_keep as k from ripresa.queues where name = 'q'")).k).toBe(10_000);
    for (const bad of [0, 1_000_001]) {
      expect((await sqlError(e.query("update ripresa.queues set stream_keep = $1 where name = 'q'", [bad])))?.code).toBe('23514');
    }
    await e.query("update ripresa.queues set stream_keep = 1000000 where name = 'q'");
    await e.query("update ripresa.queues set stream_keep = 1 where name = 'q'");
  });

  test('four READ COMMITTED appenders against a reconnecting reader and a REPEATABLE READ reader: every chunk once and in order', { timeout: 120_000 }, async ({ db, sessions }) => {
    const e = await Engine.open(db);
    const { id, c } = await started(e);
    const APPENDERS = 4;
    const EACH = 30;
    const total = APPENDERS * EACH * 3;
    const appenders = await Promise.all(Array.from({ length: APPENDERS }, (_, w) => sessionAt(sessions, `appender ${w}`, 'read committed')));
    let done = false;
    const read = async (level: Level): Promise<number[]> => {
      const seen: number[] = [];
      let cursor = -1;
      let s = await sessionAt(sessions, `${level} reader 0`, level);
      for (let page = 0; seen.length < total; page++) {
        // The READ COMMITTED reader reconnects every 10 pages, keeping only its cursor; the
        // REPEATABLE READ reader reads three pages per transaction, from one snapshot.
        if (level === 'read committed' && page > 0 && page % 10 === 0) s = await sessionAt(sessions, `${level} reader ${page}`, level);
        if (level === 'repeatable read') await s.begin();
        for (let k = 0; k < 3; k++) {
          const rows = await streamRead(s, id, cursor, 7);
          for (const r of rows) {
            expect(Number(r.first_position)).toBe(0);
            seen.push(Number(r.position));
          }
          if (rows.length > 0) cursor = Number(rows[rows.length - 1]!.position);
        }
        if (level === 'repeatable read') await s.commit();
        if (done && seen.length < total && (await streamRead(s, id, cursor, 1)).length === 0) break;
      }
      return seen;
    };
    const readers = [read('read committed'), read('repeatable read')];
    const results = await Promise.all(
      appenders.map(async (s, w) => {
        const out: StreamAppended[] = [];
        for (let i = 0; i < EACH; i++) out.push(await streamAppend(s, c, w, i + 1, [`${w}.${i}.0`, `${w}.${i}.1`, `${w}.${i}.2`]));
        return out;
      }),
    );
    done = true;
    const want = Array.from({ length: total }, (_, i) => i);
    const [seenRc, seenRr] = await Promise.all(readers);
    expect(seenRc).toEqual(want);
    expect(seenRr).toEqual(want);
    // Each append's chunks are contiguous, and carry its call and try.
    expect(results.flat().every((r) => r.status === 'stored' && Number(r.last_position) - Number(r.first_position) === 2)).toBe(true);
    const rows = await e.query<{ position: string; seq: number; try: number; value: string }>(
      "select position, seq, try, value #>> '{}' as value from ripresa.stream_chunks where task_id = $1 order by position",
      [id],
    );
    expect(rows.length).toBe(total);
    for (const r of rows) expect(r.value.startsWith(`${r.seq}.${r.try - 1}.`)).toBe(true);
  });
});
