// The message log's positions under concurrency (agents.md 2.2 and 2.9; contract section "Durable
// AI agents (E22)", "Positions under the row lock"): dense and in commit order at READ COMMITTED;
// 40001 for a REPEATABLE READ or SERIALIZABLE appender whose snapshot predates another append, and
// its retry; the 16-log bound at every level, through the count's witness; and keyset readers that
// neither skip nor repeat while appends commit.

import { expect, test } from '../../fixtures/index.ts';
import { type Claimed, Engine, sqlError } from '../engine/helpers.ts';
import { LEVELS, type Level, sessionAt, settle } from '../waits/helpers.ts';
import { APPEND_SQL, append, type Appended, appendArgs, entries, logRows, stored } from './helpers.ts';

async function started(e: Engine): Promise<{ id: string; c: Claimed }> {
  const id = await e.enqueue('q', 'job', {});
  return { id, c: await e.claimOne() };
}

test.describe('log positions under concurrency', () => {
  for (const level of LEVELS) {
    test(`${level}: an append whose snapshot predates another append (in flight, then committed) gets the next positions, through 40001 and a retry above READ COMMITTED`, async ({ db, sessions }) => {
      const e = await Engine.open(db);
      const { id, c } = await started(e);
      const a = await sessionAt(sessions, 'a', level);
      const b = await sessionAt(sessions, 'b', level);
      expect((await append(e, c, 0, 'chat', ['p0'])).status).toBe('stored');

      // In flight: b's snapshot is taken, a appends and holds the task row, b's append waits for it.
      await b.begin();
      await b.query('select 1');
      await a.begin();
      expect(await a.query(APPEND_SQL, appendArgs(c, 1, 'chat', ['a1', 'a2']))).toEqual([{ status: 'stored', first_position: '1', count: 2 }]);
      const pending = b.start<Appended>(APPEND_SQL, appendArgs(c, 2, 'chat', ['b1']));
      await b.expectBlocked({ by: a, on: 'transactionid' });
      await a.commit();
      expect(await settle(level, b, pending, APPEND_SQL, appendArgs(c, 2, 'chat', ['b1']))).toEqual([{ status: 'stored', first_position: '3', count: 1 }]);
      if (b.client.getTransactionStatus() !== 'I') await b.commit();

      // Committed before b's append: b's snapshot still predates it.
      await b.begin();
      await b.query('select 1');
      expect(await append(a, c, 3, 'chat', ['a3'])).toEqual({ status: 'stored', first_position: '4', count: 1 });
      if (level === 'read committed') {
        expect(await b.query(APPEND_SQL, appendArgs(c, 4, 'chat', ['b2']))).toEqual([{ status: 'stored', first_position: '5', count: 1 }]);
        await b.commit();
      } else {
        expect((await sqlError(b.query(APPEND_SQL, appendArgs(c, 4, 'chat', ['b2']))))?.code).toBe('40001');
        await b.rollback();
        expect(await append(b, c, 4, 'chat', ['b2'])).toEqual({ status: 'stored', first_position: '5', count: 1 });
      }
      expect(await stored(e, id, 'chat')).toEqual([[0, 'p0'], [1, 'a1'], [2, 'a2'], [3, 'b1'], [4, 'a3'], [5, 'b2']]);
      // Every level's reader after cursor 4 gets 5.
      expect((await entries(b, id, 'chat', 4)).map((r) => r.value)).toEqual(['b2']);
    });

    test(`${level}: the seventeenth log is refused (RP003 max_task_logs), and appends to the sixteen go on`, async ({ db, sessions }) => {
      const e = await Engine.open(db);
      const { id, c } = await started(e);
      for (let i = 0; i < 16; i++) expect((await append(e, c, i, `log ${i}`, [i])).status).toBe('stored');
      const s = await sessionAt(sessions, 's', level);
      const err = (await sqlError(append(s, c, 16, 'log 16', ['x']))) as { code?: string; constraint?: string; message?: string };
      expect(err).toMatchObject({ code: 'RP003', constraint: 'max_task_logs', message: expect.stringContaining('at most 16 logs per task') });
      expect(await append(s, c, 16, 'log 15', ['more'])).toEqual({ status: 'stored', first_position: '1', count: 1 });
      expect(await logRows(e, id)).toEqual({ entries: 17, logs: 16, counts: 16 });
    });
  }

  test('two stale REPEATABLE READ sessions each creating a sixteenth log: one 40001, and its retry is refused', async ({ db, sessions }) => {
    const e = await Engine.open(db);
    const { id, c } = await started(e);
    for (let i = 0; i < 15; i++) expect((await append(e, c, i, `log ${i}`, [i])).status).toBe('stored');
    const a = await sessionAt(sessions, 'a', 'repeatable read');
    const b = await sessionAt(sessions, 'b', 'repeatable read');
    await a.begin();
    await a.query('select 1');
    await b.begin();
    await b.query('select 1');
    expect(await a.query(APPEND_SQL, appendArgs(c, 15, 'sixteenth a', ['a']))).toEqual([{ status: 'stored', first_position: '0', count: 1 }]);
    const pending = b.start<Appended>(APPEND_SQL, appendArgs(c, 16, 'sixteenth b', ['b']));
    await b.expectBlocked({ by: a, on: 'transactionid' });
    await a.commit();
    expect((await sqlError(Promise.resolve(pending)))?.code).toBe('40001');
    await b.rollback();
    expect(await sqlError(append(b, c, 16, 'sixteenth b', ['b']))).toMatchObject({ code: 'RP003', constraint: 'max_task_logs' });
    expect(await logRows(e, id)).toEqual({ entries: 16, logs: 16, counts: 16 });
    expect(await e.query('select log from ripresa.logs where task_id = $1 and log like $2', [id, 'sixteenth%'])).toEqual([{ log: 'sixteenth a' }]);
  });

  test('four READ COMMITTED appenders and two keyset readers: positions dense, each append contiguous, every entry read once in order', async ({ db, sessions }) => {
    const e = await Engine.open(db);
    const { id, c } = await started(e);
    const APPENDERS = 4;
    const EACH = 25;
    const total = APPENDERS * EACH * 2;
    const appenders = await Promise.all(Array.from({ length: APPENDERS }, (_, w) => sessionAt(sessions, `appender ${w}`, 'read committed')));
    const reader = await sessionAt(sessions, 'reader', 'read committed');
    const rrReader = await sessionAt(sessions, 'rr reader', 'repeatable read');

    let done = false;
    const read = async (level: Level, s: typeof reader): Promise<number[]> => {
      const seen: number[] = [];
      let cursor = -1;
      while (seen.length < total) {
        // The REPEATABLE READ reader reads three pages per transaction, from one snapshot.
        if (level === 'repeatable read') await s.begin();
        for (let page = 0; page < 3; page++) {
          const rows = await entries(s, id, 'chat', cursor, 7);
          for (const r of rows) seen.push(Number(r.position));
          if (rows.length > 0) cursor = Number(rows[rows.length - 1]!.position);
        }
        if (level === 'repeatable read') await s.commit();
        if (done && seen.length < total && (await entries(s, id, 'chat', cursor, 1)).length === 0) break;
      }
      return seen;
    };
    const readers = [read('read committed', reader), read('repeatable read', rrReader)];
    const results = await Promise.all(
      appenders.map(async (s, w) => {
        const out: Appended[] = [];
        for (let i = 0; i < EACH; i++) {
          const seq = w * EACH + i;
          out.push(await append(s, c, seq, 'chat', [`${seq}.0`, `${seq}.1`]));
        }
        return out;
      }),
    );
    done = true;
    const [seenRc, seenRr] = await Promise.all(readers);
    const want = Array.from({ length: total }, (_, i) => i);
    expect(seenRc).toEqual(want);
    expect(seenRr).toEqual(want);
    expect(results.flat().every((r) => r.status === 'stored' && r.count === 2)).toBe(true);
    expect(results.flat().map((r) => Number(r.first_position)).sort((x, y) => x - y)).toEqual(want.filter((p) => p % 2 === 0));
    // Each append's two entries are contiguous and its checkpoint names them.
    const rows = await e.query<{ position: string; seq: number; value: string; from: string }>(
      `select e.position, e.seq, e.value #>> '{}' as value, c.value ->> 'from' as from
       from ripresa.log_entries e join ripresa.checkpoints c on c.task_id = e.task_id and c.seq = e.seq
       where e.task_id = $1 order by e.position`,
      [id],
    );
    expect(rows.length).toBe(total);
    for (const r of rows) {
      const k = Number(r.position) - Number(r.from);
      expect(r.value).toBe(`${r.seq}.${k}`);
    }
  });
});
