// The export (E11): export_page, tasks' histories as export format 1's lines (contract section
// "Changing workflow code (E11)", "Versions and drains"; design docs/design/versioning.md, section
// 2.4). Each task's lines come together and end with its end line; a call returns at most 32 MiB
// and 10,000 index entries, always a whole line; and a task read across calls goes on only in the
// REPEATABLE READ or SERIALIZABLE READ ONLY transaction, holding no xid, that read its first page
// (round 3's B3, round 4's xid check), so its lines come from one snapshot or never get an end line.

import { expect, test } from '../../fixtures/index.ts';
import type { Sessions } from '../../fixtures/index.ts';
import { pgBin, skipWithoutPg, withScratch } from '../../support/scratch-postgres.ts';
import { Engine, type Lease, sqlError } from '../engine/helpers.ts';
import { continueAsNew, type Runner, sessionAt } from '../waits/helpers.ts';
import { exportPage, type Line, patched } from './helpers.ts';

const MIB_32 = 33_554_432;
/** The binaries for a scratch primary and standby of the test's own (e2e/support/scratch-postgres.ts). */
const BIN = pgBin();
const BIG = 'x'.repeat(1_048_000);
// A session's errors carry its label first ("rc: ...").
const REFUSED = expect.stringContaining('export continues a task only in the transaction that began it');

/** A running task with 33 steps of about 1 MiB each, which no one call returns whole. */
async function bigTask(e: Engine, queue = 'q'): Promise<{ id: string; lease: Lease }> {
  const id = await e.enqueue(queue, 'job', { big: true });
  const lease: Lease = await e.claimOne(queue);
  for (let seq = 0; seq < 33; seq++) await e.putCheckpoint(lease, seq, 'step', `s${seq}`, { ok: BIG });
  return { id, lease };
}

const kinds = (lines: Line[]) => lines.map((l) => (l.type === 'checkpoint' ? `checkpoint:${String(l.seq)}` : l.type));

/** The lines' summary a replay checks: what each line is, and the end line's counts. */
function shape(lines: Line[]) {
  return { kinds: kinds(lines), end: lines.find((l) => l.type === 'end') ?? null };
}

/** A session in a transaction of the given mode, as the CLI begins its pages. */
async function inTransaction(sessions: Sessions, label: string, mode: string) {
  const s = await sessionAt(sessions, label, 'read committed');
  await s.begin(mode);
  return s;
}

/** Page one of the big task in a REPEATABLE READ READ ONLY transaction: the task goes on across calls. */
async function firstPage(r: Runner, id: string, filter: Record<string, unknown> = {}) {
  const first = await exportPage(r, { task_ids: [id], which: 'all', ...filter });
  expect(first.lines.some((l) => l.type === 'end')).toBe(false);
  expect(first.page.bytes).toBeLessThanOrEqual(MIB_32);
  expect(first.page.next?.task).toMatchObject({ id, part: 'checkpoints', attempts: 1, wait_results: 0 });
  expect(first.page.next?.txn).toMatch(/^[0-9a-f-]{36}$/);
  return first;
}

test.describe('export_page: lines', () => {
  test("each task's lines together, in order: task, attempts by epoch, checkpoints by seq with patches first, children's rows, end with its counts", async ({ db, invariants }) => {
    invariants.optOut("writes a parent's wait_results rows directly, without the wait that would record them", ['I2', 'I3']);
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', { order: 42 }, { headers: { h: 'v' } });
    const first = await e.claimOne('q');
    expect((await e.fail(first)).status).toBe('retry_scheduled');
    await e.advance(3_600_000);
    await e.tick();
    const l = await e.claimOne('q');
    expect((await patched(e, l, 0, 'p1')).status).toBe('stored');
    await e.putCheckpoint(l, 0, 'step', 'a', { ok: 1 });
    expect((await patched(e, l, 1, 'p2')).status).toBe('stored');
    await e.putCheckpoint(l, 1, 'step', 'b', { ok: 2 });
    const child = '00000000-0000-7000-0000-0000000000c1';
    await e.query(`insert into ripresa.wait_results (task_id, seq, idx, child_id, state, result) values
                   ($1, 1, 1, $2, 'succeeded', '{"n": 1}'), ($1, 1, 0, $2, 'failed', null)`, [id, child]);
    expect(await e.complete(l, { done: true })).toBe('ok');
    const other = await e.enqueue('q', 'other', {});

    const { lines, page } = await exportPage(e, { task_ids: [id, other, '00000000-0000-7000-0000-000000000000'], which: 'all' });
    // Highest id first: the other task, enqueued later, leads unless both ids fell in one millisecond.
    const mineKinds = ['task', 'attempt', 'attempt', 'checkpoint:-2', 'checkpoint:-1', 'checkpoint:0', 'checkpoint:1', 'wait_result', 'wait_result', 'end'];
    expect(kinds(lines)).toEqual(other > id ? ['task', 'end', ...mineKinds] : [...mineKinds, 'task', 'end']);
    const mine = lines.filter((x) => x.task_id === id);
    expect(mine[0]).toMatchObject({ type: 'task', queue: 'q', task: 'job', version: 1, state: 'succeeded', run: 1, epoch: 2, failures: 1,
      payload: { order: 42 }, headers: { h: 'v' }, result: { done: true }, error: { type: 'Boom', message: 'boom' }, parent_id: null, root_id: id });
    expect(mine.filter((x) => x.type === 'attempt').map((x) => [x.epoch, x.outcome, x.error_type])).toEqual([[1, 'failed', 'Boom'], [2, 'succeeded', null]]);
    expect(mine[3]).toMatchObject({ seq: -2, kind: 'patch', name: 'p2', value: { seq: 1 }, epoch: 2, written_by: 'holder' });
    expect(mine.filter((x) => x.type === 'wait_result').map((x) => [x.seq, x.idx, x.state, x.result])).toEqual([[1, 0, 'failed', null], [1, 1, 'succeeded', { n: 1 }]]);
    expect(mine.at(-1)).toEqual({ type: 'end', task_id: id, attempts: 2, checkpoints: 4, wait_results: 2 });
    expect(page).toMatchObject({ type: 'page', next: null });
    expect(page.bytes).toBeGreaterThan(0);
    // no_results leaves the task's own result out, not its children's.
    const bare = await exportPage(e, { task_ids: [id], which: 'all', no_results: true });
    expect(bare.lines[0]?.result).toBeNull();
    expect(bare.lines.filter((x) => x.type === 'wait_result').map((x) => x.result)).toEqual([null, { n: 1 }]);
  });

  test('the selection: which, queue, task and version, before_id, task_ids, and the live tasks of a key through each structure', async ({ db }) => {
    const e = await Engine.open(db);
    const caps = [{ task: 'job', version: 1 }, { task: 'job', version: 2 }];
    const done = await e.enqueue('q', 'job', {});
    await e.complete(await e.claimOne('q', { caps }));
    const running = await e.enqueue('q', 'job', {});
    await e.claimOne('q', { caps });
    const ready = await e.enqueue('q', 'job', {});
    const later = await e.enqueue('q', 'job', {}, { delay_ms: 60_000 });
    const v2 = await e.enqueue('q', 'job', {}, { handler_version: 2 });
    const elsewhere = await e.enqueue('q2', 'job', {});
    const tasksOf = async (filter: Record<string, unknown>, limit = 100) => {
      const ids: string[] = [];
      let after: unknown = null;
      for (let i = 0; i < 20; i++) {
        const p = await exportPage(e, filter, after, limit);
        ids.push(...p.lines.filter((l) => l.type === 'end').map((l) => l.task_id as string));
        after = p.page.next;
        if (after === null) return ids;
      }
      throw new Error('the export never ended');
    };
    const desc = (ids: string[]) => [...ids].sort().reverse();
    expect(await tasksOf({})).toEqual(desc([running, ready, later, v2, elsewhere]));
    expect(await tasksOf({ which: 'finished' })).toEqual([done]);
    expect(await tasksOf({ which: 'all' }, 1)).toEqual(desc([done, running, ready, later, v2, elsewhere]));
    expect(await tasksOf({ queue: 'q2' })).toEqual([elsewhere]);
    expect(await tasksOf({ version: 2 })).toEqual([v2]);
    // Ids made in one millisecond needn't follow enqueue order, so the expected set comes from the ids.
    const live = [running, ready, later, v2, elsewhere];
    expect(await tasksOf({ before_id: ready })).toEqual(desc(live.filter((id) => id < ready)));
    // A key's live tasks: tasks_versions, then tasks_ready, then the running set, in pages of one.
    expect(await tasksOf({ queue: 'q', task: 'job' }, 1)).toEqual([later, ready, v2, running]);
    expect(await tasksOf({ queue: 'q', task: 'job', version: 1 })).toEqual([later, ready, running]);
    expect(await tasksOf({ queue: 'q', task: 'job', which: 'all' })).toEqual(desc([done, running, ready, later, v2]));
  });

  test('arguments: 22023 for a filter or cursor of another shape, and a cursor of another filter', async ({ db }) => {
    const e = await Engine.open(db);
    await e.enqueue('q', 'job', {});
    await e.enqueue('q', 'job', {});
    for (const filter of [[], { nope: 1 }, { which: 'dead' }, { task_ids: [] }, { task_ids: ['x'] }, { version: 0 }, { queue: '' }, { no_results: 'yes' }]) {
      expect([filter, (await sqlError(exportPage(e, filter)))?.code]).toEqual([filter, '22023']);
    }
    expect((await sqlError(exportPage(e, {}, null, 0)))?.code).toBe('22023');
    const { page } = await exportPage(e, {}, null, 1);
    expect(page.next).not.toBeNull();
    expect((await sqlError(exportPage(e, { which: 'all' }, page.next)))?.code).toBe('22023');
    for (const after of [{}, { ...page.next, path: 'list' }, { ...page.next, key: ['nope'] }, { ...page.next, task: { id: 'x' } }]) {
      expect([after, (await sqlError(exportPage(e, {}, after)))?.code]).toEqual([after, '22023']);
    }
  });
});

test.describe('export_page: bounds and one snapshot per task', () => {
  test('33 values of 1 MiB: two calls in one REPEATABLE READ READ ONLY transaction, the end line on the second; each call at most 32 MiB', async ({ db, sessions }) => {
    const e = await Engine.open(db);
    const { id } = await bigTask(e);
    const x = await inTransaction(sessions, 'exporter', 'isolation level repeatable read read only');
    const first = await firstPage(x, id);
    const second = await exportPage(x, { task_ids: [id], which: 'all' }, first.page.next);
    expect(second.page).toMatchObject({ next: null });
    expect(second.page.bytes).toBeLessThanOrEqual(MIB_32);
    const all = [...first.lines, ...second.lines];
    expect(kinds(all)).toEqual(['task', 'attempt', ...Array.from({ length: 33 }, (_, i) => `checkpoint:${i}`), 'end']);
    expect(all.at(-1)).toEqual({ type: 'end', task_id: id, attempts: 1, checkpoints: 33, wait_results: 0 });
    // A later page of the same transaction reuses its token.
    const again = await exportPage(x, { task_ids: [id], which: 'all' });
    expect(again.page.next?.txn).toBe(first.page.next?.txn);
    await x.commit();
  });

  test('task_ids with before_id: every member of the filter is a condition, so the list keeps only the ids below the bound (round 1b review, S1)', async ({ db, sessions }) => {
    const e = await Engine.open(db);
    const [lo, mid, hi] = [await e.enqueue('q', 'job', {}), await e.enqueue('q', 'job', {}), await e.enqueue('q', 'job', {})].sort();
    const ended = async (filter: Record<string, unknown>, limit = 100) => {
      const ids: string[] = [];
      let after: unknown = null;
      for (let i = 0; i < 10; i++) {
        const p = await exportPage(e, { which: 'all', ...filter }, after, limit);
        ids.push(...p.lines.filter((l) => l.type === 'end').map((l) => l.task_id as string));
        after = p.page.next;
        if (after === null) return ids;
      }
      throw new Error('the export never ended');
    };
    // The id itself: the bound is exclusive.
    expect(await ended({ task_ids: [mid], before_id: mid })).toEqual([]);
    // Ids on both sides of the bound: those below it, highest first, in one call or in pages of one.
    expect(await ended({ task_ids: [lo, mid, hi], before_id: mid })).toEqual([lo]);
    expect(await ended({ task_ids: [hi, lo, mid], before_id: hi }, 1)).toEqual([mid, lo]);
    expect(await ended({ task_ids: [lo, mid], before_id: hi })).toEqual([mid, lo]);
    // A task read across two calls under that filter, a listed id above the bound left out.
    const { id } = await bigTask(e, 'big');
    let above = await e.enqueue('big', 'job', {});
    while (above <= id) above = await e.enqueue('big', 'job', {});
    const filter = { task_ids: [above, id], before_id: above, which: 'all' };
    const x = await inTransaction(sessions, 'exporter', 'isolation level repeatable read read only');
    const first = await firstPage(x, id, filter);
    expect(first.lines[0]).toMatchObject({ type: 'task', task_id: id });
    const second = await exportPage(x, filter, first.page.next);
    expect(second.page).toMatchObject({ next: null });
    const all = [...first.lines, ...second.lines];
    expect(kinds(all)).toEqual(['task', 'attempt', ...Array.from({ length: 33 }, (_, i) => `checkpoint:${i}`), 'end']);
    expect(all.at(-1)).toEqual({ type: 'end', task_id: id, attempts: 1, checkpoints: 33, wait_results: 0 });
    await x.commit();
  });

  test("a task that doesn't fit what is left of a call is left whole to the next, which starts with it", async ({ db, sessions }) => {
    const e = await Engine.open(db);
    const { id: big } = await bigTask(e);
    const small = await e.enqueue('q', 'job', {}, { delay_ms: 60_000 });
    // Highest id first: the small task, then the big one.
    const rc = await sessionAt(sessions, 'rc', 'read committed');
    const first = await exportPage(rc, { task_ids: [big, small], which: 'all' });
    expect(shape(first.lines)).toEqual({ kinds: ['task', 'end'], end: expect.objectContaining({ task_id: small }) });
    expect(first.page.next).toMatchObject({ path: 'list', key: [small], task: null, txn: null });
    // The big task starts the next call, and at READ COMMITTED it gets no token, so it can't go on.
    const second = await exportPage(rc, { task_ids: [big, small], which: 'all' }, first.page.next);
    expect(second.lines[0]).toMatchObject({ type: 'task', task_id: big });
    expect(second.page.next).toMatchObject({ task: { id: big, part: 'checkpoints' }, txn: null });
    const err = await sqlError(exportPage(rc, { task_ids: [big, small], which: 'all' }, second.page.next));
    expect([err?.code, err?.message]).toEqual(['25000', REFUSED]);
  });

  for (const between of ['a patch inserted', 'continue_as_new', 'retention deleting the task'] as const) {
    // The finished task's deletion is the row-delete cursor's (E17 B3), which deletes nothing past
    // the settled retention fence, and the exporter's snapshot would hold the seal's barrier: so a
    // fence is settled first (a throwaway task, the publishing tick and the settling one), and the
    // task, finishing at that instant, registers itself in the cursor's deferrals.
    test(`a task read across two calls, ${between} between them: the history as of the snapshot with its end line; any other continuation refused`, async ({ db, sessions }) => {
      const e = await Engine.open(db);
      if (between === 'retention deleting the task') {
        await e.putQueue('q', { retention_ms: 0 });
        await e.putQueue('fence', { retention_ms: 0 });
        await e.enqueue('fence', 'job', {});
        expect(await e.complete(await e.claimOne('fence'), null)).toBe('ok');
        expect((await e.tick(10_000)).report.retention).toMatchObject({ fence_published: true });
        expect((await e.tick(10_000)).report.retention).toMatchObject({ deleted: 1 });
      }
      const { id, lease } = await bigTask(e);
      if (between === 'retention deleting the task') expect(await e.complete(lease, 'done')).toBe('ok');
      const x = await inTransaction(sessions, 'exporter', 'isolation level repeatable read read only');
      const first = await firstPage(x, id);
      if (between === 'a patch inserted') {
        expect((await patched(e, lease, 33, 'late')).status).toBe('stored');
      } else if (between === 'continue_as_new') {
        expect((await continueAsNew(e, lease, { next: true })).status).toBeTruthy();
      } else {
        await e.advance(1_000);
        await e.tick(10_000);
        expect(await e.query('select id from ripresa_test.tasks where id = $1', [id])).toEqual([]);
      }
      // Continued at READ COMMITTED, in another transaction, read-write, or holding an xid: 25000.
      const rc = await sessionAt(sessions, 'rc', 'read committed');
      const rr = await inTransaction(sessions, 'rr', 'isolation level repeatable read read only');
      const rw = await inTransaction(sessions, 'rw', 'isolation level repeatable read');
      for (const s of [rc, rr, rw]) {
        const err = await sqlError(exportPage(s, { task_ids: [id], which: 'all' }, first.page.next));
        expect([err?.code, err?.message]).toEqual(['25000', REFUSED]);
      }
      await rr.rollback();
      await rw.rollback();
      // The exporter's own transaction gets the history as of its snapshot, with its end line.
      const second = await exportPage(x, { task_ids: [id], which: 'all' }, first.page.next);
      const all = [...first.lines, ...second.lines];
      expect(kinds(all)).toEqual(['task', 'attempt', ...Array.from({ length: 33 }, (_, i) => `checkpoint:${i}`), 'end']);
      expect(all[0]).toMatchObject({ run: 1, state: between === 'retention deleting the task' ? 'succeeded' : 'running' });
      expect(all.at(-1)).toEqual({ type: 'end', task_id: id, attempts: 1, checkpoints: 33, wait_results: 0 });
      await x.commit();
      // A new snapshot sees the change.
      const now = await exportPage(e, { task_ids: [id], which: 'all' });
      if (between === 'a patch inserted') expect(now.lines[2]).toMatchObject({ seq: -1, kind: 'patch', name: 'late' });
      if (between === 'continue_as_new') expect(shape(now.lines)).toEqual({ kinds: ['task', 'attempt', 'end'], end: expect.objectContaining({ checkpoints: 0 }) });
      if (between === 'retention deleting the task') expect(now.lines).toEqual([]);
    });
  }

  test('continuations refused: another transaction of the session, a read-write first page (no token), an xid taken before the first page or between the pages', async ({ db, sessions }) => {
    const e = await Engine.open(db);
    const { id } = await bigTask(e);
    const filter = { task_ids: [id], which: 'all' };
    const s = await inTransaction(sessions, 's', 'isolation level repeatable read read only');
    const first = await firstPage(s, id);
    await s.commit();
    await s.begin('isolation level repeatable read read only');
    expect((await sqlError(exportPage(s, filter, first.page.next)))?.code).toBe('25000');
    await s.rollback();
    // A read-write transaction's page has no token, and its own continuation is refused.
    await s.begin('isolation level repeatable read');
    const rw = await exportPage(s, filter);
    expect(rw.page.next).toMatchObject({ task: { id }, txn: null });
    expect((await sqlError(exportPage(s, filter, rw.page.next)))?.code).toBe('25000');
    await s.rollback();
    // An xid before the first page: the page that would give a token raises 25000 instead.
    await s.begin('isolation level repeatable read read only');
    await s.query('select pg_current_xact_id()');
    const err = await sqlError(exportPage(s, filter));
    expect([err?.code, err?.message]).toEqual(['25000', expect.stringContaining("export gives a task's continuation only to a transaction that holds no xid")]);
    await s.rollback();
    // An xid between the pages.
    await s.begin('isolation level repeatable read read only');
    const p = await firstPage(s, id);
    await s.query('select pg_current_xact_id()');
    expect((await sqlError(exportPage(s, filter, p.page.next)))?.code).toBe('25000');
    await s.rollback();
  });

  for (const level of ['repeatable read', 'serializable'] as const) {
    test(`Astra's trace at ${level}: page one in a read-only savepoint of a read-write transaction, released, the run replaced, READ ONLY again: 25000`, async ({ db, sessions }) => {
      const e = await Engine.open(db);
      const { id, lease } = await bigTask(e);
      const s = await inTransaction(sessions, 's', `isolation level ${level}`);
      await s.query('savepoint p');
      await s.query('set transaction read only');
      const first = await firstPage(s, id);
      await s.query('release savepoint p');
      expect((await continueAsNew(s, lease, {})).status).toBeTruthy();
      await s.query('set transaction read only');
      const err = await sqlError(exportPage(s, { task_ids: [id], which: 'all' }, first.page.next));
      expect([err?.code, err?.message]).toEqual(['25000', REFUSED]);
      await s.rollback();
    });
  }

  // On a scratch primary and its streaming standby, made and destroyed by the test (round 1e): the
  // task is written on the primary, and exported from the standby once it has replayed it.
  test('on a hot standby: two calls in one REPEATABLE READ READ ONLY transaction, the end line on the second', { timeout: 180_000, skip: skipWithoutPg(BIN) }, async () => {
    await withScratch(BIN, { standby: true }, async (scratch) => {
      const e = await Engine.open(scratch.db);
      const { id } = await bigTask(e);
      await scratch.replayed();
      const client = await scratch.standby();
      expect((await client.query("select count(*)::int as n from ripresa.checkpoints where task_id = $1 and kind = 'step'", [id])).rows[0]).toEqual({ n: 33 });
      const r: Runner = {
        query: async (sql, params) => (await client.query(sql, params)).rows,
        one: async (sql, params) => (await client.query(sql, params)).rows[0],
      };
      expect((await client.query('select pg_is_in_recovery() as r')).rows[0]).toEqual({ r: true });
      await client.query('begin isolation level repeatable read read only');
      const first = await firstPage(r, id);
      const second = await exportPage(r, { task_ids: [id], which: 'all' }, first.page.next);
      expect([...first.lines, ...second.lines].at(-1)).toEqual({ type: 'end', task_id: id, attempts: 1, checkpoints: 33, wait_results: 0 });
      await client.query('commit');
      // A continuation in another standby transaction is refused as on the primary.
      await client.query('begin isolation level repeatable read read only');
      const err = await sqlError(exportPage(r, { task_ids: [id], which: 'all' }, first.page.next));
      expect([err?.code, err?.message]).toEqual(['25000', REFUSED]);
      await client.query('rollback');
    });
  });
});
