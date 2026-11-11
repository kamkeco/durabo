// The version inventory (E11): version_inventory, each (queue, task, version)'s live tasks by state,
// its oldest, its workers, whether it is stranded and its drain (contract section "Changing
// workflow code (E11)", "Versions and drains"; design docs/design/versioning.md, section 2.5, its
// field table and the capped sources' tests). Every field says what it knows: a count is exact only
// when its source range was read to its end, else a lower bound named in capped; running is exact
// only from a whole read of the running set; oldest is exact only when no unread entry can be older;
// workers is a lower bound unless every live worker was read; stranded is true only when proven.

import { expect, test } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';
import { Engine, type Lease, sqlError } from '../engine/helpers.ts';
import { receive } from '../waits/helpers.ts';
import { drain, drainStatus, grow, inventory, type InventoryRow, seriesId, seriesIdText } from './helpers.ts';

const AT_T0 = '2030-01-01T00:00:00.000000Z';
const DIRECT = 'grows tasks and workers straight into the tables, without the attempts, leases and waits the engine writes behind them';
const OPT_OUT = ['I1', 'I3', 'I5', 'S'];

const row = (page: { versions: InventoryRow[] }, queue: string, task: string, version = 1): InventoryRow | undefined =>
  page.versions.find((v) => v.queue === queue && v.task === task && v.version === version);

const ZERO = { ready: 0, scheduled: 0, sleeping: 0, held: 0, waiting: 0, running: 0, quarantined: 0, capped: [] };

test.describe('version_inventory: exact fields', () => {
  test('a small backlog of real transitions: every count exact, the oldest, its workers, stranded both ways', async ({ db }) => {
    const e = await Engine.open(db);
    const caps = [{ task: 'job', version: 1 }];
    const ids = [await e.enqueue('q', 'job', {}), await e.enqueue('q', 'job', {}), await e.enqueue('q', 'job', {}), await e.enqueue('q', 'job', {})];
    const leases = await e.claim('q', { caps, limit: 4 });
    const by = (id: string) => leases.find((l) => l.task_id === id) as Lease;
    const [running, sleeping, waiting, quarantined] = ids.map(by) as [Lease, Lease, Lease, Lease];
    expect((await e.sleep(sleeping, 0, 'nap', { delayMs: 60_000 })).status).toBe('suspended');
    expect((await receive(e, waiting, 0, 'r', 'topic', 60_000)).status).toBe('waiting');
    expect(await e.quarantine(quarantined)).toBe('quarantined');
    await e.advance(1000);
    const ready = [await e.enqueue('q', 'job', {}), await e.enqueue('q', 'job', {}, { priority: 5 })];
    await e.enqueue('q', 'job', {}, { delay_ms: 60_000 });
    await e.enqueue('q', 'job', {}, { handler_version: 2 });
    // Held behind a full concurrency limit, on a queue of its own.
    await e.putQueue('h', { max_running: 1 });
    await e.enqueue('h', 'job', {});
    await e.claim('h', { caps });
    expect((await e.task(await e.enqueue('h', 'job', {}))).state).toBe('held');
    await e.query(`select ripresa_v1.register_worker('00000000-0000-4000-8000-0000000000aa', '{"queues": ["q"], "capabilities": [{"task": "job", "version": 1}]}')`);

    const page = await inventory(e);
    expect(page).toMatchObject({ capped: false, running_exact: true, workers_exact: true, next: null });
    expect(page.versions.map((v) => [v.queue, v.task, v.version])).toEqual([['h', 'job', 1], ['q', 'job', 1], ['q', 'job', 2]]);
    // The oldest is the lowest id of the key's live tasks: the running one, unless one of the four first
    // enqueues shared its millisecond (ids within one are random). The head in claim order is the priority-5 task.
    const oldest = await e.one<{ id: string; state: string; at: string }>(`select id::text, state, ripresa.iso(enqueued_at) as at from ripresa.tasks
                                                                          where id = any($1::uuid[]) order by id limit 1`, [ids]);
    expect(oldest.id).toBe([...ids].sort().at(0) ?? '');
    const head = (await e.one<{ at: string }>('select ripresa.iso(run_at) as at from ripresa.tasks where id = $1', [ready[1]])).at;
    expect(row(page, 'q', 'job')).toEqual({
      queue: 'q', task: 'job', version: 1,
      ready: 2, scheduled: 1, sleeping: 1, held: 0, waiting: 1, running: 1, quarantined: 1, capped: [],
      oldest: { task_id: oldest.id, state: oldest.state, enqueued_at: oldest.at, exact: true },
      ready_since: head, workers: 1, stranded: false, drain: null,
    });
    expect(row(page, 'q', 'job', 2)).toMatchObject({ ...ZERO, ready: 1, workers: 0, stranded: true });
    expect(row(page, 'h', 'job')).toMatchObject({ ...ZERO, held: 1, running: 1, workers: 0, stranded: true, ready_since: null });
    expect(page.running_seen).toEqual([{ key: ['h', 'job', 1], count: 1 }, { key: ['q', 'job', 1], count: 1 }]);
    // A queue's keys only.
    expect((await inventory(e, 'h')).versions.map((v) => v.queue)).toEqual(['h']);
    // Pages of one key each reach every key once.
    const seen: string[] = [];
    let after: unknown = null;
    for (let i = 0; i < 5; i++) {
      const p = await inventory(e, null, after, 1);
      seen.push(...p.versions.map((v) => `${v.queue}/${v.task}/${v.version}`));
      after = p.next;
      if (after === null) break;
    }
    expect(seen).toEqual(['h/job/1', 'q/job/1', 'q/job/2']);
  });

  test('a drained key with no tasks is listed, with its drain as drain_status recorded it', async ({ db }) => {
    const e = await Engine.open(db);
    await e.enqueue('q', 'job', {});
    expect(await drain(e, 'q', 'gone', 4)).toBe('draining');
    const settling = row(await inventory(e), 'q', 'gone', 4);
    expect(settling).toEqual({ queue: 'q', task: 'gone', version: 4, ...ZERO, oldest: null, ready_since: null, workers: 0, stranded: false, drain: { state: 'settling', since: AT_T0 } });
    const status = await waitUntil(async () => {
      const s = await drainStatus(e, 'q', 'gone', 4);
      return s.state === 'settling' ? undefined : s;
    }, 'the drain to settle', { timeoutMs: 60_000, intervalMs: 200 });
    expect(status.state).toBe('empty');
    expect(row(await inventory(e), 'q', 'gone', 4)?.drain).toEqual({ state: 'draining', since: status.settled_at });
    expect(row(await inventory(e, 'other'), 'q', 'gone', 4)).toBeUndefined();
  });

  test('arguments: 22023 for a cursor of another shape, a limit or live window out of range', async ({ db }) => {
    const e = await Engine.open(db);
    for (const after of [{}, { key: ['q', 'job', 1] }, { key: ['q', 'job'], running_after: null }, { key: ['q', 'job', 0], running_after: null }, { key: null, running_after: 'x' }, [1]]) {
      expect([after, (await sqlError(inventory(e, null, after)))?.code]).toEqual([after, '22023']);
    }
    expect((await sqlError(inventory(e, null, null, 0)))?.code).toBe('22023');
    expect((await sqlError(inventory(e, null, null, 1001)))?.code).toBe('22023');
    expect((await sqlError(inventory(e, null, null, 100, 999)))?.code).toBe('22023');
    expect((await sqlError(inventory(e, ' bad')))?.code).toBe('22023');
    expect(await inventory(e, null, { key: null, running_after: null })).toMatchObject({ versions: [], next: null });
  });
});

test.describe('version_inventory: capped sources (round 2, S2; round 3, S4)', () => {
  test("mixed priorities: the oldest of 1,001 ready tasks is neither the head nor among the first 1,000, so oldest isn't exact; of 10 it is", async ({ db, invariants }) => {
    invariants.optOut(DIRECT, OPT_OUT);
    const e = await Engine.open(db);
    for (const q of ['big', 'small']) await e.putQueue(q, {});
    // Row 1 is the oldest, and the lowest priority puts it last in claim order.
    const priority = 'case when g = 1 then -100 else 0 end';
    await grow(e, { queue: 'big', state: 'ready', series: 1, to: 1001, priority });
    await grow(e, { queue: 'small', state: 'ready', series: 2, to: 10, priority });
    const big = (await inventory(e, 'big')).versions[0] as InventoryRow;
    expect(big).toMatchObject({ ready: 1000, capped: ['ready'], oldest: { task_id: seriesIdText(1, 2), state: 'ready', exact: false } });
    const small = (await inventory(e, 'small')).versions[0] as InventoryRow;
    const head = (await e.one<{ at: string }>(`select ripresa.iso(run_at) as at from ripresa.tasks where id = ${seriesId(2, '2')}`)).at;
    expect(small).toMatchObject({ ready: 10, capped: [], oldest: { task_id: seriesIdText(2, 1), exact: true }, ready_since: head });
  });

  test('held, waiting and quarantined: exact when the range ended, exactly 1,000 included (the read takes 1,001), a lower bound in capped past it; the oldest exact from the indexed head either way (round 1b review, S2)', async ({ db, invariants }) => {
    invariants.optOut(DIRECT, OPT_OUT);
    const e = await Engine.open(db);
    let series = 10;
    for (const state of ['held', 'waiting', 'quarantined'] as const) {
      for (const n of [999, 1000, 1001]) {
        const queue = `${state}-${n}`;
        await e.putQueue(queue, {});
        await grow(e, { queue, state, series: series++, to: n });
        const r = (await inventory(e, queue)).versions[0] as InventoryRow;
        expect([queue, r[state], r.capped, r.oldest?.exact]).toEqual([queue, Math.min(n, 1000), n <= 1000 ? [] : [state], true]);
        expect(r.oldest?.task_id).toBe(seriesIdText(series - 1, 1));
      }
    }
  });

  test("scheduled and sleeping split one range: both exact only when it was read to its end, both lower bounds (a 0 included) when it reached 1,000 (Astra's S4)", async ({ db, invariants }) => {
    invariants.optOut(DIRECT, OPT_OUT);
    const e = await Engine.open(db);
    const cases: Array<[string, number, number, Partial<InventoryRow>]> = [
      ['s1', 1000, 1000, { scheduled: 1000, sleeping: 0, capped: ['scheduled', 'sleeping'] }],
      ['s2', 999, 0, { scheduled: 999, sleeping: 0, capped: [] }],
      ['s3', 600, 600, { scheduled: 600, sleeping: 400, capped: ['scheduled', 'sleeping'] }],
      ['s4', 300, 200, { scheduled: 300, sleeping: 200, capped: [] }],
    ];
    let series = 20;
    for (const [queue, delayed, slept, expected] of cases) {
      await e.putQueue(queue, {});
      // The delayed tasks first, then the sleeping ones with later ids.
      await grow(e, { queue, state: 'scheduled', series: series++, to: delayed });
      if (slept > 0) await grow(e, { queue, state: 'scheduled', series: series++, to: slept, started: true });
      const r = (await inventory(e, queue)).versions[0] as InventoryRow;
      expect([queue, r]).toEqual([queue, expect.objectContaining(expected)]);
      // Neither split count proves the key empty of the other kind, nor stranded.
      expect(r.stranded).toBe(true);
    }
  });

  test("a running-only key past the first 1,250 running entries: running null on the rows, found in a later call's running_seen; drain_status reads the whole set", async ({ db, invariants }) => {
    invariants.optOut(DIRECT, OPT_OUT);
    const e = await Engine.open(db);
    await e.putQueue('r', {});
    await grow(e, { queue: 'r', task: 'a', state: 'running', series: 30, to: 1250 });
    await grow(e, { queue: 'r', task: 'z', state: 'running', series: 31, to: 1 });
    await grow(e, { queue: 'r', task: 'a', state: 'ready', series: 32, to: 1 });
    const first = await inventory(e);
    expect(first).toMatchObject({ running_exact: false, capped: false, running_seen: [{ key: ['r', 'a', 1], count: 1250 }] });
    expect(first.next).toEqual({ key: ['r', 'a', 1], running_after: seriesIdText(30, 1250) });
    expect(first.versions.map((v) => v.task)).toEqual(['a']);
    // The running part was read from its start past the oldest: oldest is exact.
    expect(first.versions[0]).toMatchObject({ ready: 1, running: null, oldest: { task_id: seriesIdText(30, 1), state: 'running', exact: true }, stranded: true });
    const second = await inventory(e, null, first.next);
    expect(second).toMatchObject({ running_exact: false, running_seen: [{ key: ['r', 'z', 1], count: 1 }], next: null });
    expect(second.versions).toEqual([expect.objectContaining({ task: 'z', running: null, oldest: expect.objectContaining({ task_id: seriesIdText(31, 1), exact: false }) })]);
    // A key before the cursor met in the later part is in running_seen only.
    const again = await inventory(e, null, { key: ['r', 'zz', 1], running_after: seriesIdText(30, 1250) });
    expect(again).toMatchObject({ versions: [], running_seen: [{ key: ['r', 'z', 1], count: 1 }], next: null });
    // drain_status reads the whole running set (1,251 entries) and finds z's task.
    expect(await drain(e, 'r', 'z', 1)).toBe('draining');
    const status = await waitUntil(async () => {
      const s = await drainStatus(e, 'r', 'z', 1);
      return s.state === 'settling' ? undefined : s;
    }, 'the drain to settle', { timeoutMs: 60_000, intervalMs: 200 });
    expect(status).toMatchObject({ state: 'draining', live: { running: true } });
  });

  test('the only matching worker beyond the 2,500 workers read: workers 0 as a lower bound, stranded null; within the budget, false; with none, true', async ({ db, invariants }) => {
    invariants.optOut(DIRECT, OPT_OUT);
    const e = await Engine.open(db);
    await e.putQueue('w', {});
    await grow(e, { queue: 'w', state: 'ready', series: 40, to: 1 });
    // 2,500 live workers of another key, seen more recently than the one that registers w's.
    await e.query(`insert into ripresa.workers (id, queues, capabilities, registered_at, last_seen_at)
                   select ${seriesId(41, 'g')}, '{w}', '[{"task": "other", "version": 1}]', $1::timestamptz, $1::timestamptz - g * interval '1 ms'
                   from generate_series(1, 2500) as g`, [AT_T0]);
    await e.query(`insert into ripresa.workers (id, queues, capabilities, registered_at, last_seen_at)
                   values (${seriesId(42, '1')}, '{w}', '[{"task": "job", "version": 1}]', $1::timestamptz, $1::timestamptz - interval '5 s')`, [AT_T0]);
    expect(await inventory(e)).toMatchObject({ workers_exact: false, versions: [expect.objectContaining({ workers: 0, stranded: null })] });
    await e.query(`delete from ripresa.workers where id = ${seriesId(41, '2500')}`);
    expect(await inventory(e)).toMatchObject({ workers_exact: true, versions: [expect.objectContaining({ workers: 1, stranded: false })] });
    // A draining worker doesn't count, nor does one not seen within p_live_ms.
    await e.query(`update ripresa.workers set draining = true where id = ${seriesId(42, '1')}`);
    expect(await inventory(e)).toMatchObject({ workers_exact: true, versions: [expect.objectContaining({ workers: 0, stranded: true })] });
    await e.query(`update ripresa.workers set draining = false where id = ${seriesId(42, '1')}`);
    expect((await inventory(e, null, null, 100, 4000)).versions[0]).toMatchObject({ workers: 0, stranded: true });
  });

  test("a key the budget can't finish goes to the next page, unless it is the page's first", async ({ db, invariants }) => {
    invariants.optOut(DIRECT, OPT_OUT);
    const e = await Engine.open(db);
    await e.putQueue('b', {});
    // Eleven keys of 1,001 ready tasks each: nine fit one page's budget, and the tenth's count would
    // stop short.
    for (let k = 10; k <= 20; k++) await grow(e, { queue: 'b', task: `k${k}`, state: 'ready', series: 50 + k, to: 1001 });
    const pages: Array<{ tasks: string[]; capped: boolean }> = [];
    let after: unknown = null;
    for (let i = 0; i < 5; i++) {
      const p = await inventory(e, null, after);
      pages.push({ tasks: p.versions.map((v) => v.task), capped: p.capped });
      for (const v of p.versions) expect([v.task, v.ready, v.capped]).toEqual([v.task, 1000, ['ready']]);
      after = p.next;
      if (after === null) break;
    }
    expect(pages.flatMap((p) => p.tasks)).toEqual(Array.from({ length: 11 }, (_, i) => `k${i + 10}`));
    expect(pages.map((p) => [p.tasks.length, p.capped])).toEqual([[9, true], [2, false]]);
  });
});
