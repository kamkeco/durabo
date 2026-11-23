// Reads over both places (E17, P1, Read; contract, "Reads over both places"): every read of a task's
// history answers the same before its final transition moves it and after, into a bucket (whole,
// or with part of its history left pending in the live tables) or into the overflow table (its
// history stays live). Table-driven: the public reads of each history member (checkpoints,
// attempts, log entries and heads, stream chunks, wait results) and the exact repeat of each
// lease-owned call that ended an attempt and left its task live (OI-15). The final review found
// two reads left live-only: log_append's repeat of the call that quarantined its task (D3) and
// replay_outline (D4); put_checkpoint's repeat had the same guard as log_append's.
//
// Messages have no read by task id but receive, under a lease (live only, by the contract); the
// audit and budgets don't move.

import { expect, test } from '../../fixtures/index.ts';
import { Engine, type Lease } from '../engine/helpers.ts';
import { append, streamAppend } from '../agents/helpers.ts';
import { patched } from '../versioning/helpers.ts';
import { receive, send, spawn, waitTasks } from '../waits/helpers.ts';
import { buckets, place } from './helpers.ts';

type Dest = 'bucket' | 'bucket, pending' | 'overflow';
const DESTS: Dest[] = ['bucket', 'bucket, pending', 'overflow'];

/** A task, live and not running, whose history the reads read, and the reads. */
interface Row {
  id: string;
  reads: Record<string, () => Promise<unknown>>;
}

const HOUR = 3_600_000;

/** The public reads of a task's history, by name. */
function publicReads(e: Engine, id: string, waitSeq: number | null, logs: string[]): Record<string, () => Promise<unknown>> {
  const reads: Record<string, () => Promise<unknown>> = {
    checkpoints: () => e.query('select * from ripresa_v1.checkpoints($1)', [id]),
    'checkpoints after seq 0, limit 2': () => e.query('select * from ripresa_v1.checkpoints($1, 0, 2)', [id]),
    replay_outline: () => e.one('select * from ripresa_v1.replay_outline($1)', [id]),
    stream_read: () => e.query('select * from ripresa_v1.stream_read($1)', [id]),
    'stream_read after 0': () => e.query('select * from ripresa_v1.stream_read($1, 0, 1)', [id]),
    'task_detail history': async () => {
      const d = (await e.one<{ d: Record<string, unknown> }>('select ripresa_v1.task_detail($1) as d', [id])).d;
      return { attempts: d.attempts, checkpoints: d.checkpoints, patches: d.patches };
    },
    'export_page history': async () => {
      const lines = await e.query<{ l: { type: string } }>(
        `select l from ripresa_v1.export_page(jsonb_build_object('task_ids', jsonb_build_array($1::text), 'which', 'all'), null, 1000) as l`,
        [id],
      );
      return lines.map((r) => r.l).filter((l) => ['attempt', 'checkpoint', 'wait_result'].includes(l.type));
    },
  };
  if (waitSeq !== null) reads.wait_results = () => e.query('select * from ripresa_v1.wait_results($1, $2)', [id, waitSeq]);
  for (const log of logs) {
    reads[`log_entries ${log}`] = () => e.query('select * from ripresa_v1.log_entries($1, $2, -1, 1000)', [id, log]);
    reads[`log_entries ${log} after 250`] = () => e.query('select * from ripresa_v1.log_entries($1, $2, 250, 100)', [id, log]);
    reads[`log_tail ${log}`] = () => e.query('select * from ripresa_v1.log_tail($1, $2, 50)', [id, log]);
    reads[`log_head ${log}`] = () => e.one('select ripresa_v1.log_head($1, $2) as h', [id, log]);
  }
  return reads;
}

/** The rows: each sets up a task and returns its reads. */
const ROWS: Record<string, (e: Engine, dest: Dest) => Promise<Row>> = {
  // Every member written through the API, then a durable sleep ends the attempt.
  'a sleeping workflow with every member': async (e, dest) => {
    const id = await e.enqueue('q', 'job', {});
    const l = await e.claimOne('q');
    expect((await patched(e, l, 0, 'new-path')).status).toBe('stored');
    expect((await e.putCheckpoint(l, 0, 'step', 'charge', { ok: 7 })).status).toBe('stored');
    expect((await append(e, l, 1, 'chat', ['a', 'b'])).status).toBe('stored');
    expect((await streamAppend(e, l, 2, 1, ['x', 'y', 'z'])).status).toBe('stored');
    const child = (await spawn(e, l, 3, 'kid', 'job', { n: 1 })).child_id as string;
    const c = await e.claimOne('q');
    expect(c.task_id).toBe(child);
    expect(await e.complete(c, { done: 1 })).toBe('ok');
    expect((await waitTasks(e, l, 4, 'kids', [child])).status).toBe('resolved');
    const logs = ['chat'];
    let seq = 5;
    if (dest === 'bucket, pending') {
      // 600 entries: more than a final transition moves (500 rows), so the rest stay pending.
      for (let i = 0; i < 6; i++) {
        expect((await append(e, l, seq++, 'bulk', Array.from({ length: 100 }, (_, k) => i * 100 + k))).status).toBe('stored');
      }
      logs.push('bulk');
    }
    const nap = () => e.sleep(l, seq, 'nap', { delayMs: HOUR });
    expect((await nap()).status).toBe('suspended');
    return { id, reads: { ...publicReads(e, id, 4, logs), 'sleep repeat': nap } };
  },

  // D3: log_append's repeat of the call that quarantined the task over a corrupt checkpoint.
  'log_append that quarantined': async (e) => {
    const id = await e.enqueue('q', 'job', {});
    const l = await e.claimOne('q');
    expect((await append(e, l, 0, 'chat', ['a'])).status).toBe('stored');
    await e.query(`update ripresa.checkpoints set value = '{"from": -1, "count": 1}' where task_id = $1 and seq = 0`, [id]);
    const repeat = () => append(e, l, 0, 'chat', ['a']);
    expect((await repeat()).status).toBe('quarantined');
    await e.query(`update ripresa.checkpoints set value = '{"from": 0, "count": 1}' where task_id = $1 and seq = 0`, [id]);
    return { id, reads: { 'log_append repeat': repeat, ...publicReads(e, id, null, ['chat']) } };
  },

  // The same guard in put_checkpoint.
  'put_checkpoint that quarantined': async (e) => {
    const id = await e.enqueue('q', 'job', {});
    const l = await e.claimOne('q');
    expect((await e.putCheckpoint(l, 0, 'step', 's', { ok: 1 })).status).toBe('stored');
    await e.query(`update ripresa.checkpoints set value = '{"bad": 1}' where task_id = $1 and seq = 0`, [id]);
    const repeat = () => e.putCheckpoint(l, 0, 'step', 's', { ok: 1 });
    expect((await repeat()).status).toBe('quarantined');
    await e.query(`update ripresa.checkpoints set value = '{"ok": 1}' where task_id = $1 and seq = 0`, [id]);
    return { id, reads: { 'put_checkpoint repeat': repeat, ...publicReads(e, id, null, []) } };
  },

  'patched that quarantined': async (e) => {
    const id = await e.enqueue('q', 'job', {});
    const l = await e.claimOne('q');
    expect((await patched(e, l, 0, 'p')).status).toBe('stored');
    const stored = await e.one<{ value: unknown }>('select value from ripresa.checkpoints where task_id = $1 and seq < 0', [id]);
    await e.query(`update ripresa.checkpoints set value = '{"seq": "x"}' where task_id = $1 and seq < 0`, [id]);
    const repeat = () => patched(e, l, 0, 'p');
    expect((await repeat()).status).toBe('quarantined');
    await e.query('update ripresa.checkpoints set value = $2 where task_id = $1 and seq < 0', [id, JSON.stringify(stored.value)]);
    return { id, reads: { 'patched repeat': repeat, ...publicReads(e, id, null, []) } };
  },

  'release': async (e) => {
    const id = await e.enqueue('q', 'job', {});
    const l = await e.claimOne('q');
    const repeat = () => e.release(l);
    expect(await repeat()).toBe('ok');
    return { id, reads: { 'release repeat': repeat, ...publicReads(e, id, null, []) } };
  },

  'fail with a retry': async (e) => {
    const id = await e.enqueue('q', 'job', {});
    const l = await e.claimOne('q');
    const repeat = () => e.fail(l, { type: 'Boom', message: 'boom' }, true);
    expect((await repeat()).status).toBe('retry_scheduled');
    return { id, reads: { 'fail repeat': repeat, ...publicReads(e, id, null, []) } };
  },

  // A wait that suspended, then resolved, so the cancel that moves the task writes nothing (a
  // cancel of a waiting task records the wait's cancelled outcome, which changes its history).
  'receive that waited, then resolved': async (e) => {
    const id = await e.enqueue('q', 'job', {});
    const l = await e.claimOne('q');
    const repeat = () => receive(e, l, 0, 'approval', 'decision', HOUR);
    expect((await repeat()).status).toBe('waiting');
    expect((await send(e, id, 'decision', { ok: true })).status).toBe('delivered');
    return { id, reads: { 'receive repeat': repeat, ...publicReads(e, id, null, []) } };
  },

  'wait_tasks that waited, then resolved': async (e) => {
    const id = await e.enqueue('q', 'job', {});
    const l: Lease = await e.claimOne('q');
    const child = (await spawn(e, l, 0, 'kid', 'job', {})).child_id as string;
    const repeat = () => waitTasks(e, l, 1, 'kids', [child]);
    expect((await repeat()).status).toBe('waiting');
    const c = await e.claimOne('q');
    expect(c.task_id).toBe(child);
    expect(await e.complete(c, { done: 2 })).toBe('ok');
    return { id, reads: { 'wait_tasks repeat': repeat, ...publicReads(e, id, 1, []) } };
  },
};

test.describe('reads over both places', () => {
  for (const dest of DESTS) {
    test(`every read of a task's history answers the same after its move into ${dest === 'overflow' ? 'the overflow table' : `a bucket${dest === 'bucket, pending' ? ', part of it pending' : ''}`}`, { timeout: 60_000 }, async ({ db }) => {
      const e = await Engine.open(db);
      // The fake clock (2030) is past every bucket the install made: without buckets, the overflow table.
      if (dest !== 'overflow') await buckets(e);
      const differences: string[] = [];
      for (const [name, setup] of Object.entries(ROWS)) {
        if (dest === 'bucket, pending' && name !== 'a sleeping workflow with every member') continue;
        const row = await setup(e, dest);
        const before: Record<string, unknown> = {};
        for (const [read, run] of Object.entries(row.reads)) before[read] = await run();
        expect([name, await e.cancel(row.id)]).toEqual([name, 'cancelled']);
        const where = await place(e, row.id);
        expect([name, where.place]).toEqual([name, dest === 'overflow' ? 'overflow' : 'bucket']);
        if (dest === 'bucket, pending') expect(where.pending).toBe(true);
        if (dest === 'bucket') expect([name, where.pending]).toEqual([name, false]);
        for (const [read, run] of Object.entries(row.reads)) {
          const after = await run();
          if (JSON.stringify(after) !== JSON.stringify(before[read])) {
            differences.push(`${name}: ${read}: before ${JSON.stringify(before[read])}, after ${JSON.stringify(after)}`);
          }
        }
      }
      expect(differences).toEqual([]);
    });
  }
});
