// Every decision a ripresa_v1 function takes from data another transaction can change, against a
// snapshot older than the change (contract section 3, "Snapshots"; the final review's A4, D2 and D5,
// and FD-A's audit, .empryo/report_fd_a.md). One row per decision: the function, what it decides
// from, and the change that invalidates it. For each row and level, A begins and takes its snapshot,
// B commits the change (autocommit, READ COMMITTED), then A makes the call and commits. Under
// REPEATABLE READ and SERIALIZABLE the call must raise 40001 or act on the new value, never on the
// snapshot's old one; READ COMMITTED is the control and must act on the new value. A new decision
// is one more row.
//
// Not here: calls that raise 25000 above READ COMMITTED before they read anything (patched, the
// migrate_* loop, metrics, demand, recount_metrics, drain_status, wake_arm, wake_check, the
// maintainer's), put_queue's per-key change (25000 at those levels), and the documented exceptions
// (a key budget created after the snapshot, notification switches, admission's count).

import { expect, test } from '../../fixtures/index.ts';
import { append } from '../agents/helpers.ts';
import { drain } from '../versioning/helpers.ts';
import { receive, send, spawn } from '../waits/helpers.ts';
import { type Claimed, Engine, type PgError, T0 } from './helpers.ts';

type Db = Parameters<typeof Engine.open>[0];
type Ctx = { id: string; l: Claimed };

interface Decision {
  fn: string;
  from: string;
  change: string;
  /** Before A's snapshot. */
  setup(e: Engine): Promise<Partial<Ctx>>;
  /** B's committed change, after A's snapshot. */
  alter(e: Engine, c: Partial<Ctx>): Promise<unknown>;
  /** A's call inside its transaction: the status it returned (or a SQLSTATE, from the harness). */
  call(a: Engine, c: Partial<Ctx>): Promise<string>;
  /** What was decided, read after A committed; by default the call's status or SQLSTATE. */
  observe?(e: Engine, c: Partial<Ctx>, called: string): Promise<string>;
  fresh: string;
  stale: string;
}

const HOUR = 3_600_000;
const BUDGET = [{ scope: 'task', unit: 'tokens', limit: 10 }];

async function started(e: Engine, options: Record<string, unknown> = {}, queue: Record<string, unknown> = {}): Promise<Ctx> {
  await e.putQueue('q', queue);
  const id = await e.enqueue('q', 'job', {}, options);
  return { id, l: await e.claimOne() };
}
const lease = (c: Partial<Ctx>) => c.l as Claimed;
const retentionOf = async (e: Engine, id: string) =>
  String((await e.one<{ ms: number }>(
    'select (extract(epoch from expire_at - finished_at) * 1000)::bigint::int as ms from ripresa_test.tasks where id = $1', [id])).ms);
const reserve = (r: Engine, c: Partial<Ctx>, seq: number, amount: number, keys: string[] = []) =>
  r.one<{ status: string }>('select * from ripresa_v1.budget_reserve($1, $2, $3, $4, $5::jsonb, $6)', [
    c.id, lease(c).epoch, lease(c).lease_token, seq, JSON.stringify({ tokens: amount }), keys]);
const settle = (r: Engine, c: Partial<Ctx>, seq: number) =>
  r.one<{ s: string }>(`select ripresa_v1.budget_settle($1, $2, $3, $4, '{"tokens": 0}') as s`, [
    c.id, lease(c).epoch, lease(c).lease_token, seq]);
const SCHEDULE = { every_ms: 60_000, queue: 'q', task: 'job' };

const DECISIONS: Decision[] = [
  {
    fn: 'claim', from: 'max_running', change: 'set to 1 (A4)',
    setup: async (e) => { await e.putQueue('q', {}); await e.enqueue('q', 'job', {}); await e.enqueue('q', 'job', {}); return {}; },
    alter: (e) => e.putQueue('q', { max_running: 1 }),
    call: async (a) => String((await a.claim('q', { limit: 10 })).filter((r) => r.task_id !== null).length),
    fresh: '1', stale: '2',
  },
  {
    fn: 'enqueue', from: 'default_max_attempts', change: '3 to 7',
    setup: async (e) => { await e.putQueue('q', { default_max_attempts: 3 }); return {}; },
    alter: (e) => e.putQueue('q', { default_max_attempts: 7 }),
    call: (a) => a.enqueue('q', 'job', {}),
    observe: async (e, _c, id) => String((await e.one<{ n: number }>('select max_attempts as n from ripresa_test.tasks where id = $1', [id])).n),
    fresh: '7', stale: '3',
  },
  {
    fn: 'enqueue', from: 'max_outstanding', change: 'lowered from 10 to 1, one task outstanding',
    setup: async (e) => { await e.putQueue('q', { max_outstanding: 10 }); await e.enqueue('q', 'job', {}); return {}; },
    alter: (e) => e.putQueue('q', { max_outstanding: 1 }),
    call: async (a) => { await a.enqueue('q', 'job', {}); return 'enqueued'; },
    fresh: 'RP001', stale: 'enqueued',
  },
  {
    fn: 'enqueue', from: 'version drains', change: 'its version drained',
    setup: async (e) => { await e.putQueue('q', {}); return {}; },
    alter: (e) => drain(e, 'q', 'job', 1),
    call: async (a) => { await a.enqueue('q', 'job', {}); return 'enqueued'; },
    fresh: 'RP004', stale: 'enqueued',
  },
  {
    fn: 'send', from: 'max_task_messages', change: 'lowered from 10 to 1, one message queued',
    setup: async (e) => {
      await e.putQueue('q', { max_task_messages: 10 });
      const id = await e.enqueue('q', 'job', {});
      expect((await send(e, id, 't', 1)).status).toBe('queued');
      return { id };
    },
    alter: (e) => e.putQueue('q', { max_task_messages: 1 }),
    call: async (a, c) => (await send(a, c.id as string, 't', 2)).status,
    fresh: 'RP003', stale: 'queued',
  },
  {
    fn: 'spawn', from: 'max_task_children', change: 'lowered from 10 to 1, one child open',
    setup: async (e) => {
      const c = await started(e, {}, { max_task_children: 10 });
      expect((await spawn(e, c.l, 0, 'c0', 'child', {})).status).toBe('stored');
      return c;
    },
    alter: (e) => e.putQueue('q', { max_task_children: 1 }),
    call: async (a, c) => (await spawn(a, lease(c), 1, 'c1', 'child', {})).status,
    fresh: 'RP003', stale: 'stored',
  },
  {
    fn: 'log_append', from: 'max_log_entries', change: 'lowered from 10 to 1, one entry (D2)',
    setup: async (e) => {
      const c = await started(e, {}, { max_log_entries: 10 });
      expect((await append(e, c.l, 0, 'chat', ['first'])).status).toBe('stored');
      return c;
    },
    alter: (e) => e.putQueue('q', { max_log_entries: 1 }),
    call: async (a, c) => (await append(a, lease(c), 1, 'chat', ['second'])).status,
    fresh: 'RP003', stale: 'stored',
  },
  {
    fn: 'stream_append', from: 'stream_keep', change: 'raised from 1 to 10 (the ring keeps both chunks)',
    setup: async (e) => {
      const c = await started(e);
      await e.query("update ripresa.queues set stream_keep = 1 where name = 'q'");
      await e.query('select * from ripresa_v1.stream_append($1, $2, $3, 0, 1, $4::jsonb)', [c.id, c.l.epoch, c.l.lease_token, '["a"]']);
      return c;
    },
    alter: (e) => e.query("update ripresa.queues set stream_keep = 10 where name = 'q'"),
    call: async (a, c) => (await a.one<{ status: string }>('select * from ripresa_v1.stream_append($1, $2, $3, 1, 1, $4::jsonb)', [
      c.id, lease(c).epoch, lease(c).lease_token, '["b"]'])).status,
    observe: async (e, c) => String((await e.one<{ n: number }>('select count(*)::int as n from ripresa.stream_chunks where task_id = $1', [c.id])).n),
    fresh: '2', stale: '1',
  },
  {
    fn: 'complete', from: 'retention_ms', change: 'one hour to two',
    setup: (e) => started(e, {}, { retention_ms: HOUR }),
    alter: (e) => e.putQueue('q', { retention_ms: 2 * HOUR }),
    call: (a, c) => a.complete(lease(c), null),
    observe: (e, c) => retentionOf(e, c.id as string),
    fresh: String(2 * HOUR), stale: String(HOUR),
  },
  {
    fn: 'cancel', from: 'retention_ms', change: 'one hour to two',
    setup: async (e) => { await e.putQueue('q', { retention_ms: HOUR }); return { id: await e.enqueue('q', 'job', {}) }; },
    alter: (e) => e.putQueue('q', { retention_ms: 2 * HOUR }),
    call: async (a, c) => (await a.one<{ s: string }>('select ripresa_v1.cancel($1) as s', [c.id])).s,
    observe: (e, c) => retentionOf(e, c.id as string),
    fresh: String(2 * HOUR), stale: String(HOUR),
  },
  {
    fn: 'tick (deadlines)', from: 'retention_ms', change: 'one hour to two',
    setup: async (e) => {
      await e.putQueue('q', { retention_ms: HOUR });
      return { id: await e.enqueue('q', 'job', {}, { deadlines: { total_ms: 1000 } }) };
    },
    alter: (e) => e.putQueue('q', { retention_ms: 2 * HOUR }),
    call: async (a) => { await a.setNow(new Date(Date.parse(T0) + 2000)); await a.tick(); return 'ticked'; },
    observe: (e, c) => retentionOf(e, c.id as string),
    fresh: String(2 * HOUR), stale: String(HOUR),
  },
  {
    fn: 'complete', from: 'the lease row (the fence)', change: 'renewed shorter, then expired',
    setup: (e) => started(e),
    alter: async (e, c) => { await e.renew([lease(c)], 1000); },
    call: async (a, c) => { await a.setNow(new Date(Date.parse(T0) + 2000)); return a.complete(lease(c), null); },
    fresh: 'lease_lost', stale: 'ok',
  },
  {
    fn: 'budget_settle', from: "the seq's holds", change: 'a reservation committed (D5)',
    setup: async (e) => {
      const c = await started(e, { budgets: BUDGET });
      expect((await reserve(e, c, 0, 1)).status).toBe('reserved');
      expect((await settle(e, c, 0)).s).toBe('settled');
      return c;
    },
    alter: (e, c) => reserve(e, c, 1, 9),
    call: async (a, c) => (await settle(a, c, 1)).s,
    observe: async (e, c) => String((await e.one<{ n: number }>('select reserved::int as n from ripresa.budgets where owner = $1', [c.id])).n),
    fresh: '0', stale: '9',
  },
  {
    fn: 'budget_reserve', from: "the seq's holds", change: 'settled away (RFD1)',
    setup: async (e) => {
      const c = await started(e, { budgets: BUDGET });
      expect((await reserve(e, c, 0, 9)).status).toBe('reserved');
      return c;
    },
    alter: (e, c) => settle(e, c, 0),
    call: async (a, c) => (await reserve(a, c, 0, 9)).status,
    observe: async (e, c) => String((await e.one<{ n: number }>('select reserved::int as n from ripresa.budgets where owner = $1', [c.id])).n),
    fresh: '9', stale: '0',
  },
  {
    fn: 'budget_reserve', from: "a key budget's limit", change: 'lowered from 10 to 1',
    setup: async (e) => {
      await e.query(`select * from ripresa_v1.put_budget('k', 'tokens', '{"limit": 10}')`);
      return started(e);
    },
    alter: (e) => e.query(`select * from ripresa_v1.put_budget('k', 'tokens', '{"limit": 1}')`),
    call: async (a, c) => (await reserve(a, c, 0, 5, ['k'])).status,
    fresh: 'exhausted', stale: 'reserved',
  },
  {
    fn: 'decide', from: "the task's open wait", change: 'the approval wait opened',
    setup: (e) => started(e),
    alter: async (e, c) => { expect((await receive(e, lease(c), 0, 'approval', 'ripresa:approval:x')).status).toBe('waiting'); },
    call: async (a, c) => (await a.one<{ s: string }>(`select ripresa_v1.decide($1, 'x', 'approve') as s`, [c.id])).s,
    fresh: 'delivered', stale: 'not_waiting',
  },
  {
    fn: 'pause_schedule', from: "the schedule's state", change: 'paused by another call',
    setup: async (e) => { await e.query('select * from ripresa_v1.put_schedule($1, $2)', ['s', JSON.stringify(SCHEDULE)]); return {}; },
    alter: (e) => e.query(`select ripresa_v1.pause_schedule('s')`),
    call: async (a) => (await a.one<{ s: string }>(`select ripresa_v1.pause_schedule('s') as s`)).s,
    fresh: 'already_paused', stale: 'paused',
  },
];

const LEVELS = ['read committed', 'repeatable read', 'serializable'] as const;

for (const d of DECISIONS) {
  for (const level of LEVELS) {
    test(`${d.fn} decides from ${d.from} in force after it is ${d.change}, at ${level}`, async ({ db }: { db: Db }) => {
      const e = await Engine.open(db);
      const c = await d.setup(e);
      const a = await Engine.open(db);
      await a.query(`begin isolation level ${level}`);
      await a.query('select 1');
      await d.alter(e, c);
      const called = await d.call(a, c).then(
        (status) => status,
        (err: PgError) => err.code ?? String(err.message),
      );
      // A SERIALIZABLE commit can fail too (40001), and then nothing the call did took effect.
      const ended = called === '40001'
        ? await a.query('rollback').then(() => '40001')
        : await a.query('commit').then(
            () => called,
            async (err: PgError) => { await a.query('rollback'); return err.code ?? 'commit failed'; },
          );
      if (level !== 'read committed' && ended === '40001') return;
      const decided = d.observe ? await d.observe(e, c, ended) : ended;
      expect({ level, decided }).toEqual({ level, decided: d.fresh });
      expect(decided).not.toBe(d.stale);
    });
  }
}
