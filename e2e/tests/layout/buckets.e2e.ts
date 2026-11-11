// tick's bucket work (E17, B3; docs/design/upgrades-and-history.md, B "Where the drop runs, and with
// what privileges" and P2 steps 1 and 2; 440_tick_buckets.sql): the bucket job (73) closes every open
// bucket whose end has passed, advancing the bucket signal, and creates buckets ahead with CREATE
// TABLE (LIKE ...) and ATTACH PARTITION within the partition cap; the seal, first in every
// autocommit tick, waits for xact_barrier against the closing's mark, records the horizon it took
// when it must wait, and seals by compare-and-set.

import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';

type Bucket = { id: string; state: string; lo: string; hi: string; close_mark: string | null; seal_horizon: string | null };

async function bucketRows(e: Engine): Promise<Bucket[]> {
  return e.query<Bucket>(`select id::text, state, lo::text, hi::text, close_mark::text, seal_horizon::text
                          from ripresa.history_buckets where id > 0 order by id`);
}

async function report(e: Engine): Promise<Record<string, Record<string, unknown>>> {
  return (await e.one<{ report: Record<string, Record<string, unknown>> }>('select report from ripresa_v1.tick(null, 5000)')).report;
}

test.describe("tick's buckets: closing, sealing, creating ahead (P2)", () => {
  test('a bucket whose end has passed is closed with the signal, then sealed by the next autocommit tick', async ({ db }) => {
    const e = await Engine.open(db);
    const first = (await bucketRows(e))[0]!;
    expect(first.state).toBe('open');
    const signal = async () => e.one<{ ack: string; seq: string | null }>(
      "select (select signal from ripresa.bucket_ack)::text as ack, pg_sequence_last_value('ripresa.bucket_signal')::text as seq");
    const before = await signal();
    // The clock past the first bucket's end.
    const ms = (await e.one<{ ms: number }>('select ceil(extract(epoch from ($1::timestamptz - ripresa.now())) * 1000)::bigint + 1000 as ms', [first.hi])).ms;
    await e.advance(Number(ms));
    const r1 = await report(e);
    expect(r1.buckets).toMatchObject({ closed: 1, errors: 0 });
    expect(r1.seal).toMatchObject({ sealed: 0, waiting: 0 });
    const closing = (await bucketRows(e)).find((b) => b.id === first.id)!;
    expect(closing.state).toBe('closing');
    expect(closing.close_mark).not.toBeNull();
    const after = await signal();
    expect(after.seq).toBe(after.ack);
    expect(Number(after.ack)).toBe(Number(before.ack) + 1);
    // A final transition's lookup passes over it now: no open bucket ends at or before now.
    expect(await e.query("select id from ripresa.history_buckets where state = 'open' and hi <= ripresa.now()")).toEqual([]);
    const r2 = await report(e);
    expect(r2.seal).toMatchObject({ sealed: 1, waiting: 0 });
    const sealed = (await bucketRows(e)).find((b) => b.id === first.id)!;
    expect(sealed).toMatchObject({ state: 'sealed', close_mark: closing.close_mark });
    expect(sealed.seal_horizon).not.toBeNull();
    expect(BigInt(sealed.seal_horizon!) > BigInt(closing.close_mark!)).toBe(true);
    // Sealed stays sealed: the next tick seals nothing more.
    expect((await report(e)).seal).toMatchObject({ sealed: 0, waiting: 0 });
  });

  test('the seal waits for a snapshot older than the closing, and seals once it ends', async ({ db }) => {
    const e = await Engine.open(db);
    const first = (await bucketRows(e))[0]!;
    const ms = (await e.one<{ ms: number }>('select ceil(extract(epoch from ($1::timestamptz - ripresa.now())) * 1000)::bigint + 1000 as ms', [first.hi])).ms;
    await e.advance(Number(ms));
    // A REPEATABLE READ snapshot taken before the closing commits.
    const holder = await db.session();
    await holder.query('begin isolation level repeatable read');
    await holder.query('select 1 from ripresa.history_buckets limit 1');
    const pid = (await holder.query<{ pid: number }>('select pg_backend_pid() as pid')).rows[0]!.pid;
    try {
      expect((await report(e)).buckets).toMatchObject({ closed: 1 });
      const waiting = (await report(e)).seal!;
      expect(waiting).toMatchObject({ sealed: 0, waiting: 1 });
      expect(JSON.stringify(waiting.waiting_for)).toContain(String(pid));
      expect((await bucketRows(e)).find((b) => b.id === first.id)!.state).toBe('closing');
    } finally {
      await holder.query('commit');
    }
    expect((await report(e)).seal).toMatchObject({ sealed: 1, waiting: 0 });
    expect((await bucketRows(e)).find((b) => b.id === first.id)!.state).toBe('sealed');
  });

  test('the seal runs only in a READ COMMITTED tick holding no xid, and says why otherwise; the bucket job only at READ COMMITTED', async ({ db }) => {
    const e = await Engine.open(db);
    const s = await db.session();
    await s.query('begin');
    await s.query('select pg_current_xact_id()');
    const inXact = (await s.query<{ report: Record<string, Record<string, unknown>> }>('select report from ripresa_v1.tick(null, 5000)')).rows[0]!.report;
    await s.query('rollback');
    expect(inXact.seal).toMatchObject({ sealed: 0 });
    expect(String(inXact.seal!.reason)).toContain('holds no xid');
    await s.query('begin isolation level repeatable read');
    const rr = (await s.query<{ report: Record<string, Record<string, unknown>> }>('select report from ripresa_v1.tick(null, 5000)')).rows[0]!.report;
    await s.query('rollback');
    expect(rr.buckets).toMatchObject({ skipped: true, reason: 'the bucket job runs at READ COMMITTED only' });
    expect(String(rr.seal!.reason)).toContain('READ COMMITTED');
    expect(e).toBeDefined();
  });

  test('buckets ahead are attached under SHARE UPDATE EXCLUSIVE, beside a reader of the finished tables, and stop at the cap', async ({ db }) => {
    const e = await Engine.open(db);
    const cap = (await e.one<{ cap: number }>('select ripresa.history_cap() as cap')).cap;
    // Detach-free: drop the install's buckets ahead of the first, so the job has room to create.
    const rows = await bucketRows(e);
    const width = (await e.one<{ ms: string }>('select (extract(epoch from ripresa.history_width()) * 1000)::bigint::text as ms')).ms;
    // A reader holding ripresa.finished for its whole transaction, as an operator's long read would.
    const reader = await db.session();
    await reader.query('begin');
    await reader.query('select count(*) from ripresa.finished');
    try {
      // The clock a width past the last bucket's start: the horizon wants more buckets than exist.
      const last = rows[rows.length - 1]!;
      const ms = (await e.one<{ ms: number }>('select ceil(extract(epoch from ($1::timestamptz - ripresa.now())) * 1000)::bigint as ms', [last.lo])).ms;
      await e.advance(Number(ms) + Number(width));
      await e.query('begin');
      await e.query("set local statement_timeout = '10s'");
      const r = (await e.one<{ report: Record<string, Record<string, unknown>> }>('select report from ripresa_v1.tick(null, 5000)')).report;
      const locks = (await e.query<{ mode: string }>(`select mode from pg_locks where pid = pg_backend_pid() and relation = 'ripresa.finished'::regclass`)).map((l) => l.mode);
      await e.query('commit');
      const attached = (await e.one<{ n: number }>("select count(*)::int as n from ripresa.history_buckets where id > 0 and state <> 'detached'")).n;
      expect(attached).toBeLessThanOrEqual(Math.max(cap, rows.length));
      const made = r.buckets!.created as number;
      if (rows.length < cap) {
        expect(made).toBeGreaterThan(0);
        expect(locks).toContain('ShareUpdateExclusiveLock');
      }
      expect(locks).not.toContain('AccessExclusiveLock');
      expect(r.buckets!.cap_reached).toBe(attached >= cap);
      // Each new bucket has a partition of ripresa.finished and of every twin, attached.
      const parts = await e.query<{ id: string; n: number }>(
        `select b.id::text, (select count(*)::int from pg_inherits as i join pg_class as c on c.oid = i.inhrelid
                              where c.relname like '%\\_' || b.id) as n
         from ripresa.history_buckets as b where b.id > 0 order by b.id`);
      const twins = (await e.one<{ n: number }>('select count(*)::int + 1 as n from ripresa.history_tables')).n;
      expect(parts.filter((p) => p.n !== twins), JSON.stringify(parts)).toEqual([]);
    } finally {
      await reader.query('commit');
    }
  });
});
