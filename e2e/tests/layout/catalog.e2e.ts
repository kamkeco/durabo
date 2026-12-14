// The history layout's tables (E17, L2; docs/design/upgrades-and-history.md, "The layout's build:
// files and order", item 1; 070_history.sql): the buckets with row zero, the member list and the
// helper that iterates it, durabo.finished and every member's twin partitioned by bucket_at with a
// partition per bucket, only the id and parent_id indexes on the finished tables, the side tables,
// the deferred check tasks_final_moved, and no foreign key to durabo.tasks.

import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';

const TWINS = ['finished', 'finished_attempts', 'finished_checkpoints', 'finished_messages', 'finished_wait_results'];

test.describe('the history layout: tables', () => {
  test('the six foreign keys to durabo.tasks are gone, and no table names a task by one', async ({ db }) => {
    const e = await Engine.open(db);
    expect(
      await e.query(`select conrelid::regclass::text as t from pg_constraint
                     where contype = 'f' and confrelid = 'durabo.tasks'::regclass`),
    ).toEqual([]);
    // Every new table names its task without one, too: no foreign key in the schema at all reaches
    // a task-naming table's task_id.
    expect(
      await e.query(`select conrelid::regclass::text as t, conname from pg_constraint as c
                     join pg_namespace as n on n.oid = c.connamespace
                     where n.nspname = 'durabo' and c.contype = 'f'
                       and conrelid::regclass::text in ('durabo.leases', 'durabo.attempts', 'durabo.checkpoints',
                         'durabo.waits', 'durabo.messages', 'durabo.wait_results')`),
    ).toEqual([]);
  });

  test('durabo.history_tables lists the nine members (the layout\'s four and E22\'s five), and the helper the move iterates reads it in order', async ({ db }) => {
    const e = await Engine.open(db);
    // E22's five (320_logs.sql, 330_streams.sql; B, "History tables are a list": "two rows and three
    // head"): the heads first, each by position, then the rows by position, attempts last.
    expect(await e.query('select live::text, twin::text, order_key, size_column, kind from durabo.history_members()')).toEqual([
      { live: 'durabo.logs', twin: 'durabo.finished_logs', order_key: ['log'], size_column: 'stored_size', kind: 'head' },
      { live: 'durabo.log_counts', twin: 'durabo.finished_log_counts', order_key: ['logs'], size_column: 'stored_size', kind: 'head' },
      { live: 'durabo.stream_heads', twin: 'durabo.finished_stream_heads', order_key: ['next_position'], size_column: 'stored_size', kind: 'head' },
      { live: 'durabo.checkpoints', twin: 'durabo.finished_checkpoints', order_key: ['seq'], size_column: 'stored_size', kind: 'rows' },
      { live: 'durabo.messages', twin: 'durabo.finished_messages', order_key: ['topic', 'position'], size_column: 'stored_size', kind: 'rows' },
      { live: 'durabo.wait_results', twin: 'durabo.finished_wait_results', order_key: ['seq', 'idx'], size_column: 'stored_size', kind: 'rows' },
      { live: 'durabo.log_entries', twin: 'durabo.finished_log_entries', order_key: ['log', 'position'], size_column: 'stored_size', kind: 'rows' },
      { live: 'durabo.stream_chunks', twin: 'durabo.finished_stream_chunks', order_key: ['position'], size_column: 'stored_size', kind: 'rows' },
      { live: 'durabo.attempts', twin: 'durabo.finished_attempts', order_key: ['epoch'], size_column: 'stored_size', kind: 'rows' },
    ]);
    // A head member comes before every row member, whatever its position.
    await e.query(`create table durabo.test_heads (task_id uuid not null, n int not null, stored_size int not null default 0)`);
    await e.query(`select durabo.history_add_member('durabo.test_heads', 'finished_test_heads', '{n}', 'stored_size', 'head', 99)`);
    expect((await e.query<{ live: string }>('select live::text from durabo.history_members()')).map((r) => r.live)).toEqual([
      'durabo.logs', 'durabo.log_counts', 'durabo.stream_heads', 'durabo.test_heads',
      'durabo.checkpoints', 'durabo.messages', 'durabo.wait_results', 'durabo.log_entries', 'durabo.stream_chunks', 'durabo.attempts',
    ]);
    // The new member's twin has a partition for every bucket that exists.
    expect(
      (await e.one<{ n: number }>(`select count(*)::int as n from pg_inherits where inhparent = 'durabo.finished_test_heads'::regclass`)).n,
    ).toBe((await e.one<{ n: number }>('select count(*)::int as n from durabo.history_buckets where id > 0')).n);
  });

  test('row zero and the install\'s buckets, from today to the horizon, each with a partition of every finished table', async ({ db }) => {
    const e = await Engine.open(db);
    expect(await e.query("select id, lo, hi, state from durabo.history_buckets where id = 0")).toEqual([
      { id: '0', lo: null, hi: null, state: 'maintainer' },
    ]);
    const cap = (await e.one<{ cap: number }>('select durabo.history_cap() as cap')).cap;
    const locks = Number((await e.one<{ m: string }>("select current_setting('max_locks_per_transaction') as m")).m);
    expect(cap).toBe(Math.max(Math.floor((locks - 16 - 29) / 3), 3));
    // 7 days' retention, the default and the longest: the width keeps it and two buckets in the cap.
    const days = Math.max(1, Math.ceil(7 / (cap - 2)));
    expect((await e.one<{ w: string }>('select durabo.history_width()::text as w')).w).toBe(days === 1 ? '1 day' : `${days} days`);
    const buckets = await e.query<{ id: string; lo: Date; hi: Date }>(
      "select id, lo, hi from durabo.history_buckets where id > 0 and state = 'open' order by lo",
    );
    expect(buckets.length).toBeGreaterThanOrEqual(1);
    const installed = (await e.one<{ t: Date }>('select clock_timestamp() as t')).t;
    expect(buckets[0]!.lo.getTime()).toBeLessThanOrEqual(installed.getTime());
    expect(buckets.at(-1)!.hi.getTime()).toBeGreaterThanOrEqual(installed.getTime() + 7 * 86_400_000);
    for (let i = 1; i < buckets.length; i++) expect(buckets[i]!.lo).toEqual(buckets[i - 1]!.hi);
    for (const twin of TWINS) {
      const parts = await e.query<{ name: string; bound: string }>(
        `select c.relname as name, pg_get_expr(c.relpartbound, c.oid) as bound from pg_inherits as i
         join pg_class as c on c.oid = i.inhrelid where i.inhparent = $1::regclass order by c.relname`,
        [`durabo.${twin}`],
      );
      expect(parts.map((p) => p.name).sort()).toEqual(buckets.map((b) => `${twin}_${b.id}`).sort());
    }
    // The clock past every bucket: ensure_buckets makes the ones from the new day to the horizon.
    const made = (await e.one<{ n: number }>("select durabo.history_ensure_buckets(durabo.now()) as n")).n;
    expect(made).toBeGreaterThan(0);
    expect(
      (await e.one<{ ok: boolean }>(`select exists (select 1 from durabo.history_buckets
                                     where state = 'open' and lo <= durabo.now() and hi > durabo.now()) as ok`)).ok,
    ).toBe(true);
  });

  test('the finished tables: partitioned by bucket_at, only the id and parent_id indexes, every live column mirrored', async ({ db }) => {
    const e = await Engine.open(db);
    for (const twin of TWINS) {
      expect(
        await e.query(`select pg_get_partkeydef($1::regclass) as k`, [`durabo.${twin}`]),
      ).toEqual([{ k: 'RANGE (bucket_at)' }]);
    }
    const indexes = async (rel: string) =>
      (await e.query<{ d: string }>(
        `select regexp_replace(pg_get_indexdef(indexrelid), '^.* USING ', '') as d from pg_index
         where indrelid = $1::regclass order by 1`, [rel],
      )).map((r) => r.d);
    // parent_id carries the id, for a parent's children by id (L2-B2r): still two indexes.
    expect(await indexes('durabo.finished')).toEqual(['btree (id)', 'btree (parent_id, id)']);
    const part = (await e.one<{ p: string }>(
      `select inhrelid::regclass::text as p from pg_inherits where inhparent = 'durabo.finished'::regclass limit 1`)).p;
    expect(await indexes(part)).toEqual(['btree (id)', 'btree (parent_id, id)']);
    expect(await indexes('durabo.finished_overflow')).toEqual(['btree (id)', 'btree (parent_id, id)']);
    expect(await indexes('durabo.finished_checkpoints')).toEqual(['btree (task_id, seq)']);
    // Every column of each live table is on its twin (history_mirror, at the end of the install),
    // with the layout's own beside the task's.
    for (const [live, twin] of [['tasks', 'finished'], ['tasks', 'finished_overflow'], ['attempts', 'finished_attempts'],
      ['checkpoints', 'finished_checkpoints'], ['messages', 'finished_messages'], ['wait_results', 'finished_wait_results']]) {
      expect(
        await e.query(`select attname from pg_attribute where attrelid = $1::regclass and attnum > 0 and not attisdropped
                       except select attname from pg_attribute where attrelid = $2::regclass and attnum > 0 and not attisdropped`,
        [`durabo.${live}`, `durabo.${twin}`]),
      ).toEqual([]);
    }
    expect(
      (await e.query<{ a: string }>(`select attname as a from pg_attribute where attrelid = 'durabo.finished'::regclass
                                    and attname in ('bucket_at', 'bucket', 'row_delete', 'history_from', 'deleting', 'expire_at',
                                    'history_pending') order by 1`)).map((r) => r.a),
    ).toEqual(['bucket', 'bucket_at', 'deleting', 'expire_at', 'history_from', 'history_pending', 'row_delete']);
    // The stored sizes, recorded when a row is written; the reservation's bucket.
    expect(
      (await e.query<{ t: string }>(`select attrelid::regclass::text as t from pg_attribute where attname = 'stored_size'
                                    and attrelid in ('durabo.attempts'::regclass, 'durabo.checkpoints'::regclass,
                                    'durabo.messages'::regclass, 'durabo.wait_results'::regclass) order by 1`)).map((r) => r.t),
    ).toEqual(['durabo.attempts', 'durabo.checkpoints', 'durabo.messages', 'durabo.wait_results']);
    expect(await e.query(`select 1 from pg_attribute where attrelid = 'durabo.idempotency_keys'::regclass and attname = 'bucket'`)).toHaveLength(1);
  });

  test('the side tables exist, unpartitioned, each naming its task without a foreign key', async ({ db }) => {
    const e = await Engine.open(db);
    const tables = ['retention_due', 'history_moves', 'budget_owners', 'retention_cursor', 'retention_deferred', 'final_parents', 'bucket_ack'];
    expect(
      (await e.query<{ t: string }>(`select c.relname as t from pg_class as c join pg_namespace as n on n.oid = c.relnamespace
                                    where n.nspname = 'durabo' and c.relkind = 'r' and c.relname = any($1) order by 1`, [tables])).map((r) => r.t),
    ).toEqual([...tables].sort());
    expect(await e.query(`select 1 from pg_sequences where schemaname = 'durabo' and sequencename in ('retention_signal', 'bucket_signal') and cache_size = 1`)).toHaveLength(2);
    expect(await e.query('select one, signal from durabo.retention_cursor')).toEqual([{ one: true, signal: '0' }]);
    expect(await e.query(`select 1 from pg_constraint where contype = 'f' and conrelid = any(
                         array['durabo.retention_due', 'durabo.history_moves', 'durabo.budget_owners',
                         'durabo.retention_deferred', 'durabo.final_parents']::regclass[])`)).toEqual([]);
  });

  test('tasks_final_moved is a deferrable, initially deferred constraint trigger with a SECURITY DEFINER function', async ({ db }) => {
    const e = await Engine.open(db);
    expect(
      await e.query(`select tgdeferrable, tginitdeferred, tgconstraint <> 0 as constraint_trigger,
                            pg_get_triggerdef(t.oid) ~ 'AFTER UPDATE OF state' as on_state,
                            pg_get_triggerdef(t.oid) ~ 'WHEN' as has_when
                     from pg_trigger as t where tgrelid = 'durabo.tasks'::regclass and tgname = 'tasks_final_moved'`),
    ).toEqual([{ tgdeferrable: true, tginitdeferred: true, constraint_trigger: true, on_state: true, has_when: true }]);
    expect(
      await e.query(`select prosecdef, proconfig from pg_proc where oid = 'durabo.tasks_final_moved'::regproc`),
    ).toEqual([{ prosecdef: true, proconfig: ['search_path=pg_catalog, pg_temp'] }]);
  });
});
