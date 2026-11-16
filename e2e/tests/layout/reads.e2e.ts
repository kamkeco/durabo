// The reads over both places (E17, L2, the build's item 3; P1, Read): one statement, live first,
// then the finished table, then the overflow table: OI-15's recorded response (with Astra's S1 on
// B1: an exact repeat of complete while the task's history is still moving), the idempotency
// lookup by the reservation's bucket, checkpoints() (a live task's read stays on the live tables),
// a parent's recorded children (wait_results) and a child wait over finished children, watch_result
// and result_channel; and each read path's relation locks, cold under a custom plan, against round
// 4's formulas (B, "Partitions and reads": 22, 28 or 29 + 3P) at two values of P.

import type { TestDb } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import { CAPS, Engine } from '../engine/helpers.ts';
import { buckets, place, running } from './helpers.ts';

/**
 * The relation locks in ripresa one statement takes, run cold: a new session, under a custom plan
 * (B, "Partitions and reads", round 4's method), and which partitioned twins' parents it locked.
 */
export async function coldLocks(db: TestDb, sql: string, params: unknown[]): Promise<{ n: number; twinParents: string[]; budgets: number }> {
  const s = await db.session();
  try {
    await s.query("set plan_cache_mode = 'force_custom_plan'");
    await s.query('begin');
    await s.query(sql, params);
    const r = (await s.query<{ n: number; parents: string[]; budgets: number }>(
      `select count(*)::int as n,
              coalesce(array_agg(c.relname::text order by c.relname) filter (
                where c.relkind = 'p' and c.relname like 'finished\\_%'), '{}') as parents,
              (count(*) filter (where c.oid = 'ripresa.budgets'::regclass
                or i.indrelid = 'ripresa.budgets'::regclass))::int as budgets
       from pg_locks as l join pg_class as c on c.oid = l.relation
       left join pg_index as i on i.indexrelid = c.oid
       where l.pid = pg_backend_pid() and l.locktype = 'relation' and c.relnamespace = 'ripresa'::regnamespace`,
    )).rows[0]!;
    await s.query('rollback');
    return { n: r.n, twinParents: r.parents, budgets: r.budgets };
  } finally {
    await s.end();
  }
}

/** Another bucket after the last one, with its partitions: one more P. */
export async function addBucket(e: Engine): Promise<void> {
  await e.query("select ripresa.history_create_bucket(max(hi), max(hi) + interval '1 day') from ripresa.history_buckets where id > 0");
}

/**
 * The relation locks in ripresa the tenth run of one statement takes in one session, each run its
 * own transaction: a long-lived connection's steady state, its plans cached (B, "Partitions and
 * reads": a generic plan of the lookup by id, 5 + 2P).
 */
export async function warmLocks(db: TestDb, sql: string, params: unknown[]): Promise<{ n: number; slow: number; slowNames: string[] }> {
  const s = await db.session();
  try {
    for (let i = 0; i < 9; i++) await s.query(sql, params);
    await s.query('begin');
    await s.query(sql, params);
    const r = (await s.query<{ n: number; slow: number; slowNames: string[] }>(
      `select count(*)::int as n, (count(*) filter (where not l.fastpath))::int as slow,
              coalesce(array_agg(c.relname::text order by c.relname) filter (where not l.fastpath), '{}') as "slowNames"
       from pg_locks as l join pg_class as c on c.oid = l.relation
       where l.pid = pg_backend_pid() and l.locktype = 'relation' and c.relnamespace = 'ripresa'::regnamespace`,
    )).rows[0]!;
    await s.query('rollback');
    return r;
  } finally {
    await s.end();
  }
}

/** How many partitions ripresa.finished has: the P of the lock formulas. */
export async function partitions(e: Engine): Promise<number> {
  return (await e.one<{ n: number }>("select count(*)::int as n from pg_inherits where inhparent = 'ripresa.finished'::regclass")).n;
}

test.describe('reads over both places', () => {
  // Astra's reproduction (review of B1, S1), copied from her private reviewer.e2e.ts:107-116.
  test('an exact repeat of complete answers ok while the bounded move left the attempt live', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const { id, lease } = await running(e, 600);
    expect(await e.complete(lease, { r: 1 })).toBe('ok');
    expect((await place(e, id)).pending).toBe(true);
    expect(await e.complete(lease, { r: 1 })).toBe('ok');
    // A different result is no repeat.
    expect(await e.complete(lease, { r: 2 })).toBe('lease_lost');
  });

  test('enqueue with a finished task\'s key returns it, checkpoints and wait_results read a finished task, watch_result answers its state', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const parent = await e.enqueue('q', 'job', {}, { idempotency_key: 'k' });
    const lease = await e.claimOne('q', { caps: CAPS });
    const kids: string[] = [];
    for (const seq of [0, 1]) {
      kids.push((await e.one<{ child_id: string }>("select child_id from ripresa_v1.spawn($1, $2, $3, $4, 'c', 'job', '{}', '{}')", [parent, lease.epoch, lease.lease_token, seq])).child_id);
    }
    // Both children finish (and move) before the parent waits: the wait reads them finished.
    for (let i = 0; i < 2; i++) expect(await e.complete(await e.claimOne('q', { caps: CAPS }), { i })).toBe('ok');
    for (const k of kids) expect((await place(e, k)).place).toBe('bucket');
    const w = await e.one<{ status: string }>("select status from ripresa_v1.wait_tasks($1, $2, $3, 2, 'w', $4, 'all')", [parent, lease.epoch, lease.lease_token, kids]);
    expect(w.status).toBe('resolved');
    expect(await e.complete(lease, { done: true })).toBe('ok');
    expect((await place(e, parent)).place).toBe('bucket');

    expect(await e.one('select task_id, created from ripresa_v1.enqueue($1, $2, $3, $4)', ['q', 'job', '{}', JSON.stringify({ idempotency_key: 'k' })])).toEqual({ task_id: parent, created: false });
    expect((await e.checkpoints(parent)).map((c) => c.kind)).toEqual(['spawn', 'spawn', 'wait']);
    expect((await e.query<{ task_id: string }>('select task_id from ripresa_v1.wait_results($1, 2)', [parent])).map((r) => r.task_id)).toEqual(kids);
    expect(await e.one<{ s: string }>('select ripresa_v1.watch_result($1) as s', [parent])).toEqual({ s: 'succeeded' });
    expect(await e.one<{ s: string }>('select ripresa_v1.watch_result(gen_random_uuid()) as s')).toEqual({ s: 'not_found' });
    expect(await e.one('select enabled is not null as known from ripresa_v1.result_channel($1)', [parent])).toEqual({ known: true });
  });

  test('each read path of a finished task locks within its round-4 formula at two values of P, cold under a custom plan', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const { id, lease } = await running(e, 2);
    expect(await e.complete(lease, { ok: 1 })).toBe('ok');
    expect((await place(e, id)).place).toBe('bucket');
    // B, "Partitions and reads", round 4's table: F0 + 3P for each path.
    const paths: Record<string, { sql: string; f0: number }> = {
      // Round 4's 22 is 23 since the rate build's tasks_rate_admitted (780, from main): one more
      // index of ripresa.tasks, which the planner locks with the table on these four paths' probe of
      // it (measured 58 → 59 at P = 12, 67 → 68 at P = 15). Still below the cap's widest path
      // (wait_results, 29 + 3P), so history_cap() is unchanged.
      task: { sql: 'select * from ripresa_v1.task($1)', f0: 23 },
      watch_result: { sql: 'select ripresa_v1.watch_result($1)', f0: 23 },
      children: { sql: 'select * from ripresa.child_states($1, array[$1]::uuid[])', f0: 23 },
      idempotency: { sql: 'select ripresa.history_place($1)', f0: 23 },
      checkpoints: { sql: 'select * from ripresa_v1.checkpoints($1)', f0: 28 },
      recorded_response: { sql: "select * from ripresa.recorded_response($1, 1, gen_random_uuid(), 'complete', '\\x00'::bytea, null, '{}'::jsonb)", f0: 28 },
      wait_results: { sql: 'select * from ripresa_v1.wait_results($1, 0)', f0: 29 },
      task_detail: { sql: 'select ripresa_v1.task_detail($1)', f0: 52 },
      // E22's reads of a finished task (round 4's row "E22's stream_read, the log's read": 28 + 3P):
      // each names one rows member, the twin through its parent, as checkpoints does.
      log_entries: { sql: "select * from ripresa_v1.log_entries($1, 'chat')", f0: 28 },
      log_tail: { sql: "select * from ripresa_v1.log_tail($1, 'chat')", f0: 28 },
      log_head: { sql: "select ripresa_v1.log_head($1, 'chat')", f0: 28 },
      stream_read: { sql: 'select * from ripresa_v1.stream_read($1)', f0: 28 },
    };
    const measure = async () => {
      const p = await partitions(e);
      const counts: Record<string, number> = {};
      const parents: Record<string, string[]> = {};
      for (const [name, { sql }] of Object.entries(paths)) {
        const r = await coldLocks(db, sql, [id]);
        counts[name] = r.n;
        parents[name] = r.twinParents;
      }
      return { p, counts, parents };
    };
    const a = await measure();
    for (let i = 0; i < 3; i++) await addBucket(e);
    const b = await measure();
    console.log(`read paths' relation locks at P = ${a.p}: ${JSON.stringify(a.counts)}; at P = ${b.p}: ${JSON.stringify(b.counts)}`);
    expect(b.p).toBe(a.p + 3);
    for (const [name, { f0 }] of Object.entries(paths)) {
      for (const m of [a, b]) {
        const n = m.counts[name]!;
        expect({ name, p: m.p, n, within: n <= f0 + 3 * m.p }).toEqual({ name, p: m.p, n, within: true });
      }
      // At most three locks a partition (the partition of ripresa.finished and its two indexes).
      const slope = (b.counts[name]! - a.counts[name]!) / 3;
      expect({ name, slope, ok: slope <= 3 }).toEqual({ name, slope, ok: true });
    }
    // OI-15's read names its partitions (round 4's third change): never finished_attempts' parent.
    expect(a.parents.recorded_response).toEqual([]);
    expect(a.parents.task_detail).toEqual([]);
  });

  // B6 (docs/performance/history-reads.md): a language sql function is planned afresh on every call
  // before PostgreSQL 18, so a read through one paid its cold 42 locks (26 past the fast path, at
  // P = 6) on every call. task() and history_place() are PL/pgSQL with a generic plan, a statement
  // a place, the overflow table's only on a miss: a finished task's steady read locks the live
  // table and its key, ripresa.finished, each partition and its key (B, "Partitions and reads").
  test('a session\'s tenth task() and history_place() of a finished task lock 3 + 2P relations: a cached generic plan', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const { id, lease } = await running(e, 1);
    expect(await e.complete(lease, { ok: 1 })).toBe('ok');
    expect((await place(e, id)).place).toBe('bucket');
    expect(await e.one<{ state: string; result: unknown }>('select state, result from ripresa_v1.task($1)', [id])).toEqual({ state: 'succeeded', result: { ok: 1 } });
    expect(await e.query('select * from ripresa_v1.task(gen_random_uuid())')).toEqual([]);
    expect(await e.one('select ripresa.history_place($1) as p', [id])).toEqual({ p: 'finished' });
    const p = await partitions(e);
    const reads: Record<string, string> = {
      task: 'select * from ripresa_v1.task($1)',
      history_place: 'select ripresa.history_place($1)',
    };
    const counts: Record<string, { n: number; slow: number }> = {};
    for (const [name, sql] of Object.entries(reads)) counts[name] = await warmLocks(db, sql, [id]);
    console.log(`the tenth read's relation locks at P = ${p}: ${JSON.stringify(counts)}`);
    for (const [name, { n }] of Object.entries(counts)) {
      expect({ name, p, n, within: n <= 3 + 2 * p }).toEqual({ name, p, n, within: true });
    }
  });

  // B6 on PostgreSQL 17: one statement over the three places locked 5 + 2P relations on every
  // steady read, 17 at the default cap of 6, one past 15 to 17's 16 fast-path slots, and every
  // reader took that lock in the shared lock table: 28% of L2's active samples waited on
  // LWLock:LockManager at 16 clients. At the cap a finished task's steady read fits the fast path.
  test('at the partition cap, a session\'s tenth task() and history_place() of a finished task fit the 16 fast-path slots', async ({ db }) => {
    const install = await db.session();
    const first = (await install.query<{ lo: Date; attached: number; cap: number }>(
      `select b.lo, ripresa.history_attached() as attached, ripresa.history_cap() as cap
       from ripresa.history_buckets as b where b.id > 0 and b.state = 'open' order by b.lo limit 1`,
    )).rows[0]!;
    await install.end();
    // The default max_locks_per_transaction, 64: the install's 6 buckets are the cap.
    test.skip(first.attached < first.cap, `the install is below its partition cap (${first.attached} of ${first.cap})`);
    // On the install's buckets, without more: the clock inside its first one.
    const e = await Engine.open(db, new Date(first.lo.getTime() + 3_600_000).toISOString());
    await e.putQueue('q', {});
    const { id, lease } = await running(e, 1);
    expect(await e.complete(lease, { ok: 1 })).toBe('ok');
    expect((await place(e, id)).place).toBe('bucket');
    const p = await partitions(e);
    expect(p).toBe(first.cap);
    const counts = {
      task: await warmLocks(db, 'select * from ripresa_v1.task($1)', [id]),
      history_place: await warmLocks(db, 'select ripresa.history_place($1)', [id]),
    };
    console.log(`the tenth read's relation locks at the cap, P = ${p}: ${JSON.stringify(counts)}`);
    // 16: PostgreSQL 15 to 17's fast-path slots a backend (18 sizes them by max_locks_per_transaction).
    // Whether a lock that fits takes its slot isn't the read's alone: PostgreSQL sends a weak relation
    // lock to the shared table while any backend of the cluster holds a strong relation lock in the
    // same one of its 1,024 hash partitions. Beside this test, another's buckets() made partitions
    // under ACCESS EXCLUSIVE 67 ms into the measurement, and one of the 15 locks went there (the
    // layout's run on 17, 2026-11-16); alone and beside tests/migrations, none did in four runs. So
    // the bound asserted is the count, and the locks off the fast path are logged.
    for (const [name, { n }] of Object.entries(counts)) {
      expect({ name, p, n, fits: n <= 16 }).toEqual({ name, p, n, fits: true });
    }
  });

  // The cached plan outlives the statistics it was made from: made while a bucket's partitions were
  // empty and analyzed, it read them sequentially (B6's warm read took 12 locks at P = 6, no index
  // of the empty partitions), and a partition that fills keeps that plan until something
  // invalidates it. Probed by key whatever the statistics say, the read locks each partition's
  // index: exactly 3 + 2P.
  test('a session\'s tenth task() and history_place() probe every place by its key after the empty partitions are analyzed', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const { id, lease } = await running(e, 1);
    expect(await e.complete(lease, { ok: 1 })).toBe('ok');
    expect((await place(e, id)).place).toBe('bucket');
    await e.query('analyze ripresa.tasks, ripresa.finished, ripresa.finished_overflow');
    const p = await partitions(e);
    const counts: Record<string, number> = {
      task: (await warmLocks(db, 'select * from ripresa_v1.task($1)', [id])).n,
      history_place: (await warmLocks(db, 'select ripresa.history_place($1)', [id])).n,
    };
    console.log(`the tenth read's relation locks after analyze at P = ${p}: ${JSON.stringify(counts)}`);
    expect(counts).toEqual({ task: 3 + 2 * p, history_place: 3 + 2 * p });
  });

  test('task_detail of a task inside a budget tree locks within its formula plus the budgets table and its three indexes, at two values of P, cold under a custom plan', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    // A finished child of a root that owns a tree budget, the root itself (an owner, finished), a
    // finished child of a root without budgets, and that root: task_budgets (340) reads
    // ripresa.budgets for an owner or a descendant (its root's tree budgets), never for a root
    // without budgets.
    const tree = async (budgets: unknown[]) => {
      const root = await e.enqueue('q', 'job', {}, { budgets });
      const l = await e.claimOne('q', { caps: CAPS });
      expect(l.task_id).toBe(root);
      const child = (await e.one<{ child_id: string }>("select child_id from ripresa_v1.spawn($1, $2, $3, 0, 'c', 'job', '{}', '{}')", [root, l.epoch, l.lease_token])).child_id;
      const c = await e.claimOne('q', { caps: CAPS });
      expect(c.task_id).toBe(child);
      expect(await e.complete(c, { child: true })).toBe('ok');
      expect(await e.complete(l, { root: true })).toBe('ok');
      for (const id of [root, child]) expect((await place(e, id)).place).toBe('bucket');
      return { root, child };
    };
    const owning = await tree([{ scope: 'tree', unit: 'tokens', limit: 100 }]);
    const plain = await tree([]);
    const ids: Record<string, string> = {
      budget_child: owning.child, budget_root: owning.root, plain_child: plain.child, plain_root: plain.root,
    };
    const measure = async () => {
      const p = await partitions(e);
      const r: Record<string, { n: number; budgets: number }> = {};
      for (const [name, id] of Object.entries(ids)) {
        const m = await coldLocks(db, 'select ripresa_v1.task_detail($1)', [id]);
        r[name] = { n: m.n, budgets: m.budgets };
      }
      return { p, r };
    };
    const a = await measure();
    for (let i = 0; i < 3; i++) await addBucket(e);
    const b = await measure();
    console.log(`task_detail's relation locks at P = ${a.p}: ${JSON.stringify(a.r)}; at P = ${b.p}: ${JSON.stringify(b.r)}`);
    expect(b.p).toBe(a.p + 3);
    // The bound (B, "Partitions and reads"; contract, "Reads over both places, and what they lock"):
    // 52 + 3P, and 56 + 3P for a task that owns budgets or has a root.
    for (const [name] of Object.entries(ids)) {
      const extra = name === 'plain_root' ? 0 : 4;
      for (const m of [a, b]) {
        const { n, budgets } = m.r[name]!;
        expect({ name, p: m.p, n, budgets, within: n <= 52 + extra + 3 * m.p }).toEqual({ name, p: m.p, n, budgets: extra, within: true });
      }
      const slope = (b.r[name]!.n - a.r[name]!.n) / 3;
      expect({ name, slope, ok: slope <= 3 }).toEqual({ name, slope, ok: true });
    }
  });

  test('a recorded response is found in the partition history_from names while a keep-move is under way', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const { id, lease } = await running(e, 1);
    expect(await e.complete(lease, { r: 1 })).toBe('ok');
    expect((await place(e, id)).place).toBe('bucket');
    expect(await e.complete(lease, { r: 1 })).toBe('ok');
    // The attempt goes to another bucket's partition and the finished row's history_from names it,
    // as a keep-move's batches leave a task's history behind (P2, step 3).
    const s = await db.session();
    await s.query('begin');
    await s.query("set local session_replication_role = 'replica'");
    const other = (await s.query<{ id: string; lo: string }>(
      `select b.id::text, b.lo::text from ripresa.history_buckets as b
       where b.state = 'open' and b.id <> (select f.bucket from ripresa.finished as f where f.id = $1)
       order by b.lo desc limit 1`,
      [id],
    )).rows[0]!;
    expect((await s.query('update ripresa.finished_attempts set bucket_at = $2::timestamptz where task_id = $1', [id, other.lo])).rowCount).toBe(1);
    await s.query('update ripresa.finished set history_from = $2::bigint where id = $1', [id, other.id]);
    await s.query('commit');
    await s.end();
    expect(await e.one<{ n: number }>(`select count(*)::int as n from ripresa.finished_attempts_${Number(other.id)} where task_id = $1`, [id])).toEqual({ n: 1 });
    expect(await e.complete(lease, { r: 1 })).toBe('ok');
    expect(await e.complete(lease, { r: 2 })).toBe('lease_lost');
    // Without history_from the attempt isn't where the read looks: the read names partitions.
    await e.query('update ripresa.finished set history_from = null where id = $1', [id]);
    expect(await e.complete(lease, { r: 1 })).toBe('lease_lost');
  });
});
