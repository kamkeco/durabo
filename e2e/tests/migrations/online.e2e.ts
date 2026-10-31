// A migration under the previous release's workload (E17): research/e17/migrate/probe_migrate.py
// as an e2e test. Producers and workers mapped by configure_grants keep calling hello(1), enqueue,
// claim and complete while the demo migration's expand steps run; an analytics reader holds the
// tasks table, so the ALTER waits its 300 ms lock budget, gives up and retries. No call fails, no
// task runs twice, the dry run lists every step's lock and lock budget, the new function reaches
// the mapped roles, and protocol_range() moves to (1, 2): hello(2) answers, hello(3) gets RP002.
// What the budget bounds (review R4): an enqueue's wait for its lock on the tasks table, timed
// apart from its work, stays within the budget, plus lock_timeout's timer's lateness under load,
// plus the ALTER's hold: its successful attempt's one message (statement, report and COMMIT), timed
// alone on the migrator's side (review N1); and a step that blocks writes holds its lock across no
// round trip of the client's. Contract: "Upgrades and history (E17)", the lock_budget_ms row.

import { randomUUID } from 'node:crypto';

import pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import { backendPidOf } from '../../support/backends.ts';
import { migrate } from '../../support/migrate.ts';
import { waitUntil } from '../../support/wait.ts';
import { sqlError } from '../security/helpers.ts';
import { DEMO, FINISH, bundleWith, withLoginRoles } from './helpers.ts';

const CAPS = JSON.stringify([{ task: 'job', version: 1 }]);
/** The ALTER's lock budget in DEMO. */
const BUDGET_MS = 300;
/** lock_timeout's timer firing late in the ALTER's backend, and the queued enqueue waking, on a loaded machine. */
const TIMER_SLACK_MS = 50;
const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

interface Call {
  at: number;
  kind: 'enqueue' | 'claim' | 'hello';
  ms: number;
  /** An enqueue's wait for its lock on the tasks table, apart from its work. */
  lockMs?: number;
}

/** The previous release's calls, on their own connections, until stopped. */
class Workload {
  readonly calls: Call[] = [];
  readonly errors: string[] = [];
  readonly completed: string[] = [];
  private stopped = false;
  private readonly loops: Promise<void>[] = [];

  constructor(
    private readonly producer: string,
    private readonly worker: string,
  ) {}

  start(): void {
    this.loops.push(this.produce());
    for (let i = 0; i < 3; i += 1) this.loops.push(this.work());
  }

  async stop(): Promise<void> {
    this.stopped = true;
    await Promise.all(this.loops);
  }

  private failed(what: string, error: unknown): void {
    this.errors.push(`${what}: ${(error as { code?: string }).code ?? ''} ${(error as Error).message}`);
  }

  private async connect(url: string, name: string): Promise<pg.Client> {
    const client = new pg.Client({ connectionString: url, application_name: name });
    client.on('error', () => {});
    await client.connect();
    return client;
  }

  private async produce(): Promise<void> {
    const c = await this.connect(this.producer, 'e17-producer');
    try {
      while (!this.stopped) {
        const at = Date.now();
        // Timed on the server, where the lock wait is: e17_probe.enqueue wraps ripresa_v1.enqueue.
        await c.query<{ lock_ms: number; ms: number }>("select lock_ms, ms from e17_probe.enqueue('e17')").then(
          ({ rows }) => this.calls.push({ at, kind: 'enqueue', ms: rows[0]!.ms, lockMs: rows[0]!.lock_ms }),
          (error: unknown) => this.failed('enqueue', error),
        );
        await sleep(10);
      }
    } finally {
      await c.end().catch(() => {});
    }
  }

  private async work(): Promise<void> {
    const c = await this.connect(this.worker, 'e17-worker');
    const id = randomUUID();
    try {
      while (!this.stopped) {
        try {
          let t = performance.now();
          let at = Date.now();
          await c.query('select min, max from ripresa_v1.hello(1)');
          this.calls.push({ at, kind: 'hello', ms: performance.now() - t });
          t = performance.now();
          at = Date.now();
          const { rows } = await c.query<{ task_id: string | null; epoch: string; lease_token: string }>(
            'select task_id, epoch, lease_token from ripresa_v1.claim($1, $2, $3::jsonb, 5, 30000)',
            [id, 'e17', CAPS],
          );
          this.calls.push({ at, kind: 'claim', ms: performance.now() - t });
          // A row without a task is the give-up row (contract section 5, claim): the claim stopped at
          // its bound of 100 heads it couldn't take, here rows a batch step holds, with nothing claimed.
          const claimed = rows.filter((row): row is { task_id: string; epoch: string; lease_token: string } => row.task_id !== null);
          for (const row of claimed) {
            const { rows: done } = await c.query<{ status: string }>("select ripresa_v1.complete($1, $2, $3, '{}') as status", [row.task_id, row.epoch, row.lease_token]);
            if (done[0]?.status !== 'ok') this.errors.push(`complete: ${done[0]?.status}`);
            this.completed.push(row.task_id);
          }
          if (claimed.length === 0) await sleep(20);
        } catch (error) {
          this.failed('worker', error);
        }
      }
    } finally {
      await c.end().catch(() => {});
    }
  }
}

test('the previous release\'s workers and producers run through every expand step: no call fails, no task runs twice, an enqueue waits for its lock at most the lock budget, plus the timer\'s lateness, plus the step\'s one message, and protocol_range moves to (1, 2)', async ({ db }) => {
  await withLoginRoles(db, ['producer', 'worker'], async ({ producer, worker }) => {
    await db.query('select * from ripresa_v1.configure_grants($1::jsonb)', [JSON.stringify({ producer: [producer!.name], worker: [worker!.name] })]);
    await db.query("select ripresa_v1.put_queue('e17')");
    await db.query(
      "select count(*) from ripresa_v1.enqueue_many((select jsonb_agg(jsonb_build_object('queue', 'e17', 'task', 'job', 'payload', jsonb_build_object('i', g))) from generate_series(1, 1000) as g))",
    );
    // The producer's enqueue, timed on the server (a test schema, outside Ripresa's): first its
    // lock on the tasks table, the one the ALTER takes, alone (lock_tasks is the owner's, since
      // the producer has no privilege on the table); then the enqueue, as the producer.
      await db.query(`create schema e17_probe;
      create function e17_probe.lock_tasks() returns void language plpgsql security definer
          set search_path = pg_catalog, pg_temp as $$ begin lock table ripresa.tasks in row exclusive mode; end $$;
      create function e17_probe.enqueue(p_queue text, out lock_ms double precision, out ms double precision) language plpgsql as $$
      declare t0 timestamptz := clock_timestamp(); t1 timestamptz;
      begin
        perform e17_probe.lock_tasks();
        t1 := clock_timestamp();
        perform ripresa_v1.enqueue(p_queue, 'job', '{}');
        lock_ms := 1000 * extract(epoch from t1 - t0);
        ms := 1000 * extract(epoch from clock_timestamp() - t0);
      end $$;
      grant usage on schema e17_probe to "${producer!.name}";
      grant execute on function e17_probe.enqueue(text), e17_probe.lock_tasks() to "${producer!.name}"`);
    const asWorker = async <R extends pg.QueryResultRow>(sql: string): Promise<R[]> => {
      const c = new pg.Client({ connectionString: worker!.url });
      c.on('error', () => {});
      await c.connect();
      try {
        return (await c.query<R>(sql)).rows;
      } finally {
        await c.end().catch(() => {});
      }
    };
    // Before: protocol 1 only. A newer protocol gets RP002.
    expect((await sqlError(asWorker('select * from ripresa_v1.hello(2)')))?.code).toBe('RP002');

    // The check step gates on data the workload keeps adding: left out here (loop.e2e.ts has it).
    const steps = DEMO.filter((s) => s.kind !== 'check');
    const bundle = JSON.stringify(await bundleWith(db, [{ name: 'e17 demo: expand steps', steps }]));

    // The dry run: every step, its lock and its lock budget (null: the lock lets writes through),
    // and nothing written.
    const dry = await migrate({ url: db.directUrl, bundle, dryRun: true });
    expect(dry.plan.map((s) => [s.step, s.kind, s.next, s.locks, s.lock_budget_ms, s.lock_timeout_ms, s.statement_timeout_ms])).toEqual([
      [1, 'tx', 'run', 'AccessExclusiveLock', BUDGET_MS, BUDGET_MS, 5_000],
      [2, 'nontx', 'run', 'ShareUpdateExclusiveLock', null, 0, 600_000],
      [3, 'batch', 'run', 'RowExclusiveLock', null, 0, 10_000],
      [4, 'tx', 'run', 'RowExclusiveLock', null, 0, 5_000],
      [5, 'tx', 'run', 'RowExclusiveLock', null, 0, 60_000],
    ]);
    expect(Number(dry.plan[1]?.estimate_ms)).toBeGreaterThanOrEqual(50);
    expect(dry.loaded.map((m) => `${m.version} ${m.status}`)).toEqual(['1 installed', '2 registered']);
    expect(await db.query('select version from ripresa.migrations')).toEqual([{ version: 1 }]);

    const work = new Workload(producer!.url, worker!.url);
    work.start();
    try {
      await waitUntil(() => (work.calls.filter((c) => c.kind === 'claim').length >= 10 ? true : undefined), 'the workload never got going', { timeoutMs: 30_000 });
      // An analytics reader holds the tasks table: the ALTER waits for it at most its budget,
      // gives up, backs off and tries again, until the reader is done.
      const reader = await db.session();
      await reader.query('begin');
      await reader.query('select count(*) from ripresa.tasks');
      const lines: string[] = [];
      const t0 = Date.now();
      const run = migrate({ url: db.directUrl, bundle, log: (line) => lines.push(line) });
      await waitUntil(() => (lines.filter((l) => l.startsWith('2.1 tx run: 55P03')).length >= 2 ? true : undefined), () => `no lock timeout yet: ${lines.join(' | ')}`, {
        timeoutMs: 30_000,
      });
      await reader.query('commit');
      const result = await run;
      const t1 = Date.now();
      await waitUntil(() => (work.calls.some((c) => c.kind === 'claim' && c.at > t1 + 500) ? true : undefined), 'the workload stopped', { timeoutMs: 30_000 });
      await work.stop();

      expect(result.schemaVersion).toBe(2);
      expect(result.events.map((e) => `${e.step} ${e.status}`).filter((e) => e !== '1 55P03')).toEqual(['1 done', '2 done', '3 done', '4 done', '5 applied']);
      expect(work.errors).toEqual([]);
      expect(new Set(work.completed).size).toBe(work.completed.length);
      const during = (kind: Call['kind']): Call[] => work.calls.filter((c) => c.kind === kind && c.at >= t0 && c.at <= t1);
      expect(during('hello').length).toBeGreaterThan(0);
      expect(during('claim').length).toBeGreaterThan(0);
      const enqueues = during('enqueue');
      expect(enqueues.length).toBeGreaterThan(0);
      // Some enqueue queued behind the ALTER's lock request, and none waited for its lock longer
      // than lock_timeout gives: the budget, while the ALTER waits for its lock, plus the timer's
      // lateness under load, plus the ALTER's hold once it has it. The hold is read on the
      // migrator's side: its successful attempt's one message (statement, report and COMMIT),
      // timed alone, without the BEGIN, migrate_begin and SET LOCAL before it (review N1).
      const hold = result.events.find((e) => e.step === 1 && e.status === 'done')!.messageMs!;
      const slowest = Math.max(...enqueues.map((c) => c.lockMs ?? 0));
      const busiest = Math.max(...enqueues.map((c) => c.ms - (c.lockMs ?? 0)));
      console.log(`online: slowest lock wait ${slowest.toFixed(1)} ms; ALTER hold ${hold.toFixed(1)} ms; budget ${BUDGET_MS} ms; slowest enqueue work ${busiest.toFixed(1)} ms`);
      expect(slowest).toBeGreaterThanOrEqual(100);
      expect(slowest).toBeLessThanOrEqual(BUDGET_MS + hold + TIMER_SLACK_MS);
    } finally {
      await work.stop();
    }

    expect(await db.query("select count(*)::int as n from (select task_id from ripresa.attempts group by 1 having count(*) > 1) as x")).toEqual([{ n: 0 }]);
    // Grants survived, and reach the new function; PUBLIC holds nothing.
    expect(await asWorker('select ripresa_v1.e17_ping() as pong')).toEqual([{ pong: 'pong' }]);
    expect(await asWorker('select min, max from ripresa_v1.hello(1)')).toEqual([{ min: 1, max: 2 }]);
    expect(await asWorker('select min, max from ripresa_v1.hello(2)')).toEqual([{ min: 1, max: 2 }]);
    expect((await sqlError(asWorker('select * from ripresa_v1.hello(3)')))?.code).toBe('RP002');
    expect(
      await db.query(`select count(*)::int as n from pg_proc where pronamespace in ('ripresa'::regnamespace, 'ripresa_v1'::regnamespace)
                        and has_function_privilege('public', oid, 'execute')`),
    ).toEqual([{ n: 0 }]);
  });
});

test('a step whose lock blocks writes holds it across no round trip: its statement, report and COMMIT go in one message, so wherever the client stops between messages its session holds no lock that blocks writes, and its hold is timed as that message alone (reviews R4, N1)', async ({ db }) => {
  const bundle = JSON.stringify(await bundleWith(db, [{ name: 'bucket column', steps: [DEMO[0]!, FINISH] }]));
  const held: string[] = [];
  const BEFORE_MS = 250;
  const run = await migrate({
    url: db.directUrl,
    bundle,
    hook: async (point, client, row) => {
      const locks = await db.query<{ mode: string; relation: string }>(
        `select l.mode, l.relation::regclass::text as relation from pg_locks as l join pg_class as c on c.oid = l.relation
          where l.pid = $1 and l.granted and c.relnamespace in ('ripresa'::regnamespace, 'ripresa_v1'::regnamespace)
            and l.mode in ('ShareLock', 'ShareRowExclusiveLock', 'ExclusiveLock', 'AccessExclusiveLock')`,
        [backendPidOf(client)],
      );
      held.push(...locks.map((l) => `${point} ${row?.step ?? '-'}: ${l.mode} on ${l.relation}`));
      // A slow round trip before the lock request (BEGIN, migrate_begin, SET LOCAL): no lock held.
      if (point === 'statement' && row?.step === 1) await sleep(BEFORE_MS);
    },
  });
  expect(run.events.map((e) => `${e.step} ${e.status}`)).toEqual(['1 done', '2 applied']);
  expect(held).toEqual([]);
  // The hold is the one message alone: the step's time less what came before its lock request.
  // A step sent in several messages (the finish, whose lock lets writes through) has none.
  const [alter, finish] = run.events;
  expect(alter!.messageMs).toBeGreaterThan(0);
  expect(alter!.messageMs!).toBeLessThanOrEqual(alter!.ms - BEFORE_MS);
  expect(finish!.messageMs).toBeUndefined();
});
