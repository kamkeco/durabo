// The machinery's online test (e2e/tests/migrations/online.e2e.ts) with the CLI as the client: the
// previous release's producer and workers, mapped by configure_grants, call hello(1), enqueue,
// claim and complete while `ripresa migrate`, run as a process, takes the demo migration's expand
// steps; an analytics reader holds the tasks table, so the ALTER gives up after its 300 ms lock
// budget and retries. No call fails, no task runs twice, an enqueue waits for its lock at most the
// budget, plus lock_timeout's lateness, plus the ALTER's hold (the one message, statement, report
// and COMMIT, whose time the CLI prints), and protocol_range moves to (1, 2). The workload is the
// online test's, trimmed: that file keeps it to itself, and it belongs to E17's machinery.

import { randomUUID } from 'node:crypto';

import pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';
import { sqlError } from '../security/helpers.ts';
import { DEMO, bundleFile, bundleWith, withLoginRoles } from '../migrations/helpers.ts';
import { finished, startCli } from './helpers.ts';

const CAPS = JSON.stringify([{ task: 'job', version: 1 }]);
/** The ALTER's lock budget in DEMO. */
const BUDGET_MS = 300;
/** lock_timeout's timer firing late in the ALTER's backend, and the queued enqueue waking, on a loaded machine. */
const TIMER_SLACK_MS = 50;
const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

interface Call {
  readonly at: number;
  readonly kind: 'enqueue' | 'claim' | 'hello';
  /** An enqueue's wait for its lock on the tasks table, timed on the server apart from its work. */
  readonly lockMs?: number;
}

/** The previous release's calls on their own connections, a producer and three workers, until stopped. */
function workload(producer: string, worker: string): { calls: Call[]; errors: string[]; completed: string[]; stop: () => Promise<void> } {
  const calls: Call[] = [];
  const errors: string[] = [];
  const completed: string[] = [];
  let stopped = false;
  const connect = async (url: string, name: string): Promise<pg.Client> => {
    const c = new pg.Client({ connectionString: url, application_name: name });
    c.on('error', () => {});
    await c.connect();
    return c;
  };
  const produce = async (): Promise<void> => {
    const c = await connect(producer, 'e17-producer');
    try {
      while (!stopped) {
        const at = Date.now();
        await c.query<{ lock_ms: number }>("select lock_ms from e17_probe.enqueue('e17')").then(
          ({ rows }) => void calls.push({ at, kind: 'enqueue', lockMs: rows[0]?.lock_ms ?? 0 }),
          (error: unknown) => void errors.push(`enqueue: ${(error as Error).message}`),
        );
        await sleep(10);
      }
    } finally {
      await c.end().catch(() => {});
    }
  };
  const work = async (): Promise<void> => {
    const c = await connect(worker, 'e17-worker');
    const id = randomUUID();
    try {
      while (!stopped) {
        try {
          let at = Date.now();
          await c.query('select min, max from ripresa_v1.hello(1)');
          calls.push({ at, kind: 'hello' });
          at = Date.now();
          const { rows } = await c.query<{ task_id: string | null; epoch: string; lease_token: string }>(
            'select task_id, epoch, lease_token from ripresa_v1.claim($1, $2, $3::jsonb, 5, 30000)', [id, 'e17', CAPS]);
          calls.push({ at, kind: 'claim' });
          // A row without a task is the give-up row (contract section 5, claim).
          const claimed = rows.filter((row) => row.task_id !== null);
          for (const row of claimed) {
            const { rows: done } = await c.query<{ status: string }>("select ripresa_v1.complete($1, $2, $3, '{}') as status", [row.task_id, row.epoch, row.lease_token]);
            if (done[0]?.status !== 'ok') errors.push(`complete: ${done[0]?.status}`);
            completed.push(row.task_id as string);
          }
          if (claimed.length === 0) await sleep(20);
        } catch (error) {
          errors.push(`worker: ${(error as Error).message}`);
        }
      }
    } finally {
      await c.end().catch(() => {});
    }
  };
  const loops = [produce(), work(), work(), work()];
  return { calls, errors, completed, stop: async () => void ((stopped = true), await Promise.all(loops)) };
}

test('the machinery\'s online test with the CLI as the client: the previous release\'s calls run through every expand step, none fails, no task runs twice, an enqueue waits at most the lock budget plus the ALTER\'s one message', async ({ db, procs }) => {
  await withLoginRoles(db, ['producer', 'worker'], async ({ producer, worker }) => {
    await db.query('select * from ripresa_v1.configure_grants($1::jsonb)', [JSON.stringify({ producer: [producer?.name], worker: [worker?.name] })]);
    await db.query("select ripresa_v1.put_queue('e17')");
    await db.query("select count(*) from ripresa_v1.enqueue_many((select jsonb_agg(jsonb_build_object('queue', 'e17', 'task', 'job', 'payload', jsonb_build_object('i', g))) from generate_series(1, 1000) as g))");
    // The producer's enqueue, timed on the server: first its lock on the tasks table alone (the
    // owner's function, since the producer has no privilege on the table), then the enqueue.
    await db.query(`create schema e17_probe;
      create function e17_probe.lock_tasks() returns void language plpgsql security definer
        set search_path = pg_catalog, pg_temp as $$ begin lock table ripresa.tasks in row exclusive mode; end $$;
      create function e17_probe.enqueue(p_queue text, out lock_ms double precision) language plpgsql as $$
      declare t0 timestamptz := clock_timestamp();
      begin
        perform e17_probe.lock_tasks();
        lock_ms := 1000 * extract(epoch from clock_timestamp() - t0);
        perform ripresa_v1.enqueue(p_queue, 'job', '{}');
      end $$;
      grant usage on schema e17_probe to "${producer?.name}";
      grant execute on function e17_probe.enqueue(text), e17_probe.lock_tasks() to "${producer?.name}"`);
    // The check step gates on data the workload keeps adding: left out, as the online test does.
    const file = bundleFile(await bundleWith(db, [{ name: 'e17 demo: expand steps', steps: DEMO.filter((s) => s.kind !== 'check') }]));
    const work = workload(producer?.url as string, worker?.url as string);
    try {
      await waitUntil(() => (work.calls.filter((c) => c.kind === 'claim').length >= 10 ? true : undefined), 'the workload never got going', { timeoutMs: 30_000 });
      const reader = await db.session();
      await reader.query('begin');
      await reader.query('select count(*) from ripresa.tasks');
      const t0 = Date.now();
      const run = await startCli(procs, db, ['migrate'], { env: { RIPRESA_BUNDLE: file.path } });
      const retry = await run.waitForLine(/^2\.1 tx run: 55P03 after/, { timeoutMs: 30_000 });
      await run.waitForLine(/^2\.1 tx run: 55P03 after/, { timeoutMs: 30_000, after: retry.seq + 1 });
      await reader.query('commit');
      const out = await finished(run);
      const t1 = Date.now();
      await waitUntil(() => (work.calls.some((c) => c.kind === 'claim' && c.at > t1 + 500) ? true : undefined), 'the workload stopped', { timeoutMs: 30_000 });
      await work.stop();

      expect({ code: out.code, stderr: out.stderr }).toEqual({ code: 0, stderr: '' });
      expect([...out.stdout.matchAll(/^2\.(\d) \w+ run: (\w+) in/gm)].map((m) => `${m[1]} ${m[2]}`)).toEqual(['1 done', '2 done', '3 done', '4 done', '5 applied']);
      expect(work.errors).toEqual([]);
      expect(new Set(work.completed).size).toBe(work.completed.length);
      const during = (kind: Call['kind']): Call[] => work.calls.filter((c) => c.kind === kind && c.at >= t0 && c.at <= t1);
      expect([during('hello').length > 0, during('claim').length > 0]).toEqual([true, true]);
      // The hold: the ALTER's successful attempt's one message, as the CLI timed and printed it
      // (whole milliseconds, so one more).
      const hold = Number(/^2\.1 tx run: done in \d+ ms \(its statement, report and COMMIT in one message of (\d+) ms/m.exec(out.stdout)?.[1]) + 1;
      const slowest = Math.max(...during('enqueue').map((c) => c.lockMs ?? 0));
      console.log(`online with the CLI: slowest lock wait ${slowest.toFixed(1)} ms; ALTER hold ${hold} ms; budget ${BUDGET_MS} ms`);
      expect(slowest).toBeGreaterThanOrEqual(100);
      expect(slowest).toBeLessThanOrEqual(BUDGET_MS + hold + TIMER_SLACK_MS);
    } finally {
      await work.stop();
      file.cleanup();
    }
    expect(await db.query('select count(*)::int as n from (select task_id from ripresa.attempts group by 1 having count(*) > 1) as x')).toEqual([{ n: 0 }]);
    // Grants survived and reach the new function; protocol_range moved to (1, 2).
    const asWorker = new pg.Client({ connectionString: worker?.url });
    asWorker.on('error', () => {});
    await asWorker.connect();
    try {
      expect((await asWorker.query('select ripresa_v1.e17_ping() as pong')).rows).toEqual([{ pong: 'pong' }]);
      expect((await asWorker.query('select min, max from ripresa_v1.hello(2)')).rows).toEqual([{ min: 1, max: 2 }]);
      expect((await sqlError(asWorker.query('select * from ripresa_v1.hello(3)')))?.code).toBe('RP002');
    } finally {
      await asWorker.end().catch(() => {});
    }
  });
});
