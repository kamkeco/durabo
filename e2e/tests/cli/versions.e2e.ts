// `ripresa versions`, `versions drain`, `undrain` and `status` (CLI slice 9; E11; contract "Changing
// workflow code (E11)"; docs/design/versioning.md, sections 2.5 and 2.6), `tasks show`'s rendering of a
// nondeterminism quarantine and of the run's patches (section 2.3), and `tasks resume`'s warning for a
// task of a drained version.

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { claim, cli, enqueue, json, startCli, finished, stackTraceIn, WORKER_ID, withLoginRoles } from './helpers.ts';

interface Row {
  queue: string; task: string; version: number;
  ready: number | null; scheduled: number | null; sleeping: number | null; held: number | null; waiting: number | null;
  running: number | null; quarantined: number | null; capped: string[]; running_seen?: number;
  oldest: { task_id: string; exact: boolean } | null; workers: number | null; stranded: boolean | null;
  drain: { state: string; since: string } | null;
}

const register = (db: TestDb, caps: Array<{ task: string; version: number }>, queues = ['q']): Promise<unknown> =>
  db.query('select ripresa_v1.register_worker($1, $2::jsonb)', [WORKER_ID, JSON.stringify({ queues, capabilities: caps })]);

/** Claims as WORKER_ID with a long lease, up to 1,000 a call. */
async function claimMany(db: TestDb, queue: string, task: string, n: number, version = 1): Promise<Array<{ task_id: string; epoch: string; lease_token: string }>> {
  const out: Array<{ task_id: string; epoch: string; lease_token: string }> = [];
  while (out.length < n) {
    const got = await db.query<{ task_id: string; epoch: string; lease_token: string }>('select task_id, epoch, lease_token from ripresa_v1.claim($1, $2, $3::jsonb, $4, 600000)', [
      WORKER_ID, queue, JSON.stringify([{ task, version }]), Math.min(1000, n - out.length),
    ]);
    if (got.length === 0) break;
    out.push(...got);
  }
  return out;
}

test.describe('cli: versions (E11)', () => {
  test('the inventory: each version\'s live tasks by state, the oldest, its workers, stranded work, as text and JSON', async ({ db, procs }) => {
    await register(db, [{ task: 'job', version: 2 }]);
    await enqueue(db, 'q', 'job', 3);
    await enqueue(db, 'q', 'job', 1, { delay_ms: 3_600_000 });
    await enqueue(db, 'q', 'job', 2, { handler_version: 2 });
    await claim(db, 'q', 'job', 1, 2);
    const run = await cli(procs, db, ['versions', '--json']);
    expect(run.code, run.stderr).toBe(0);
    const inv = json<{ versions: Row[]; running_exact: boolean; workers_exact: boolean; complete: boolean }>(run);
    expect(inv).toMatchObject({ running_exact: true, workers_exact: true, complete: true });
    expect(inv.versions).toEqual([
      expect.objectContaining({ queue: 'q', task: 'job', version: 1, ready: 3, scheduled: 1, sleeping: 0, running: 0, workers: 0, stranded: true, drain: null }),
      expect.objectContaining({ queue: 'q', task: 'job', version: 2, ready: 1, running: 1, workers: 1, stranded: false }),
    ]);
    const text = await cli(procs, db, ['versions']);
    expect(text.code).toBe(0);
    expect(text.stdout).toMatch(/^QUEUE\s+TASK\s+VERSION\s+READY\s+SCHED\s+SLEEP\s+HELD\s+WAIT\s+RUN\s+QUAR\s+OLDEST\s+WORKERS\s+DRAIN$/m);
    expect(text.stdout).toMatch(/^q\s+job\s+1\s+3\s+1\s+0\s+0\s+0\s+0\s+0\s+\d{4}-\S+ \S+Z\s+0\s+-$/m);
    expect(text.stdout).toContain('stranded: q job version 1 has 4 live task(s) and no live worker registers it (every live worker read)');
    expect(text.stdout).not.toContain('stranded: q job version 2');
    expect(stackTraceIn(text.stdout + text.stderr)).toBeNull();
  });

  test('capped counts print with +, an oldest not proven with ≥, and a running-only key past the first 1,250 running entries as 1+', { timeout: 180_000 }, async ({ db, procs }) => {
    // 1,001 ready tasks of a key, the first (the lowest id) at a lower priority: not among the index's first 1,000.
    await enqueue(db, 'q', 'big', 1, { priority: -10 });
    await db.query(`select ripresa_v1.enqueue('q', 'big', '{}'::jsonb, '{}'::jsonb) from generate_series(1, 1000)`);
    // 1,250 running tasks of key a, then one of key z (a later id): z is met only by a later call's part of the running set.
    await enqueue(db, 'r', 'a', 1250);
    await enqueue(db, 'r', 'z', 1);
    await register(db, [{ task: 'a', version: 1 }, { task: 'z', version: 1 }, { task: 'big', version: 1 }], ['q', 'r']);
    expect(await claimMany(db, 'r', 'a', 1250)).toHaveLength(1250);
    expect(await claimMany(db, 'r', 'z', 1)).toHaveLength(1);
    const inv = json<{ versions: Row[]; running_exact: boolean }>(await cli(procs, db, ['versions', '--json']));
    expect(inv.running_exact).toBe(false);
    const by = Object.fromEntries(inv.versions.map((v) => [`${v.queue}/${v.task}`, v]));
    expect(by['q/big']).toMatchObject({ ready: 1000, capped: ['ready'], oldest: { exact: false } });
    expect(by['r/z']).toMatchObject({ running: null, running_seen: 1 });
    const text = (await cli(procs, db, ['versions'])).stdout;
    expect(text).toMatch(/^q\s+big\s+1\s+1,000\+\s.*≥ \d{4}-/m);
    expect(text).toMatch(/^r\s+z\s+1\s+0\s+0\s+0\s+0\s+0\s+1\+\s/m);
    expect(text).toContain('≥: not proven the oldest');
  });

  test('drain refuses new tasks of the version, status says settling, draining, empty, undrain undoes it; all audited', { timeout: 120_000 }, async ({ db, procs }) => {
    const [live] = await enqueue(db, 'q', 'job', 1);
    const drain = await cli(procs, db, ['versions', 'drain', 'q', 'job', '1', '--reason', 'v2 is out', '--on-behalf-of', 'ana']);
    expect(drain.code, drain.stderr).toBe(0);
    expect(drain.stdout).toContain('q job version 1: draining: new tasks of it are refused');
    expect((await cli(procs, db, ['versions', 'drain', 'q', 'job', '1'])).stdout).toContain('already draining');
    const refused = await db.query(`select ripresa_v1.enqueue('q', 'job', '{}'::jsonb, '{}'::jsonb)`).then(() => undefined, (err: { code?: string }) => err.code);
    expect(refused).toBe('RP004');
    const status = json<{ status: { state: string; live: Record<string, boolean | null>; generation: string } }>(await cli(procs, db, ['versions', 'status', 'q', 'job', '1', '--json']));
    expect(status.status).toMatchObject({ state: 'draining', live: expect.objectContaining({ ready: true }) });
    // The live task finishes; --wait returns once the drain is empty.
    const waiting = await startCli(procs, db, ['versions', 'status', 'q', 'job', '1', '--wait', '--interval-ms', '200', '--timeout-ms', '60000']);
    await waiting.waitForLine(/q job version 1: draining/);
    const [lease] = await claim(db, 'q', 'job');
    expect(lease?.task_id).toBe(live);
    await db.query(`select ripresa_v1.complete($1, $2, $3, '{}'::jsonb)`, [lease?.task_id, lease?.epoch, lease?.lease_token]);
    const done = await finished(waiting);
    expect(done.code, done.stdout + done.stderr).toBe(0);
    expect(done.stdout).toMatch(/q job version 1: empty \(generation \d+\)/);
    // The inventory shows the drain; undrain undoes it, and says so when there is none.
    const inv = json<{ versions: Row[] }>(await cli(procs, db, ['versions', '--json']));
    expect(inv.versions.find((v) => v.task === 'job' && v.version === 1)?.drain).toMatchObject({ state: 'draining' });
    const undrain = await cli(procs, db, ['versions', 'undrain', 'q', 'job', '1', '--json']);
    expect(json(undrain)).toMatchObject({ status: 'undrained' });
    expect((await cli(procs, db, ['versions', 'undrain', 'q', 'job', '1'])).code).toBe(7);
    expect((await cli(procs, db, ['versions', 'status', 'q', 'job', '1'])).code).toBe(6);
    const audit = await db.query<{ action: string; on_behalf_of: string | null }>(
      "select action, on_behalf_of from ripresa.audit where action in ('drain_version', 'undrain_version') order by at, id");
    expect(audit).toEqual([{ action: 'drain_version', on_behalf_of: 'ana' }, { action: 'undrain_version', on_behalf_of: expect.anything() }]);
    expect((await cli(procs, db, ['versions', 'drain', 'q', 'job', 'x'])).code).toBe(2);
  });

  test('status --wait names what holds a settling drain and says when the drain\'s generation changes between two calls', { timeout: 120_000 }, async ({ db, procs }) => {
    // A transaction whose snapshot predates the drain: the barrier waits for it.
    const old = await db.session();
    try {
      await old.query('begin isolation level repeatable read');
      await old.query('select 1');
      expect((await cli(procs, db, ['versions', 'drain', 'q', 'job', '1'])).code).toBe(0);
      const waiting = await startCli(procs, db, ['versions', 'status', 'q', 'job', '1', '--wait', '--interval-ms', '200', '--timeout-ms', '90000']);
      await waiting.waitForLine(/q job version 1: settling/);
      await waiting.waitForLine(/waiting for: backend \d+/);
      await db.query(`select ripresa_v1.undrain_version('q', 'job', 1)`);
      await db.query(`select ripresa_v1.drain_version('q', 'job', 1)`);
      await waiting.waitForLine(/the drain was undone and done again: generation \d+ became \d+/);
      await old.query('commit');
      const done = await finished(waiting);
      expect(done.code, done.stdout + done.stderr).toBe(0);
      expect(done.stdout).toMatch(/q job version 1: empty/);
    } finally {
      await old.query('rollback').catch(() => undefined);
      await old.end();
    }
  });

  test('status calls drain_status again at once when it raises 40001 (the drain changed during the call)', async ({ db, procs }) => {
    await db.query(`select ripresa_v1.drain_version('q', 'job', 1)`);
    // The first call of each session raises 40001, as drain_status does when the drain changes under it;
    // an advisory lock the session keeps marks the call made (it writes nothing: drain_status refuses a
    // transaction holding an xid).
    await db.query('alter function ripresa_v1.drain_status(text, text, integer) rename to drain_status_e2e');
    await db.query(`create function ripresa_v1.drain_status(p_queue text, p_task text, p_version int) returns jsonb language plpgsql as $$
      begin
        if not exists (select 1 from pg_locks where locktype = 'advisory' and pid = pg_backend_pid() and objid = 77012) then
          perform pg_advisory_lock(77012);
          raise exception 'the drain changed during drain_status; call it again' using errcode = 'serialization_failure';
        end if;
        return ripresa_v1.drain_status_e2e(p_queue, p_task, p_version);
      end $$`);
    const run = await cli(procs, db, ['versions', 'status', 'q', 'job', '1', '--json']);
    expect(run.code, run.stderr).toBe(0);
    expect(json<{ status: { state: string } }>(run).status.state).toBe('empty');
  });

  test('tasks show renders a nondeterminism quarantine and the run\'s patches; tasks resume warns about a drained version', async ({ db, procs }) => {
    const [id, ret] = await enqueue(db, 'q', 'checkout', 2);
    const leases = await claimMany(db, 'q', 'checkout', 2);
    const lease = (t: string | undefined) => leases.find((l) => l.task_id === t);
    await db.query(`insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at) values ($1, -1, 'patch', 'cents', '{"seq": 1}', 1, now()), ($1, -2, 'patch', 'drop-audit', '{"seq": 2}', 1, now())`, [id]);
    const reason = { type: 'nondeterminism', message: "replay diverged at seq 4: the code ran step 'charge-cents', the history has step 'charge' there", seq: 4, replayed: { kind: 'step', name: 'charge-cents' }, recorded: { kind: 'step', name: 'charge' } };
    const early = { type: 'nondeterminism', message: "replay diverged at seq 7: the handler returned, the history has step 'notify' there", seq: 7, replayed: { kind: 'return' }, recorded: { kind: 'step', name: 'notify' } };
    for (const [t, r] of [[id, reason], [ret, early]] as const) {
      const l = lease(t);
      await db.query('select ripresa_v1.quarantine($1, $2, $3, $4::jsonb)', [l?.task_id, l?.epoch, l?.lease_token, JSON.stringify(r)]);
    }
    const shown = await cli(procs, db, ['tasks', 'show', id as string]);
    expect(shown.code, shown.stderr).toBe(0);
    expect(shown.stdout).toMatch(/^state:\s+quarantined: nondeterminism$/m);
    expect(shown.stdout).toMatch(/^diverged:\s+at seq 4 the code ran step 'charge-cents'; the history has step 'charge'$/m);
    expect(shown.stdout).toMatch(/^\s+The deployed code doesn't replay this task's history\. Deploy code that does$/m);
    expect(shown.stdout).toContain(`\`ripresa tasks resume ${id}\`, or cancel it with \`ripresa tasks cancel ${id}\`.`);
    expect(shown.stdout).toMatch(/^patches:\s+cents, drop-audit \(taken by this run/m);
    expect(json<{ task: { patches: unknown; error: unknown } }>(await cli(procs, db, ['tasks', 'show', id as string, '--json'])).task).toMatchObject({ patches: { names: ['cents', 'drop-audit'], count: 2 }, error: reason });
    expect((await cli(procs, db, ['tasks', 'show', ret as string])).stdout).toMatch(/^diverged:\s+at seq 7 the handler returned; the history has step 'notify'$/m);
    // From task_detail (versioning.md 2.3), so an administrator-only login, which can't read
    // replay_outline (a worker's and observer's call), sees them too.
    await withLoginRoles(db, { admin: ['administrator'] }, async (urls) => {
      const asAdmin = await cli(procs, null, ['tasks', 'show', id as string], { url: urls.admin as string });
      expect(asAdmin.code, asAdmin.stderr).toBe(0);
      expect(asAdmin.stdout).toMatch(/^patches:\s+cents, drop-audit \(taken by this run/m);
      const detail = json<{ task: { patches: unknown } }>(await cli(procs, null, ['tasks', 'show', id as string, '--json'], { url: urls.admin as string }));
      expect(detail.task.patches).toEqual({ names: ['cents', 'drop-audit'], count: 2 });
    });
    expect(json<{ task: { patches: unknown } }>(await cli(procs, db, ['tasks', 'show', ret as string, '--json'])).task.patches).toEqual({ names: [], count: 0 });

    // Resuming a task of a drained version: done, with a warning.
    await db.query(`select ripresa_v1.drain_version('q', 'checkout', 1)`);
    const resumed = await cli(procs, db, ['tasks', 'resume', id as string]);
    expect(resumed.code, resumed.stderr).toBe(0);
    expect(resumed.stdout).toContain('resumed');
    expect(resumed.stderr).toMatch(/warning: task \S+ is of version 1 of checkout in queue q, which is (settling|draining)/);
    expect((await cli(procs, db, ['tasks', 'resume', ret as string])).stderr).toMatch(/which is (settling|draining)/);
  });

  test('tasks show reads a finished task\'s patches from the history layout (E17): moved into its bucket at finish, as text and JSON', async ({ db, procs }) => {
    const [id] = await enqueue(db, 'q', 'checkout', 1);
    const [lease] = await claimMany(db, 'q', 'checkout', 1);
    await db.query(`insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at) values ($1, -1, 'patch', 'cents', '{"seq": 1}', 1, now()), ($1, -2, 'patch', 'drop-audit', '{"seq": 2}', 1, now()), ($1, 0, 'step', 'charge', '{"outcome": "value", "value": 1}', 1, now())`, [id]);
    await db.query(`select ripresa_v1.complete($1, $2, $3, '{}'::jsonb)`, [lease?.task_id, lease?.epoch, lease?.lease_token]);
    // Moved at finish: the task and its checkpoints are in its bucket, none left in the live tables.
    const [where] = await db.query<{ live: number; moved: number; left: number }>(
      `select (select count(*) from ripresa.tasks where id = $1)::int as live, (select count(*) from ripresa.finished where id = $1 and not history_pending)::int as moved,
              (select count(*) from ripresa.checkpoints where task_id = $1)::int as left`, [id]);
    expect(where).toEqual({ live: 0, moved: 1, left: 0 });
    const shown = await cli(procs, db, ['tasks', 'show', id as string]);
    expect(shown.code, shown.stderr).toBe(0);
    expect(shown.stdout).toMatch(/^patches:\s+cents, drop-audit \(taken by this run/m);
    expect(json<{ task: { state: string; patches: unknown; checkpoints: unknown } }>(await cli(procs, db, ['tasks', 'show', id as string, '--json'])).task).toMatchObject({
      state: 'succeeded', patches: { names: ['cents', 'drop-audit'], count: 2 }, checkpoints: { count: 3, capped: false },
    });
  });
});
