// The soak's continuous checks (E15, Done-when line 2; checks.ts): each one holds on a clean
// database and catches a violation planted for it, naming the evidence.

import { expect, test, type TestDb } from '../../fixtures/index.ts';
import type { InvariantChecks } from '../../fixtures/invariants.ts';
import type { Ledger } from '../../fixtures/fx.ts';
import type { Network } from '../../fixtures/network.ts';
import type { PythonScripts } from '../../fixtures/python.ts';
import type { TypeScriptScripts } from '../../fixtures/typescript.ts';
import { Checks, DEFAULT_CHECKS, GROWS_BY_DESIGN, judgeGrowth, type SizeSample } from './checks.ts';
import { DEFAULT_RATES, FaultScheduler } from './faults.ts';
import { Fleet } from './fleet.ts';
import { Journal } from './journal.ts';
import { setUp } from './workload.ts';

interface Deps {
  db: TestDb;
  invariants: InvariantChecks;
  network: Network;
  python: PythonScripts;
  typescript: TypeScriptScripts;
}

/** A Checks of its own, with a journal of its own; no process is started. */
function checks(deps: Deps): { checks: Checks; journal: Journal; fleet: Fleet } {
  const journal = new Journal();
  const fleet = new Fleet({ ...deps, journal, seed: 1 }, { python: 0, typescript: 0, leaseMs: 10_000, concurrency: 1, restartMaxMs: 1_000 });
  return { checks: new Checks({ ...deps, fleet, journal }, { ...DEFAULT_CHECKS, queues: ['soak_py', 'soak_ts'] }), journal, fleet };
}

async function done(fx: Ledger, effect: string, epoch: number, by?: number): Promise<void> {
  await fx.record(effect, { phase: 'done', attempt: epoch });
  if (by !== undefined) await fx.record(effect, { phase: 'ack', attempt: by, detail: { by } });
}

test('the ledger check: once per committed step, incrementally; a rerun after the commit, a second run by the committing epoch, a missing effect or disagreeing acks fail it', async ({ db, fx, invariants, network, python, typescript }) => {
  const deps = { invariants, network, python, typescript };
  await setUp(db, 60_000);
  const { checks: c, journal } = checks({ db, ...deps });
  // Fine: tried at epoch 1 (no commit), committed at epoch 2, replayed at 3 (another ack, the same by).
  await done(fx, 'ok', 1);
  await done(fx, 'ok', 2, 2);
  await fx.record('ok', { phase: 'ack', attempt: 3, detail: { by: 2 } });
  await done(fx, 'in-flight', 1); // no ack yet: not judged
  expect(await c.ledger()).toBe(true);
  expect(journal.violations).toEqual([]);

  await done(fx, 'rerun', 1, 1);
  await done(fx, 'rerun', 2); // run again after epoch 1 committed it
  await done(fx, 'twice', 1);
  await done(fx, 'twice', 1, 1); // two effects by the committing epoch
  await fx.record('missing', { phase: 'ack', attempt: 1, detail: { by: 1 } });
  await done(fx, 'split', 1, 1);
  await fx.record('split', { phase: 'ack', attempt: 2, detail: { by: 2 } });
  await fx.record('ok', { phase: 'ack', attempt: 4, detail: { by: 2 } }); // touched again, still fine
  expect(await c.ledger()).toBe(false);
  expect(journal.violations).toHaveLength(1);
  const [v] = journal.violations;
  expect(v?.check).toBe('ledger');
  expect(v?.message).toBe('4 effect(s) not once per committed step');
  expect((v?.evidence as { effect: string }[]).map((r) => r.effect).sort()).toEqual(['missing', 'rerun', 'split', 'twice']);

  // Incremental: a later rerun of an effect judged fine before is caught when it lands.
  const second = checks({ db, ...deps });
  expect(await second.checks.ledger()).toBe(false); // the planted ones, from the start
  await done(fx, 'late', 1, 1);
  const third = checks({ db, ...deps });
  await db.query("delete from e2e.fx where effect in ('rerun', 'twice', 'missing', 'split')");
  expect(await third.checks.ledger()).toBe(true);
  await done(fx, 'late', 2);
  expect(await third.checks.ledger()).toBe(false);
  expect((third.journal.violations[0]?.evidence as { effect: string }[]).map((r) => r.effect)).toEqual(['late']);

  // A transactional write twice (on a clean ledger: a fresh check judges it from the start).
  await db.query('delete from e2e.fx');
  const tx = checks({ db, ...deps });
  await db.query("insert into soak.tx (key, task_id, epoch) values ('k1', gen_random_uuid(), 1), ('k2', gen_random_uuid(), 1)");
  expect(await tx.checks.ledger()).toBe(true);
  await db.query("insert into soak.tx (key, task_id, epoch) values ('k1', gen_random_uuid(), 2)");
  expect(await tx.checks.ledger()).toBe(false);
  expect(tx.journal.violations[0]?.message).toBe('1 transactional write(s) committed more than once');
  expect(tx.journal.violations[0]?.evidence).toEqual([{ key: 'k1', epochs: ['1', '2'] }]);
});

test('the metrics check: recount_metrics finding a gauge off is a violation', async ({ db, invariants, network, python, typescript }) => {
  const deps = { invariants, network, python, typescript };
  await setUp(db, 60_000);
  await db.query(`select ripresa_v1.enqueue('soak_py', 'flow', '{"ops": []}'::jsonb)`);
  const { checks: c, journal } = checks({ db, ...deps });
  expect(await c.metrics()).toBe(true);
  // A transition that bypassed the counts: three ready tasks too many.
  await db.query("insert into ripresa.metric_deltas (queue, task, version, kind, from_state, to_state, op, n) values ('soak_ts', 'flow', 1, 'r', '-', 'ready', 'R', 3)");
  expect(await c.metrics()).toBe(false);
  expect(journal.violations[0]?.message).toBe("recount_metrics corrected queue soak_ts's gauges");
  expect(journal.violations[0]?.evidence).toEqual([{ task: 'flow', version: 1, state: 'ready', was: '3', now: '0' }]);
});

test('the bounds check: a lease over long ago, a scheduled task long past its time, a maintenance error, too many connections', async ({ db, invariants, network, python, typescript }) => {
  const deps = { invariants, network, python, typescript };
  await setUp(db, 60_000);
  const fresh = (): ReturnType<typeof checks> => checks({ db, ...deps });
  expect(await fresh().checks.bounds()).toBe(true);

  const [running] = await db.query<{ task_id: string }>(`select task_id from ripresa_v1.enqueue('soak_py', 'job', '{}'::jsonb)`);
  await db.query(`select * from ripresa_v1.claim('00000000-0000-4000-8000-0000000000c1', 'soak_py', '[{"task": "job", "version": 1}]'::jsonb, 1, 10000)`);
  await db.query("update ripresa.leases set expires_at = clock_timestamp() - interval '2 minutes' where task_id = $1", [running?.task_id]);
  const lease = fresh();
  expect(await lease.checks.bounds()).toBe(false);
  expect(lease.journal.violations[0]?.message).toBe('1 task(s) more than 60000 ms past their lease or run_at');
  expect(lease.journal.violations[0]?.evidence).toMatchObject([{ id: running?.task_id, state: 'running' }]);
  await db.query('update ripresa.leases set expires_at = clock_timestamp() + interval \'1 hour\' where task_id = $1', [running?.task_id]);

  const [later] = await db.query<{ task_id: string }>(`select task_id from ripresa_v1.enqueue('soak_py', 'job', '{}'::jsonb, '{"delay_ms": 3600000}')`);
  await db.query("update ripresa.tasks set run_at = clock_timestamp() - interval '2 minutes' where id = $1", [later?.task_id]);
  const promoted = fresh();
  expect(await promoted.checks.bounds()).toBe(false);
  expect(promoted.journal.violations[0]?.evidence).toMatchObject([{ id: later?.task_id, state: 'scheduled' }]);
  await db.query("update ripresa.tasks set run_at = clock_timestamp() + interval '1 hour' where id = $1", [later?.task_id]);
  expect(await fresh().checks.bounds()).toBe(true);

  await db.query("insert into ripresa.maintenance_errors (id, at, job, message) values (gen_random_uuid(), now(), 'soak-test', 'planted')");
  const errors = fresh();
  expect(await errors.checks.bounds()).toBe(false);
  expect(errors.journal.violations[0]?.message).toBe('1 maintenance error(s)');
  await db.query("delete from ripresa.maintenance_errors where job = 'soak-test'");

  const journal = new Journal();
  const fleet = new Fleet({ db, ...deps, journal, seed: 1 }, { python: 0, typescript: 0, leaseMs: 10_000, concurrency: 1, restartMaxMs: 1_000 });
  const crowded = new Checks({ db, ...deps, fleet, journal }, { ...DEFAULT_CHECKS, queues: [], maxConnections: 0 });
  expect(await crowded.bounds()).toBe(false);
  expect(journal.violations[0]?.message).toMatch(/^\d+ connections to the database, more than 0$/);
});

test('the catalog check: an invariant violated on the snapshot is a violation naming its rows', async ({ db, invariants, network, python, typescript }) => {
  const deps = { network, python, typescript };
  await setUp(db, 60_000);
  const { checks: c, journal } = checks({ db, invariants, ...deps });
  const [task] = await db.query<{ task_id: string }>(`select task_id from ripresa_v1.enqueue('soak_py', 'flow', '{"ops": []}'::jsonb)`);
  expect(await c.catalog()).toBe(true);
  invariants.optOut('the test plants an I9 violation: an unfinished task with an expiry', ['I9']);
  await db.query("update ripresa.tasks set expire_at = clock_timestamp() where id = $1", [task?.task_id]);
  expect(await c.catalog()).toBe(false);
  expect(journal.violations[0]?.message).toBe('I9 violated');
  expect(String(journal.violations[0]?.evidence)).toContain(task?.task_id);
  // The faults' clock jumps leave I2 and I4 out; any other id can be left out the same way.
  const skipping = checks({ db, invariants, ...deps });
  const quiet = new Checks({ db, invariants, ...deps, fleet: skipping.fleet, journal: skipping.journal }, { ...DEFAULT_CHECKS, queues: [], skipInvariants: { ids: ['I9'], why: 'test' } });
  expect(await quiet.catalog()).toBe(true);
});

test('the logs check: an error the plan or a fault on that process explains is counted, any other is a violation', async ({ db, invariants, network, python, typescript }) => {
  const deps = { invariants, network, python, typescript };
  const { checks: c, journal, fleet } = checks({ db, ...deps });
  const at = Date.now();
  fleet.onError({ process: 'py-worker', at, sdk: 'py', text: '{"level": "ERROR", "message": "task x failed for good on attempt 1: ... NonRetryable: the program fails here"}' });
  expect(journal.violations).toEqual([]);
  expect(journal.get('log:expected-error')).toBe(1);
  expect([...c.expected.keys()]).toHaveLength(1);
  fleet.onError({ process: 'ts-worker#2', at, sdk: 'ts', text: '2026-11-11T12:00:00.000Z ERROR ripresa.worker: something else' });
  expect(journal.violations).toMatchObject([{ check: 'logs', message: 'ts-worker#2 logged an error no fault explains' }]);

  // A lease the watchdog gave up is expected only after a fault that holds renewals up struck that worker.
  const lost = '2026-11-11T12:00:00.000Z ERROR ripresa.worker: task t: lease not renewed for 6.67 s (2/3 of the lease); aborting its handler {}';
  const asked: unknown[] = [];
  const journal2 = new Journal();
  const fleet2 = new Fleet({ db, ...deps, journal: journal2, seed: 1 }, { python: 0, typescript: 0, leaseMs: 10_000, concurrency: 1, restartMaxMs: 1_000 });
  const struck = (process: string, when: number, kinds: readonly string[], lookbackMs: number): boolean => {
    asked.push({ process, when, kinds: [...kinds], lookbackMs });
    return process === 'ts-worker#3';
  };
  new Checks({ db, ...deps, fleet: fleet2, journal: journal2, struck }, { ...DEFAULT_CHECKS, queues: [] });
  fleet2.onError({ process: 'ts-worker#3', at, sdk: 'ts', text: lost });
  expect(journal2.violations).toEqual([]);
  expect(asked).toEqual([{ process: 'ts-worker#3', when: at, kinds: ['stop', 'blackhole', 'reset', 'locks'], lookbackMs: 20_000 }]);
  fleet2.onError({ process: 'ts-worker#4', at, sdk: 'ts', text: lost });
  expect(journal2.violations).toMatchObject([{ check: 'logs', message: 'ts-worker#4 logged an error no fault explains' }]);

  // Every record a fault that holds a worker up explains, as the SDKs write them.
  const explained = [
    "2026-11-11T14:23:22.873Z ERROR ripresa.worker: task t (epoch 1): lease not renewed for 9.50 s and its handler still runs after the abort; exiting the process with status 70 (stuckHandler: 'exit') before another worker can take over",
    "2026-11-11T14:54:57.638Z ERROR ripresa.worker: the process didn't exit with status 70 within 0 ms; killing it with SIGKILL, -7336 ms before its deadline",
    '2026-11-11T14:54:57.638Z ERROR ripresa.worker: task t: could not report its outcome: Connection terminated unexpectedly; the lease will expire',
    '2026-11-11T14:54:57.638Z ERROR ripresa.worker: task t failed (Error: x) and reporting it failed too: timeout; its lease will expire',
    '2026-11-11T14:54:57.638Z ERROR ripresa.worker: task t: Connection terminated unexpectedly; its lease will expire',
    '{"level": "CRITICAL", "message": "user code of task t still runs at its local lease deadline; ending the process (exit status 70) so that it can\'t act"}',
  ];
  for (const text of explained) fleet2.onError({ process: 'ts-worker#3', at, sdk: 'ts', text });
  expect(journal2.violations).toHaveLength(1);
});

test('the fault scheduler says which faults struck a process when', async ({ db, invariants, network, python, typescript }) => {
  const journal = new Journal();
  void invariants;
  const fleet = new Fleet({ db, network, python, typescript, journal, seed: 1 }, { python: 0, typescript: 0, leaseMs: 10_000, concurrency: 1, restartMaxMs: 1_000 });
  const faults = new FaultScheduler({ db, fleet, journal, seed: 3 }, { rates: { ...DEFAULT_RATES, locks: 600, kill: 0, stop: 0, blackhole: 0, reset: 0, 'tick-race': 0, 'producer-kill': 0 }, killPointShare: 0, killPointMaxAt: 1, leaseMs: 10_000 });
  const before = Date.now();
  faults.start();
  while (journal.get('fault:locks') === 0) await new Promise((resolve) => setTimeout(resolve, 50));
  await faults.stop();
  // Held rows strike every worker: their renewals may need them.
  expect(faults.struck('any-worker', Date.now(), ['locks'], 1_000)).toBe(true);
  expect(faults.struck('any-worker', Date.now(), ['stop'], 1_000)).toBe(false);
  expect(faults.struck('any-worker', before - 60_000, ['locks'], 1_000)).toBe(false);
});

test('the sizes check samples the engine\'s tables; growth in the steady phase is judged, tables that grow by design aside', async ({ db, invariants, network, python, typescript }) => {
  const deps = { invariants, network, python, typescript };
  await setUp(db, 60_000);
  const { checks: c } = checks({ db, ...deps });
  // A finished task (E17's history layout) is in a bucket partition of ripresa.finished: the sample
  // counts the partition toward ripresa.finished and names no partition, and reads the layout's status.
  await db.query(`select task_id from ripresa_v1.enqueue('soak_py', 'job', '{}'::jsonb)`);
  const [lease] = await db.query<{ task_id: string; epoch: string; lease_token: string }>(
    `select task_id, epoch, lease_token from ripresa_v1.claim('00000000-0000-4000-8000-0000000000c2', 'soak_py', '[{"task": "job", "version": 1}]'::jsonb, 1, 10000)`,
  );
  await db.query('select ripresa_v1.complete($1, $2, $3, $4)', [lease?.task_id, lease?.epoch, lease?.lease_token, 'null']);
  expect((await db.query<{ n: number }>('select count(*)::int as n from ripresa.finished'))[0]?.n).toBe(1);
  expect(await c.sizes()).toBe(true);
  const [sample] = c.samples;
  expect(sample?.bytes.tasks).toBeGreaterThan(0);
  expect(sample?.connections).toBeGreaterThan(0);
  expect(sample?.bytes.finished).toBeGreaterThan(0);
  expect(Object.keys(sample?.bytes ?? {}).filter((rel) => /_\d+$/.test(rel))).toEqual([]);
  expect(sample?.history).toMatchObject({ overflowRows: 0, pendingMoves: 0 });
  expect(sample?.history?.attached).toBeGreaterThan(0);
  expect(sample?.history?.cap).toBeGreaterThan(0);

  const series = (f: (i: number) => number, rel = 'tasks'): SizeSample[] =>
    Array.from({ length: 12 }, (_, i) => ({
      at: i * 60_000,
      bytes: { [rel]: f(i), checkpoints: 1_000_000 },
      dead: { [rel]: 0 },
      live: {},
      connections: 10,
      deferrals: 0,
      maintenanceErrors: 0,
      ledgerBytes: 0,
    }));
  const steady = { from: 0, to: 11 * 60_000 };
  const mb = 1024 * 1024;
  expect(judgeGrowth(series(() => 30 * mb), steady)).toEqual([]);
  expect(judgeGrowth(series((i) => (20 + (i % 3)) * mb), steady)).toEqual([]);
  // Linear growth: the second quarter's largest (samples 3 to 5) against the last quarter's smallest (9 to 11).
  expect(judgeGrowth(series((i) => (10 + 10 * i) * mb), steady)).toEqual([{ relation: 'tasks', metric: 'bytes', first: 60 * mb, second: 100 * mb }]);
  expect(judgeGrowth(series((i) => (10 + 10 * i) * mb).slice(0, 7), steady)).toEqual([]); // too few samples to judge
  expect(judgeGrowth(series((i) => (10 + 10 * i) * mb, 'audit'), steady)).toEqual([]);
  expect(Object.keys(GROWS_BY_DESIGN)).toContain('audit');
});
