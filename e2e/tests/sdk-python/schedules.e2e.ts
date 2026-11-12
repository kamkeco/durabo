// Schedules declared in code (core contract, "Schedules (E10)"; E10's scope: "schedules declared in
// code, which SDKs reconcile at startup"; Python round 13, Part 3 item 2). An application names
// itself (App(owner=...)) and declares schedules beside its tasks; app.reconcile_schedules(), and
// every worker before its first claim, makes the owner's schedules the declared ones through the
// engine's reconcile_schedules: created, updated, deleted when the code no longer declares them; an
// operator's pause stays; concurrent starts queue on the owner's row and end as one serial order.
// e2e/workers/python/schedules.py declares the variants. Before round 13 the SDK had no way to
// declare a schedule.

import type { TestDb } from '../../fixtures/index.ts';
import { expect, test } from '../../fixtures/index.ts';

interface ScheduleRow {
  readonly name: string;
  readonly owner: string | null;
  readonly state: string;
  readonly spec: Record<string, unknown>;
}

const OWNER = 'billing';

function parse(stdout: string): Record<string, unknown> {
  return JSON.parse(stdout.trim().split('\n').at(-1) ?? '{}') as Record<string, unknown>;
}

async function declared(python: { run: (s: string, a: string[], o: { timeoutMs: number }) => Promise<{ code: number | null; stdout: string; process: { output: () => string } }> }, ...args: string[]): Promise<Record<string, string>> {
  const run = await python.run('schedules.py', ['declare', OWNER, ...args], { timeoutMs: 60_000 });
  expect(run.code, run.process.output()).toBe(0);
  return parse(run.stdout).statuses as Record<string, string>;
}

function schedules(db: TestDb, owner: string | null = OWNER): Promise<ScheduleRow[]> {
  return db.query<ScheduleRow>('select name, owner, state, spec from ripresa_v1.schedules($1) order by name', [owner]);
}

const byName = (rows: ScheduleRow[], name: string): ScheduleRow | undefined => rows.find((r) => r.name === name);

test.describe('python sdk: schedules declared in code (E10)', () => {
  test('a new schedule appears, a changed one is updated, one the code no longer declares is deleted; another owner\'s are left alone', { timeout: 120_000 }, async ({ db, python }) => {
    await db.query(`select * from ripresa_v1.put_schedule('theirs', '{"cron": "0 0 * * *", "queue": "sch", "task": "sch_report", "owner": "other"}'::jsonb)`);
    expect(await declared(python, 'v1')).toEqual({ sch_a: 'created', sch_b: 'created', sch_c: 'created' });
    let rows = await schedules(db);
    expect(rows.map((r) => r.name)).toEqual(['sch_a', 'sch_b', 'sch_c']);
    expect(byName(rows, 'sch_a')).toMatchObject({ owner: OWNER, state: 'active', spec: { cron: '*/5 * * * *', time_zone: 'Europe/Paris', queue: 'sch', task: 'sch_report', payload: { n: 1 } } });
    expect(byName(rows, 'sch_b')?.spec).toMatchObject({ every_ms: 3_600_000, missed: 'catch_up', catch_up_max: 3 });
    expect(byName(rows, 'sch_c')?.spec).toMatchObject({ cron: '0 3 * * *', grace_ms: 300_000 });

    // The sync facade's reconcile, with v2: sch_a's payload and overlap change, sch_c goes, sch_d comes.
    expect(await declared(python, 'v2', 'sync')).toEqual({ sch_a: 'updated', sch_b: 'unchanged', sch_c: 'deleted', sch_d: 'created' });
    rows = await schedules(db);
    expect(rows.map((r) => r.name)).toEqual(['sch_a', 'sch_b', 'sch_d']);
    expect(byName(rows, 'sch_a')?.spec).toMatchObject({ payload: { n: 2 }, overlap: 'skip' });
    expect(byName(rows, 'sch_d')?.spec).toMatchObject({ every_ms: 1_800_000, options: { priority: 5, max_attempts: 2, handler_version: 1 } });
    expect(await declared(python, 'v2')).toEqual({ sch_a: 'unchanged', sch_b: 'unchanged', sch_d: 'unchanged' });
    expect((await schedules(db, 'other')).map((r) => r.name)).toEqual(['theirs']);
  });

  test("an operator's pause stays through reconciles, a definition change included; a paused schedule the code drops is deleted", { timeout: 120_000 }, async ({ db, python }) => {
    expect(await declared(python, 'v1')).toEqual({ sch_a: 'created', sch_b: 'created', sch_c: 'created' });
    for (const name of ['sch_a', 'sch_c']) {
      expect((await db.query<{ s: string }>('select ripresa_v1.pause_schedule($1) as s', [name]))[0]?.s).toBe('paused');
    }
    expect(await declared(python, 'v2')).toEqual({ sch_a: 'updated', sch_b: 'unchanged', sch_c: 'deleted', sch_d: 'created' });
    let rows = await schedules(db);
    expect(rows.map((r) => `${r.name} ${r.state}`)).toEqual(['sch_a paused', 'sch_b active', 'sch_d active']);
    expect(byName(rows, 'sch_a')?.spec).toMatchObject({ payload: { n: 2 } });
    expect(await declared(python, 'v2')).toEqual({ sch_a: 'unchanged', sch_b: 'unchanged', sch_d: 'unchanged' });
    rows = await schedules(db);
    expect(byName(rows, 'sch_a')?.state).toBe('paused');
  });

  test('two workers starting at once reconcile as one: each schedule created once, the other start finds it unchanged, no conflict', { timeout: 120_000 }, async ({ db, python }) => {
    const [a, b] = await Promise.all([
      python.run('schedules.py', ['worker', OWNER, 'v1'], { name: 'worker-a', timeoutMs: 90_000 }),
      python.run('schedules.py', ['worker', OWNER, 'v1'], { name: 'worker-b', timeoutMs: 90_000 }),
    ]);
    for (const run of [a, b]) {
      expect(run.code, run.process.output()).toBe(0);
      expect(parse(run.stdout)).toEqual({ fired: 0 });
      expect(run.process.output()).not.toMatch(/another application's|Traceback/);
    }
    const logs = a.process.output() + b.process.output();
    for (const name of ['sch_a', 'sch_b', 'sch_c']) {
      expect(logs.match(new RegExp(`schedule '${name}' created`, 'g')) ?? []).toHaveLength(1);
    }
    expect(logs.match(/schedules of 'billing' reconciled: 3 declared, 3 changed/g) ?? []).toHaveLength(1);
    expect(logs.match(/schedules of 'billing' reconciled: 3 declared, 0 changed/g) ?? []).toHaveLength(1);
    expect((await schedules(db)).map((r) => r.name)).toEqual(['sch_a', 'sch_b', 'sch_c']);
    // Racing the facades too: one creates, the other finds the same set.
    await db.query('select * from ripresa_v1.reconcile_schedules($1, $2::jsonb)', [OWNER, '[]']);
    const [x, y] = await Promise.all([declared(python, 'v2'), declared(python, 'v2', 'sync')]);
    for (const name of ['sch_a', 'sch_b', 'sch_d']) expect([x[name], y[name]].sort()).toEqual(['created', 'unchanged']);
  });

  // Astra's follow-up to Python round 13: the engine's reconcile always locks and writes the owner's
  // row in ripresa.schedule_owners before it reads the set (830_schedule_api.sql), which serializes
  // concurrent reconciles and refuses a stale REPEATABLE READ snapshot, and was decided to stay. So
  // "nothing changed" means no schedule, task or audit row: every row of every table of the schema,
  // with its ctid and xmin, is the same after such a reconcile but that one.
  test("a reconcile with nothing changed, through either facade, changes no schedule, task or audit row: it writes only the owner's row in ripresa.schedule_owners, which serializes reconciles", { timeout: 120_000 }, async ({ db, python }) => {
    const everyRow = async (): Promise<Map<string, string[]>> => {
      const tables = await db.query<{ t: string }>("select format('%I.%I', schemaname, tablename) as t from pg_tables where schemaname = 'ripresa' order by 1");
      expect(tables.length).toBeGreaterThan(10);
      const out = new Map<string, string[]>();
      for (const { t } of tables) out.set(t, (await db.query<{ r: string }>(`select x.ctid::text || ' ' || x.xmin::text || ' ' || x::text as r from ${t} as x order by 1`)).map((r) => r.r));
      return out;
    };
    const owner = async (): Promise<number> => Number((await db.one<{ changes: string }>('select changes from ripresa.schedule_owners where owner = $1', [OWNER])).changes);
    expect(await declared(python, 'v2')).toEqual({ sch_a: 'created', sch_b: 'created', sch_d: 'created' });
    const tasks = await db.query('select id from ripresa_test.tasks order by id');
    for (const facade of [[], ['sync']]) {
      const [before, changes] = [await everyRow(), await owner()];
      expect(await declared(python, 'v2', ...facade)).toEqual({ sch_a: 'unchanged', sch_b: 'unchanged', sch_d: 'unchanged' });
      const after = await everyRow();
      expect([...after.keys()].filter((t) => JSON.stringify(after.get(t)) !== JSON.stringify(before.get(t))), facade.join()).toEqual(['ripresa.schedule_owners']);
      expect(await owner()).toBe(changes + 1);
    }
    expect(await db.query('select id from ripresa_test.tasks order by id')).toEqual(tasks);
  });

  test('a worker reconciles before its first claim, and the occurrences tick creates run as its tasks', { timeout: 120_000 }, async ({ db, python }) => {
    const run = await python.run('schedules.py', ['worker', OWNER, 'fires'], { timeoutMs: 90_000 });
    expect(run.code, run.process.output()).toBe(0);
    expect(Number(parse(run.stdout).fired)).toBeGreaterThanOrEqual(1);
    const log = run.process.output();
    expect(log.indexOf("schedule 'sch_fast' created")).toBeGreaterThan(-1);
    expect(log.indexOf("schedule 'sch_fast' created")).toBeLessThan(log.search(/worker \S+ started/));
    const fired = await db.query<{ n: string }>("select count(*) as n from ripresa_test.tasks where queue = 'sch' and headers ->> 'ripresa-schedule' = 'sch_fast'");
    expect(Number(fired[0]?.n)).toBeGreaterThanOrEqual(1);
  });

  test("declarations are refused locally naming the field; the engine's refusal of one stops the reconcile, naming its place", { timeout: 60_000 }, async ({ db, python }) => {
    const run = await python.run('schedules.py', ['invalid', 'audit'], { timeoutMs: 60_000 });
    expect(run.code, run.process.output()).toBe(0);
    expect(parse(run.stdout).refused).toEqual({
      no_owner: "RipresaError: declaring schedules needs the application's name: App(owner=...)",
      both: 'ValueProfileError:schedule',
      neither: 'ValueProfileError:schedule',
      bad_name: 'ValueProfileError:schedule name',
      missed: 'ValueProfileError:missed',
      catch_up_max: 'ValueProfileError:catch_up_max',
      every_negative: 'ValueProfileError:every',
      priority: 'ValueProfileError:priority',
      payload: 'ValueProfileError:payload',
      foreign_task: "RipresaError: schedule 'x8': its task must be one of this app's (@app.task)",
      twice: "RipresaError: schedule 'x9' is already declared",
      engine_cron: 'ValueProfileError:schedules[1].cron',
    });
    expect(await schedules(db, 'audit')).toEqual([]); // all or nothing
  });
});
