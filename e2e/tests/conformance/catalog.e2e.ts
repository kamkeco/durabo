// The specification's invariant catalog (docs/spec/invariant-catalog.ts) checked against every
// test's database at teardown, through the `invariants` fixture: a violation fails the test, naming
// the invariant, its query and the rows, unless the test opted out of that invariant, saying why.
//
// A fixture's teardown can't be watched from inside its own test, so the probes below run in a
// nested e2e run (RIPRESA_E2E_CATALOG_PROBE=1, the only run that defines them), and the test that
// starts it reads the nested run's report.

import { mkdirSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';

import { expect, test, type TestDb } from '../../fixtures/index.ts';
import { INVARIANTS } from '../../support/invariant-catalog.ts';
import {
  checkInvariants,
  HARD_END_MARGIN_MS,
  type Invariant,
  InvariantChecks,
  InvariantViolation,
  TEARDOWN_BUDGET_MS,
  TEARDOWN_LOCK_TIMEOUT_MS,
  teardownCheckOptions,
} from '../../support/invariants.ts';
import { E2E_DIR } from '../../support/paths.ts';
import { rejection, waitUntil, within } from '../../support/wait.ts';

const PROBE_ENV = 'RIPRESA_E2E_CATALOG_PROBE';
/** The e2e CLI, run on this Node (scripts/e2e.sh picked a version the framework supports). */
const E2E_CLI = join(E2E_DIR, 'node_modules', 'e2e', 'dist', 'cli', 'bin.js');

/** A ready task whose failures no failed attempt accounts for: the second check of I5 returns it. */
async function overcount(db: TestDb): Promise<string> {
  const { task_id: id } = await db.one<{ task_id: string }>("select task_id from ripresa_v1.enqueue('catalog-probe', 'probe', '{}', '{}')");
  await db.query('update ripresa.tasks set failures = 2 where id = $1', [id]);
  return id;
}

if (process.env[PROBE_ENV] === '1') {
  test('probe: a test that leaves a violation', async ({ db }) => {
    await overcount(db);
  });

  test('probe: a test opted out of the invariant it violates', async ({ db, invariants }) => {
    invariants.optOut('the probe leaves an I5 violation on purpose', ['I5']);
    await overcount(db);
  });

  test('probe: a test opted out of the whole catalog', async ({ db, invariants }) => {
    invariants.optOut('the probe leaves I5 and I8 violations on purpose');
    const id = await overcount(db);
    await db.query(`update ripresa.tasks set headers = '[]' where id = $1`, [id]);
  });
} else {
  interface NestedResult {
    readonly titlePath: readonly string[];
    readonly status: string;
    readonly attempts: readonly { readonly error?: { readonly message: string } }[];
  }

  test("every test's database is checked against the catalog at teardown: a violation fails the test, naming the invariant, its query and rows", async ({
    procs,
  }) => {
    // Its own output directory (the framework wants it inside the project), so the nested run leaves
    // this run's report alone.
    mkdirSync(join(E2E_DIR, '.e2e'), { recursive: true });
    const output = mkdtempSync(join(E2E_DIR, '.e2e', 'catalog-run-'));
    try {
      const run = await procs.spawn(
        'catalog-run',
        [process.execPath, E2E_CLI, 'run', 'tests/conformance/catalog.e2e.ts', '--grep', '^probe: ', '--output', output, '--reporter', 'list', '--workers', '1'],
        { cwd: E2E_DIR, env: { [PROBE_ENV]: '1', E2E_TELEMETRY_DISABLED: '1' } },
      );
      const exit = await run.waitForExit({ timeoutMs: 120_000 });
      expect(exit, run.output()).toEqual({ code: 1, signal: null });
      const report = JSON.parse(readFileSync(join(output, 'report.json'), 'utf8')) as { run: { results: NestedResult[] } };
      const outcome = (title: string): NestedResult => {
        const result = report.run.results.find((r) => r.titlePath.at(-1) === `probe: ${title}`);
        if (result === undefined) throw new Error(`the nested run has no probe "${title}":\n${run.output()}`);
        return result;
      };
      const failed = outcome('a test that leaves a violation');
      expect(failed.status, run.output()).toBe('failed');
      const message = failed.attempts.at(-1)?.error?.message ?? '';
      expect(message).toContain("invariants failed at teardown, on the test's database");
      // The invariant, where the spec states it, the query that returned rows, and the rows.
      expect(message).toContain('I5 violated: attempts are numbered 1..epoch; only failed attempts use up max_attempts, and only lost ones the recovery budget (docs/spec/invariants.md#i5');
      expect(message).toContain('check 2 of 3: SELECT t.id AS task_id, t.state, t.epoch, t.reset_epoch, t.failures, t.losses, c.failed, c.lost');
      expect(message).toMatch(/\{"check":2,"task_id":"[0-9a-f-]{36}","state":"ready","epoch":"0","reset_epoch":"0","failures":2,"losses":0,"failed":"0","lost":"0"/);
      expect(message).toContain("invariants.optOut('<why>', ['<id>'])");
      expect(message).not.toContain('I8 violated');
      expect(outcome('a test opted out of the invariant it violates').status, run.output()).toBe('passed');
      expect(outcome('a test opted out of the whole catalog').status, run.output()).toBe('passed');
    } finally {
      rmSync(output, { recursive: true, force: true });
    }
  });

  test('an opt-out says why, and names only invariants the catalog has', async ({ db, invariants }) => {
    expect((await rejection(Promise.resolve().then(() => invariants.optOut('  ', ['I5'])))).message).toContain('says why');
    expect((await rejection(Promise.resolve().then(() => invariants.optOut('a reason', ['I5', 'I99'])))).message).toContain('no catalog invariant I99');
    expect((await rejection(Promise.resolve().then(() => invariants.optOut('a reason', [])))).message).toContain('(none named)');
    invariants.optOut('the test leaves an I5 violation on purpose', ['I5']);
    expect(invariants.atTeardown.map((inv) => inv.id)).toEqual(INVARIANTS.map((inv) => inv.id).filter((id) => id !== 'I5'));
    expect(invariants.optOuts).toEqual([{ reason: 'the test leaves an I5 violation on purpose', ids: ['I5'] }]);
    await overcount(db);
    // The same database, checked as at teardown without the opt-out, fails on I5 alone.
    const error = await rejection(new InvariantChecks(db).verifyCatalog());
    expect(error instanceof InvariantViolation).toBe(true);
    expect((error as InvariantViolation).reports[0]?.failures.map((r) => r.id)).toEqual(['I5']);
  });

  test("the teardown check doesn't wait on a lock a session still holds", async ({ db }) => {
    const holder = await db.session();
    await holder.query('begin');
    await holder.query('lock table ripresa.tasks in access exclusive mode');
    const started = Date.now();
    const error = await rejection(within(new InvariantChecks(db).verifyCatalog(), 4 * TEARDOWN_LOCK_TIMEOUT_MS, 'the teardown check'));
    // The first query that waits fails its invariant; the rest aren't waited for one by one, and
    // each is named as not checked.
    expect(Date.now() - started).toBeLessThan(3 * TEARDOWN_LOCK_TIMEOUT_MS);
    const report = (error as InvariantViolation).reports[0];
    const [first, ...rest] = report?.failures ?? [];
    expect(first?.reason).toContain(`waited more than ${TEARDOWN_LOCK_TIMEOUT_MS} ms for a lock that a session still holds`);
    expect(rest.length).toBeGreaterThan(0);
    expect(report?.results.filter((r) => r.status !== 'holds')).toEqual(report?.failures);
    for (const r of rest) expect(r.reason).toBe(`not checked: ${first?.id} waited on a lock`);
    for (const r of rest) expect(error.message).toContain(`${r.id} could not be checked: ${r.title}`);
    await holder.query('rollback');
  });

  test("the teardown check ends inside the cleanup budget whatever its queries take, naming each invariant it couldn't check", async ({ db }) => {
    // Review 4's probe: an invariant of one 9 s query, then one of three 8 s queries, then a quick one.
    const slow = (s: number): string => `select 1 as x from (select pg_sleep(${s})::text as v) s where s.v = 'never'`;
    const probes: Invariant[] = [
      { id: 'B1', title: 'one 9 s query', violations: slow(9) },
      { id: 'B2', title: 'three 8 s queries', violations: [slow(8), slow(8), slow(8)] },
      { id: 'B3', title: 'a quick query', violations: 'select 1 as x where false' },
    ];
    const client = await db.pool.connect();
    try {
      const started = Date.now();
      const report = await checkInvariants(client, probes, teardownCheckOptions());
      const ms = Date.now() - started;
      // Inside the framework's 30 s cleanup budget, with room for the fixture's own steps.
      expect(ms).toBeLessThan(26_000);
      expect(report.results.map((r) => `${r.id}:${r.status}`)).toEqual(['B1:holds', 'B2:error', 'B3:error']);
      expect(report.ok).toBe(false);
      // B2's second query had what was left of the budget, not 10 s, and its third never started.
      expect(report.results[1]?.reason).toMatch(/^(check 2: did not finish within the \d+ ms left of the check's 25000 ms budget|not checked past check 2 of 3: the check ran out of its 25000 ms budget)/);
      expect(report.results[2]?.reason).toBe(`not checked: the check ran out of its ${TEARDOWN_BUDGET_MS} ms budget`);
      const message = new InvariantViolation([report], 'at teardown').message;
      expect(message).toContain('B2 could not be checked: three 8 s queries');
      expect(message).toContain('B3 could not be checked: a quick query');
    } finally {
      client.release();
    }
  });

  test('the teardown check stops from the client a query the server runs past its hard end, naming it and what it never checked', async ({ db }) => {
    // Review 5's N1 probe, rv_stubborn made stubborner: a query that ignores every cancel, its
    // statement timeout at the hard end included, stands in for server work that ends late. Only a
    // terminate ends it.
    await db.query(`create function stubborn(s float8) returns int language plpgsql as $$
      declare until timestamptz := clock_timestamp() + make_interval(secs => s);
      begin
        while clock_timestamp() < until loop
          begin
            perform pg_sleep(least(0.2, extract(epoch from until - clock_timestamp())));
          exception when query_canceled then null;
          end;
        end loop;
        return null;
      end $$`);
    const probes: Invariant[] = [
      { id: 'S1', title: 'a query that ignores every cancel for 20 s', violations: 'select 1 as x from (select stubborn(20) as v) s where s.v = 1' },
      { id: 'B2', title: 'a quick query', violations: 'select 1 as x where false' },
    ];
    const budgetMs = 3_000;
    const client = await db.pool.connect();
    let report: Awaited<ReturnType<typeof checkInvariants>> | undefined;
    try {
      const started = Date.now();
      report = await checkInvariants(client, probes, teardownCheckOptions(TEARDOWN_BUDGET_MS - budgetMs, db.directUrl));
      const ms = Date.now() - started;
      // The hard end, the client's margin, a cancel ignored for half a second and a terminate: not
      // the 20 s the query would run (at teardown, 25 s + 1 s + at most 3 s, inside the framework's 30 s).
      expect(ms).toBeLessThan(budgetMs + HARD_END_MARGIN_MS + 3_000);
      expect(report.results.map((r) => `${r.id}:${r.status}`)).toEqual(['S1:error', 'B2:error']);
      expect(report.results[0]?.reason).toBe(`did not finish ${HARD_END_MARGIN_MS} ms past the check's hard end (its ${budgetMs} ms budget), so it was cancelled, then its backend terminated, from a control connection`);
      expect(report.results[1]?.reason).toBe(`not checked: the check was stopped ${HARD_END_MARGIN_MS} ms past its ${budgetMs} ms budget`);
      expect(report.stopped).toBe('cancelled, then its backend terminated, from a control connection');
      const message = new InvariantViolation([report], 'at teardown').message;
      expect(message).toContain('S1 could not be checked: a query that ignores every cancel for 20 s');
      expect(message).toContain('B2 could not be checked: a quick query');
    } finally {
      client.release(report?.stopped === undefined ? undefined : new Error('stopped'));
    }
    // The backend is gone, not left running the query.
    await waitUntil(
      async () => ((await db.one<{ n: string }>("select count(*)::text as n from pg_stat_activity where datname = current_database() and query ~ 'stubborn\\(20\\)' and pid <> pg_backend_pid()")).n === '0' ? true : undefined),
      'the stopped backend to go',
      { timeoutMs: 5_000 },
    );
  });

  test("at teardown an invariant whose relation is missing fails the check, as one it couldn't check; during a test it is skipped", async ({ db }) => {
    const nope: Invariant = { id: 'M', title: 'reads a relation the engine lacks', violations: 'select 1 as x from ripresa.nope', requires: ['ripresa.nope'] };
    const client = await db.pool.connect();
    try {
      const atTeardown = await checkInvariants(client, [nope], teardownCheckOptions());
      expect(atTeardown.results).toEqual([{ id: 'M', title: nope.title, status: 'error', rows: [], reason: 'missing ripresa.nope' }]);
      expect(atTeardown.ok).toBe(false);
      expect(new InvariantViolation([atTeardown], 'at teardown').message).toContain('M could not be checked: reads a relation the engine lacks\n    missing ripresa.nope');
      // During a test the spec may name tables before the engine has them.
      const during = await checkInvariants(client, [nope]);
      expect(during.results).toEqual([{ id: 'M', title: nope.title, status: 'skipped', rows: [], reason: 'missing ripresa.nope' }]);
      expect(during.ok).toBe(true);
    } finally {
      client.release();
    }
  });

  test("the teardown check fails on a database without the engine, naming every invariant it couldn't check", async ({ db, invariants }) => {
    invariants.optOut('the test drops the engine to see the teardown check fail on a database without it');
    await db.query('drop schema ripresa_v1 cascade');
    await db.query('drop schema ripresa cascade');
    const error = await rejection(new InvariantChecks(db).verifyCatalog());
    expect(error instanceof InvariantViolation, error.message).toBe(true);
    const report = (error as InvariantViolation).reports[0];
    expect(report?.failures.map((r) => r.id)).toEqual(INVARIANTS.map((inv) => inv.id));
    for (const r of report?.failures ?? []) expect(r).toMatchObject({ status: 'error', reason: expect.stringMatching(/^missing ripresa\.[a-z_]+(, ripresa\.[a-z_]+)*$/) });
    expect(error.message).toContain('could not be checked');
  });
}
