// `ripresa migrate`'s retries (STATUS.md, "A migration client's retries"; contract, "The loop",
// call 6; CLI Astra review 1, S2): the count of failed attempts in a row and its back-off go back
// to none after every committed report, a batch's `again` included, and a run stops once 20
// attempts in a row have failed, saying how many. The faults are real: a statement trigger raises
// 40001 and counts attempts in a sequence, which no rollback undoes. RIPRESA_MIGRATE_BACKOFF_MS
// shortens the back-off for tests.

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { bundleFile, bundleWith, FINISH, steps } from '../migrations/helpers.ts';
import type { Step } from '../migrations/helpers.ts';
import { cli, json } from './helpers.ts';

const FAST = { RIPRESA_MIGRATE_BACKOFF_MS: '1' };

/** A batch step deleting one row of public.s2_rows a run. */
const ONE_BY_ONE: Step = {
  kind: 'batch', statement: 'delete from public.s2_rows where id = (select min(id) from public.s2_rows)', locks: 'RowExclusiveLock', lock_budget_ms: 0, timeout_ms: 10_000,
};

/** public.s2_rows with `rows` rows, whose DELETE statements fail with 40001 when the attempt's number matches `fails` (SQL over n). */
async function faultyTable(db: TestDb, rows: number, fails: string): Promise<void> {
  await db.query(`create table public.s2_rows (id int primary key); insert into public.s2_rows select generate_series(1, ${rows}); create sequence public.s2_attempts`);
  await db.query(`create function public.s2_fault() returns trigger language plpgsql as $$
    declare n bigint := nextval('public.s2_attempts');
    begin
      if ${fails} then raise exception using errcode = '40001', message = format('s2 fault at attempt %s', n); end if;
      return null;
    end $$`);
  await db.query('create trigger s2_fault before delete on public.s2_rows for each statement execute function public.s2_fault()');
}

async function withSteps<T>(db: TestDb, steps: readonly Step[], fn: (env: Record<string, string>) => Promise<T>): Promise<T> {
  const file = bundleFile(await bundleWith(db, [{ name: 'retries', steps }]));
  try {
    return await fn({ ...FAST, RIPRESA_BUNDLE: file.path });
  } finally {
    file.cleanup();
  }
}

test('migrate: a batch whose every second attempt fails with 40001 finishes, since each committed again resets the errors in a row and their back-off (CLI Astra review 1, S2)', { timeout: 300_000 }, async ({ db, procs }) => {
  await faultyTable(db, 30, 'n % 2 = 0');
  await withSteps(db, [ONE_BY_ONE, FINISH], async (env) => {
    const run = await cli(procs, db, ['migrate'], { env, timeoutMs: 280_000 });
    // At 1887f27 the count went back only once the whole batch was done: exit 7 after 21 failures.
    expect({ code: run.code, stderr: run.stderr }).toEqual({ code: 0, stderr: '' });
    const retries = run.stdout.split('\n').filter((l) => l.startsWith('2.1 batch run: 40001 after '));
    expect(retries).toHaveLength(30);
    // Each one is the first in a row, so its back-off is the first: 1 ms, give or take half.
    expect(retries.map((l) => Number(/again in (\d+) ms$/.exec(l)?.[1])).filter((ms) => !(ms <= 2))).toEqual([]);
    expect(run.stdout).toContain('2.1 batch run: done in ');
    expect(run.stdout).toMatch(/migrated to schema version 2/);
  });
  expect(await db.query("select (select count(*)::int from public.s2_rows) as left, (select last_value::int from public.s2_attempts) as attempts")).toEqual([{ left: 0, attempts: 61 }]);
  expect(await db.query('select applied_at is not null as applied from ripresa.migrations where version = 2')).toEqual([{ applied: true }]);
});

test('migrate: a step that fails with 40001 on every attempt stops at the 20th, and says it failed 20 times in a row (CLI Astra review 1, S2)', { timeout: 300_000 }, async ({ db, procs }) => {
  await faultyTable(db, 3, 'true');
  await withSteps(db, [ONE_BY_ONE, FINISH], async (env) => {
    const run = await cli(procs, db, ['migrate', '--json'], { env, timeoutMs: 280_000 });
    const error = (JSON.parse(run.stderr) as { error: { kind: string; message: string; fix: string } }).error;
    expect({ code: run.code, kind: error.kind }).toEqual({ code: 7, kind: 'refused' });
    expect(error.message).toMatch(/^migration 2 step 1 \(batch, run\) failed at .*: 40001: s2 fault at attempt 20, after 20 failed attempts in a row, so the run stops$/);
    expect(error.fix).toMatch(/^it failed 20 times in a row on a lock, a serialization failure or a deadlock: .* run `ripresa migrate` again/);
  });
  // 20 attempts, no 21st; the step recorded each failure, and the rows are untouched.
  expect(await db.query("select (select count(*)::int from public.s2_rows) as left, (select last_value::int from public.s2_attempts) as attempts")).toEqual([{ left: 3, attempts: 20 }]);
  expect((await steps(db, 2))[0]).toMatchObject({ step: 1, done: false, attempts: 20 });
});
