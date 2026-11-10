// The engine's refusals of the migration loop, as the Python SDK's migrate() reports them (core
// contract, "Upgrades and history (E17)"; E17's machinery rounds 6 and 7; Python round 14, Part 2
// item 2): a step's report refused with 42501 for an object another role owns or for a step that
// changed role memberships, 55000 for track_counts off at migrate_begin or turned off by a step, 22023
// for a nontx REINDEX ... CONCURRENTLY at load, and 25000 for a migrate_* call at REPEATABLE READ.
// Each gets its own fix after the engine's message, never call 1's "only the owner migrates". Before
// round 14 each raised the engine's message alone. Bundles: e2e/tests/migrations/helpers.ts.

import type { TestDb } from '../../fixtures/index.ts';
import { expect, test } from '../../fixtures/index.ts';
import type { PythonScripts } from '../../fixtures/python.ts';
import { FINISH, bundleFile, bundleWith, steps } from '../migrations/helpers.ts';
import type { Step } from '../migrations/helpers.ts';
import { quoteIdent, withRoles } from '../security/helpers.ts';

type Out = Record<string, unknown>;

const OWNER_ONLY = "only the owner of Ripresa's schemas migrates";
const tx = (statement: string): Step => ({ kind: 'tx', statement, locks: 'AccessShareLock', lock_budget_ms: 0, timeout_ms: 5_000 });

/** migrate() over the release bundle and a migration of `migrationSteps` then FINISH: its error, which must not be call 1's. */
async function refused(db: TestDb, python: PythonScripts, migrationSteps: readonly Step[]): Promise<Out & { message: string }> {
  const file = bundleFile(await bundleWith(db, [{ name: 'refused', steps: [...migrationSteps, FINISH] }]));
  try {
    const run = await python.run('migrator.py', ['--options', JSON.stringify({ bundle: file.path })], { env: { RIPRESA_DSN: db.directUrl }, timeoutMs: 120_000 });
    expect(run.code, run.process.output()).toBe(1);
    const out = JSON.parse(run.stdout.trim().split('\n').at(-1) ?? '{}') as Out & { message: string };
    expect(out.error).toBe('MigrationError');
    expect(out.message).not.toContain(OWNER_ONLY);
    return out;
  } finally {
    file.cleanup();
  }
}

/** Whether migration 2's first step is recorded as done. */
async function firstStepDone(db: TestDb): Promise<boolean> {
  return (await steps(db, 2))[0]?.done ?? false;
}

test.describe("python sdk: migrate()'s advice for the engine's refusals (E17)", () => {
  test("a step's report refused with 42501 for an object another role owns says to give it to the owner, and nothing of the step commits", { timeout: 120_000 }, async ({ db, python }) => {
    await withRoles(db, ['given'], async ({ given }) => {
      const out = await refused(db, python, [tx(`create table ripresa.e17_given (x int); alter table ripresa.e17_given owner to ${quoteIdent(given!)}`)]);
      expect(out).toMatchObject({ sqlstate: '42501', version: 2, step: 1 });
      expect(out.message).toContain("migration 2 step 1 (tx, run): 42501: migration: these objects in Ripresa's schemas belong to another role than their owner");
      expect(out.message).toContain(`table ripresa.e17_given (${given!})`);
      expect(out.message).toContain("; give those objects to the owner of Ripresa's schemas (ALTER ... OWNER TO) or drop them, and correct the migration so that no step gives an object away");
      expect(await db.one("select to_regclass('ripresa.e17_given') is null as gone")).toEqual({ gone: true });
      expect(await firstStepDone(db)).toBe(false);
    });
  });

  test("a step's report refused with 42501 for changed role memberships says they're the operator's, and the membership isn't granted", { timeout: 120_000 }, async ({ db, python }) => {
    await withRoles(db, ['granted', 'grantee'], async ({ granted, grantee }) => {
      const out = await refused(db, python, [tx(`grant ${quoteIdent(granted!)} to ${quoteIdent(grantee!)}`)]);
      expect(out).toMatchObject({ sqlstate: '42501', version: 2, step: 1 });
      // E17's machinery round 7's text: a report's check over the cluster-wide catalogs.
      expect(out.message).toMatch(/^migration 2 step 1 \(tx, run\): 42501: migration: a migration step changed the cluster's roles, role settings, tablespaces, parameter privileges or databases, which belong to the operator, so nothing of the step commits/);
      expect(out.message).toContain('; role memberships, like the cluster\'s roles, role settings, tablespaces, parameter privileges and databases, belong to the operator, and a release never changes them: take the GRANT or REVOKE of a role');
      expect(await db.one('select pg_has_role($1, $2, $3) as member', [grantee, granted, 'MEMBER'])).toEqual({ member: false });
      expect(await firstStepDone(db)).toBe(false);
    });
  });

  test('track_counts off for the session at migrate_begin (55000) says to turn it on', { timeout: 120_000 }, async ({ db, python }) => {
    await db.query(`alter database ${quoteIdent(db.name)} set track_counts = off`); // the migrator's new session gets it
    try {
      const out = await refused(db, python, [tx('select 1')]);
      expect(out).toMatchObject({ sqlstate: '55000', version: 2, step: 1 });
      expect(out.message).toContain('migration 2 step 1 (tx, run): 55000: migrations: migration 2 step 1: track_counts is off');
      expect(out.message).toContain("; turn track_counts on for the migration's session (it is on by default");
      expect(await firstStepDone(db)).toBe(false);
    } finally {
      await db.query(`alter database ${quoteIdent(db.name)} reset track_counts`);
    }
  });

  test("track_counts turned off by a step (55000 at its report) says to take that out of the statement, and nothing of the step commits", { timeout: 120_000 }, async ({ db, python }) => {
    const out = await refused(db, python, [tx('create table ripresa.e17_counted (x int); set local track_counts = off')]);
    expect(out).toMatchObject({ sqlstate: '55000', version: 2, step: 1 });
    expect(out.message).toContain("migration 2 step 1 (tx, run): 55000: migrations: track_counts was turned off in the step's transaction");
    expect(out.message).toContain("; take the change of track_counts out of the migration's statement: a step must leave it on");
    expect(await db.one("select to_regclass('ripresa.e17_counted') is null as gone")).toEqual({ gone: true });
    expect(await firstStepDone(db)).toBe(false);
  });

  test('a nontx step whose statement is a REINDEX ... CONCURRENTLY is refused at load (22023), saying how a bundle rebuilds an index; nothing is registered', { timeout: 120_000 }, async ({ db, python }) => {
    const reindex: Step = {
      kind: 'nontx',
      statement: 'reindex index concurrently ripresa.e17_reindexed',
      verify: { index_valid: 'ripresa.e17_reindexed' },
      cleanup: 'drop index concurrently if exists ripresa.e17_reindexed',
      cleanup_effect: 'undoes',
      locks: 'ShareUpdateExclusiveLock',
      lock_budget_ms: 0,
      timeout_ms: 60_000,
    };
    const out = await refused(db, python, [reindex]);
    expect(out).toMatchObject({ sqlstate: '22023', call: 'migrate_load' });
    expect(out.message).toContain('migrate_load: 22023: migration 2: step 1: statement: a REINDEX ... CONCURRENTLY rebuilds indexes that exist');
    expect(out.message).toContain("; a nontx step's REINDEX ... CONCURRENTLY would be recorded as done without running");
    expect(await db.query('select version from ripresa.migrations order by version')).toEqual([{ version: 1 }]);
  });

  // E17's machinery round 7 (fb06773, ripresa.migration_level_check) refuses every migrate_* call at
  // REPEATABLE READ and SERIALIZABLE with 25000: here the engine's own refusal, once a step has set
  // the session's default level.
  test('a migrate_* call at REPEATABLE READ (25000, after a step set the session\'s level) says the loop must run at READ COMMITTED', { timeout: 120_000 }, async ({ db, python }) => {
    const out = await refused(db, python, [tx("set default_transaction_isolation = 'repeatable read'")]);
    expect(out).toMatchObject({ sqlstate: '25000', call: 'migrate_next' });
    expect(out.message).toContain("migrate_next: 25000: migrations: migrate_next: Ripresa's migration loop runs at READ COMMITTED, not REPEATABLE READ");
    expect(out.message).toContain("; Ripresa's migration loop must run at READ COMMITTED: migrate() opens its session at READ COMMITTED, so a step changed the session's isolation level");
    expect(await firstStepDone(db)).toBe(true); // the step that set the level, before the call it refused
  });

  // PY14-S1 (Python round 15): PostgreSQL names a function on the search path without its schema, so
  // an application's public.migrate_user_step() raising 25000 showed as `PL/pgSQL function
  // migrate_user_step()` and got the engine's isolation advice. Only a `ripresa.`-qualified frame is
  // the engine's (each engine function sets its own search_path); a step's own error gets none.
  test("an application's own migrate_* function raising 25000 in a step gets no engine advice", { timeout: 120_000 }, async ({ db, python }) => {
    await db.query(`create function public.migrate_user_step() returns void language plpgsql as $$
      begin raise exception using errcode = '25000', message = 'application precondition failed'; end $$`);
    const out = await refused(db, python, [tx('select public.migrate_user_step()')]);
    expect(out).toMatchObject({ sqlstate: '25000', version: 2, step: 1 });
    expect(out.message).toBe('migration 2 step 1 (tx, run): 25000: application precondition failed');
    expect(await firstStepDone(db)).toBe(false);
  });

  test("an ordinary error of a step's statement gets no engine advice", { timeout: 120_000 }, async ({ db, python }) => {
    const out = await refused(db, python, [tx('select 1 / 0')]);
    expect(out).toMatchObject({ sqlstate: '22012', version: 2, step: 1 });
    expect(out.message).toBe('migration 2 step 1 (tx, run): 22012: division by zero');
    expect(await firstStepDone(db)).toBe(false);
  });
});
