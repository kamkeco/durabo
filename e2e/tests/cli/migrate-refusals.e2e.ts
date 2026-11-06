// E17's refusals, each with advice of its own in `ripresa migrate` (CLI slice 6, item 9; contract,
// "Upgrades and history (E17)", "Errors the calls raise"): a step's report refused with 42501 for
// an object in the schemas that another role owns, and for a step that changed role memberships;
// 55000 where track_counts is off at migrate_begin, and for a step that turned it off; a nontx
// REINDEX ... CONCURRENTLY refused at load with 22023. Each run shows the engine's message, then
// its own fix, never the owner advice call 1's 42501 gets. E17's machinery round 7 adds 25000 for a
// session at REPEATABLE READ or SERIALIZABLE and widens the report's 42501 to every cluster-wide
// catalog: their tests skipped until round 7 reached main (fb06773); now they run, and round 7's
// checks must be installed.
// Before this item, 8d14f26 gave each the step's generic fix ("fix what the message names ...") or
// the bundle's ("run the bundle this CLI carries ...").

import { expect, test } from '../../fixtures/index.ts';
import type { Processes, TestDb } from '../../fixtures/index.ts';
import { FINISH, bundleFile, bundleWith, steps } from '../migrations/helpers.ts';
import type { Step } from '../migrations/helpers.ts';
import { quoteIdent, withRoles } from '../security/helpers.ts';
import { cli, stackTraceIn } from './helpers.ts';

const tx = (statement: string): Step => ({ kind: 'tx', statement, locks: 'RowExclusiveLock', lock_budget_ms: 0, timeout_ms: 10_000 });
const nontx = (statement: string): Step => ({
  kind: 'nontx', statement, verify: { index_valid: 'ripresa.e17_nontx' }, cleanup: 'drop index concurrently if exists ripresa.e17_nontx',
  cleanup_effect: 'undoes', locks: 'ShareUpdateExclusiveLock', lock_budget_ms: 0, timeout_ms: 60_000,
});

const OWNER_ADVICE = 'run migrate as the owner';
const GENERIC = /^fix what the message names|^run the bundle this CLI carries/;

/** `ripresa migrate` (or `args`) over the release bundle and `migrations`: its exit code, its error line and its fix. */
async function migrateWith(db: TestDb, procs: Processes, migrations: readonly { name: string; steps: readonly Step[] }[], options: { args?: string[]; env?: Record<string, string> } = {}): Promise<{ code: number | null; error: string; fix: string }> {
  const file = bundleFile(await bundleWith(db, migrations));
  try {
    const run = await cli(procs, db, options.args ?? ['migrate'], { env: { RIPRESA_BUNDLE: file.path, ...options.env } });
    expect(stackTraceIn(run.stderr), run.stderr).toBeNull();
    const [error = '', fix = ''] = run.stderr.trimEnd().split('\n  fix: ');
    return { code: run.code, error, fix };
  } finally {
    file.cleanup();
  }
}

/** The advice says what this refusal needs: its own text, never the owner's nor the generic one. */
function ownAdvice(fix: string, start: string): void {
  expect(fix.startsWith(start), fix).toBe(true);
  expect(fix).not.toContain(OWNER_ADVICE);
  expect(fix).not.toMatch(GENERIC);
}

test('a report refused with 42501 for an object in the schemas another role owns: exit 7, the engine\'s message naming it, and the fix to give it to the owner or drop it (CLI slice 6, item 9)', async ({ db, procs }) => {
  await withRoles(db, ['other'], async ({ other }) => {
    await db.query(`create table ripresa.e17_foreign (x int); alter table ripresa.e17_foreign owner to ${quoteIdent(other as string)}`);
    const run = await migrateWith(db, procs, [{ name: 'a tx step', steps: [tx('select 1'), FINISH] }]);
    expect(run.code).toBe(7);
    expect(run.error).toMatch(/^ripresa: migration 2 step 1 \(tx, run\) failed at [^\n]+: 42501: [^\n]*belong to another role than their owner ripresa[^\n]*ripresa\.e17_foreign/);
    ownAdvice(run.fix, 'a report makes every privilege in Ripresa\'s schemas exactly what the role map says, which it can\'t while an object there belongs to another role, so nothing of the step committed: give each object the message names to the owner (ALTER ... OWNER TO) or drop it, then run `ripresa migrate` again');
    expect((await steps(db, 2)).map((s) => s.done)).toEqual([false, false]);
  });
});

test('a report refused with 42501 for a step that changed role memberships: exit 7, the engine\'s message, and the fix that names event triggers and the release, nothing of the step committed (CLI slice 6, item 9)', async ({ db, procs }) => {
  await withRoles(db, ['granted', 'member'], async ({ granted, member }) => {
    const run = await migrateWith(db, procs, [{ name: 'a grant', steps: [tx(`grant ${quoteIdent(granted as string)} to ${quoteIdent(member as string)}`), FINISH] }]);
    expect(run.code).toBe(7);
    // Round 6's message names memberships; round 7's every cluster-wide catalog the step wrote.
    expect(run.error).toMatch(/^ripresa: migration 2 step 1 \(tx, run\) failed at [^\n]+: 42501: migration: a migration step changed (role memberships|the cluster's roles)/);
    ownAdvice(run.fix, 'nothing of the step committed: a release never writes the cluster\'s roles, memberships, role settings, tablespaces, parameter privileges or databases, which are the operator\'s. If an event trigger or a function of this database wrote them during the step (select evtname, evtevent, evtfoid::regproc from pg_event_trigger)');
    expect(await db.query('select pg_has_role($1, $2, \'MEMBER\') as member', [member, granted])).toEqual([{ member: false }]);
  });
});

test('track_counts off at migrate_begin, and a step that turned it off at its report: 55000, exit 7, each with its own fix (CLI slice 6, item 9)', async ({ db, procs }) => {
  const migrations = [{ name: 'track_counts', steps: [tx('select 1'), tx('set local track_counts = off'), FINISH] }];
  const off = await migrateWith(db, procs, migrations, { env: { PGOPTIONS: '-c track_counts=off' } });
  expect(off.code).toBe(7);
  expect(off.error).toMatch(/^ripresa: migration 2 step 1 \(tx, run\) failed at [^\n]+: 55000: migrations: migration 2 step 1: track_counts is off/);
  ownAdvice(off.fix, 'the engine tells from a step\'s transaction\'s counts of rows written whether the step wrote the cluster\'s roles or memberships, so it runs no step while track_counts is off for this session: turn it back on (its default) where it was turned off');
  const turned = await migrateWith(db, procs, migrations);
  expect(turned.code).toBe(7);
  expect(turned.error).toMatch(/^ripresa: migration 2 step 2 \(tx, run\) failed at [^\n]+: 55000: migrations: track_counts was turned off in the step's transaction/);
  ownAdvice(turned.fix, 'the step\'s statement turned track_counts off in its own transaction, so its report couldn\'t tell what the step wrote, and nothing of it committed: a release\'s step never does that, so its release is broken');
  expect((await steps(db, 2)).map((s) => s.done)).toEqual([true, false, false]);
});

test('a nontx REINDEX ... CONCURRENTLY is refused at load, dry run or not: exit 4, the engine\'s message, and the fix that rebuilds an index as two steps (CLI slice 6, item 9)', async ({ db, procs }) => {
  for (const args of [['migrate'], ['migrate', '--dry-run']]) {
    const run = await migrateWith(db, procs, [{ name: 'a reindex', steps: [nontx('reindex index concurrently ripresa.tasks_pkey'), FINISH] }], { args });
    expect({ args, code: run.code }).toEqual({ args, code: 4 });
    expect(run.error).toMatch(/^ripresa: the engine refused the bundle: migrate_load failed at [^\n]+: 22023: migration 2: step 1: statement: a REINDEX \.\.\. CONCURRENTLY rebuilds indexes that exist/);
    ownAdvice(run.fix, 'format 1 allows a REINDEX ... CONCURRENTLY only as a nontx step\'s cleanup: as a statement, its postcondition holds before it runs, so the step would be recorded done without running. Rebuild an index as two nontx steps instead');
  }
  expect(await steps(db, 2)).toEqual([]);
});

/** E17's machinery round 7 is in main (fb06773): its isolation check and its cluster check are installed. */
async function expectRoundSeven(db: TestDb): Promise<void> {
  expect(await db.query<{ ok: boolean }>("select to_regprocedure('ripresa.migration_level_check(text)') is not null and to_regprocedure('ripresa.migration_cluster_check()') is not null as ok")).toEqual([{ ok: true }]);
}

test('25000 (E17 round 7): a step that set the session\'s transactions to SERIALIZABLE, or to REPEATABLE READ, stops the run at migrate_next, exit 7, with the fix that names the step and poolers; the next run, at READ COMMITTED, resumes (CLI slice 6, item 9)', async ({ db, procs }) => {
  await expectRoundSeven(db);
  const migrations: { name: string; steps: Step[] }[] = [];
  const levels = [
    { level: 'SERIALIZABLE', statement: "set default_transaction_isolation = 'serializable'" },
    { level: 'REPEATABLE READ', statement: 'set session characteristics as transaction isolation level repeatable read' },
  ];
  for (const [i, { level, statement }] of levels.entries()) {
    migrations.push({ name: `an isolation level, ${level}`, steps: [tx(statement), tx('select 1'), FINISH] });
    const run = await migrateWith(db, procs, migrations);
    expect({ level, code: run.code }).toEqual({ level, code: 7 });
    expect(run.error).toMatch(new RegExp(`^ripresa: migrate_next failed at [^\\n]+: 25000: migrations: migrate_next: Ripresa's migration loop runs at READ COMMITTED, not ${level}$`));
    ownAdvice(run.fix, 'the loop runs at READ COMMITTED, which the CLI asks for when it connects (-c default_transaction_isolation=read\\ committed), so something made this session\'s transactions REPEATABLE READ or SERIALIZABLE');
    expect(await migrateWith(db, procs, migrations)).toEqual({ code: 0, error: '', fix: '' });
    expect((await steps(db, i + 2)).map((s) => s.done)).toEqual([true, true, true]);
  }
});

test('the report\'s 42501 widened (E17 round 7): a step that changed a role\'s settings is refused like one that changed memberships, with the same fix, its setting left as it was (CLI slice 6, item 9)', async ({ db, procs }) => {
  await expectRoundSeven(db);
  await withRoles(db, ['tuned'], async ({ tuned }) => {
    const run = await migrateWith(db, procs, [{ name: 'a role setting', steps: [tx(`alter role ${quoteIdent(tuned as string)} set work_mem = '2MB'`), FINISH] }]);
    expect(run.code).toBe(7);
    expect(run.error).toMatch(/^ripresa: migration 2 step 1 \(tx, run\) failed at [^\n]+: 42501: migration: a migration step changed the cluster's roles, role settings, [^\n]*\(it wrote pg_db_role_setting\)/);
    ownAdvice(run.fix, 'nothing of the step committed: a release never writes the cluster\'s roles, memberships, role settings');
    expect(await db.query('select count(*)::int as n from pg_db_role_setting where setrole = $1::regrole', [tuned])).toEqual([{ n: 0 }]);
  });
});
