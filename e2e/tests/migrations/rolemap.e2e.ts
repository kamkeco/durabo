// The role map at every committed step (E17, round 6). Besides the privileges every report converges
// (grants.e2e.ts), a committed step leaves two more facts true, so the database after it matches the
// role map exactly: every object in ripresa and ripresa_v1 is owned by the schemas' owner, and role
// memberships are what they were before the step. A report that converges checks both, and fails
// with 42501 otherwise, so the step's transaction rolls back and nothing of it commits. Contract:
// "Upgrades and history (E17)", "What the engine guarantees".

import pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import { migrate } from '../../support/migrate.ts';
import { quoteIdent, sqlError, withScratch } from '../security/helpers.ts';
import { FINISH, bundleWith, steps, withLoginRoles } from './helpers.ts';
import type { Step } from './helpers.ts';

/** What a role gets from `sql`: its result, or the SQLSTATE it fails with. */
async function callAs(url: string, sql: string): Promise<string> {
  const client = new pg.Client({ connectionString: url });
  client.on('error', () => {});
  await client.connect();
  try {
    return String(Object.values((await client.query(sql)).rows[0] ?? {})[0]);
  } catch (error) {
    return (error as { code?: string }).code ?? String(error);
  } finally {
    await client.end().catch(() => {});
  }
}

const tx = (statement: string, extra: Record<string, unknown> = {}): Step => ({ kind: 'tx', statement, locks: 'RowExclusiveLock', lock_budget_ms: 0, timeout_ms: 5_000, ...extra });
const batch = (statement: string): Step => ({ kind: 'batch', statement, locks: 'RowExclusiveLock', lock_budget_ms: 0, timeout_ms: 5_000 });

/** A function in ripresa_v1 that no Ripresa role may call: its step's report revokes PUBLIC's EXECUTE. */
const VICTIM = tx("create function ripresa_v1.e17_victim() returns text language sql as $$ select 'mine' $$", { verify: { function: 'ripresa_v1.e17_victim()' } });

const ownerOf = "select pg_get_userbyid(p.proowner) as owner from pg_proc as p where p.oid = 'ripresa_v1.e17_victim()'::regprocedure";

const ownersMessage = (owner: string, objects: string): string =>
  `migration: these objects in Ripresa's schemas belong to another role than their owner ${owner}, so their privileges can't be made exact: ${objects}`;

test('a batch run that gives a function to a producer, every ACL as it found it, fails its again report with 42501: nothing commits, the function keeps its owner, and the producer still can\'t call it', async ({ db }) => {
  await withScratch(async (scratch) => {
    // A non-superuser owner, which can't turn track_counts off: the again report converges because
    // its counts saw catalog writes.
    await scratch.install();
    const owner = await scratch.session(true);
    const admin = await scratch.session();
    await withLoginRoles(scratch, ['producer'], async ({ producer }) => {
      await owner.query('select count(*) from ripresa_v1.configure_grants($1::jsonb)', [JSON.stringify({ producer: [producer!.name] })]);
      // The operator's own grant, before the run: ALTER ... OWNER TO needs the owner to be able to
      // become the new owner, and the new owner to hold CREATE on the schema, which the run grants
      // and takes back.
      const p = quoteIdent(producer!.name);
      await admin.query(`grant ${p} to ${quoteIdent(scratch.owner)}`);
      const give =
        'create function ripresa.e17_give() returns setof int language plpgsql as $$ begin ' +
        "if (select p.proowner from pg_proc as p where p.oid = 'ripresa_v1.e17_victim()'::regprocedure) = " +
        "(select n.nspowner from pg_namespace as n where n.nspname = 'ripresa') then " +
        `grant create on schema ripresa_v1 to ${p}; alter function ripresa_v1.e17_victim() owner to ${p}; ` +
        `revoke create on schema ripresa_v1 from ${p}; return next 1; end if; end $$`;
      const bundle = JSON.stringify(await bundleWith(db, [{ name: 'a batch that gives a function away', steps: [VICTIM, tx(give), batch('select * from ripresa.e17_give()'), FINISH] }]));
      const error = await sqlError(migrate({ url: scratch.directUrl, role: scratch.owner, bundle }));
      expect([error?.code, error?.message]).toEqual([
        '42501',
        `migration 2 step 3 (batch, run) failed: 42501: ${ownersMessage(scratch.owner, `function ripresa_v1.e17_victim() (${producer!.name})`)}`,
      ]);
      const state = await admin.query(`select step, started_at is not null as started, done_at is not null as done, attempts, cleanups
                                         from ripresa.migration_steps where version = 2 order by step`);
      expect(state.rows.map((s) => `${s.step} ${s.done ? 'done' : 'not done'} ${s.attempts}`)).toEqual(['1 done 1', '2 done 1', '3 not done 1', '4 not done 0']);
      expect((await admin.query(ownerOf)).rows).toEqual([{ owner: scratch.owner }]);
      expect((await admin.query("select has_schema_privilege($1, 'ripresa_v1', 'create') as c", [producer!.name])).rows).toEqual([{ c: false }]);
      expect(await callAs(producer!.url, 'select ripresa_v1.e17_victim()')).toBe('42501');
    });
  });
});

test('a tx step that gives a function to a producer fails its report with 42501: nothing commits, and the function keeps its owner', async ({ db }) => {
  await withLoginRoles(db, ['producer'], async ({ producer }) => {
    await db.query('select count(*) from ripresa_v1.configure_grants($1::jsonb)', [JSON.stringify({ producer: [producer!.name] })]);
    const owner = (await db.one<{ o: string }>("select pg_get_userbyid(nspowner) as o from pg_namespace where nspname = 'ripresa'")).o;
    const bundle = JSON.stringify(
      await bundleWith(db, [{ name: 'a tx step that gives a function away', steps: [VICTIM, tx(`alter function ripresa_v1.e17_victim() owner to ${quoteIdent(producer!.name)}`), FINISH] }]),
    );
    const error = await sqlError(migrate({ url: db.directUrl, bundle }));
    expect([error?.code, error?.message]).toEqual([
      '42501',
      `migration 2 step 2 (tx, run) failed: 42501: ${ownersMessage(owner, `function ripresa_v1.e17_victim() (${producer!.name})`)}`,
    ]);
    expect((await steps(db, 2)).map((s) => s.done)).toEqual([true, false, false]);
    expect(await db.query(ownerOf)).toEqual([{ owner }]);
    expect(await callAs(producer!.url, 'select ripresa_v1.e17_victim()')).toBe('42501');
  });
});

const RULE =
  "a nontx step's statement and cleanup each commit on their own, before the report that converges privileges, so format 1 allows one statement of " +
  'CREATE [UNIQUE] INDEX CONCURRENTLY, DROP INDEX CONCURRENTLY, REINDEX ... CONCURRENTLY, or ALTER TABLE ... DETACH PARTITION ... CONCURRENTLY or FINALIZE';

test('a nontx statement or cleanup that changes an owner is refused at migrate_load and in the dry run, before anything is written: no owner change is a command format 1 allows there', async ({ db }) => {
  const build = 'create index concurrently e17_nontx on ripresa.tasks (id)';
  const nontx = (statement: string, cleanup = 'drop index concurrently if exists ripresa.e17_nontx'): Step => ({
    kind: 'nontx',
    statement,
    verify: { index_valid: 'ripresa.e17_nontx' },
    cleanup,
    cleanup_effect: 'undoes',
    locks: 'ShareUpdateExclusiveLock',
    lock_budget_ms: 0,
    timeout_ms: 60_000,
  });
  const refused: [Step, string][] = [
    [nontx('alter function ripresa_v1.cancel(uuid, jsonb) owner to session_user'), 'statement: %; this one begins ALTER FUNCTION'],
    [nontx('alter table ripresa.tasks owner to session_user'), 'statement: %; this one begins ALTER TABLE'],
    [nontx('reassign owned by current_user to session_user'), 'statement: %; this one begins REASSIGN OWNED'],
    [nontx('alter index ripresa.e17_nontx owner to session_user'), 'statement: %; this one begins ALTER INDEX'],
    [nontx(build, 'alter schema ripresa owner to session_user'), 'cleanup: %; this one begins ALTER SCHEMA'],
    [nontx(build, 'alter type ripresa.e17_kind owner to session_user'), 'cleanup: %; this one begins ALTER TYPE'],
  ];
  for (const [step, message] of refused) {
    const bundle = JSON.stringify(await bundleWith(db, [{ name: 'an owner change', steps: [step, FINISH] }]));
    for (const dryRun of [false, true]) {
      const error = await sqlError(migrate({ url: db.directUrl, bundle, dryRun }));
      expect({ statement: step.statement, cleanup: step.cleanup, dryRun, code: error?.code, message: error?.message }).toEqual({
        statement: step.statement,
        cleanup: step.cleanup,
        dryRun,
        code: '22023',
        message: `migrate_load failed: 22023: migration 2: step 1: ${message.replace('%', RULE)}`,
      });
    }
    expect(await steps(db, 2)).toEqual([]);
  }
});

const MEMBERSHIPS =
  'migration: a migration step changed role memberships, which belong to the operator: a release never grants or revokes a role, so nothing of the step commits';

for (const change of ['grants', 'revokes'] as const) {
  test(`a batch run that ${change} a role membership fails its again report with 42501: nothing commits, and the memberships stay as the operator left them`, async ({ db }) => {
    await withScratch(async (scratch) => {
      // A non-superuser owner, which can't turn track_counts off, and a run whose session writes no
      // other catalog before the batch (its function is there before the run, since counts an earlier
      // step's transaction left unflushed would make the report converge anyway): the again report
      // converges, and so checks memberships, only because its counts saw pg_auth_members written.
      await scratch.install();
      const owner = await scratch.session(true);
      const admin = await scratch.session();
      await withLoginRoles(scratch, ['producer', 'worker'], async ({ producer, worker }) => {
        const [p, w] = [quoteIdent(producer!.name), quoteIdent(worker!.name)];
        // The operator's own grants, before the run: the owner may grant worker, and, for the revoke,
        // producer is a member of worker, granted by the owner.
        await admin.query(`grant ${w} to ${quoteIdent(scratch.owner)} with admin option`);
        if (change === 'revokes') await owner.query(`grant ${w} to ${p}`);
        const member = `pg_has_role('${producer!.name}', '${worker!.name}', 'MEMBER')`;
        const body = change === 'grants' ? `if not ${member} then grant ${w} to ${p}; return next 1; end if;` : `if ${member} then revoke ${w} from ${p}; return next 1; end if;`;
        await owner.query(`create function ripresa.e17_member() returns setof int language plpgsql as $$ begin ${body} end $$`);
        const bundle = JSON.stringify(await bundleWith(db, [{ name: `a batch that ${change} a membership`, steps: [batch('select * from ripresa.e17_member()'), FINISH] }]));
        const error = await sqlError(migrate({ url: scratch.directUrl, role: scratch.owner, bundle }));
        expect([error?.code, error?.message]).toEqual(['42501', `migration 2 step 1 (batch, run) failed: 42501: ${MEMBERSHIPS}`]);
        const state = await admin.query('select step, done_at is not null as done, attempts from ripresa.migration_steps where version = 2 order by step');
        expect(state.rows.map((s) => `${s.step} ${s.done ? 'done' : 'not done'} ${s.attempts}`)).toEqual(['1 not done 1', '2 not done 0']);
        expect((await admin.query(`select ${member} as member`)).rows).toEqual([{ member: change === 'revokes' }]);
      });
    });
  });
}

test('a step runs with track_counts on, since the membership check reads its counts: migrate_begin refuses (55000) where it is off, and the report a step that turned it off', async ({ db }) => {
  const bundle = JSON.stringify(await bundleWith(db, [{ name: 'track_counts', steps: [tx('select 1'), tx('set local track_counts = off'), FINISH] }]));
  const session = new pg.Client({ connectionString: db.directUrl });
  session.on('error', () => {});
  await session.connect();
  try {
    await session.query('set track_counts = off');
    const off = await sqlError(migrate({ url: db.directUrl, bundle, session }));
    expect([off?.code, off?.message]).toEqual([
      '55000',
      "migration 2 step 1 (tx, run) failed: 55000: migrations: migration 2 step 1: track_counts is off, so the step's report couldn't tell whether it changed role memberships, which it reads from the transaction's counts of rows written: run migrations with track_counts on, its default",
    ]);
  } finally {
    await session.end().catch(() => {});
  }
  const turned = await sqlError(migrate({ url: db.directUrl, bundle }));
  expect([turned?.code, turned?.message]).toEqual([
    '55000',
    "migration 2 step 2 (tx, run) failed: 55000: migrations: track_counts was turned off in the step's transaction, so its report can't tell whether the step changed role memberships, which it reads from the transaction's counts of rows written: a step must leave track_counts on",
  ]);
  expect((await steps(db, 2)).map((s) => s.done)).toEqual([true, false, false]);
});
