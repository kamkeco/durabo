// Privileges at every committed migration step (E17, Astra's E17 B2): every report (migrate_done, a
// batch's again included, and migrate_cleaned) converges the privileges on Ripresa's objects to the
// role map in the step's own transaction, so a function a step creates is never callable beyond its
// roles once the step commits, whether the client goes on, is killed or stops. A nontx step's
// statement and cleanup commit before their report, so format 1 allows there only commands that
// can't create or alter a routine, a type or a privilege, refused otherwise at migrate_load and in
// the dry run; of them, a REINDEX ... CONCURRENTLY only as a cleanup, since as a statement its
// postcondition would hold before it ran. Contract: "Upgrades and history (E17)", "The bundle" and
// "The loop".

import pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import { backendPidOf, destroySocket } from '../../support/backends.ts';
import { migrate } from '../../support/migrate.ts';
import type { HookPoint, MigrateOptions, MigrateResult } from '../../support/migrate.ts';
import { waitUntil } from '../../support/wait.ts';
import { sqlError, withScratch } from '../security/helpers.ts';
import { FINISH, bundleWith, gone, indexState, steps, withLoginRoles } from './helpers.ts';
import type { Step } from './helpers.ts';

/** Astra's case: an administrator-only function, SECURITY DEFINER, placed in the role map for administrators only. */
const ADMIN_CANCEL: Step = {
  kind: 'tx',
  statement:
    'create function ripresa_v1.e17_admin_cancel(uuid) returns text language sql security definer set search_path = pg_catalog, ripresa, pg_temp as $$ select ripresa_v1.cancel($1) $$; ' +
    "insert into ripresa.role_functions (role, signature) values ('administrator', 'e17_admin_cancel(uuid)')",
  verify: { function: 'ripresa_v1.e17_admin_cancel(uuid)' },
  locks: 'RowExclusiveLock',
  lock_budget_ms: 0,
  timeout_ms: 5_000,
};

const outcome = (run: MigrateResult): string[] => run.events.map((e) => `${e.step} ${e.phase} ${e.status}`);

/** What a mapped role gets from calling `fn`: its result, or the SQLSTATE it fails with. */
async function callAs(url: string, sql: string, params: unknown[] = []): Promise<string> {
  const client = new pg.Client({ connectionString: url });
  client.on('error', () => {});
  await client.connect();
  try {
    return String(Object.values((await client.query(sql, params)).rows[0] ?? {})[0]);
  } catch (error) {
    return (error as { code?: string }).code ?? String(error);
  } finally {
    await client.end().catch(() => {});
  }
}

test('a function a step creates is never callable beyond its roles once the step commits: between steps, after the client is killed at each point, and at the end (Astra\'s E17 B2)', async ({ db }) => {
  const bundle = JSON.stringify(await bundleWith(db, [{ name: 'an administrator-only function', steps: [ADMIN_CANCEL, FINISH] }]));
  await withScratch(async (scratch) => {
    await scratch.install();
    const owner = await scratch.session(true);
    await withLoginRoles(scratch, ['producer', 'admin'], async ({ producer, admin }) => {
      // Default privileges as PostgreSQL ships them: a new function gets PUBLIC EXECUTE.
      await owner.query('select count(*) from ripresa_v1.configure_grants($1::jsonb)', [JSON.stringify({ producer: [producer!.name], administrator: [admin!.name] })]);
      await owner.query("select ripresa_v1.put_queue('e17')");
      const task = (await owner.query<{ id: string }>("select task_id as id from ripresa_v1.enqueue('e17', 'job', '{}')")).rows[0]!.id;
      // The producer's call (the cancel itself, not a privilege lookup), and the administrator's privilege.
      const probe = async (): Promise<string> => {
        const exists = (await owner.query<{ f: string | null }>("select to_regprocedure('ripresa_v1.e17_admin_cancel(uuid)')::text as f")).rows[0]!.f;
        if (exists === null) return 'absent';
        const call = await callAs(producer!.url, 'select ripresa_v1.e17_admin_cancel($1)', [task]);
        const granted = (await owner.query<{ x: boolean }>("select has_function_privilege($1, 'ripresa_v1.e17_admin_cancel(uuid)', 'execute') as x", [admin!.name])).rows[0]!.x;
        return `producer ${call}, administrator ${granted ? 'may call it' : 'may not'}`;
      };
      const options: MigrateOptions = { url: scratch.directUrl, role: scratch.owner, bundle };
      const killedAt = async (at: string, when: (point: HookPoint, step: number | undefined, nth: number) => boolean): Promise<string> => {
        let pid: number | undefined;
        let live = '';
        const seen = new Map<string, number>();
        const error = await sqlError(
          migrate({
            ...options,
            hook: async (point, client, row) => {
              const key = `${point} ${row?.step}`;
              seen.set(key, (seen.get(key) ?? 0) + 1);
              if (pid !== undefined || !when(point, row?.step, seen.get(key)!)) return;
              live = await probe();
              pid = backendPidOf(client);
              destroySocket(client);
              throw new Error(`killed at ${at}`);
            },
          }),
        );
        expect(error).not.toBeNull();
        await gone(db, pid!);
        return `${at}: ${live}; killed: ${await probe()}`;
      };
      const exact = 'producer 42501, administrator may call it';
      expect([
        await killedAt('before step 1', (p, step) => p === 'statement' && step === 1),
        await killedAt('after step 1 ran, before its report', (p, step) => p === 'report' && step === 1),
        await killedAt('between steps 1 and 2', (p, _step, nth) => p === 'next' && nth === 2),
        await killedAt('before step 2', (p, step) => p === 'statement' && step === 2),
        await killedAt('after step 2 ran, before its report', (p, step) => p === 'report' && step === 2),
      ]).toEqual([
        'before step 1: absent; killed: absent',
        'after step 1 ran, before its report: absent; killed: absent',
        `between steps 1 and 2: ${exact}; killed: ${exact}`,
        `before step 2: ${exact}; killed: ${exact}`,
        `after step 2 ran, before its report: ${exact}; killed: ${exact}`,
      ]);
      const run = await migrate(options);
      expect(outcome(run)).toEqual(['2 run applied']);
      expect(await probe()).toBe(exact);
      // The producer's own cancel, which the role map gives it, still works: the task was never cancelled.
      expect(await callAs(producer!.url, 'select ripresa_v1.cancel($1)', [task])).toBe('cancelled');
    });
  });
});

test('a batch run that creates a function in a subtransaction commits it with its again report locked down, though an again report converges only after a run that changed the catalogs (Astra\'s E17 B2)', async ({ db }) => {
  const steps_: Step[] = [
    {
      kind: 'tx',
      // A run's work: on the first, a function created in a subtransaction (its own xid), and a row.
      statement:
        'create function ripresa.e17_batch() returns setof int language plpgsql as $$ begin ' +
        "if to_regprocedure('ripresa_v1.e17_sneaky()') is null then " +
        "begin create function ripresa_v1.e17_sneaky() returns text language sql security definer set search_path = pg_catalog, pg_temp as $f$ select 'sneaky' $f$; " +
        'exception when duplicate_function then null; end; return next 1; end if; end $$',
      locks: 'RowExclusiveLock',
      lock_budget_ms: 0,
      timeout_ms: 5_000,
    },
    { kind: 'batch', statement: 'select * from ripresa.e17_batch()', locks: 'RowExclusiveLock', lock_budget_ms: 0, timeout_ms: 5_000 },
    FINISH,
  ];
  const bundle = JSON.stringify(await bundleWith(db, [{ name: 'a batch that creates a function', steps: steps_ }]));
  await withScratch(async (scratch) => {
    // A non-superuser owner, which can't turn track_counts off: again reports check the counts.
    await scratch.install();
    const owner = await scratch.session(true);
    await withLoginRoles(scratch, ['producer'], async ({ producer }) => {
      await owner.query('select count(*) from ripresa_v1.configure_grants($1::jsonb)', [JSON.stringify({ producer: [producer!.name] })]);
      const seen: string[] = [];
      let runs = 0;
      let nexts = 0;
      const run = await migrate({
        url: scratch.directUrl,
        role: scratch.owner,
        bundle,
        hook: async (point, client, row) => {
          // Before the batch is handed out, the counts earlier transactions left are flushed (an
          // idle session flushes them): only the run's own subtransaction can make its report converge.
          const gated = async (): Promise<boolean> =>
            (await client.query("select 1 from pg_proc where proname = 'migration_grants_touched'")).rows.length > 0;
          if (point === 'next' && ++nexts === 2 && (await gated())) {
            await waitUntil(
              async () => ((await client.query<{ t: boolean }>('select ripresa.migration_grants_touched() as t')).rows[0]!.t ? undefined : true),
              'this session\'s statistics are still pending',
              { timeoutMs: 30_000, intervalMs: 100 },
            );
          }
          // Before the batch's second run: its first committed with again.
          if (point === 'statement' && row?.step === 2 && ++runs === 2) seen.push(await callAs(producer!.url, 'select ripresa_v1.e17_sneaky()'));
        },
      });
      expect(outcome(run)).toEqual(['1 run done', '2 run done', '3 run applied']);
      expect(seen).toEqual(['42501']);
      expect(await callAs(producer!.url, 'select ripresa_v1.e17_sneaky()')).toBe('42501');
    });
  });
});

for (const isolation of ['repeatable read', 'serializable'] as const) {
  test(`at ${isolation}, a report meeting a configure_grants committed after its step's snapshot fails with 40001, and the loop runs the step again through migrate_failed and migrate_next`, async ({ db }) => {
    const bundle = JSON.stringify(await bundleWith(db, [{ name: 'an administrator-only function', steps: [ADMIN_CANCEL, FINISH] }]));
    let raced = false;
    const run = await migrate({
      url: db.directUrl,
      bundle,
      backoffMs: 1,
      hook: async (point, client, row) => {
        if (point === 'lock') await client.query(`set default_transaction_isolation = '${isolation}'`);
        // After the step's statement, before its report: another session's configure_grants commits.
        if (point === 'report' && row?.step === 1 && !raced) {
          raced = true;
          await db.query("select count(*) from ripresa_v1.configure_grants('{}')");
        }
      },
    });
    expect(outcome(run)).toEqual(['1 run 40001', '1 run done', '2 run applied']);
    expect(await db.query('select attempts, last_error from ripresa.migration_steps where version = 2 and step = 1')).toEqual([
      { attempts: 2, last_error: '40001: could not serialize access due to concurrent update' },
    ]);
    expect(await db.query("select has_function_privilege('public', 'ripresa_v1.e17_admin_cancel(uuid)', 'execute') as x")).toEqual([{ x: false }]);
  });
}

test('a write-blocking step\'s report waits for configure_grants\' lock no longer than the step\'s lock_timeout, then the loop runs the step again', async ({ db }) => {
  const column: Step = {
    kind: 'tx',
    statement: 'alter table ripresa.tasks add column e17_wb int',
    verify: { column: ['ripresa.tasks', 'e17_wb'] },
    locks: 'AccessExclusiveLock',
    lock_budget_ms: 300,
    timeout_ms: 30_000,
  };
  const bundle = JSON.stringify(await bundleWith(db, [{ name: 'a column', steps: [column, FINISH] }]));
  // A configure_grants that holds its lock: the step's statement, report and COMMIT go in one
  // message, and the report's wait for that lock is bounded by the step's lock budget.
  const busy = await db.session();
  await busy.query('begin');
  await busy.query("select count(*) from ripresa_v1.configure_grants('{}')");
  const run = await migrate({
    url: db.directUrl,
    bundle,
    backoffMs: 1,
    hook: async (point) => {
      if (point === 'failed') await busy.query('commit');
    },
  });
  expect(outcome(run)).toEqual(['1 run 55P03', '1 run done', '2 run applied']);
  expect(await db.query('select last_error from ripresa.migration_steps where version = 2 and step = 1')).toEqual([
    { last_error: '55P03: canceling statement due to lock timeout' },
  ]);
});

const RULE =
  "a nontx step's statement and cleanup each commit on their own, before the report that converges privileges, so format 1 allows one statement of " +
  'CREATE [UNIQUE] INDEX CONCURRENTLY, DROP INDEX CONCURRENTLY, REINDEX ... CONCURRENTLY, or ALTER TABLE ... DETACH PARTITION ... CONCURRENTLY or FINALIZE';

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

test('a nontx statement or cleanup that could create or alter a routine, a type or a privilege, or that format 1 can\'t read as one allowed command, is refused at migrate_load and in the dry run, before anything is written; each allowed command is accepted', async ({ db }) => {
  const build = 'create index concurrently e17_nontx on ripresa.tasks (id)';
  const refused: [string, Step, string][] = [
    ['a function', nontx('create function ripresa_v1.e17_open() returns int language sql as $$ select 1 $$'), `statement: ${RULE}; this one begins CREATE FUNCTION`],
    ['a grant', nontx('grant execute on function ripresa_v1.cancel(uuid, jsonb) to public'), `statement: ${RULE}; this one begins GRANT EXECUTE`],
    ['a type', nontx("alter type ripresa.e17_kind add value 'x'"), `statement: ${RULE}; this one begins ALTER TYPE`],
    ['an unreadable text', nontx(`${build} where queue = 'x`), `statement: ${RULE}; it ends inside a comment, a quoted string, a quoted identifier or a dollar-quoted body`],
    ['two statements', nontx(`${build}; grant usage on schema ripresa to public`), `statement: ${RULE}; it holds 2 statements`],
    ['an ALTER TABLE that isn\'t a detach', nontx('alter table ripresa.e17_fin detach partition ripresa.e17_fin_b1 concurrently, owner to public'), `statement: ${RULE}; this one begins ALTER TABLE`],
    ['a cleanup that creates a function', nontx(build, 'create function ripresa_v1.e17_open() returns int language sql as $$ select 1 $$'), `cleanup: ${RULE}; this one begins CREATE FUNCTION`],
    ['a cleanup that revokes', nontx(build, 'revoke execute on function ripresa_v1.cancel(uuid, jsonb) from public'), `cleanup: ${RULE}; this one begins REVOKE EXECUTE`],
  ];
  for (const [what, step, message] of refused) {
    const bundle = JSON.stringify(await bundleWith(db, [{ name: what, steps: [step, FINISH] }]));
    for (const dryRun of [false, true]) {
      const error = await sqlError(migrate({ url: db.directUrl, bundle, dryRun }));
      expect({ what, dryRun, code: error?.code, message: error?.message }).toEqual({
        what,
        dryRun,
        code: '22023',
        message: `migrate_load failed: 22023: migration 2: step 1: ${message}`,
      });
    }
    expect(await steps(db, 2)).toEqual([]);
  }
  const detach = 'alter table ripresa.e17_fin detach partition ripresa.e17_fin_b1';
  const accepted: Step[] = [
    nontx(build),
    nontx('CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS e17_nontx ON ripresa.tasks (id) -- a comment'),
    nontx('drop index concurrently if exists ripresa.e17_nontx;'),
    nontx(`${detach} concurrently`, `${detach} finalize`),
    nontx(`alter table if exists ripresa."e17_fin" detach partition ripresa.e17_fin_b1 finalize`, 'reindex index concurrently ripresa.e17_nontx'),
  ];
  for (const step of accepted) {
    const bundle = JSON.stringify(await bundleWith(db, [{ name: 'allowed', steps: [step, FINISH] }]));
    const plan = await migrate({ url: db.directUrl, bundle, dryRun: true });
    expect({ statement: step.statement, plan: plan.plan.map((p) => `${p.step} ${p.kind} ${p.next}`) }).toEqual({ statement: step.statement, plan: ['1 nontx run', '2 tx run'] });
  }
});

const REINDEX_RULE =
  'a REINDEX ... CONCURRENTLY rebuilds indexes that exist, so a postcondition of them holds before it runs wherever they are valid, ' +
  "and migrate_next would record the step done without running it; format 1 allows it as a nontx step's cleanup only";

test('a nontx REINDEX ... CONCURRENTLY is refused as a step\'s statement at migrate_load and in the dry run, since its postcondition holds before it runs; as a cleanup it completes an index an interrupted build left invalid (round 6)', async ({ db }) => {
  // The index a REINDEX rebuilds is there and valid, so its step's postcondition holds already.
  await db.query('create index e17_nontx on ripresa.tasks (id)');
  expect(await indexState(db, 'ripresa.e17_nontx')).toBe('valid');
  for (const statement of ['reindex index concurrently ripresa.e17_nontx', 'REINDEX (VERBOSE) TABLE CONCURRENTLY ripresa.tasks', '/* all */ reindex schema concurrently ripresa;']) {
    const bundle = JSON.stringify(await bundleWith(db, [{ name: 'a reindex', steps: [nontx(statement), FINISH] }]));
    for (const dryRun of [false, true]) {
      const error = await sqlError(migrate({ url: db.directUrl, bundle, dryRun }));
      expect({ statement, dryRun, code: error?.code, message: error?.message }).toEqual({
        statement,
        dryRun,
        code: '22023',
        message: `migrate_load failed: 22023: migration 2: step 1: statement: ${REINDEX_RULE}`,
      });
    }
    expect(await steps(db, 2)).toEqual([]);
  }
  await db.query('drop index ripresa.e17_nontx');

  // As a cleanup: a build interrupted while it waits for an old snapshot leaves its index invalid,
  // and the next run's REINDEX completes it.
  const build: Step = {
    ...nontx('create index concurrently e17_nontx on ripresa.tasks (id)', 'reindex index concurrently ripresa.e17_nontx'),
    cleanup_effect: 'completes',
    cleanup_if: { relation: 'ripresa.e17_nontx' },
    timeout_ms: 1_500,
  };
  const bundle = JSON.stringify(await bundleWith(db, [{ name: 'an index', steps: [build, FINISH] }]));
  const old = await db.session();
  await old.query('begin isolation level repeatable read');
  await old.query('select 1');
  const first = await sqlError(migrate({ url: db.directUrl, bundle }));
  expect(first?.code).toBe('57014');
  await old.query('rollback');
  expect(await indexState(db, 'ripresa.e17_nontx')).toBe('invalid');
  const second = await migrate({ url: db.directUrl, bundle });
  expect(outcome(second)).toEqual(['1 cleanup done', '2 run applied']);
  expect(await indexState(db, 'ripresa.e17_nontx')).toBe('valid');
  expect(await steps(db, 2)).toEqual([
    { step: 1, started: true, done: true, attempts: 1, cleanups: 1 },
    { step: 2, started: false, done: true, attempts: 1, cleanups: 0 },
  ]);
});

test('migrate_next hands a nontx statement or cleanup out only where standard_conforming_strings is on, as format 1 read it (Astra\'s E17 B2)', async ({ db }) => {
  const bundle = JSON.stringify(await bundleWith(db, [{ name: 'an index', steps: [nontx('create index concurrently e17_nontx on ripresa.tasks (id)'), FINISH] }]));
  const s = await db.session();
  await s.query('select * from ripresa.migrate_lock()');
  await s.query('select * from ripresa.migrate_load($1::jsonb)', [bundle]);
  // A step's statement could have set it off for the session.
  await s.query('set standard_conforming_strings = off');
  const error = await sqlError(s.query('select * from ripresa.migrate_next()'));
  expect([error?.code, error?.message]).toEqual([
    '55000',
    'migrations: migration 2 step 1 is a nontx step, whose statement and cleanup run outside any transaction and are read as format 1 reads them, ' +
      'with standard_conforming_strings on; this session has it off: set it on, then call migrate_next again',
  ]);
  await s.query('set standard_conforming_strings = on');
  expect((await s.query('select version, step, phase from ripresa.migrate_next()')).rows).toEqual([{ version: 2, step: 1, phase: 'run' }]);
  await s.query('select ripresa.migrate_unlock()');
});
