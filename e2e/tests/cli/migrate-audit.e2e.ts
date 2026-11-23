// `ripresa migrate` in the audit log (E19 Done-when 2; contract, "Roles, privileges and audit (E20)"
// and "Upgrades and history (E17)"): the engine writes one ripresa.audit row per committed migration
// action, in the action's own transaction, naming the authenticated login (session_user, a member
// of the owner with --role included) and who it acts for (RIPRESA_ON_BEHALF_OF, else the OS user),
// never a setting the session was started with. A step that fails leaves no row of its own, only the
// failure the engine records, with its SQLSTATE; a nontx step interrupted and resumed shows its
// start, its cleanup and its second start; a dry run changes no row, no catalog and no sequence.
// Final review D2-1: before, `recorded_by = 'load'` was all a migration left.

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { DEMO, FINISH, bundleFile, bundleWith, gone, indexState, waitingOn, withLoginRoles as migratorLogins } from '../migrations/helpers.ts';
import type { Step } from '../migrations/helpers.ts';
import { quoteIdent, withScratch } from '../security/helpers.ts';
import { cli, enqueue, startCli } from './helpers.ts';

/** RIPRESA_ON_BEHALF_OF says who; the forged session setting must not. */
const WHO = { RIPRESA_ON_BEHALF_OF: 'fd2_operator', PGOPTIONS: '-c ripresa.on_behalf_of=fd2_forged' };

const CREATE: Step = { kind: 'tx', statement: 'create table ripresa.fd2_audited (id int)', locks: 'RowExclusiveLock', lock_budget_ms: 0, timeout_ms: 5_000 };

const BUILD: Step = {
  kind: 'nontx',
  statement: 'create index concurrently fd2_tasks_probe on ripresa.tasks (queue, id)',
  verify: { index_valid: 'ripresa.fd2_tasks_probe' },
  cleanup: 'drop index concurrently if exists ripresa.fd2_tasks_probe',
  cleanup_effect: 'undoes',
  locks: 'ShareUpdateExclusiveLock',
  lock_budget_ms: 0,
  timeout_ms: 600_000,
};

interface AuditRow {
  action: string;
  actor: string;
  on_behalf_of: string | null;
  details: Record<string, unknown>;
}

type Query = (sql: string, params?: unknown[]) => Promise<AuditRow[]>;

async function mark(q: Query): Promise<string> {
  return ((await q('select coalesce(max(seq), 0)::text as seq from ripresa.audit')) as unknown as { seq: string }[])[0]!.seq;
}

async function audited(q: Query, after: string): Promise<AuditRow[]> {
  return q('select action, actor, on_behalf_of, details from ripresa.audit where seq > $1 order by seq', [after]);
}

const login = (db: TestDb): string => decodeURIComponent(new URL(db.directUrl).username);

/** Every stored row of every relation and sequence of the database (the reviewer's dry-run check). */
async function fingerprint(db: TestDb): Promise<Record<string, unknown>> {
  const rels = await db.query<{ schema: string; name: string }>(`select n.nspname as schema, c.relname as name
    from pg_class c join pg_namespace n on n.oid = c.relnamespace
    where c.relkind in ('r', 'p', 'S') and not c.relisshared and n.nspname !~ '^pg_toast'
      and n.nspname <> 'information_schema' and n.nspname !~ '^pg_temp'
    order by 1, 2`);
  const out: Record<string, unknown> = {};
  for (const r of rels) {
    out[`${r.schema}.${r.name}`] = await db.query(`select to_jsonb(t) as row from (select * from ${quoteIdent(r.schema)}.${quoteIdent(r.name)} offset 0) t order by to_jsonb(t)::text`);
  }
  return out;
}

test('migrate audits each step it applies and the migration it finishes, as the login that ran it (a member of the owner, with --role) for whom RIPRESA_ON_BEHALF_OF says, not a forged setting', async ({ db, procs }) => {
  const bundle = await bundleWith(db, [{ name: 'fd2 audited', steps: [CREATE, FINISH] }]);
  const file = bundleFile(bundle);
  try {
    await withScratch(async (scratch) => {
      await scratch.install();
      const admin = await scratch.session();
      const q: Query = async (sql, params) => (await admin.query(sql, params)).rows as AuditRow[];
      await migratorLogins(scratch, ['member'], async ({ member }) => {
        await admin.query(`grant ${quoteIdent(scratch.owner)} to ${quoteIdent(member!.name)}`);
        const before = await mark(q);
        const run = await cli(procs, null, ['migrate', '--role', scratch.owner, '--json'], { url: member!.url, env: { RIPRESA_BUNDLE: file.path, ...WHO } });
        expect({ code: run.code, stderr: run.stderr }).toEqual({ code: 0, stderr: '' });
        expect(await q("select to_regclass('ripresa.fd2_audited') is not null as action")).toEqual([{ action: true }]);
        const by = { actor: member!.name, on_behalf_of: 'fd2_operator' };
        expect(await audited(q, before)).toEqual([
          { action: 'migrate_step', ...by, details: { version: 2, step: 1, kind: 'tx', how: 'ran' } },
          { action: 'migrate_step', ...by, details: { version: 2, step: 2, kind: 'tx', how: 'ran' } },
          { action: 'migrate_apply', ...by, details: { version: 2, name: 'fd2 audited', checksum: bundle.migrations[1]!.checksum, steps: 2 } },
        ]);
      });
    });
  } finally {
    file.cleanup();
  }
});

test('a migration step that fails leaves no audit row of its own; the failure the engine records is audited with its SQLSTATE, not its message', async ({ db, procs }) => {
  const check: Step = { kind: 'check', statement: 'select 1 where false', message: 'fd2 check never holds', locks: 'AccessShareLock', lock_budget_ms: 0, timeout_ms: 5_000 };
  const file = bundleFile(await bundleWith(db, [{ name: 'fd2 failing', steps: [CREATE, check, FINISH] }]));
  const q: Query = (sql, params) => db.query<AuditRow>(sql, params);
  try {
    const before = await mark(q);
    const run = await cli(procs, db, ['migrate', '--json'], { env: { RIPRESA_BUNDLE: file.path, ...WHO } });
    expect(run.code).toBe(7);
    expect(run.stderr).toContain('fd2 check never holds');
    const by = { actor: login(db), on_behalf_of: 'fd2_operator' };
    expect(await audited(q, before)).toEqual([
      { action: 'migrate_step', ...by, details: { version: 2, step: 1, kind: 'tx', how: 'ran' } },
      { action: 'migrate_fail', ...by, details: { version: 2, step: 2, kind: 'check', sqlstate: '55000' } },
    ]);
  } finally {
    file.cleanup();
  }
});

test('a nontx step killed mid-run and resumed is audited: its start, then on the next run its cleanup, its second start, its report and the finish', async ({ db, procs }) => {
  await enqueue(db, 'fd2', 'job', 200);
  const file = bundleFile(await bundleWith(db, [{ name: 'fd2 probe index', steps: [BUILD, FINISH] }]));
  const q: Query = (sql, params) => db.query<AuditRow>(sql, params);
  const env = { RIPRESA_BUNDLE: file.path, ...WHO };
  try {
    const before = await mark(q);
    // A snapshot the CREATE INDEX CONCURRENTLY waits for, so the kill finds it running.
    const old = await db.session();
    await old.query('begin isolation level repeatable read');
    await old.query('select 1');
    const first = await startCli(procs, db, ['migrate'], { env });
    const build = await waitingOn(db, 'ripresa-migrate', 'create index concurrently');
    first.signal('SIGKILL');
    await first.waitForExit();
    await gone(db, build);
    await old.query('rollback');
    expect(await indexState(db, 'ripresa.fd2_tasks_probe')).toBe('invalid');
    const by = { actor: login(db), on_behalf_of: 'fd2_operator' };
    const start = (attempt: number): AuditRow => ({ action: 'migrate_start', ...by, details: { version: 2, step: 1, kind: 'nontx', attempt } });
    const interrupted = await audited(q, before);
    expect(interrupted).toEqual([start(1)]);
    const second = await cli(procs, db, ['migrate'], { env });
    expect({ code: second.code, stderr: second.stderr }).toEqual({ code: 0, stderr: '' });
    expect(await indexState(db, 'ripresa.fd2_tasks_probe')).toBe('valid');
    expect(await audited(q, before)).toEqual([
      start(1),
      { action: 'migrate_cleanup', ...by, details: { version: 2, step: 1, kind: 'nontx', effect: 'undoes' } },
      start(2),
      { action: 'migrate_step', ...by, details: { version: 2, step: 1, kind: 'nontx', how: 'ran' } },
      { action: 'migrate_step', ...by, details: { version: 2, step: 2, kind: 'tx', how: 'ran' } },
      { action: 'migrate_apply', ...by, details: { version: 2, name: 'fd2 probe index', checksum: expect.stringMatching(/^[0-9a-f]{64}$/), steps: 2 } },
    ]);
  } finally {
    file.cleanup();
  }
});

test('a migrate dry run writes no audit row and changes no table row, catalog row or sequence, a migration in progress included', async ({ db, procs }) => {
  await enqueue(db, 'fd2_dry', 'job', 7);
  const check: Step = { kind: 'check', statement: 'select 1 where false', message: 'fd2 dry check', locks: 'AccessShareLock', lock_budget_ms: 0, timeout_ms: 5_000 };
  // An earlier run applied the first step and recorded a failure: the dry run plans the rest.
  const partial = bundleFile(await bundleWith(db, [{ name: 'fd2 dry run', steps: [CREATE, check, ...DEMO] }]));
  try {
    expect((await cli(procs, db, ['migrate', '--json'], { env: { RIPRESA_BUNDLE: partial.path, ...WHO } })).code).toBe(7);
    const before = await fingerprint(db);
    const run = await cli(procs, db, ['migrate', '--dry-run', '--json'], { env: { RIPRESA_BUNDLE: partial.path, ...WHO } });
    expect({ code: run.code, stderr: run.stderr }).toEqual({ code: 0, stderr: '' });
    expect((JSON.parse(run.stdout) as { result: { plan: unknown[] } }).result.plan.length).toBe(DEMO.length + 1);
    const after = await fingerprint(db);
    const changed = [...new Set([...Object.keys(before), ...Object.keys(after)])].filter((k) => JSON.stringify(before[k]) !== JSON.stringify(after[k]));
    console.log('migrate dry-run fingerprint', JSON.stringify({ relations: Object.keys(before).length, changed }));
    expect(changed).toEqual([]);
    expect(Object.keys(before)).toContain('ripresa.audit_seq_seq');
  } finally {
    partial.cleanup();
  }
});
