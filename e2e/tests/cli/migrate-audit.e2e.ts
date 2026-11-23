// `ripresa migrate` in the audit log (E19 Done-when 2; contract, "Roles, privileges and audit (E20)"
// and "Upgrades and history (E17)"): the engine writes one ripresa.audit row per committed migration
// action, in the action's own transaction, naming the authenticated login (session_user, a member
// of the owner with --role included) and who it acts for (RIPRESA_ON_BEHALF_OF, else the OS user),
// never a setting the session was started with. A step that fails leaves no row of its own, only the
// failure the engine records, with its SQLSTATE; a nontx step interrupted and resumed shows its
// start, its cleanup and its second start; a dry run changes no row, no catalog and no sequence.
// Final review D2-1: before, `recorded_by = 'load'` was all a migration left. The re-review's D2-1
// (FD2b): the install, an adoption, a registration, a replacement, each run's first committed chunk
// of a batch step and a nontx step set back to run again are audited too, as the login that
// committed them; a dry run, which tells the engine so (ripresa.migrate_dry_run), still writes none.
// FD2c: only the dry run's own transaction-local setting counts, never a session's startup option.

import { engineSql } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';
import { DEMO, FINISH, bundleFile, bundleWith, checksum, gone, indexState, releaseBundle, waitingOn, withLoginRoles as migratorLogins } from '../migrations/helpers.ts';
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

/** migrate_load's row for migration 2, registered by this login. */
const registered = (by: Pick<AuditRow, 'actor' | 'on_behalf_of'>, name: string, steps: number): AuditRow => ({
  action: 'migrate_register',
  ...by,
  details: { version: 2, name, checksum: expect.stringMatching(/^[0-9a-f]{64}$/), steps },
});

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
          registered(by, 'fd2 audited', 2),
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

// FD2c: only a dry run's own transaction-local ripresa.migrate_dry_run counts. A session's startup
// option (a leftover PGOPTIONS, a pooler's options) saying dry run must not silence a real run's audit:
// migrate_lock clears the session's value, and a dry run still sets its own after its BEGIN.
const DRY_OPTION = { RIPRESA_ON_BEHALF_OF: 'fd2_operator', PGOPTIONS: '-c ripresa.on_behalf_of=fd2_forged -c ripresa.migrate_dry_run=on' };

/**
 * What autovacuum writes in the test's database between two fingerprints, which no dry run ever
 * does: pg_class's columns that VACUUM and ANALYZE overwrite in place, and ANALYZE's pg_statistic
 * rows. Other tests create roles and databases meanwhile, so the shared catalogs' statistics move
 * (FD2c's runs: pg_authid's and pg_database's reltuples, pg_shdepend's relfrozenxid, then
 * pg_statistic, each failing a dry-run check that FD2b's runs had passed).
 */
const IN_PLACE = ['relpages', 'reltuples', 'relallvisible', 'relallfrozen', 'relfrozenxid', 'relminmxid'];

type Rows = { row: Record<string, unknown> }[];

function transactional(rows: unknown): string[] {
  return (rows as Rows).map(({ row }) => JSON.stringify(Object.fromEntries(Object.entries(row).filter(([k]) => !IN_PLACE.includes(k))))).sort();
}

/** The relations whose stored rows differ between two fingerprints, autovacuum's writes aside (logged). */
function changed(before: Record<string, unknown>, after: Record<string, unknown>): string[] {
  return [...new Set([...Object.keys(before), ...Object.keys(after)])].filter((k) => {
    if (JSON.stringify(before[k]) === JSON.stringify(after[k])) return false;
    if (k === 'pg_catalog.pg_statistic') {
      const was = new Set((before[k] as Rows).map(({ row }) => JSON.stringify(row)));
      const now = new Set((after[k] as Rows).map(({ row }) => JSON.stringify(row)));
      const moved = new Set([...(before[k] as Rows), ...(after[k] as Rows)].filter(({ row }) => !was.has(JSON.stringify(row)) || !now.has(JSON.stringify(row))).map(({ row }) => row.starelid));
      console.log('pg_statistic changed (ANALYZE), for relations', JSON.stringify([...moved]));
      return false;
    }
    if (k !== 'pg_catalog.pg_class' || JSON.stringify(transactional(before[k])) !== JSON.stringify(transactional(after[k]))) return true;
    const was = new Map((before[k] as Rows).map(({ row }) => [row.oid, row]));
    const moved = (after[k] as Rows).flatMap(({ row }) => {
      const old = was.get(row.oid) ?? {};
      const cols = IN_PLACE.filter((c) => JSON.stringify(old[c]) !== JSON.stringify(row[c]));
      return cols.length === 0 ? [] : [{ relname: row.relname, ...Object.fromEntries(cols.map((c) => [c, [old[c], row[c]]])) }];
    });
    console.log('pg_class changed in place only (VACUUM or ANALYZE):', JSON.stringify(moved));
    return false;
  });
}

test('a startup option saying dry run (PGOPTIONS -c ripresa.migrate_dry_run=on) leaves a real migrate run audited, its registration included, and its dry run still writes nothing (FD2c)', async ({ db, procs }) => {
  const bundle = await bundleWith(db, [{ name: 'fd2c audited', steps: [CREATE, FINISH] }]);
  const file = bundleFile(bundle);
  const q: Query = (sql, params) => db.query<AuditRow>(sql, params);
  try {
    const before = await mark(q);
    const was = await fingerprint(db);
    const dry = await cli(procs, db, ['migrate', '--dry-run', '--json'], { env: { RIPRESA_BUNDLE: file.path, ...DRY_OPTION } });
    expect({ code: dry.code, stderr: dry.stderr }).toEqual({ code: 0, stderr: '' });
    expect(changed(was, await fingerprint(db))).toEqual([]);
    const run = await cli(procs, db, ['migrate', '--json'], { env: { RIPRESA_BUNDLE: file.path, ...DRY_OPTION } });
    expect({ code: run.code, stderr: run.stderr }).toEqual({ code: 0, stderr: '' });
    const by = { actor: login(db), on_behalf_of: 'fd2_operator' };
    expect(await audited(q, before)).toEqual([
      registered(by, 'fd2c audited', 2),
      { action: 'migrate_step', ...by, details: { version: 2, step: 1, kind: 'tx', how: 'ran' } },
      { action: 'migrate_step', ...by, details: { version: 2, step: 2, kind: 'tx', how: 'ran' } },
      { action: 'migrate_apply', ...by, details: { version: 2, name: 'fd2c audited', checksum: bundle.migrations[1]!.checksum, steps: 2 } },
    ]);
  } finally {
    file.cleanup();
  }
});

test("the Python SDK's migrate with -c ripresa.migrate_dry_run=on in its DSN's startup options audits its registration and its steps, and its dry run writes nothing (FD2c)", { timeout: 180_000 }, async ({ db, python }) => {
  const file = bundleFile(await bundleWith(db, [{ name: 'fd2c python', steps: [CREATE, FINISH] }]));
  const q: Query = (sql, params) => db.query<AuditRow>(sql, params);
  // The SDK passes libpq its own startup options after the DSN's (connect_kwargs), so PGOPTIONS
  // never reaches it: the DSN's options parameter does, as a pooler's or a configured DSN's would.
  // (percent-encoded: libpq's URIs don't read + as a space, as URLSearchParams writes it).
  const dsn = `${db.directUrl}${db.directUrl.includes('?') ? '&' : '?'}options=${encodeURIComponent('-c ripresa.migrate_dry_run=on')}`;
  const env = { RIPRESA_DSN: dsn };
  try {
    const before = await mark(q);
    const was = await fingerprint(db);
    const dry = await python.run('migrator.py', ['--cli', 'migrate', '--json', '--dry-run', '--bundle', file.path], { env, timeoutMs: 150_000 });
    expect(dry.code, dry.process.output()).toBe(0);
    expect(changed(was, await fingerprint(db))).toEqual([]);
    const run = await python.run('migrator.py', ['--options', JSON.stringify({ bundle: file.path })], { env, timeoutMs: 150_000 });
    expect(run.code, run.process.output()).toBe(0);
    expect((await audited(q, before)).map((r) => `${r.action} ${r.actor}`)).toEqual(
      ['migrate_register', 'migrate_step', 'migrate_step', 'migrate_apply'].map((a) => `${a} ${login(db)}`),
    );
  } finally {
    file.cleanup();
  }
});

test('an adoption under PGOPTIONS -c ripresa.migrate_dry_run=on is audited, and its dry run with the same option changes no sequence (FD2c)', async ({ procs }) => {
  await withScratch(async (scratch) => {
    const files = engineSql().files;
    const owner = await scratch.session(true);
    for (const part of [files.filter((f) => !/^97[0-4]_/.test(f.name)), files.filter((f) => /^97[0-4]_/.test(f.name))]) {
      await owner.query('begin');
      for (const f of part) await owner.query(f.text);
      await owner.query('commit');
    }
    const admin = await scratch.session();
    const q: Query = async (sql, params) => (await admin.query(sql, params)).rows as AuditRow[];
    const sequence = async (): Promise<unknown[]> => (await admin.query('select last_value::text as v, is_called from ripresa.audit_seq_seq')).rows;
    await migratorLogins(scratch, ['adopter'], async ({ adopter }) => {
      await admin.query(`grant ${quoteIdent(scratch.owner)} to ${quoteIdent(adopter!.name)}`);
      const before = await mark(q);
      const was = await sequence();
      const dry = await cli(procs, null, ['migrate', '--role', scratch.owner, '--dry-run', '--json'], { url: adopter!.url, env: DRY_OPTION });
      expect({ code: dry.code, stderr: dry.stderr }).toEqual({ code: 0, stderr: '' });
      expect(await sequence()).toEqual(was);
      expect((await admin.query('select count(*)::int as n from ripresa.migrations')).rows).toEqual([{ n: 0 }]);
      const run = await cli(procs, null, ['migrate', '--role', scratch.owner, '--json'], { url: adopter!.url, env: DRY_OPTION });
      expect({ code: run.code, stderr: run.stderr }).toEqual({ code: 0, stderr: '' });
      expect(await audited(q, before)).toEqual([
        { action: 'migrate_adopt', actor: adopter!.name, on_behalf_of: 'fd2_operator', details: { version: BASE.version, name: BASE.name, checksum: BASE.checksum, protocol: 1 } },
      ]);
    });
  });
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
      registered(by, 'fd2 failing', 3),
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
    expect(interrupted).toEqual([registered(by, 'fd2 probe index', 2), start(1)]);
    const second = await cli(procs, db, ['migrate'], { env });
    expect({ code: second.code, stderr: second.stderr }).toEqual({ code: 0, stderr: '' });
    expect(await indexState(db, 'ripresa.fd2_tasks_probe')).toBe('valid');
    expect(await audited(q, before)).toEqual([
      registered(by, 'fd2 probe index', 2),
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
    const differ = changed(before, after);
    console.log('migrate dry-run fingerprint', JSON.stringify({ relations: Object.keys(before).length, changed: differ }));
    expect(differ).toEqual([]);
    expect(Object.keys(before)).toContain('ripresa.audit_seq_seq');
  } finally {
    partial.cleanup();
  }
});

const BASE = releaseBundle().migrations[0] as { version: number; name: string; checksum: string };

const chunk = (by: Pick<AuditRow, 'actor' | 'on_behalf_of'>, attempt: number): AuditRow => ({
  action: 'migrate_batch',
  ...by,
  details: { version: 2, step: 1, kind: 'batch', rows: 1, attempt },
});

test('the install into an empty database is audited in its own transaction, as the login that ran it (a member of the owner, with --role), not the shared owner (re-review D2-1)', async ({ procs }) => {
  await withScratch(async (scratch) => {
    const admin = await scratch.session();
    await migratorLogins(scratch, ['installer'], async ({ installer }) => {
      await admin.query(`grant ${quoteIdent(scratch.owner)} to ${quoteIdent(installer!.name)}`);
      const run = await cli(procs, null, ['migrate', '--role', scratch.owner, '--json'], { url: installer!.url, env: WHO });
      expect({ code: run.code, stderr: run.stderr }).toEqual({ code: 0, stderr: '' });
      expect((await admin.query('select action, actor, on_behalf_of, details from ripresa.audit order by seq')).rows).toEqual([
        { action: 'migrate_install', actor: installer!.name, on_behalf_of: 'fd2_operator', details: { protocol: 1, version: BASE.version, test: false } },
      ]);
    });
  });
});

test("a batch step's chunks keep their authors: login A commits a chunk and is killed, login B resumes, and each run's first committed chunk is audited as its login (re-review D2-1)", async ({ db, procs }) => {
  const batch: Step = {
    kind: 'batch',
    statement: `with n as materialized (select id from ripresa.fd2b_batch where not done order by id limit 1),
      gate as materialized (select pg_advisory_xact_lock(case when id = 2 then 818120 else 818121 end) from n)
      update ripresa.fd2b_batch t set done = true from n, gate where t.id = n.id`,
    locks: 'RowExclusiveLock',
    lock_budget_ms: 0,
    timeout_ms: 60_000,
  };
  const bundle = await bundleWith(db, [{ name: 'fd2b interrupted backfill', steps: [batch, FINISH] }]);
  const sum = bundle.migrations[1]!.checksum;
  const file = bundleFile(bundle);
  try {
    await withScratch(async (scratch) => {
      await scratch.install();
      const admin = await scratch.session();
      const owner = await scratch.session(true);
      const q: Query = async (sql, params) => (await admin.query(sql, params)).rows as AuditRow[];
      await owner.query('create table ripresa.fd2b_batch (id int primary key, done boolean not null default false); insert into ripresa.fd2b_batch (id) values (1), (2)');
      await admin.query('select pg_advisory_lock(818120)');
      await migratorLogins(scratch, ['first', 'second'], async ({ first, second }) => {
        await admin.query(`grant ${quoteIdent(scratch.owner)} to ${quoteIdent(first!.name)}, ${quoteIdent(second!.name)}`);
        const before = await mark(q);
        const p = await startCli(procs, null, ['migrate', '--role', scratch.owner], { url: first!.url, env: { RIPRESA_BUNDLE: file.path, RIPRESA_ON_BEHALF_OF: 'fd2b_first' } });
        try {
          const pid = await waitUntil(
            async () => (await admin.query<{ pid: number }>(
              "select pid from pg_stat_activity where datname = current_database() and application_name = 'ripresa-migrate' and wait_event_type = 'Lock' and query like '%fd2b_batch%'",
            )).rows[0]?.pid,
            'the second chunk blocks',
            { timeoutMs: 30_000 },
          );
          expect((await admin.query('select id, done from ripresa.fd2b_batch order by id')).rows).toEqual([{ id: 1, done: true }, { id: 2, done: false }]);
          p.signal('SIGKILL');
          await p.waitForExit();
          await waitUntil(async () => ((await admin.query('select 1 from pg_stat_activity where pid = $1', [pid])).rows.length === 0 ? true : undefined), 'the killed backend is gone');
          const a = { actor: first!.name, on_behalf_of: 'fd2b_first' };
          const register: AuditRow = { action: 'migrate_register', ...a, details: { version: 2, name: 'fd2b interrupted backfill', checksum: sum, steps: 2 } };
          expect(await audited(q, before)).toEqual([register, chunk(a, 1)]);
          await admin.query('select pg_advisory_unlock(818120)');
          const resumed = await cli(procs, null, ['migrate', '--role', scratch.owner, '--json'], { url: second!.url, env: { RIPRESA_BUNDLE: file.path, RIPRESA_ON_BEHALF_OF: 'fd2b_second' } });
          expect({ code: resumed.code, stderr: resumed.stderr }).toEqual({ code: 0, stderr: '' });
          const b = { actor: second!.name, on_behalf_of: 'fd2b_second' };
          expect(await audited(q, before)).toEqual([
            register,
            chunk(a, 1),
            chunk(b, 2),
            { action: 'migrate_step', ...b, details: { version: 2, step: 1, kind: 'batch', how: 'ran' } },
            { action: 'migrate_step', ...b, details: { version: 2, step: 2, kind: 'tx', how: 'ran' } },
            { action: 'migrate_apply', ...b, details: { version: 2, name: 'fd2b interrupted backfill', checksum: sum, steps: 2 } },
          ]);
        } finally {
          if (p.running) {
            p.signal('SIGKILL');
            await p.waitForExit();
          }
          await admin.query('select pg_advisory_unlock_all()');
        }
      });
    });
  } finally {
    file.cleanup();
  }
});

test('a registration is audited as its login, and a batch chunk rolled back takes its session marker with it, so the next committed chunk is audited, once (re-review D2-1)', async ({ db }) => {
  await db.query('create table ripresa.fd2b_rows (id int primary key, done boolean not null default false); insert into ripresa.fd2b_rows (id) values (1), (2), (3)');
  const batch: Step = {
    kind: 'batch',
    statement: 'update ripresa.fd2b_rows set done = true where id = (select min(id) from ripresa.fd2b_rows where not done)',
    locks: 'RowExclusiveLock',
    lock_budget_ms: 0,
    timeout_ms: 5_000,
  };
  const bundle = await bundleWith(db, [{ name: 'fd2b chunks', steps: [batch, FINISH] }]);
  const q: Query = (sql, params) => db.query<AuditRow>(sql, params);
  const before = await mark(q);
  const s = await db.session();
  await s.query("select set_config('ripresa.on_behalf_of', 'fd2b_sql', false)");
  await s.query('select ripresa.migrate_lock()');
  expect((await s.query<{ status: string }>('select status from ripresa.migrate_load($1::jsonb)', [JSON.stringify(bundle)])).rows.map((r) => r.status)).toEqual(['installed', 'registered']);
  // The first chunk rolls back, then two commit: only the first committed one is audited.
  for (const end of ['rollback', 'commit', 'commit']) {
    await s.query('begin');
    await s.query('select ripresa.migrate_begin(2, 1)');
    const ran = await s.query(batch.statement as string);
    expect((await s.query('select ripresa.migrate_done(2, 1, $1) as status', [ran.rowCount])).rows).toEqual([{ status: 'again' }]);
    await s.query(end);
  }
  await s.query('select ripresa.migrate_unlock()');
  const by = { actor: login(db), on_behalf_of: 'fd2b_sql' };
  expect(await audited(q, before)).toEqual([
    { action: 'migrate_register', ...by, details: { version: 2, name: 'fd2b chunks', checksum: bundle.migrations[1]!.checksum, steps: 2 } },
    chunk(by, 1),
  ]);
});

test('an adoption is audited as the login that adopted (a member of the owner, with --role), and its dry run writes nothing (re-review D2-1)', async ({ procs }) => {
  await withScratch(async (scratch) => {
    // An install from before E17, then 970 to 974 on their own (migrations/adopt.e2e.ts).
    const files = engineSql().files;
    const owner = await scratch.session(true);
    for (const part of [files.filter((f) => !/^97[0-4]_/.test(f.name)), files.filter((f) => /^97[0-4]_/.test(f.name))]) {
      await owner.query('begin');
      for (const f of part) await owner.query(f.text);
      await owner.query('commit');
    }
    const admin = await scratch.session();
    const q: Query = async (sql, params) => (await admin.query(sql, params)).rows as AuditRow[];
    const sequence = async (): Promise<unknown[]> => (await admin.query('select last_value::text as v, is_called from ripresa.audit_seq_seq')).rows;
    await migratorLogins(scratch, ['adopter'], async ({ adopter }) => {
      await admin.query(`grant ${quoteIdent(scratch.owner)} to ${quoteIdent(adopter!.name)}`);
      const before = await mark(q);
      const was = await sequence();
      const dry = await cli(procs, null, ['migrate', '--role', scratch.owner, '--dry-run', '--json'], { url: adopter!.url, env: WHO });
      expect({ code: dry.code, stderr: dry.stderr }).toEqual({ code: 0, stderr: '' });
      expect(await sequence()).toEqual(was);
      expect((await admin.query('select count(*)::int as n from ripresa.migrations')).rows).toEqual([{ n: 0 }]);
      const run = await cli(procs, null, ['migrate', '--role', scratch.owner, '--json'], { url: adopter!.url, env: WHO });
      expect({ code: run.code, stderr: run.stderr }).toEqual({ code: 0, stderr: '' });
      expect(await audited(q, before)).toEqual([
        { action: 'migrate_adopt', actor: adopter!.name, on_behalf_of: 'fd2_operator', details: { version: BASE.version, name: BASE.name, checksum: BASE.checksum, protocol: 1 } },
      ]);
    });
  });
});

test('a replacement is audited with both checksums, as its login, and a dry run of a registration or of a replacement changes no row, catalog or sequence (re-review D2-1)', async ({ db, procs }) => {
  const gate = (statement: string): Step => ({ kind: 'check', statement, message: 'fd2b gate', locks: 'AccessShareLock', lock_budget_ms: 0, timeout_ms: 5_000 });
  const broken = await bundleWith(db, [{ name: 'fd2b gated', steps: [CREATE, gate('select 1 where false'), FINISH] }]);
  const old = broken.migrations[1]!.checksum as string;
  const corrected = { version: 2, name: 'fd2b gated', replaces: [old], steps: [CREATE, gate('select 1'), FINISH] };
  const sum = await checksum(db, corrected);
  const fixed = releaseBundle();
  fixed.migrations.push({ ...corrected, checksum: sum });
  const files = [bundleFile(broken), bundleFile(fixed)];
  const q: Query = (sql, params) => db.query<AuditRow>(sql, params);
  const dryRun = async (path: string): Promise<void> => {
    const before = await fingerprint(db);
    const run = await cli(procs, db, ['migrate', '--dry-run', '--json'], { env: { RIPRESA_BUNDLE: path, ...WHO } });
    expect({ code: run.code, stderr: run.stderr }).toEqual({ code: 0, stderr: '' });
    const after = await fingerprint(db);
    expect(changed(before, after)).toEqual([]);
  };
  try {
    const before = await mark(q);
    await dryRun(files[0]!.path);
    expect((await cli(procs, db, ['migrate', '--json'], { env: { RIPRESA_BUNDLE: files[0]!.path, ...WHO } })).code).toBe(7);
    await dryRun(files[1]!.path);
    const run = await cli(procs, db, ['migrate', '--json'], { env: { RIPRESA_BUNDLE: files[1]!.path, ...WHO } });
    expect({ code: run.code, stderr: run.stderr }).toEqual({ code: 0, stderr: '' });
    const by = { actor: login(db), on_behalf_of: 'fd2_operator' };
    expect(await audited(q, before)).toEqual([
      { action: 'migrate_register', ...by, details: { version: 2, name: 'fd2b gated', checksum: old, steps: 3 } },
      { action: 'migrate_step', ...by, details: { version: 2, step: 1, kind: 'tx', how: 'ran' } },
      { action: 'migrate_fail', ...by, details: { version: 2, step: 2, kind: 'check', sqlstate: '55000' } },
      { action: 'migrate_replace', ...by, details: { version: 2, old_checksum: old, new_checksum: sum } },
      { action: 'migrate_step', ...by, details: { version: 2, step: 2, kind: 'check', how: 'ran' } },
      { action: 'migrate_step', ...by, details: { version: 2, step: 3, kind: 'tx', how: 'ran' } },
      { action: 'migrate_apply', ...by, details: { version: 2, name: 'fd2b gated', checksum: sum, steps: 3 } },
    ]);
  } finally {
    for (const f of files) f.cleanup();
  }
});

test('a nontx step recorded started whose cleanup_if finds nothing is set back to run again by the next run, which is audited for it (re-review D2-1)', async ({ db, procs }) => {
  const step: Step = {
    kind: 'nontx',
    statement: 'create index concurrently fd2b_probe on ripresa.tasks (queue, id)',
    verify: { index_valid: 'ripresa.fd2b_probe' },
    cleanup: 'drop index concurrently if exists ripresa.fd2b_probe',
    cleanup_effect: 'undoes',
    cleanup_if: { relation: 'ripresa.fd2b_probe' },
    locks: 'ShareUpdateExclusiveLock',
    lock_budget_ms: 0,
    timeout_ms: 600_000,
  };
  const bundle = await bundleWith(db, [{ name: 'fd2b restarted', steps: [step, FINISH] }]);
  const sum = bundle.migrations[1]!.checksum;
  const file = bundleFile(bundle);
  const q: Query = (sql, params) => db.query<AuditRow>(sql, params);
  try {
    const before = await mark(q);
    // A client that recorded the step started, then went away before its statement ran.
    const s = await db.session();
    await s.query("select set_config('ripresa.on_behalf_of', 'fd2b_sql', false)");
    await s.query('select ripresa.migrate_lock()');
    await s.query('select * from ripresa.migrate_load($1::jsonb)', [JSON.stringify(bundle)]);
    expect((await s.query('select step, phase from ripresa.migrate_next()')).rows).toEqual([{ step: 1, phase: 'run' }]);
    await s.query('select ripresa.migrate_started(2, 1)');
    await s.query('select ripresa.migrate_unlock()');
    const run = await cli(procs, db, ['migrate', '--json'], { env: { RIPRESA_BUNDLE: file.path, ...WHO } });
    expect({ code: run.code, stderr: run.stderr }).toEqual({ code: 0, stderr: '' });
    const sql = { actor: login(db), on_behalf_of: 'fd2b_sql' };
    const by = { actor: login(db), on_behalf_of: 'fd2_operator' };
    const nontx = { version: 2, step: 1, kind: 'nontx' };
    expect(await audited(q, before)).toEqual([
      { action: 'migrate_register', ...sql, details: { version: 2, name: 'fd2b restarted', checksum: sum, steps: 2 } },
      { action: 'migrate_start', ...sql, details: { ...nontx, attempt: 1 } },
      { action: 'migrate_reset', ...by, details: nontx },
      { action: 'migrate_start', ...by, details: { ...nontx, attempt: 2 } },
      { action: 'migrate_step', ...by, details: { ...nontx, how: 'ran' } },
      { action: 'migrate_step', ...by, details: { version: 2, step: 2, kind: 'tx', how: 'ran' } },
      { action: 'migrate_apply', ...by, details: { version: 2, name: 'fd2b restarted', checksum: sum, steps: 2 } },
    ]);
  } finally {
    file.cleanup();
  }
});
