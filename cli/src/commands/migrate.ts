// migrate [--dry-run] [--role <owner>] [--takeover] [--lock-wait-ms <ms>]: E17's migration loop,
// of which the CLI is the default runner (contract, "Upgrades and history (E17)").
//
// Behind the Migrator interface: a plan read from the catalog, then its application on a session
// of its own. A database without Ripresa is installed from the SQL files the CLI carries, in one
// transaction under an advisory lock, and the install records the bundle's base migration. Then,
// as on any install that has the machinery, the loop runs over the bundle the CLI carries
// (sql/migrations/bundle.json): the engine plans and records every step, and migrate-loop.ts runs
// them on the one session that holds the migration lock. The dry run lists every step not done,
// with its kind, locks, lock budget and estimate, in a transaction it rolls back. The SDKs'
// installer is no longer the CLI's: what installs and what upgrades are the engine's, here.

import { PROTOCOL, REQUIRED_FUNCTIONS, sqlstate } from 'ripresa/admin';

import type { CommandSpec } from '../args.ts';
import type { Ctx } from '../context.ts';
import { type Db, defaultOnBehalfOf } from '../db.ts';
import { engineBundle, engineSql } from '../engine-sql.ts';
import { CliError, EXIT, toCliError, usage } from '../errors.ts';
import { type LoadRow, type LoopResult, type PlanRow, runLoop, type StepEvent } from '../migrate-loop.ts';
import { duration, int, table } from '../output.ts';
import { warn } from '../warnings.ts';

export interface MigrationStep {
  /** A file the install runs (000_schemas.sql). */
  readonly id: string;
  readonly description: string;
}

export interface MigrationPlan {
  /**
   * install: a database without Ripresa, installed and then migrated; migrate: E17's loop over the
   * bundle, whose steps the engine hands out once the run holds the lock; refuse: this CLI can't
   * migrate the database, and `fix` says what to do.
   */
  readonly action: 'install' | 'migrate' | 'refuse';
  readonly summary: string;
  /** The install's files, in order; a loop's steps are listed by the dry run. */
  readonly steps: readonly MigrationStep[];
  /** What this CLI carries: the install's files and the bundle. */
  readonly sources: { readonly hash: string; readonly files: number; readonly origin: string; readonly bundle: string };
  readonly notes: readonly string[];
  readonly fix?: string;
}

export interface MigrationResult {
  /** installed (and migrated), migrated, none (nothing to run), or planned (a dry run). */
  readonly action: 'installed' | 'migrated' | 'none' | 'planned';
  readonly summary: string;
  readonly lock: LoopResult['lock'];
  /** migrate_load's rows: each migration of the bundle, then any the database has beyond it. */
  readonly migrations: readonly LoadRow[];
  /** The dry run's plan: every step not done. */
  readonly plan: readonly PlanRow[];
  /** What the run did, statement by statement, retries included. */
  readonly steps: readonly StepEvent[];
  readonly schema_version: number;
}

/** A normal CLI error with the attempts recorded before the run stopped. No statement text. */
export class MigrationFailure extends CliError {
  readonly steps: readonly StepEvent[];

  constructor(error: CliError, steps: readonly StepEvent[]) {
    super(error.kind, error.message, error.fix);
    this.steps = steps;
  }
}

export interface ApplyOptions {
  readonly dryRun: boolean;
  /** The owner, for a login that is a member of it: SET ROLE after connecting. */
  readonly role: string | undefined;
  readonly takeover: boolean;
  /** Who the audit names the run's actions for (the session's ripresa.on_behalf_of): RIPRESA_ON_BEHALF_OF, else the OS user. */
  readonly onBehalfOf?: string | undefined;
  readonly lockWaitMs: number;
  /** The first back-off after a retryable error (RIPRESA_MIGRATE_BACKOFF_MS, for tests). */
  readonly backoffMs?: number;
  readonly log: (line: string) => void;
}

/** Plans and applies what brings a database to the engine and the bundle this CLI carries. */
export interface Migrator {
  /** What to do, from the catalog: no lock, no change. */
  plan(db: Db): Promise<MigrationPlan>;
  /** Does it, or with dryRun lists the steps, on a session of `open`'s (no statement timeout) that holds the migration lock. */
  apply(plan: MigrationPlan, open: () => Promise<Db>, options: ApplyOptions): Promise<MigrationResult>;
}

/** The ripresa_v1 functions the CLI calls on top of the SDK's. */
export const CLI_FUNCTIONS: readonly string[] = [
  'hello', 'task_counts', 'list_tasks', 'task_detail', 'list_queues', 'list_workers', 'list_schedules', 'ready_versions',
  'maintenance_lag', 'role_map', 'cancel', 'resume', 'schedule', 'next_fire_times', 'preview_schedule', 'pause_schedule',
  'resume_schedule',
];

const PARTIAL_FIX = 'drop the ripresa and ripresa_v1 schemas and run `ripresa migrate` again (an install starts from a database without them), or point --url at another database';
const ADOPT_FIX = 'adopt it: run this release\'s sql/ripresa/970 to 974 on it once, as the owner, in one transaction (psql -1 -f 970_migrations.sql -f 971_migrate_lock.sql ...); the next `ripresa migrate` adopts it';
const OWNER_NOTE = 'the role that installs the engine owns it, and only the owner migrates; map application roles with ripresa_v1.configure_grants afterwards';

const CATALOG = `
select exists (select 1 from pg_namespace where nspname = 'ripresa') as has_ripresa,
       exists (select 1 from pg_namespace where nspname = 'ripresa_v1') as has_v1,
       exists (select 1 from pg_class as c join pg_namespace as n on n.oid = c.relnamespace
               where n.nspname = 'ripresa' and c.relname = 'installation') as has_installation,
       exists (select 1 from pg_proc as p join pg_namespace as n on n.oid = p.pronamespace
               where n.nspname = 'ripresa' and p.proname = 'machinery_version') as has_machinery`;

/** SET ROLE to the owner, as the loop's client does for a login that is a member of it. */
async function setRole(db: Db, role: string): Promise<void> {
  try {
    await db.client.query("select set_config('role', $1, false)", [role]);
  } catch (err) {
    const code = sqlstate(err);
    if (code === '42501') throw new CliError('permission', `can't set the role to ${role} at ${db.target.description}: ${(err as Error).message}`, `connect as a login that is a member of ${role}, or as ${role} itself without --role`);
    if (code === '22023' || code === '42704') throw usage(`--role ${role}: ${(err as Error).message}`, 'name the role that owns the ripresa and ripresa_v1 schemas');
    throw toCliError(err, db.target, 'command');
  }
}

/**
 * The install: every file this CLI carries, in one transaction, under the advisory key the SDKs'
 * installers take too, recording the source hash. The install records the bundle's base migration
 * itself. Returns false when another session installed the engine meanwhile.
 */
async function install(db: Db): Promise<boolean> {
  const sql = engineSql();
  const c = db.client;
  for (let attempt = 1; ; attempt += 1) {
    let file: string | undefined;
    try {
      await c.query('begin');
      await c.query("select pg_advisory_xact_lock(hashtext('ripresa.migrate'))");
      if ((await c.query<{ present: boolean }>("select exists (select 1 from pg_namespace where nspname in ('ripresa', 'ripresa_v1')) as present")).rows[0]?.present) {
        await c.query('commit');
        return false;
      }
      for (const f of sql.files) {
        file = f.name;
        await c.query(f.text);
      }
      file = undefined;
      await c.query('update ripresa.installation set source_hash = $1 where source_hash is null', [sql.hash]);
      await c.query('commit');
      return true;
    } catch (err) {
      await c.query('rollback').catch(() => undefined);
      const code = sqlstate(err);
      if ((code === '40001' || code === '40P01') && attempt < 5) continue;
      const mapped = toCliError(err, db.target, 'command');
      const what = `${file === undefined ? '' : `sql/ripresa/${file}: `}${err instanceof Error ? err.message : String(err)} (rolled back)`;
      if (mapped.kind === 'permission') {
        throw new CliError('permission', `can't install into ${db.target.description}: ${what}`,
          'run migrate as a role that may create schemas in this database (its owner, or one granted CREATE on it): that role becomes the engine\'s owner');
      }
      throw mapped.kind === 'internal' ? new CliError('internal', `the install into ${db.target.description} failed: ${what}`, mapped.fix) : mapped;
    }
  }
}

/** After a run: the engine speaks this CLI's protocol and has every function the CLI and its SDK call. */
async function checkEngine(db: Db): Promise<void> {
  const range = await db.one<{ min: number; max: number }>('select min, max from ripresa_v1.protocol_range()');
  if (!(range.min <= PROTOCOL && PROTOCOL <= range.max)) {
    throw new CliError('schema', `the engine at ${db.target.description} speaks protocols ${range.min} to ${range.max}; this CLI speaks ${PROTOCOL}`,
      'use the CLI of the release the database runs: its migrations go beyond this CLI\'s bundle');
  }
  const present = new Set((await db.query<{ name: string }>(
    "select p.proname as name from pg_proc as p join pg_namespace as n on n.oid = p.pronamespace where n.nspname = 'ripresa_v1'")).map((r) => r.name));
  const missing = [...new Set([...REQUIRED_FUNCTIONS, ...CLI_FUNCTIONS])].filter((f) => !present.has(f));
  if (missing.length > 0) {
    throw new CliError('schema', `the engine at ${db.target.description} lacks ripresa_v1.${missing.join(', ripresa_v1.')}, and no migration of the bundle restores it: a partial or altered install`,
      'drop the ripresa and ripresa_v1 schemas and run `ripresa migrate` again, or restore what is missing from this release\'s sql/ripresa');
  }
}

/** The engine's install and E17's loop over the bundle this CLI carries. */
export class EngineMigrator implements Migrator {
  async plan(db: Db): Promise<MigrationPlan> {
    const sql = engineSql();
    const sources = { hash: sql.hash, files: sql.files.length, origin: sql.origin, bundle: engineBundle().origin };
    const s = await db.one<{ has_ripresa: boolean; has_v1: boolean; has_installation: boolean; has_machinery: boolean }>(CATALOG);
    const refuse = (summary: string, fix: string): MigrationPlan => ({ action: 'refuse', summary, steps: [], sources, notes: [], fix });
    if (!s.has_ripresa && !s.has_v1) {
      return {
        action: 'install',
        summary: `install the Ripresa engine (protocol ${PROTOCOL}, sources ${sql.hash}): ${sql.files.length} files in one transaction, under an advisory lock, recording the bundle's base migration`,
        steps: sql.files.map((f) => ({ id: f.name, description: `run sql/ripresa/${f.name}` })),
        sources,
        notes: [OWNER_NOTE],
      };
    }
    if (!s.has_ripresa || !s.has_v1) return refuse('only one of the ripresa and ripresa_v1 schemas exists: a partial or foreign install', PARTIAL_FIX);
    if (!s.has_installation) return refuse("the database has Ripresa's schemas but no ripresa.installation table: a partial or foreign install", PARTIAL_FIX);
    if (!s.has_machinery) return refuse('the install predates migrations (E17): it has no ripresa.machinery_version()', ADOPT_FIX);
    const from = sources.bundle === 'this CLI' ? 'the bundle this CLI carries' : `the bundle of ${sources.bundle}`;
    return { action: 'migrate', summary: `migrate the Ripresa engine with ${from}`, steps: [], sources, notes: [] };
  }

  /**
   * Every exit closes the session the run opened (contract, "The loop", "Every exit cleans up"):
   * success, a stop, an error before or during a step, a failed dry run, the lock's deadline, a
   * lock taken in part, all through the one `finally` below, on an idle session, whose close the
   * server answers once it has ended it, its advisory locks released. SIGINT and SIGTERM go through
   * main.ts and stop.ts instead: the statement in flight canceled (its session ended if it hasn't
   * stopped within 1 s), ROLLBACK, migrate_unlock(), the close, and the session's end confirmed in
   * pg_stat_activity before the CLI exits 130 or 143. The error that ended the run is the one
   * reported, a failure to close added to it.
   */
  async apply(plan: MigrationPlan, open: () => Promise<Db>, o: ApplyOptions): Promise<MigrationResult> {
    if (plan.action === 'refuse') throw new CliError('schema', plan.summary, plan.fix);
    const db = await open();
    const events: StepEvent[] = [];
    let failure: unknown;
    try {
      // The engine audits every migration action it commits as session_user, for the session's
      // ripresa.on_behalf_of: set here for the session, over whatever its startup options said.
      if (o.onBehalfOf !== undefined) {
        try {
          await db.client.query("select set_config('ripresa.on_behalf_of', $1, false)", [o.onBehalfOf]);
        } catch (err) {
          throw toCliError(err, db.target, 'command');
        }
      }
      if (o.role !== undefined) await setRole(db, o.role);
      let installed = false;
      if (plan.action === 'install' && !o.dryRun) {
        installed = await install(db);
        o.log(installed ? `installed the Ripresa engine (protocol ${PROTOCOL}, sources ${plan.sources.hash}) into ${db.target.description}` : 'another session installed the engine meanwhile');
      }
      const loop = await runLoop(db.client, db.target, { events, bundle: engineBundle().text, dryRun: o.dryRun, takeover: o.takeover, lockWaitMs: o.lockWaitMs, log: o.log, ...(o.backoffMs === undefined ? {} : { backoffMs: o.backoffMs }) });
      // A dry run's pending steps may add what the check looks for.
      if (!o.dryRun || loop.plan.length === 0) await checkEngine(db);
      const applied = loop.loaded.filter((m) => ['registered', 'in progress', 'replaced'].includes(m.status)).length;
      const newer = loop.loaded.filter((m) => m.status === 'newer').map((m) => m.version);
      const beyond = newer.length > 0 ? `; the database has migrations beyond this bundle (${newer.join(', ')}): a newer release's` : '';
      const summary = o.dryRun
        ? `schema version ${loop.schemaVersion}: ${loop.plan.length === 0 ? 'nothing would run' : `${int(loop.plan.length)} step(s) not done, which the run takes in this order`}${beyond}`
        : applied > 0 ? `migrated to schema version ${loop.schemaVersion}: ${applied} migration(s) applied, ${int(events.length)} statement(s) run${beyond}`
          : `nothing to run: the database is at schema version ${loop.schemaVersion}${beyond}`;
      return {
        action: o.dryRun ? 'planned' : installed ? 'installed' : applied > 0 ? 'migrated' : 'none',
        summary, lock: loop.lock, migrations: loop.loaded, plan: loop.plan, steps: events, schema_version: loop.schemaVersion,
      };
    } catch (error) {
      failure = events.length === 0 ? error : new MigrationFailure(toCliError(error, db.target, 'command'), events);
      throw failure;
    } finally {
      const closing = await db.close();
      if (closing !== undefined) {
        const what = `closing the migration's session failed too (${closing instanceof Error ? closing.message : String(closing)}); the server ends it with the connection`;
        if (failure instanceof Error) failure.message += `; ${what}`;
        else warn(what);
      }
    }
  }
}

const LIMITS = { connectMs: 10_000, statementMs: 0, queryMs: 0, keepAliveMs: 10_000, idleInTransactionMs: 0 };

/** RIPRESA_MIGRATE_BACKOFF_MS: the first back-off after a retryable error, shorter for tests (like RIPRESA_BUNDLE, not for operators). */
function backoffFromEnv(env: NodeJS.ProcessEnv = process.env): number | undefined {
  const value = env.RIPRESA_MIGRATE_BACKOFF_MS;
  if (value === undefined || value === '') return undefined;
  if (!/^\d{1,5}$/.test(value) || Number(value) > 60_000) {
    throw usage('RIPRESA_MIGRATE_BACKOFF_MS must be an integer from 0 to 60000 (ms)', 'unset it: it is for tests, which shorten the back-off between a step\'s retries');
  }
  return Number(value);
}

export const migrateCommand: CommandSpec<Ctx> = {
  path: ['migrate'],
  summary: 'install the engine into an empty database, or run E17\'s migration loop over the bundle this CLI carries; --dry-run lists every step',
  flags: [
    { name: 'dry-run', type: 'bool', help: 'list every step not done with its kind, locks, lock budget and estimate, and change nothing' },
    { name: 'role', type: 'string', value: '<owner>', help: 'set the role to the engine\'s owner after connecting, for a login that is a member of it' },
    { name: 'takeover', type: 'bool', help: 'end a stuck session of the owner, or of this login role, that holds the migration lock, and take its place' },
    { name: 'lock-wait-ms', type: 'int', value: '<ms>', help: 'the one deadline for taking the migration lock, every call included, 0 to 3600000 (default 60000); 0 makes one try' },
  ],
  details: [
          'Only the owner of Ripresa\'s schemas migrates. A run stopped anywhere resumes with the next run: the engine records every step,',
      'and audits each action it commits as the login that ran it, for RIPRESA_ON_BEHALF_OF (else the OS user).',
    'Exit 0 migrated (or nothing to run), 3 the connection failed or was lost, 4 a database this CLI can\'t migrate (a partial install, one from',
    'before migrations, a bundle the engine refuses), 5 not the owner, 6 the migration lock is held, 7 a step failed (fix its cause and run again).',
  ].join('\n'),
  async run(ctx) {
    const dryRun = ctx.bool('dry-run');
    const role = ctx.str('role');
    if (role !== undefined && (role === '' || Buffer.byteLength(role) > 63)) throw usage('--role must name a role, 1 to 63 bytes', 'pass the name of the role that owns the ripresa and ripresa_v1 schemas');
    const lockWaitMs = ctx.int('lock-wait-ms', 0, 3_600_000, 60_000);
    // A takeover waits for the session it ends, which a deadline of 0 leaves no time for.
    if (lockWaitMs === 0 && ctx.bool('takeover')) throw usage('--takeover needs time to end the session that holds the migration lock: --lock-wait-ms 0 leaves none', 'give --lock-wait-ms more than 0 (the default is 60000)');
  // A takeover ends a session, an administrative action the engine audits; a dry run changes
  // nothing, so it never ends one (re-review D2b-1): refused before connecting.
  if (dryRun && ctx.bool('takeover')) throw usage('--dry-run with --takeover: a dry run changes nothing and ends no session', 'run the dry run without --takeover; to end a stuck session that holds the migration lock, run `ripresa migrate --takeover`');
          const backoffMs = backoffFromEnv();
      const onBehalfOf = defaultOnBehalfOf();
      if (onBehalfOf !== undefined && Buffer.byteLength(onBehalfOf) > 255) throw usage('RIPRESA_ON_BEHALF_OF (or the OS user name) must be at most 255 bytes: the audit names it for every migration action', 'set RIPRESA_ON_BEHALF_OF to who runs the migration, 1 to 255 bytes');
    const migrator: Migrator = new EngineMigrator();
    const db = await ctx.db({ hello: false });
    const plan = await migrator.plan(db);
    if (plan.action === 'refuse') {
      if (ctx.json) {
        ctx.emit({ dry_run: dryRun, plan, result: null });
        return EXIT.schema;
      }
      throw new CliError('schema', `can't migrate ${db.target.description}: ${plan.summary}`, plan.fix);
    }
    if (dryRun && plan.action === 'install') {
      // Nothing to lock or load yet: the install records every migration of the bundle.
      if (ctx.json) return ctx.emit({ dry_run: true, plan, result: null });
      ctx.out(`would ${plan.summary}, into ${db.target.description}:`);
      for (const step of plan.steps) ctx.out(`  ${step.description}`);
      for (const note of plan.notes) ctx.out(`note: ${note}`);
      ctx.out('nothing was changed (--dry-run)');
      return;
    }
    if (!ctx.json && dryRun) ctx.out(`would ${plan.summary}, at ${db.target.description}:`);
    const result = await migrator.apply(plan, () => ctx.open({ limits: LIMITS, applicationName: 'ripresa-migrate', onStop: 'select ripresa.migrate_unlock() as status' }),
      { dryRun, role, takeover: ctx.bool('takeover'), onBehalfOf, lockWaitMs, ...(backoffMs === undefined ? {} : { backoffMs }), log: ctx.json ? () => undefined : (line) => ctx.out(line) });
    if (ctx.json) return ctx.emit({ dry_run: dryRun, plan, result });
    if (dryRun) {
      if (result.plan.length > 0) {
        ctx.out(table(result.plan, [
          { header: 'STEP', value: (s) => `${s.version}.${s.step}` },
          { header: 'KIND', value: (s) => s.kind },
          { header: 'NEXT', value: (s) => s.next },
          { header: 'LOCKS', value: (s) => s.locks },
          { header: 'LOCK BUDGET', value: (s) => (s.lock_budget_ms === null ? '-' : duration(s.lock_budget_ms)), right: true },
          { header: 'TIMEOUT', value: (s) => (s.statement_timeout_ms === 0 ? 'none' : duration(s.statement_timeout_ms)), right: true },
          { header: 'ESTIMATE', value: (s) => duration(s.estimate_ms), right: true },
          { header: 'TRIED', value: (s) => (s.attempts + s.cleanups === 0 ? '-' : `${s.attempts} run(s), ${s.cleanups} cleanup(s)${s.last_error ? `: ${s.last_error.slice(0, 60)}` : ''}`) },
          { header: 'STATEMENT', value: (s) => s.statement.replace(/\s+/g, ' ').slice(0, 80) },
        ]));
      }
      ctx.out(result.summary);
      ctx.out('nothing was changed (--dry-run)');
      return;
    }
    ctx.out(result.summary);
    for (const note of plan.notes) ctx.out(`note: ${note}`);
  },
};

