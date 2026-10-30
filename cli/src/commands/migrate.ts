// migrate [--dry-run]: install the engine, or say why not, the way the SDKs' migrate does today.
//
// Behind the Migrator interface: a plan of steps, then their application. Today's installer plans
// one step per engine file, all run in one transaction under the SDKs' advisory lock, and refuses a
// partial, foreign or incompatible install (before 0.1 there are no upgrades). E17's engine-driven
// migration loop (docs/design/upgrades-and-history.md) slots in as another Migrator: the engine
// plans and records each step, and the CLI runs them, which is also how the partition maintainer's
// sidecar will drive it.

import { migrate, owned, PROTOCOL, REQUIRED_FUNCTIONS } from 'ripresa/admin';

import type { CommandSpec } from '../args.ts';
import type { Ctx } from '../context.ts';
import type { Db } from '../db.ts';
import { engineSql, withSqlDir } from '../engine-sql.ts';
import { CliError, EXIT, toCliError } from '../errors.ts';

export interface MigrationStep {
  readonly id: string;
  readonly description: string;
}

export interface MigrationPlan {
  /** install: steps to run; none: nothing to do; refuse: the database can't be migrated by this CLI. */
  readonly action: 'install' | 'none' | 'refuse';
  readonly summary: string;
  readonly steps: readonly MigrationStep[];
  /** What the database has now, when it has an engine. */
  readonly installed: { readonly protocols: readonly [number, number]; readonly source_hash: string | null } | null;
  /** What this CLI would install. */
  readonly sources: { readonly hash: string; readonly files: number; readonly origin: string };
  readonly notes: readonly string[];
  /** For refuse: how to get past it. */
  readonly fix?: string;
}

export interface MigrationResult {
  readonly action: 'installed' | 'none';
  readonly summary: string;
}

/** Plans and applies what brings a database to the engine this CLI carries. */
export interface Migrator {
  plan(db: Db): Promise<MigrationPlan>;
  /** `open` gives a connection for the steps, without statement timeouts. */
  apply(plan: MigrationPlan, open: () => Promise<Db>): Promise<MigrationResult>;
}

/** The ripresa_v1 functions the CLI calls on top of the SDK's. */
export const CLI_FUNCTIONS: readonly string[] = [
  'hello', 'task_counts', 'list_tasks', 'task_detail', 'list_queues', 'list_workers', 'list_schedules', 'ready_versions',
  'maintenance_lag', 'role_map', 'cancel', 'resume', 'schedule', 'next_fire_times', 'preview_schedule', 'pause_schedule',
  'resume_schedule',
];

const PARTIAL_FIX = 'drop the ripresa and ripresa_v1 schemas and run `ripresa migrate` again (before 0.1 there are no upgrades), or point --url at another database';

/** Today's installer: the SDKs' migrate (sdk/typescript/src/migrate.ts), with a plan first. */
export class SdkInstaller implements Migrator {
  async plan(db: Db): Promise<MigrationPlan> {
    const sql = engineSql();
    const sources = { hash: sql.hash, files: sql.files.length, origin: sql.origin };
    const state = await db.one<{ has_ripresa: boolean; has_v1: boolean; has_installation: boolean; functions: string[] }>(
      `select to_regnamespace('ripresa') is not null as has_ripresa, to_regnamespace('ripresa_v1') is not null as has_v1,
              to_regclass('ripresa.installation') is not null as has_installation,
              coalesce((select array_agg(p.proname::text order by p.proname) from pg_proc as p
                         where p.pronamespace = to_regnamespace('ripresa_v1')), '{}') as functions`);
    const refuse = (summary: string, installed: MigrationPlan['installed'] = null, fix = PARTIAL_FIX): MigrationPlan => ({
      action: 'refuse', summary, steps: [], installed, sources, notes: [], fix,
    });
    if (!state.has_ripresa && !state.has_v1) {
      return {
        action: 'install',
        summary: `install the Ripresa engine (protocol ${PROTOCOL}, sources ${sql.hash}): ${sql.files.length} files in one transaction, under an advisory lock`,
        steps: sql.files.map((f) => ({ id: f.name, description: `run sql/ripresa/${f.name}` })),
        installed: null,
        sources,
        notes: ['the role that runs it owns the engine; map application roles with ripresa_v1.configure_grants afterwards'],
      };
    }
    if (!state.has_ripresa || !state.has_v1) return refuse(`only one of the ripresa and ripresa_v1 schemas exists: a partial or foreign install`);
    if (!state.has_installation) return refuse("the database has Ripresa's schemas but no ripresa.installation table: a partial or foreign install");
    if (!state.functions.includes('protocol_range')) return refuse("the database has Ripresa's schemas without ripresa_v1.protocol_range(): a partial or foreign install");
    const range = await db.one<{ min: number; max: number }>('select min, max from ripresa_v1.protocol_range()');
    const hash = state.functions.includes('hello') ? (await db.hello().catch(() => null))?.source_hash ?? null : null;
    const installed = { protocols: [range.min, range.max] as const, source_hash: hash };
    if (!(range.min <= PROTOCOL && PROTOCOL <= range.max)) {
      return refuse(`the installed engine speaks protocols ${range.min} to ${range.max}; this CLI speaks ${PROTOCOL}`, installed,
        'use a CLI of the engine\'s release (before 0.1 there are no upgrades)');
    }
    const missing = [...new Set([...REQUIRED_FUNCTIONS, ...CLI_FUNCTIONS])].filter((f) => !state.functions.includes(f));
    if (missing.length > 0) {
      return refuse(`the installed engine lacks ripresa_v1.${missing.join(', ripresa_v1.')}`, installed,
        'before 0.1 there are no upgrades: install this release into a fresh database (or drop the ripresa and ripresa_v1 schemas first)');
    }
    const notes = hash !== null && hash !== sql.hash
      ? [`the installed sources (${hash}) differ from this CLI's (${sql.hash}): before 0.1 there are no upgrades, so migrate leaves them`]
      : [];
    return { action: 'none', summary: `the Ripresa engine is installed and compatible (protocols ${range.min} to ${range.max})`, steps: [], installed, sources, notes };
  }

  async apply(plan: MigrationPlan, open: () => Promise<Db>): Promise<MigrationResult> {
    if (plan.action !== 'install') return { action: 'none', summary: plan.summary };
    const db = await open();
    try {
      // One transaction, rerun whole after 40001 or 40P01, as App.migrate runs it.
      const installed = await withSqlDir((dir) => owned(() => migrate(db.client, { sqlDir: dir })));
      return installed
        ? { action: 'installed', summary: `installed the Ripresa engine (protocol ${PROTOCOL}, sources ${plan.sources.hash})` }
        : { action: 'none', summary: 'another session installed the engine meanwhile; it is compatible' };
    } catch (err) {
      // The SDK's migrate names the file that failed and keeps PostgreSQL's error as the cause.
      const cause = err instanceof Error && err.cause !== undefined ? err.cause : err;
      const mapped = toCliError(cause, db.target);
      const what = cause === err ? mapped.message : `${(err as Error).message} (rolled back)`;
      if (mapped.kind === 'permission') {
        throw new CliError('permission', `can't install into ${db.target.description}: ${what}`,
          'run migrate as a role that may create schemas in this database (its owner, or one granted CREATE on it): that role becomes the engine\'s owner');
      }
      throw cause === err || mapped.kind !== 'internal' ? mapped : new CliError('internal', `the install failed: ${what}`, mapped.fix);
    } finally {
      await db.close();
    }
  }
}

export const migrateCommand: CommandSpec<Ctx> = {
  path: ['migrate'],
  summary: 'install the engine into the database, or say why it can\'t; --dry-run lists what it would run',
  flags: [{ name: 'dry-run', type: 'bool', help: 'list what would run and change nothing' }],
  details: [
    'Before 0.1 there are no upgrades: migrate installs into a database without Ripresa, does nothing when the',
    'installed engine is compatible, and refuses (exit 4) a partial, foreign or incompatible one.',
  ].join('\n'),
  async run(ctx) {
    const migrator: Migrator = new SdkInstaller();
    const db = await ctx.db({ hello: false });
    const plan = await migrator.plan(db);
    const dryRun = ctx.bool('dry-run');
    if (plan.action === 'refuse') {
      if (ctx.json) {
        ctx.emit({ dry_run: dryRun, plan, result: null });
        return EXIT.schema;
      }
      throw new CliError('schema', `can't migrate ${db.target.description}: ${plan.summary}`, plan.fix);
    }
    const result = dryRun ? null : await migrator.apply(plan, () => ctx.open({ limits: { connectMs: 10_000, statementMs: 0, queryMs: 0, keepAliveMs: 10_000, idleInTransactionMs: 0 }, applicationName: 'ripresa-migrate' }));
    if (ctx.json) return ctx.emit({ dry_run: dryRun, plan, result });
    if (dryRun) {
      ctx.out(plan.action === 'install' ? `would ${plan.summary}, into ${db.target.description}:` : `${plan.summary}: nothing would run`);
      for (const step of plan.steps) ctx.out(`  ${step.description}`);
      for (const note of plan.notes) ctx.out(`note: ${note}`);
      ctx.out('nothing was changed (--dry-run)');
      return;
    }
    ctx.out(result?.action === 'installed' ? `${result.summary} into ${db.target.description}` : `${plan.summary}: nothing to do`);
    for (const note of plan.notes) ctx.out(`note: ${note}`);
  },
};
