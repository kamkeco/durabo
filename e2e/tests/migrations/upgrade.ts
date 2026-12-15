// The upgrade CI job (E17 Done-when 1, release gate 6; docs/design/upgrades-and-history.md, E, "The
// fleet run"), with the scope epics/STATUS.md decided: it reads its from-version from ci/upgrade-from,
// installs that version's engine into a database of its own, runs that version's Python and
// TypeScript workers on a workload while a producer enqueues and an analytics reader holds the tasks
// table, migrates with the current CLI (`durabo migrate`, its dry run first) over the current bundle
// plus the test-only DEMO migration, adds the current code's workers beside the old ones, drains, and
// checks: every task final as planned, no effect twice in one epoch (the ledger, e2e.fx), no wait
// behind the migration's locks past the declared budget (sampled), every hold within its step's
// budget, nothing left to run, and the schema equal to a fresh install of the current code plus the
// same migration.
//
// CI uses a git archive of the pinned release. Changes to sql/durabo or sql/migrations since
// that release require a new bundle step. Local and negative tests can also select HEAD to run
// the current engine and workers on both sides of the migration.
//
// The job collects its failures instead of throwing them, so the tests can show that a broken
// migration fails it (upgrade.e2e.ts).

import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, renameSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

import pg from 'pg';

import { type EngineSql, engineSql, installEngine, REPO_ROOT } from '../../fixtures/db.ts';
import { FX_DDL } from '../../support/ledger.ts';
import type { ManagedProcess, Processes } from '../../support/processes.ts';
import { sleep } from '../../support/wait.ts';
import { cli, json } from '../cli/helpers.ts';
import { withScratch } from '../security/helpers.ts';
import { type Bundle, bundleFile, DEMO, FINISH, releaseBundle, type Step } from './helpers.ts';

export const UPGRADE_FROM_FILE = join(REPO_ROOT, 'ci', 'upgrade-from');
/** What the job compares between the from-version and HEAD: the engine's SQL and its migrations. */
export const ENGINE_PATHS = ['sql/durabo', 'sql/migrations'] as const;
/** The workload's queues: parents on `waits`, children on `kids` (the e2e workers' E06 tasks). */
export const QUEUES = ['waits', 'kids'] as const;
/** Tasks enqueued before the fleet starts on a queue no worker serves: the active set a step meets. */
const IDLE_QUEUE = 'up_idle';
/**
 * The name every migrate CLI gives its sessions (its fallback application_name). The job's run names
 * its own after it and its database (`durabo-migrate-<database>`, through PGAPPNAME), and the
 * sampler filters by database and name before matching the measured CLI's run ID and backend.
 */
export const MIGRATOR = 'durabo-migrate';
/** lock_timeout's timer firing late, and the queued session waking, on a loaded machine (online.e2e.ts). */
export const TIMER_SLACK_MS = 50;
const FINAL = ['succeeded', 'failed', 'cancelled'];

function git(...args: string[]): string {
  return execFileSync('git', args, { cwd: REPO_ROOT, encoding: 'utf8', maxBuffer: 64 * 1024 * 1024, stdio: ['ignore', 'pipe', 'pipe'] }).trim();
}

/** ci/upgrade-from's one line (comments and blank lines aside), or DURABO_UPGRADE_FROM for a local run. */
export function upgradeFrom(): string {
  const env = process.env.DURABO_UPGRADE_FROM?.trim();
  if (env) return env;
  const lines = readFileSync(UPGRADE_FROM_FILE, 'utf8')
    .split('\n')
    .map((l) => l.trim())
    .filter((l) => l !== '' && !l.startsWith('#'));
  if (lines.length !== 1) throw new Error(`ci/upgrade-from must hold one line, HEAD or a commit or tag; it holds ${lines.length}`);
  return lines[0]!;
}

/** The message of a from-version whose engine SQL HEAD changed without a bundle step. */
export const engineChanged = (from: string): string =>
  `the engine SQL changed since ${from} without a new migration version in sql/migrations/bundle.json`;

/**
 * Why the job can't upgrade from `from`, or undefined when it can: HEAD always can; a commit or tag
 * can when the engine's SQL is the same in it as in this tree, or when this tree's bundle has a
 * migration the commit's lacks (a bundle step, which the job then runs and the schema comparison
 * checks). The tree is the working tree, so a local run counts its uncommitted edits.
 */
export function upgradeRefusal(from: string): { message: string; changed: string[] } | undefined {
  if (from === 'HEAD') return undefined;
  const sha = git('rev-parse', '--verify', '--quiet', `${from}^{commit}`);
  const changed = git('diff', '--name-only', sha, '--', ...ENGINE_PATHS)
    .split('\n')
    .filter((l) => l !== '');
  if (changed.length === 0) return undefined;
  let fromVersions: Set<number>;
  try {
    fromVersions = new Set((JSON.parse(git('show', `${sha}:sql/migrations/bundle.json`)) as Bundle).migrations.map((m) => Number(m.version)));
  } catch {
    return { message: `${from} has no migration bundle (sql/migrations/bundle.json): there is nothing to upgrade from`, changed };
  }
  if (releaseBundle().migrations.some((m) => !fromVersions.has(Number(m.version)))) return undefined;
  return { message: engineChanged(from), changed };
}

/** A tree the fleet's old workers and the old engine come from: this checkout for HEAD, else an archive. */
export interface Tree {
  readonly from: string;
  readonly root: string;
}

/**
 * The tree of `from`: this checkout for HEAD; else `git archive` of its engine, SDKs and e2e workers
 * under e2e/.e2e/upgrade-from/<sha>, made once, its Python SDK synced with uv, and its TypeScript
 * SDK's and e2e's node_modules this checkout's when their lock files match (else npm ci).
 */
export function fromTree(from: string): Tree {
  if (from === 'HEAD') return { from, root: REPO_ROOT };
  const sha = git('rev-parse', '--verify', `${from}^{commit}`);
  const archives = join(REPO_ROOT, 'e2e', '.e2e', 'upgrade-from');
  const root = join(archives, sha);
  if (existsSync(join(root, '.ready'))) return { from, root };
  // The guide and fleet tests can start together on a cold checkout. Publish a complete
  // archive in one rename so neither worker removes the other's files while it uses them.
  mkdirSync(archives, { recursive: true });
  const staging = mkdtempSync(`${root}-`);
  try {
    const tar = execFileSync('git', ['archive', '--format=tar', sha, 'sql', 'sdk/python', 'sdk/typescript', 'e2e/workers', 'e2e/support', 'e2e/package.json', 'e2e/package-lock.json'], {
      cwd: REPO_ROOT,
      maxBuffer: 1024 * 1024 * 1024,
    });
    execFileSync('tar', ['-x', '-C', staging], { input: tar });
    for (const dir of ['sdk/typescript', 'e2e']) {
      const lock = join(staging, dir, 'package-lock.json');
      const same = existsSync(lock) && readFileSync(lock, 'utf8') === readFileSync(join(REPO_ROOT, dir, 'package-lock.json'), 'utf8');
      if (same) symlinkSync(join(REPO_ROOT, dir, 'node_modules'), join(staging, dir, 'node_modules'));
      else execFileSync('npm', ['ci', '--ignore-scripts', '--no-audit', '--no-fund'], { cwd: join(staging, dir), stdio: 'pipe' });
    }
    writeFileSync(join(staging, '.ready'), `${sha}\n`);
    try {
      renameSync(staging, root);
    } catch (error) {
      if (!existsSync(join(root, '.ready'))) throw error;
    }
  } finally {
    rmSync(staging, { recursive: true, force: true });
  }
  return { from, root };
}

/** The engine's install script in `tree`: every file of its sql/durabo, in lexical order (fixtures/db.ts). */
export function treeSql(tree: Tree): EngineSql {
  if (tree.root === REPO_ROOT) return engineSql();
  const dir = join(tree.root, 'sql', 'durabo');
  const files = readdirSync(dir)
    .filter((n) => n.endsWith('.sql'))
    .sort()
    .map((name) => ({ name, text: readFileSync(join(dir, name), 'utf8') }));
  const digest = createHash('sha256');
  for (const f of files) digest.update(`${f.name}\0${f.text}\0`);
  return { files, hash: digest.digest('hex').slice(0, 16) };
}

const pythons = new Map<string, string>();

/** The interpreter of `tree`'s Python SDK virtualenv, synced from its lock file once per run. */
function pythonOf(tree: Tree): string {
  const known = pythons.get(tree.root);
  if (known !== undefined) return known;
  const sdk = join(tree.root, 'sdk', 'python');
  const venv = join(sdk, '.venv');
  execFileSync(process.env.DURABO_UV ?? 'uv', ['sync', '--frozen', '--quiet', '--python', '3.13'], { cwd: sdk, stdio: 'pipe', env: { ...process.env, UV_PROJECT_ENVIRONMENT: venv } });
  const python = join(venv, 'bin', 'python');
  pythons.set(tree.root, python);
  return python;
}

/** One of `tree`'s e2e workers (worker.py or worker.ts) on the workload's queues, once it is claiming. */
async function startWorker(procs: Processes, tree: Tree, sdk: 'python' | 'typescript', name: string, url: string): Promise<ManagedProcess> {
  const dir = join(tree.root, 'e2e', 'workers', sdk);
  const argv =
    sdk === 'python'
      ? [pythonOf(tree), join(dir, 'worker.py'), '--queues', QUEUES.join(','), '--concurrency', '4']
      : [process.execPath, join(dir, 'worker.ts'), '--queues', QUEUES.join(','), '--concurrency', '4'];
  return procs.spawn(name, argv, { cwd: dir, env: { DURABO_DSN: url, FX_URL: url }, ready: /durabo\.worker: worker \S+ started/, readyTimeoutMs: 120_000 });
}

/**
 * The schema of `durabo` and `durabo_v1` as sorted lines: relations other than partitions (a
 * bucket's partitions are data), their columns in order, indexes, constraints, triggers, policies,
 * sequences, types, functions with their definitions, views, event triggers, every ACL, and the
 * role map's rows (durabo.role_functions, which migrations extend).
 */
const CATALOG = `
with s as (select oid, nspname, nspacl from pg_catalog.pg_namespace where nspname in ('durabo', 'durabo_v1')),
r as (
  select c.oid, c.oid::regclass::text as name, c.relkind, c.relpersistence, c.reloptions, c.relacl, c.relrowsecurity
    from pg_catalog.pg_class as c
   where c.relnamespace in (select oid from s) and not c.relispartition and c.relkind in ('r', 'p', 'v', 'm', 'S', 'f', 'c'))
select line from (
  select format('schema %s acl %s', s.nspname, s.nspacl) as line from s
  union all
  select format('relation %s kind %s persistence %s options %s rls %s acl %s%s', r.name, r.relkind, r.relpersistence, r.reloptions, r.relrowsecurity, r.relacl,
           case when r.relkind = 'p' then ' partitioned by ' || pg_catalog.pg_get_partkeydef(r.oid) else '' end) from r
  union all
  select format('column %s #%s %s %s%s default %s identity %s generated %s', r.name,
           row_number() over (partition by a.attrelid order by a.attnum), a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod),
           case when a.attnotnull then ' not null' else '' end, pg_catalog.pg_get_expr(d.adbin, d.adrelid), a.attidentity, a.attgenerated)
    from r join pg_catalog.pg_attribute as a on a.attrelid = r.oid and a.attnum > 0 and not a.attisdropped
    left join pg_catalog.pg_attrdef as d on d.adrelid = a.attrelid and d.adnum = a.attnum
  union all
  select format('index %s valid %s', pg_catalog.pg_get_indexdef(i.indexrelid), i.indisvalid) from pg_catalog.pg_index as i join r on r.oid = i.indrelid
  union all
  select format('constraint %s on %s: %s', co.conname, r.name, pg_catalog.pg_get_constraintdef(co.oid)) from pg_catalog.pg_constraint as co join r on r.oid = co.conrelid
  union all
  select format('trigger %s enabled %s', pg_catalog.pg_get_triggerdef(t.oid), t.tgenabled) from pg_catalog.pg_trigger as t join r on r.oid = t.tgrelid
   where not t.tgisinternal and t.tgparentid = 0
  union all
  select format('policy %s on %s %s %s using %s check %s', po.polname, r.name, po.polcmd, po.polroles::regrole[],
           pg_catalog.pg_get_expr(po.polqual, po.polrelid), pg_catalog.pg_get_expr(po.polwithcheck, po.polrelid))
    from pg_catalog.pg_policy as po join r on r.oid = po.polrelid
  union all
  select format('sequence %s %s %s %s %s %s %s', q.seqrelid::regclass, q.seqtypid::regtype, q.seqstart, q.seqincrement, q.seqmin, q.seqmax, q.seqcycle)
    from pg_catalog.pg_sequence as q join r on r.oid = q.seqrelid
  union all
  select format('type %s %s %s', t.oid::regtype, t.typtype,
           coalesce((select string_agg(e.enumlabel, ',' order by e.enumsortorder) from pg_catalog.pg_enum as e where e.enumtypid = t.oid),
                    pg_catalog.format_type(t.typbasetype, t.typtypmod)))
    from pg_catalog.pg_type as t where t.typnamespace in (select oid from s) and t.typtype in ('e', 'd', 'r', 'm')
  union all
  select format('function %s security definer %s acl %s: %s', p.oid::regprocedure, p.prosecdef, p.proacl,
           case when p.prokind in ('f', 'p') then pg_catalog.pg_get_functiondef(p.oid) else p.prokind::text end)
    from pg_catalog.pg_proc as p where p.pronamespace in (select oid from s)
  union all
  select format('view %s: %s', r.name, pg_catalog.pg_get_viewdef(r.oid)) from r where r.relkind in ('v', 'm')
  union all
  select format('event trigger %s on %s %s enabled %s', e.evtname, e.evtevent, e.evtfoid::regprocedure, e.evtenabled) from pg_catalog.pg_event_trigger as e
   where e.evtfoid in (select p.oid from pg_catalog.pg_proc as p where p.pronamespace in (select oid from s))
  union all
  select format('role function %s %s', rf.role, rf.signature) from durabo.role_functions as rf
) as x order by line`;

export async function catalog(url: string): Promise<string[]> {
  const c = new pg.Client({ connectionString: url });
  c.on('error', () => {});
  await c.connect();
  try {
    // Every name qualified (regclass, regprocedure, regtype and the definitions print by search_path).
    await c.query('set search_path = pg_catalog');
    return (await c.query<{ line: string }>(CATALOG)).rows.map((r) => r.line);
  } finally {
    await c.end().catch(() => {});
  }
}

/** The object a CATALOG line describes: its kind and name, without its definition. */
export function objectOf(line: string): string {
  const m =
    /^(relation|sequence|type) (\S+)/.exec(line) ??
    /^(column) (\S+) #\d+ (\S+)/.exec(line) ??
    /^(index) CREATE (?:UNIQUE )?INDEX (\S+) ON (?:ONLY )?(\S+)/.exec(line) ??
    /^(constraint|policy) (\S+) on (\S+?):?(?: |$)/.exec(line) ??
    /^(trigger) CREATE (?:CONSTRAINT )?TRIGGER (\S+) .* ON (\S+)/.exec(line) ??
    /^(function) (.+?) security definer/.exec(line) ??
    /^(view) (\S+):/.exec(line) ??
    /^(event trigger) (\S+)/.exec(line) ??
    /^(role function) (\S+ \S+)/.exec(line) ??
    /^(schema) (\S+)/.exec(line);
  if (m === null) return line.slice(0, 80);
  const [, kind, name, owner] = m;
  return kind === 'column' ? `column ${name}.${owner}` : owner === undefined ? `${kind} ${name}` : `${kind} ${name} on ${owner}`;
}

/**
 * The objects of durabo and durabo_v1 in which an install of `from`'s engine SQL and one of this
 * tree's differ (CATALOG's lines, by kind and name), the refusal's second line: both installed into
 * scratch databases, before any fleet runs.
 */
async function differingObjects(from: string): Promise<string> {
  const sha = git('rev-parse', '--verify', `${from}^{commit}`);
  const names = git('ls-tree', '--name-only', `${sha}:sql/durabo`)
    .split('\n')
    .filter((n) => n.endsWith('.sql'))
    .sort();
  // git() trims; each file ends in one newline, as in the tree.
  const files = names.map((name) => ({ name, text: `${git('show', `${sha}:sql/durabo/${name}`)}\n` }));
  const digest = createHash('sha256');
  for (const f of files) digest.update(`${f.name}\0${f.text}\0`);
  const old: EngineSql = { files, hash: digest.digest('hex').slice(0, 16) };
  const [before, now] = await withScratch((a) =>
    withScratch(async (b) => {
      await installEngine(a.directUrl, old);
      await installEngine(b.directUrl, engineSql());
      return [await catalog(a.directUrl), await catalog(b.directUrl)] as const;
    }),
  );
  const inBefore = new Set(before);
  const inNow = new Set(now);
  const objects = [...new Set([...before.filter((l) => !inNow.has(l)), ...now.filter((l) => !inBefore.has(l))].map(objectOf))].sort();
  if (objects.length === 0) return 'no object of durabo or durabo_v1 differs between an install of the two engines: the edit is in data, comments or layout';
  const shown = objects.slice(0, 20).join(', ');
  return `objects that differ between an install of the two engines (${objects.length}): ${shown}${objects.length > 20 ? `, and ${objects.length - 20} more` : ''}`;
}

/** The job's settings: the defaults are the short run of the default suite. */
export interface JobOptions {
  readonly procs: Processes;
  readonly from: string;
  /** Steps run after DEMO's, before its finish: the negative tests' broken steps. */
  readonly extra?: readonly Step[];
  /** From's workers per SDK (default 1); one of each at HEAD joins them after the migration. */
  readonly workers?: number;
  /** How long the old fleet runs before the migration (default 3 s), and the mixed one after it (default 3 s). */
  readonly warmMs?: number;
  readonly mixedMs?: number;
  /** How long the drain may take (default 90 s). */
  readonly drainMs?: number;
  /** Tasks enqueued on a queue no worker serves before the fleet starts (default 2,000). */
  readonly seed?: number;
  /** The producer's pause between two enqueues (default 50 ms). */
  readonly everyMs?: number;
  /** Where to write the dry run's JSON (`durabo migrate --dry-run --json`), the upgrade guide's input. */
  readonly dryRunFile?: string;
  /**
   * Started with the job's database URL and the application_name of the run's migrator sessions just
   * before the migration (a test's blocker); the function it resolves to is awaited once the
   * migration has ended.
   */
  readonly alongside?: (url: string, migrator: string) => Promise<() => Promise<void>>;
}

interface Enqueue {
  readonly at: number;
  readonly ms: number;
  readonly lockMs: number;
}

export interface JobResult {
  readonly failures: string[];
  readonly stats: Record<string, unknown>;
}

interface CliPlanRow {
  readonly version: number;
  readonly step: number;
  readonly locks: string;
  readonly lock_budget_ms: number | null;
}

interface CliEvent {
  readonly run_id: string;
  readonly backend_pid: number;
  readonly version: number;
  readonly step: number;
  readonly status: string;
  /** The step's attempt in this run, which the CLI names in its one message's leading comment. */
  readonly attempt: number;
  /** A message step's one message, until its COMMIT or, for a failed attempt, its ROLLBACK. */
  readonly message_ms?: number;
}

/**
 * The leading comment the CLI starts a message step's one message with (docs/cli.md, migrate):
 * `/* durabo-migrate <version>.<step>#<attempt> <run_id> *\/`, which pg_stat_activity.query shows from its
 * first byte whatever the statement's length.
 */
const ATTEMPT = String.raw`^/\* durabo-migrate (\d+\.\d+#\d+) ([0-9a-f-]{36}) \*/`;

interface CliMigrate {
  readonly result: { readonly plan: readonly CliPlanRow[]; readonly steps: readonly CliEvent[]; readonly schema_version: number } | null;
}

/** The bundle the job migrates with: HEAD's release bundle plus DEMO (without its check, which the workload's new tasks would fail) and `extra`. */
async function jobBundle(url: string, extra: readonly Step[]): Promise<Bundle> {
  const bundle = releaseBundle();
  const steps = [...DEMO.filter((s) => s.kind !== 'check' && s !== FINISH), ...extra, FINISH];
  const migration = { version: Number(bundle.migrations.at(-1)?.version) + 1, name: 'e17 demo: the upgrade job', steps };
  const c = new pg.Client({ connectionString: url });
  c.on('error', () => {});
  await c.connect();
  try {
    const sum = (await c.query<{ sum: string }>('select durabo.migration_checksum($1::jsonb) as sum', [JSON.stringify(migration)])).rows[0]!.sum;
    bundle.migrations.push({ ...migration, checksum: sum });
  } finally {
    await c.end().catch(() => {});
  }
  return bundle;
}

async function connect(url: string, application: string): Promise<pg.Client> {
  const c = new pg.Client({ connectionString: url, application_name: application });
  c.on('error', () => {});
  await c.connect();
  return c;
}

const PROBE = `create schema e17_probe;
create function e17_probe.enqueue(p_queue text, p_task text, p_payload jsonb, out o_task_id uuid, out lock_ms double precision, out ms double precision)
language plpgsql as $$
declare t0 timestamptz := clock_timestamp(); t1 timestamptz;
begin
  -- The lock the migration's ALTER takes, alone first, so its wait is timed apart from the work.
  lock table durabo.tasks in row exclusive mode;
  t1 := clock_timestamp();
  select e.task_id into o_task_id from durabo_v1.enqueue(p_queue, p_task, p_payload) as e;
  lock_ms := 1000 * extract(epoch from t1 - t0);
  ms := 1000 * extract(epoch from clock_timestamp() - t0);
end $$`;

/** Runs the job once; returns what failed (nothing, when the upgrade is sound) and what it measured. */
export async function runUpgradeJob(o: JobOptions): Promise<JobResult> {
  const failures: string[] = [];
  const stats: Record<string, unknown> = { from: o.from };
  const refusal = upgradeRefusal(o.from);
  if (refusal !== undefined) {
    const objects = refusal.message === engineChanged(o.from) ? [await differingObjects(o.from)] : [];
    return { failures: [refusal.message, ...objects, `changed: ${refusal.changed.join(', ')}`], stats };
  }
  const tree = fromTree(o.from);
  const head: Tree = { from: 'HEAD', root: REPO_ROOT };
  return withScratch((job) =>
    withScratch(async (ref) => {
      await installEngine(job.directUrl, treeSql(tree));
      await installEngine(ref.directUrl, engineSql());
      const bundle = bundleFile(await jobBundle(ref.directUrl, o.extra ?? []));
      const env = { DURABO_BUNDLE: bundle.path };
      // This run's migrator: the migrate CLI below names its sessions so (PGAPPNAME), and the
      // sampler takes only this database's sessions of this name, within 63 bytes (NAMEDATALEN).
      const migrator = `${MIGRATOR}-${job.name}`.slice(0, 63);
      const admin = await connect(job.directUrl, 'e17-job');
      const workers: ManagedProcess[] = [];
      let stopped = false;
      let sampling = true;
      let reading = true;
      const enqueues: Enqueue[] = [];
      const produced: string[] = [];
      const planned = new Set<string>();
      const errors: string[] = [];
      // Different CLIs can share a database and PGAPPNAME. Match waits behind the measured
      // backend by PID, and its own waits by the run and attempt in the message and JSON event.
      const behind = new Map<number, { ms: number; query: string }>();
      const migratorWaits = new Map<string, { pid: number; run: string; attempt: string; ms: number }>();
      // The sampler's resolution: the longest gap between two of its looks while the migration ran.
      let migrating = false;
      let looked = 0;
      let resolution = 0;
      const loops: Promise<void>[] = [];
      try {
        await admin.query(FX_DDL);
        await admin.query(PROBE);
        for (const q of [...QUEUES, IDLE_QUEUE]) await admin.query('select durabo_v1.put_queue($1)', [q]);
        for (let left = o.seed ?? 2_000; left > 0; left -= 1_000) {
          await admin.query(
            "select count(*) from durabo_v1.enqueue_many((select jsonb_agg(jsonb_build_object('queue', $1::text, 'task', 'idle', 'payload', jsonb_build_object('i', g))) from generate_series(1, $2::int) as g))",
            [IDLE_QUEUE, Math.min(left, 1_000)],
          );
        }
        await admin.query('vacuum analyze durabo.tasks');

        // The old fleet.
        for (let i = 0; i < (o.workers ?? 1); i += 1) {
          workers.push(await startWorker(o.procs, tree, 'python', `from-python-${i}`, job.directUrl));
          workers.push(await startWorker(o.procs, tree, 'typescript', `from-ts-${i}`, job.directUrl));
        }
        // The producer: a parent with two children, and every eighth call a child that fails on purpose.
        loops.push(
          (async () => {
            const c = await connect(job.directUrl, 'e17-producer');
            try {
              for (let i = 0; !stopped; i += 1) {
                const [queue, task, payload] = i % 8 === 7 ? ['kids', 'kid', { n: i, fail: true }] : ['waits', 'fanout', { kids: [{ n: i }, { n: i + 1 }] }];
                const at = Date.now();
                try {
                  const row = (await c.query<{ o_task_id: string; lock_ms: number; ms: number }>('select * from e17_probe.enqueue($1, $2, $3::jsonb)', [queue, task, JSON.stringify(payload)])).rows[0]!;
                  enqueues.push({ at, ms: row.ms, lockMs: row.lock_ms });
                  produced.push(row.o_task_id);
                  if (task === 'kid') planned.add(row.o_task_id);
                } catch (error) {
                  errors.push(`enqueue: ${(error as { code?: string }).code ?? ''} ${(error as Error).message}`);
                }
                await sleep(o.everyMs ?? 50);
              }
            } finally {
              await c.end().catch(() => {});
            }
          })(),
        );
        // The sampler: every 10 ms, each session waiting on a lock the migration's session holds or
        // waits for ahead of it, and how long it has waited so far.
        loops.push(
          (async () => {
            const c = await connect(job.directUrl, 'e17-sampler');
            try {
              while (sampling) {
                if (!migrating) {
                  await sleep(10);
                  continue;
                }
                const rows = (await c.query<{ pid: number; ms: number; query: string }>(
                  `select m.pid, (1000 * extract(epoch from clock_timestamp() - l.waitstart))::float8 as ms, left(a.query, 200) as query
                     from pg_catalog.pg_locks as l join pg_catalog.pg_stat_activity as a on a.pid = l.pid
                     join pg_catalog.pg_stat_activity as m on m.pid = any (pg_catalog.pg_blocking_pids(l.pid))
                    where not l.granted and l.waitstart is not null
                      and m.datname = pg_catalog.current_database() and m.application_name = $1`,
                  [migrator],
                )).rows;
                if (!migrating) break;
                for (const r of rows) {
                  if (r.ms > (behind.get(r.pid)?.ms ?? 0)) behind.set(r.pid, r);
                }
                const own = (await c.query<{ pid: number; id: string; run: string; attempt: string; ms: number }>(
                  `select l.pid, l.pid || ':' || l.waitstart::text as id, m[1] as attempt, m[2] as run,
                          (1000 * extract(epoch from clock_timestamp() - l.waitstart))::float8 as ms
                     from pg_catalog.pg_locks as l join pg_catalog.pg_stat_activity as a on a.pid = l.pid
                     cross join lateral pg_catalog.regexp_match(a.query, $2) as m
                    where a.datname = pg_catalog.current_database() and a.application_name = $1 and not l.granted and l.waitstart is not null
                      and m is not null
                      and not exists (select 1 from pg_catalog.pg_locks as g where g.pid = l.pid and g.granted and g.locktype = 'relation'
                                      and g.mode in ('ShareLock', 'ShareRowExclusiveLock', 'ExclusiveLock', 'AccessExclusiveLock'))`,
                  [migrator, ATTEMPT],
                )).rows;
                if (!migrating) break;
                const at = performance.now();
                if (looked > 0) resolution = Math.max(resolution, at - looked);
                looked = at;
                for (const r of own) {
                  if (r.ms > (migratorWaits.get(r.id)?.ms ?? 0)) migratorWaits.set(r.id, r);
                }
                await sleep(10);
              }
            } finally {
              await c.end().catch(() => {});
            }
          })(),
        );
        await sleep(o.warmMs ?? 3_000);

        // The current CLI's dry run, then the migration, while an analytics reader holds the tasks
        // table for a second in every two.
        const dry = await cli(o.procs, job, ['migrate', '--dry-run', '--json'], { env, timeoutMs: 120_000 });
        if (dry.code !== 0) failures.push(`migrate --dry-run exited ${dry.code}: ${dry.stderr.trim().slice(-2000)}`);
        else if (o.dryRunFile !== undefined) writeFileSync(o.dryRunFile, dry.stdout);
        const plan = dry.code === 0 ? (json<CliMigrate>(dry).result?.plan ?? []) : [];
        const reader = (async () => {
          const c = await connect(job.directUrl, 'e17-analytics');
          try {
            while (reading) {
              await c.query('begin');
              await c.query('select count(*) from durabo.tasks');
              await sleep(1_000);
              await c.query('commit');
              await sleep(1_000);
            }
          } finally {
            await c.end().catch(() => {});
          }
        })();
        loops.push(reader);
        const along = o.alongside === undefined ? undefined : await o.alongside(job.directUrl, migrator);
        const t0 = Date.now();
        migrating = true;
        const run = await cli(o.procs, job, ['migrate', '--json'], { env: { ...env, PGAPPNAME: migrator }, timeoutMs: 600_000 });
        migrating = false;
        const t1 = Date.now();
        await along?.();
        reading = false;
        await reader;
        stats.migrateMs = t1 - t0;
        let events: readonly CliEvent[] = [];
        if (run.code === 0) {
          events = json<CliMigrate>(run).result?.steps ?? [];
        } else {
          failures.push(`migrate exited ${run.code}: ${run.stderr.trim().slice(0, 2000)}`);
          // A normal CLI error has a JSON envelope. A killed process may leave no complete output.
          try {
            events = (JSON.parse(run.stderr) as { steps?: CliEvent[] }).steps ?? [];
          } catch {
            // The exit and raw diagnostic above still fail the job.
          }
        }
        const slowestWait = (events[0] && behind.get(events[0].backend_pid)) ?? { ms: 0, query: '' };

        // The mixed fleet: one worker of each SDK at HEAD beside the old ones.
        workers.push(await startWorker(o.procs, head, 'python', 'head-python', job.directUrl));
        workers.push(await startWorker(o.procs, head, 'typescript', 'head-ts', job.directUrl));
        await sleep(o.mixedMs ?? 3_000);
        stopped = true;
        await loops[0];

        // The drain.
        const deadline = Date.now() + (o.drainMs ?? 90_000);
        let open = -1;
        while (Date.now() < deadline) {
          open = (await admin.query<{ n: number }>('select count(*)::int as n from durabo_test.tasks where queue = any ($1) and state <> all ($2)', [QUEUES, FINAL])).rows[0]!.n;
          if (open === 0) break;
          await sleep(250);
        }
        sampling = false;
        await Promise.all(loops);
        if (open !== 0) failures.push(`${open} task(s) of the workload not final ${o.drainMs ?? 90_000} ms after the producer stopped`);
        for (const w of workers) {
          if (!w.running) failures.push(`worker ${w.name} exited during the run (${w.status()}): ${w.tail(10)}`);
          else await w.terminate({ timeoutMs: 15_000 });
        }
        failures.push(...errors);

        // Every task final as planned.
        const tasks = (await admin.query<{ id: string; task: string; state: string }>('select id::text, task, state from durabo_test.tasks where queue = any ($1)', [QUEUES])).rows;
        const byId = new Map(tasks.map((t) => [t.id, t]));
        const unplanned = tasks.filter((t) => FINAL.includes(t.state) && t.state !== 'succeeded' && !planned.has(t.id));
        if (unplanned.length > 0) failures.push(`${unplanned.length} task(s) ended other than succeeded without being planned to: ${unplanned.slice(0, 5).map((t) => `${t.task} ${t.id} ${t.state}`).join(', ')}`);
        const missed = [...planned].filter((id) => byId.get(id)?.state !== 'failed' && byId.get(id) !== undefined && FINAL.includes(byId.get(id)!.state));
        if (missed.length > 0) failures.push(`${missed.length} planned failure(s) didn't fail: ${missed.slice(0, 5).join(', ')}`);
        const lost = produced.filter((id) => !byId.has(id));
        if (lost.length > 0) failures.push(`${lost.length} enqueued task(s) not found: ${lost.slice(0, 5).join(', ')}`);

        // The ledger: no effect twice in one epoch, and none in two epochs without a lost lease between.
        const twice = (await admin.query<{ effect: string; phase: string; attempt: string; n: number }>(
          'select effect, phase, attempt::text, count(*)::int as n from e2e.fx group by 1, 2, 3 having count(*) > 1 order by 1 limit 5',
        )).rows;
        if (twice.length > 0) failures.push(`effects recorded twice in one epoch: ${twice.map((r) => `${r.effect} ${r.phase} epoch ${r.attempt} ×${r.n}`).join(', ')}`);
        const again = (await admin.query<{ effect: string; epochs: number }>(
          `select f.effect, count(distinct f.attempt)::int as epochs from e2e.fx as f
            where f.phase = 'done' and not exists (select 1 from durabo_test.attempts as a where a.task_id::text = f.task_id and a.outcome = 'lost')
            group by 1 having count(distinct f.attempt) > 1 order by 1 limit 5`,
        )).rows;
        if (again.length > 0) failures.push(`effects run again in a later epoch without a lost lease: ${again.map((r) => `${r.effect} in ${r.epochs} epochs`).join(', ')}`);

        // Locks: each hold within its step's budget, and no wait behind the migration past the
        // largest budget, plus the longest hold, plus the timer's lateness. Every attempt of a step
        // sent as one message counts, failed ones included (re-review D2b-2): a failed attempt holds
        // its lock until its ROLLBACK, which its message_ms runs to. An attempt's hold is its message
        // less the lock waits of the same invocation and attempt (by the message's leading
        // comment, never by counting transactions: D2b-3) while the session held nothing that blocks
        // writes (behind the analytics reader, up to lock_timeout = the budget): those block no
        // enqueue. The measurement's resolution is the sampler's interval (`resolution`, the longest
        // gap between two looks during the migration, about 10 ms plus two queries): a wait shorter
        // than that may go unseen, and a wait seen is seen up to that much before its end, so a hold
        // is over-counted by less than that per wait, never under-counted.
        const budgets = plan.filter((p) => p.lock_budget_ms !== null && p.lock_budget_ms > 0);
        let maxHold = 0;
        const holds: { step: string; attempt: number; status: string; messageMs: number; waitMs: number; holdMs: number }[] = [];
        for (const p of budgets) {
          const key = `${p.version}.${p.step}`;
          for (const e of events.filter((x) => x.version === p.version && x.step === p.step && x.message_ms !== undefined)) {
            const id = `${key}#${e.attempt}`;
            const message = e.message_ms!;
            const wait = [...migratorWaits.values()].filter((w) => w.pid === e.backend_pid && w.run === e.run_id && w.attempt === id).reduce((sum, w) => sum + w.ms, 0);
            const hold = Math.max(0, message - wait);
            holds.push({ step: key, attempt: e.attempt, status: e.status, messageMs: message, waitMs: wait, holdMs: hold });
            maxHold = Math.max(maxHold, hold);
            const how = /^[0-9A-Z]{5}$/.test(e.status) ? `which failed with ${e.status}` : `which committed (${e.status})`;
            if (hold > p.lock_budget_ms!) {
              failures.push(
                `step ${key} held its ${p.locks} for ${hold.toFixed(0)} ms, past its lock budget of ${p.lock_budget_ms} ms, in attempt ${e.attempt}, ${how} ` +
                  `(its message took ${message.toFixed(0)} ms, ${wait.toFixed(0)} of them waiting for a lock while holding none that blocks writes; ` +
                  `the sampler looked every ${resolution.toFixed(0)} ms at most, the measurement's resolution)`,
              );
            }
          }
        }
        stats.resolutionMs = resolution;
        const maxBudget = Math.max(0, ...budgets.map((p) => p.lock_budget_ms!));
        const during = enqueues.filter((e) => e.at >= t0 && e.at <= t1);
        const slowestEnqueue = Math.max(0, ...during.map((e) => e.lockMs));
        const bound = maxBudget + maxHold + TIMER_SLACK_MS;
        if (slowestEnqueue > bound) failures.push(`an enqueue waited ${slowestEnqueue.toFixed(0)} ms for its lock during the migration, past ${bound.toFixed(0)} ms (the largest lock budget ${maxBudget} ms, the longest hold ${maxHold.toFixed(0)} ms and ${TIMER_SLACK_MS} ms)`);
        if (slowestWait.ms > bound) failures.push(`a session waited ${slowestWait.ms.toFixed(0)} ms behind the migration's locks, past ${bound.toFixed(0)} ms: ${slowestWait.query}`);
        if (run.code === 0 && during.length === 0) failures.push('no enqueue ran while the migration did');
        Object.assign(stats, { tasks: tasks.length, planned: planned.size, enqueues: enqueues.length, during: during.length, slowestEnqueue, slowestWait: slowestWait.ms, maxHold, maxBudget, holds, steps: events.length });

        // Nothing left to run, and the schema a fresh install of HEAD plus the same migration has.
        if (run.code === 0) {
          const after = await cli(o.procs, job, ['migrate', '--dry-run', '--json'], { env, timeoutMs: 120_000 });
          const left = after.code === 0 ? (json<CliMigrate>(after).result?.plan.length ?? 0) : -1;
          if (left !== 0) failures.push(`after the migration the dry run ${left < 0 ? `exited ${after.code}: ${after.stderr.trim().slice(-500)}` : `lists ${left} step(s)`}`);
          const fresh = await cli(o.procs, ref, ['migrate', '--json'], { env, timeoutMs: 120_000 });
          if (fresh.code !== 0) failures.push(`migrating the fresh install exited ${fresh.code}: ${fresh.stderr.trim().slice(-2000)}`);
          else {
            const [upgraded, reference] = [await catalog(job.directUrl), await catalog(ref.directUrl)];
            const a = new Set(upgraded);
            const b = new Set(reference);
            const onlyUp = upgraded.filter((l) => !b.has(l));
            const onlyRef = reference.filter((l) => !a.has(l));
            stats.catalogLines = upgraded.length;
            if (onlyUp.length + onlyRef.length > 0) {
              failures.push(
                `the upgraded schema differs from a fresh install of HEAD plus the same migration: ${onlyUp.length} line(s) only after the upgrade, ${onlyRef.length} only in the fresh install: ` +
                  [...onlyUp.slice(0, 5).map((l) => `+ ${l.slice(0, 300)}`), ...onlyRef.slice(0, 5).map((l) => `- ${l.slice(0, 300)}`)].join(' | '),
              );
            }
          }
          const open = (await admin.query<{ n: number }>(
            `select count(*)::int as n from pg_catalog.pg_proc where pronamespace in ('durabo'::regnamespace, 'durabo_v1'::regnamespace) and has_function_privilege('public', oid, 'execute')`,
          )).rows[0]!.n;
          if (open > 0) failures.push(`${open} engine function(s) PUBLIC may execute after the upgrade`);
        }
        return { failures, stats };
      } finally {
        stopped = true;
        sampling = false;
        reading = false;
        await Promise.allSettled(loops);
        for (const w of workers) if (w.running) await w.terminate({ timeoutMs: 15_000 }).catch(() => {});
        await admin.end().catch(() => {});
        bundle.cleanup();
      }
    }),
  );
}
