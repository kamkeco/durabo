// doctor's checks. Each says ok, warn, problem or skip, what it saw, and for anything not ok a
// specific fix. docs/cli.md lists them with the broken setups the e2e tests seed for each.

import { randomBytes } from 'node:crypto';

import { PROTOCOL, REQUIRED_FUNCTIONS } from 'ripresa/admin';

import type { Db } from '../db.ts';
import { CliError, toCliError } from '../errors.ts';
import { duration, encodeCursor, int, time } from '../output.ts';
import { CLI_FUNCTIONS } from './migrate.ts';
import { LIVE_MS, maintenanceLag, overdue } from './overview.ts';
import { engineBundle } from "../engine-sql.ts";

export type Status = 'ok' | 'warn' | 'problem' | 'skip';

export interface CheckResult {
  readonly check: string;
  readonly status: Status;
  readonly summary: string;
  readonly details: readonly string[];
  readonly fix?: string;
}

export interface Facts {
  readonly versionNum: number;
  readonly version: string;
  readonly role: string;
  readonly superuser: boolean;
  readonly owner: string | null;
  readonly hasRipresa: boolean;
  readonly hasV1: boolean;
  readonly usage: boolean;
  readonly functions: readonly string[];
  readonly serverPort: number | null;
  readonly clientPort: number;
  /** The engine answered hello with a range including this CLI's protocol. */
  engine: boolean;
  /** The role may call the CLI's reads (observer or administrator). */
  reads: boolean;
}

const SKIP_ENGINE = 'needs a working engine (see engine)';
const SKIP_READS = 'needs the observer or administrator role (see privileges)';
export const TICK_LAG_MS = 30_000;
export const RETENTION_LAG_MS = 3_600_000;
/** The quarantine check's bound: ten pages of 1,000 schedules, each page a call within its budget. */
export const SCHEDULE_PAGES = 10;
const GRANT_FIX = (role: string) => `as the engine's owner: select * from ripresa_v1.configure_grants('{"observer": ["${role}"]}') (or "administrator" to act too)`;

const result = (check: string, status: Status, summary: string, details: readonly string[] = [], fix?: string): CheckResult =>
  fix === undefined ? { check, status, summary, details } : { check, status, summary, details, fix };

export async function gatherFacts(db: Db, clientPort: number): Promise<Facts> {
  const f = await db.one<{
    version_num: number; version: string; role: string; superuser: boolean; owner: string | null; has_ripresa: boolean;
    has_v1: boolean; usage: boolean | null; functions: string[]; server_port: number | null;
  }>(`select current_setting('server_version_num')::int as version_num, current_setting('server_version') as version,
             current_user::text as role, coalesce((select r.rolsuper from pg_roles as r where r.rolname = current_user), false) as superuser,
             (select pg_get_userbyid(n.nspowner)::text from pg_namespace as n where n.nspname = 'ripresa_v1') as owner,
             to_regnamespace('ripresa') is not null as has_ripresa, to_regnamespace('ripresa_v1') is not null as has_v1,
             case when to_regnamespace('ripresa_v1') is not null then has_schema_privilege(to_regnamespace('ripresa_v1'), 'usage') end as usage,
             coalesce((select array_agg(p.proname::text) from pg_proc as p where p.pronamespace = to_regnamespace('ripresa_v1')), '{}') as functions,
             inet_server_port() as server_port`);
  return {
    versionNum: f.version_num, version: f.version, role: f.role, superuser: f.superuser, owner: f.owner, hasRipresa: f.has_ripresa,
    hasV1: f.has_v1, usage: f.usage === true, functions: f.functions, serverPort: f.server_port, clientPort, engine: false, reads: false,
  };
}

export function checkVersion(f: Facts): CheckResult {
  const major = Math.floor(f.versionNum / 10_000);
  if (major >= 15 && major <= 18) return result('postgres', 'ok', `PostgreSQL ${f.version} (15 to 18 supported)`);
  return result('postgres', 'problem', `PostgreSQL ${f.version} is outside the supported 15 to 18`, [],
    major < 15 ? 'upgrade PostgreSQL to 15 or later (pg_upgrade, or a dump and restore)' : 'use PostgreSQL 15 to 18: this release isn\'t tested on newer servers');
}

export async function checkEngine(db: Db, f: Facts): Promise<CheckResult> {
  const reinstall = 'drop the ripresa and ripresa_v1 schemas and run `ripresa migrate`, which installs the engine into a database without them';
  if (!f.hasRipresa && !f.hasV1) return result('engine', 'problem', 'no Ripresa engine in this database', [], 'install it with `ripresa migrate` (`--dry-run` lists what it runs)');
  if (!f.hasRipresa || !f.hasV1) return result('engine', 'problem', 'only one of the ripresa and ripresa_v1 schemas exists: a partial or foreign install', [], reinstall);
  if (!f.functions.includes('hello')) return result('engine', 'problem', 'ripresa_v1 has no hello(): a partial or foreign install', [], reinstall);
  if (!f.usage && !f.superuser) return result('engine', 'skip', `role ${f.role} can't use ripresa_v1, so the engine can't be asked (see privileges)`);
  let hello;
  try {
    hello = await db.hello();
  } catch (err) {
    const e = toCliError(err, db.target);
    if (e.kind === 'permission') return result('engine', 'skip', `role ${f.role} can't call hello(), so the engine can't be asked (see privileges)`);
    if (e.kind === 'schema') return result('engine', 'problem', e.message, [], 'an older engine: run `ripresa migrate` as its owner, which upgrades it; a newer one: use the CLI of its release');
    throw e;
  }
  const missing = [...new Set([...REQUIRED_FUNCTIONS, ...CLI_FUNCTIONS])].filter((name) => !f.functions.includes(name));
  if (missing.length > 0) {
    return result('engine', 'problem', `the engine lacks functions this CLI and the SDKs call: ripresa_v1.${missing.join(', ripresa_v1.')}`, [],
      `an older release: run \`ripresa migrate\` as the engine's owner, which upgrades it; a partial install: ${reinstall}`);
  }
  f.engine = true;
  return result('engine', 'ok', `installed, protocols ${hello.min} to ${hello.max} (this CLI speaks ${PROTOCOL}), sources ${hello.source_hash ?? 'unrecorded'}${hello.test_install ? ', a test install' : ''}`);
}

/**
 * Names configure_grants's mapping still holds for roles dropped since, for a caller that can read
 * the mapping (the owner, a superuser); none for anyone else, whose role_map() skips them.
 */
async function droppedGrantees(db: Db, f: Facts): Promise<Array<{ role: string; grantee: string }>> {
  if (!f.hasRipresa) return [];
  const { readable } = await db.one<{ readable: boolean }>(`select case when has_schema_privilege('ripresa', 'usage')
    then coalesce(has_table_privilege(to_regclass('ripresa.role_grantees'), 'select'), false) else false end as readable`);
  if (!readable) return [];
  return db.query(`select g.role, g.grantee from ripresa.role_grantees as g
                    where not exists (select 1 from pg_roles as r where r.rolname = g.grantee) order by 1, 2`);
}

export async function checkPrivileges(db: Db, f: Facts): Promise<CheckResult> {
  const own = await callerPrivileges(db, f);
  const dropped = own.status === 'skip' ? [] : await droppedGrantees(db, f);
  if (dropped.length === 0) return own;
  return result('privileges', 'problem',
    `the role mapping names ${dropped.length === 1 ? 'a role that no longer exists' : `${dropped.length} roles that no longer exist`}: ${[...new Set(dropped.map((g) => g.grantee))].join(', ')}`,
    [...dropped.map((g) => `${g.role}: ${g.grantee} (dropped)`), `also: ${own.summary}`, ...own.details],
    `as the engine's owner, re-run select * from ripresa_v1.configure_grants('{}'), which forgets dropped roles; until then a role created under one of these names gets their Ripresa roles at the next configure_grants or install${own.fix === undefined ? '' : `. Also: ${own.fix}`}`);
}

async function callerPrivileges(db: Db, f: Facts): Promise<CheckResult> {
  if (!f.hasV1) return result('privileges', 'skip', SKIP_ENGINE);
  if (f.superuser || f.role === f.owner) {
    f.reads = f.engine;
    return result('privileges', 'warn', `connected as ${f.superuser ? 'superuser' : 'the engine\'s owner'} ${f.role}, which can call everything`, [],
      'run the CLI day to day as a role mapped to observer (reads) or administrator (reads and actions) with ripresa_v1.configure_grants');
  }
  if (!f.usage) {
    return result('privileges', 'problem', `role ${f.role} can use nothing in ripresa_v1: it isn't mapped to any Ripresa role`, [], GRANT_FIX(f.role));
  }
  if (!f.functions.includes('role_map')) return result('privileges', 'skip', SKIP_ENGINE);
  let rows: Array<{ role: string; signature: string; installed: boolean; mapped: boolean; granted: boolean | null }>;
  try {
    rows = await db.query(`select m.role, m.signature, m.installed, m.mapped,
                                  case when m.installed then has_function_privilege(to_regprocedure('ripresa_v1.' || m.signature), 'execute') end as granted
                             from ripresa_v1.role_map() as m`);
  } catch (err) {
    if (err instanceof CliError && err.kind === 'permission') {
      return result('privileges', 'problem', `role ${f.role} has USAGE on ripresa_v1 but can't call role_map(): its grants predate this release`, [],
        'as the engine\'s owner, re-apply the role map: select * from ripresa_v1.configure_grants(\'{}\')');
    }
    throw err;
  }
  const held = [...new Set(rows.filter((r) => r.mapped).map((r) => r.role))].sort();
  const missing = rows.filter((r) => r.mapped && r.installed && r.granted === false);
  const details = [`mapped to: ${held.length ? held.join(', ') : 'nothing'}`];
  f.reads = f.engine && (held.includes('observer') || held.includes('administrator')) && missing.length === 0;
  if (missing.length > 0) {
    return result('privileges', 'problem', `role ${f.role} lacks ${missing.length} function(s) its Ripresa roles give it`,
      [...details, ...missing.slice(0, 10).map((r) => `${r.role}: ripresa_v1.${r.signature}`), ...(missing.length > 10 ? [`... and ${missing.length - 10} more`] : [])],
      'the grants predate this install or upgrade: as the engine\'s owner, select * from ripresa_v1.configure_grants(\'{}\')');
  }
  if (held.length === 0) return result('privileges', 'problem', `role ${f.role} isn't mapped to any Ripresa role`, details, GRANT_FIX(f.role));
  if (!held.includes('observer') && !held.includes('administrator')) {
    return result('privileges', 'warn', `role ${f.role} holds ${held.join(', ')}: the CLI's reads (status, queues, workers, tasks, schedules) need observer or administrator`, details, GRANT_FIX(f.role));
  }
  if (!held.includes('administrator')) details.push('tasks cancel and resume, and schedules pause and resume, need administrator');
  return result('privileges', 'ok', `role ${f.role} holds every function of ${held.join(', ')}`, details);
}

export async function checkListen(db: Db, other: Db): Promise<CheckResult> {
  const channel = `ripresa_doctor_${randomBytes(6).toString('hex')}`;
  const fix = 'give LISTEN a direct connection to PostgreSQL, or one through a session-mode pool (PgBouncer pool_mode = session); through a transaction-mode pooler it can\'t work';
  let heard: (() => void) | undefined;
  const arrived = new Promise<void>((resolve) => {
    heard = resolve;
  });
  const onNotification = (msg: { channel: string }) => {
    if (msg.channel === channel) heard?.();
  };
  db.client.on('notification', onNotification);
  try {
    try {
      await db.query(`listen ${channel}`);
    } catch (err) {
      if (err instanceof CliError && err.kind !== 'internal') throw err;
      return result('listen', 'problem', `LISTEN failed: ${err instanceof Error ? err.message : String(err)}`, [], 'connect to the primary; a standby can\'t LISTEN');
    }
    const started = Date.now();
    await other.query('select pg_notify($1, $2)', [channel, 'ping']);
    const timeout = new Promise<'timeout'>((resolve) => setTimeout(() => resolve('timeout'), 3000).unref());
    if ((await Promise.race([arrived.then(() => 'ok' as const), timeout])) === 'timeout') {
      return result('listen', 'problem', 'LISTEN doesn\'t deliver: a notification sent from another session never arrived (3 s)', [], fix);
    }
    return result('listen', 'ok', `a notification sent from another session arrived in ${duration(Date.now() - started)}`);
  } finally {
    db.client.off('notification', onNotification);
    await db.query(`unlisten ${channel}`).catch(() => undefined);
  }
}

// Two kinds of probe. On one connection, transaction after transaction: the server process
// changing, or a session setting lost, is a pooler handing out its server connections in turn.
// Across doctor's two connections: one server process serving both, or a setting made on one seen

/** The migrations of the bundle this CLI carries (format 1), by version, or why it can't be read. */
function bundleMigrations(): Map<number, { name: string; checksum: string }> | string {
  try {
    const doc = JSON.parse(engineBundle().text) as { migrations?: Array<{ version: number; name: string; checksum: string }> };
    return new Map((doc.migrations ?? []).map((m) => [m.version, { name: m.name, checksum: m.checksum }]));
  } catch (err) {
    return err instanceof Error ? err.message : String(err);
  }
}

interface Registered {
  readonly version: number;
  readonly name: string;
  readonly checksum: string;
  readonly registered_at: string;
  readonly applied_at: string | null;
}

/**
 * The engine's schema version (E17), and the migrations it registered that this CLI's bundle
 * doesn't know, a newer release's: the CLI must be upgraded before it migrates (CLI slice 5, item 8).
 */
export async function checkSchema(db: Db, f: Facts): Promise<CheckResult> {
  if (!f.engine) return result('schema', 'skip', SKIP_ENGINE);
  if (!f.reads) return result('schema', 'skip', SKIP_READS);
  if (!f.functions.includes('schema_migrations')) {
    return result('schema', 'warn', 'the engine has no ripresa_v1.schema_migrations, so its schema version is unknown here: an install older than this CLI', [],
      'run `ripresa migrate --dry-run` as the engine\'s owner: it says the schema version and what a run would do');
  }
  const bundle = bundleMigrations();
  if (typeof bundle === 'string') return result('schema', 'skip', `this CLI's migration bundle can't be read: ${bundle}`);
  const top = Math.max(0, ...bundle.keys());
  const s = (await db.one<{ s: { schema_version: number; migrations: Registered[]; next: number | null } }>('select ripresa_v1.schema_migrations(0, 1000) as s')).s;
  const unknown = s.migrations.filter((m) => bundle.get(m.version)?.checksum !== m.checksum);
  const pending = s.migrations.filter((m) => m.applied_at === null && !unknown.includes(m));
  const describe = (m: Registered) => `migration ${m.version} (${m.name}): registered ${time(m.registered_at)}, ${m.applied_at === null ? 'not applied' : `applied ${time(m.applied_at)}`}${bundle.has(m.version) ? ', a checksum other than this CLI\'s' : ''}`;
  const version = `schema version ${s.schema_version}`;
  const unread = s.next === null ? [] : ['compared the first 1,000 migrations only'];
  if (unknown.length > 0) {
    return result('schema', 'warn', `${version}, and ${unknown.length} migration(s) this CLI's bundle doesn't know (it carries 1 to ${top}): a newer release registered them`,
      [...unknown.slice(0, 10).map(describe), ...unread],
      'upgrade this CLI (`ripresa version` names it) to the release that registered them before running `ripresa migrate`, which runs only the migrations of the bundle it carries');
  }
  if (pending.length > 0) {
    return result('schema', 'warn', `${version}, and ${pending.length} migration(s) registered but not applied`, [...pending.slice(0, 10).map(describe), ...unread],
      'finish them with `ripresa migrate` as the engine\'s owner (`--dry-run` lists the steps left)');
  }
  if (s.schema_version < top) {
    return result('schema', 'warn', `${version}: this CLI carries migrations up to ${top}`, unread,
      '`ripresa migrate --dry-run` lists what a run would do, and `ripresa migrate`, as the engine\'s owner, does it');
  }
  return result('schema', 'ok', `${version}, the latest of this CLI's bundle`, unread);
}

/** A registration not seen for this long is stale (worker_health); one not seen within LIVE_MS is silent until then. */
export const STALE_MS = 3_600_000;

interface HealthWorker {
  readonly worker_id: string;
  readonly host: string | null;
  readonly pid: number | null;
  readonly sdk: string | null;
  readonly last_seen_at: string;
  readonly seen_ms_ago: number;
  /** A stale registration's: when retention deletes it (a week after last_seen_at, at its first call after). */
  readonly deleted_at?: string;
}
interface HealthSet {
  readonly count: number;
  readonly capped: boolean;
  readonly workers: readonly HealthWorker[];
}

/** Silent workers, draining ones and stale registrations, each with its fix (CLI slice 5, item 9). */
export async function checkWorkers(db: Db, f: Facts): Promise<CheckResult> {
  if (!f.engine) return result('workers', 'skip', SKIP_ENGINE);
  if (!f.reads) return result('workers', 'skip', SKIP_READS);
  if (!f.functions.includes('worker_health')) return result('workers', 'skip', 'the engine has no ripresa_v1.worker_health: an install older than this CLI (`ripresa workers --all` lists every registration)');
  const h = (await db.one<{ h: { live: { count: number; capped: boolean }; draining: HealthSet; silent: HealthSet; stale: HealthSet } }>(
    'select ripresa_v1.worker_health($1, $2, 10) as h', [LIVE_MS, STALE_MS])).h;
  const n = (c: { count: number; capped: boolean }) => `${int(c.count)}${c.capped ? '+' : ''}`;
  const who = (w: HealthWorker) => `worker ${w.worker_id}${w.host ? ` on ${w.host}` : ''}${w.pid !== null ? ` (pid ${w.pid})` : ''}${w.sdk ? `, ${w.sdk}` : ''}, last seen ${duration(w.seen_ms_ago)} ago`;
  const list = (s: HealthSet, kind: string) => [...s.workers.map((w) => `${kind}: ${who(w)}${w.deleted_at ? `; retention deletes it from ${time(w.deleted_at)}` : ''}`), ...(s.count > s.workers.length ? [`${kind}: ${n({ count: s.count - s.workers.length, capped: s.capped })} more`] : [])];
  // Draining is counted among the live workers read: with more live than that and none of them
  // draining, whether one beyond is draining is unknown, never "none" (CLI Astra review 3, S11).
  const unknown = h.draining.capped && h.draining.count === 0;
  const read = `the ${int(h.live.count)} most recently seen`;
  const details = [...list(h.silent, 'silent'), ...list(h.draining, 'draining'),
    ...(unknown ? [`draining: none among ${read} live workers, unknown beyond them; every registration: ripresa workers --all`] : []), ...list(h.stale, 'stale')];
  const what = [
    h.silent.count > 0 ? `${n(h.silent)} silent (registered, no heartbeat within ${duration(LIVE_MS)})` : '',
    h.draining.count > 0 ? `${n(h.draining)} draining` : '',
    unknown ? `whether any is draining is unknown beyond ${read}, none of which is` : '',
    h.stale.count > 0 ? `${n(h.stale)} stale registration(s) (not seen for ${duration(STALE_MS)})` : '',
  ].filter(Boolean);
  if (what.length === 0) return result('workers', 'ok', h.live.count === 0 ? 'no worker registered' : `${n(h.live)} live worker(s), none silent, draining or stale`);
  const fixes = [
    h.silent.count > 0 ? `a silent worker stopped heartbeating: it hangs, was stopped without draining, or can't reach the database; check its process on its host and restart it if it hangs. Its leases run out and tick takes its tasks back (see tick); after ${duration(STALE_MS)} it counts as stale` : '',
    h.draining.count > 0 ? 'a draining worker claims nothing more and exits once its running tasks finish: nothing to do unless it stays draining, when one of its tasks may not be ending (`ripresa tasks list --state running`)' : '',
    unknown ? 'more workers are live than one call reads: `ripresa workers --all` pages through every registration by worker id, and its STATE column shows the draining ones' : '',
    // Retention deletes registrations a week after they were last seen (ws/tick-jobs rounds 4 to 6,
    // 430_tick_retention.sql), so there's nothing for the owner to delete (CLI slice 8, item 4).
    h.stale.count > 0 ? `a stale registration is what an exited process left: claims never read it, so it costs only its row, and tick's retention deletes it a week after it was last seen, at its first call after${h.stale.workers[0]?.deleted_at ? ` (the oldest from ${time(h.stale.workers[0].deleted_at)})` : ''}, while tick runs (see tick); nothing to do, and a worker still alive registers again at its next heartbeat` : '',
  ].filter(Boolean).join('; ');
  return result('workers', 'warn', `${n(h.live)} live; ${what.join(', ')}`, details, fixes);
}

// on the other, is a pooler reusing the server connection released last (PgBouncer's default),
// which keeps the first kind quiet for a client alone on it.
export async function checkPooler(db: Db, other: Db, f: Facts): Promise<CheckResult> {
  const strong: string[] = [];
  const weak: string[] = [];
  const pid = async (c: Db) => (await c.one<{ pid: number }>('select pg_backend_pid() as pid')).pid;
  const pids = new Set<number>();
  for (let i = 0; i < 4; i++) pids.add(await pid(db));
  if (pids.size > 1) strong.push(`the server process changed between transactions on one connection (pg_backend_pid ${[...pids].join(', ')})`);
  const mine = await pid(db);
  if ((await pid(other)) === mine) strong.push(`one server process served both of doctor's connections (pg_backend_pid ${mine}): clients share server sessions`);
  const probe = randomBytes(6).toString('hex');
  const setting = "select current_setting('ripresa_doctor.probe', true) as v";
  await db.query("select set_config('ripresa_doctor.probe', $1, false)", [probe]);
  if ((await db.one<{ v: string | null }>(setting)).v !== probe) strong.push('a session setting didn\'t survive into the next transaction (SET is lost between transactions)');
  if ((await other.one<{ v: string | null }>(setting)).v === probe) strong.push('a session setting made on one of doctor\'s connections was seen on the other (session state leaks between clients)');
  if (f.serverPort !== null && f.serverPort !== f.clientPort) {
    weak.push(`the CLI connected to port ${f.clientPort} but the server listens on ${f.serverPort}: something forwards connections`);
  }
  if (f.clientPort === 6432) weak.push('port 6432 is PgBouncer\'s default');
  const fix = 'LISTEN and session advisory locks don\'t work through a transaction-mode pooler: give workers\' listeners (and anything taking session locks) a direct connection or a session-mode pool (PgBouncer pool_mode = session)';
  if (strong.length > 0) return result('pooler', 'problem', 'a transaction-pooling pooler sits between this client and PostgreSQL', [...strong, ...weak].map((s) => `how: ${s}`), fix);
  if (weak.length > 0) {
    return result('pooler', 'warn', 'a proxy or pooler may sit in between, but sessions behave as direct ones', weak.map((s) => `how: ${s}`),
      'if it is a pooler, make sure it runs in session mode wherever LISTEN or session locks are used');
  }
  return result('pooler', 'ok', 'no pooler seen: one server process per connection, and session settings kept');
}

export async function checkTick(db: Db, f: Facts): Promise<CheckResult> {
  if (!f.engine) return result('tick', 'skip', SKIP_ENGINE);
  if (!f.reads) return result('tick', 'skip', SKIP_READS);
  const all = (await maintenanceLag(db)).filter((l) => l.job !== 'retention');
  const lag = overdue(all);
  const late = lag.filter((l) => l.lag_ms > TICK_LAG_MS);
  // A probe the call's budget stopped before it found anything due: unknown, never "nothing is overdue".
  const blind = all.filter((l) => l.capped && (l.due_at === null || l.lag_ms === null));
  const details = all.map((l) => (l.due_at === null || l.lag_ms === null ? `${l.job}: ${l.item}` : `${l.job}: ${l.item}, due ${time(l.due_at)}, ${duration(l.lag_ms)} ago`));
  if (late.length > 0) {
    const worst = late[0] as (typeof late)[number];
    return result('tick', 'problem', `tick isn't being called, or not often enough: its ${worst.job} job is ${duration(worst.lag_ms)} behind`, details,
      'the contract says to call tick at least once a second (section 6, item 4), so a once-a-minute cron isn\'t enough: run at least one worker (workers call tick about once a second), or call select * from ripresa_v1.tick() every second from a scheduler');
  }
  if (blind.length > 0) {
    return result('tick', 'warn', `whether tick keeps up is unknown: its ${blind.map((l) => l.job).join(' and ')} probe stopped at the call's budget before it found anything due`, details,
      'the running set is larger than one call reads: make sure tick is called (workers call it about once a second; it frees expired leases), and count the expired leases as the engine\'s owner: select count(*) from ripresa.leases where expires_at < now()');
  }
  if (lag.length === 0) return result('tick', 'ok', 'nothing is overdue (with nothing due, whether tick runs can\'t be told)');
  return result('tick', 'ok', `tick keeps up: nothing overdue by more than ${duration(TICK_LAG_MS)}`, details);
}

export async function checkQuarantine(db: Db, f: Facts): Promise<CheckResult> {
  if (!f.engine) return result('quarantine', 'skip', SKIP_ENGINE);
  if (!f.reads) return result('quarantine', 'skip', SKIP_READS);
  const count = await db.one<{ count: number; capped: boolean }>("select count, capped from ripresa_v1.task_counts(null, 10000) where state = 'quarantined'");
  const page = (await db.one<{ page: { tasks: Array<{ task_id: string; queue: string; task: string; version: number }> } }>(
    "select ripresa_v1.list_tasks(null, 'quarantined', null, null, 5) as page")).page;
  // Schedules page by page, by name, within a stated bound; past it, unknown, never "none".
  const schedules: Array<{ name: string; state: string }> = [];
  let after: string | null = null;
  let read = 0;
  for (let n = 0; n < SCHEDULE_PAGES; n++) {
    const p: { schedules: Array<{ name: string; state: string }>; next: string | null } = (await db.one<{ page: { schedules: Array<{ name: string; state: string }>; next: string | null } }>(
      'select ripresa_v1.list_schedules($1, 1000) as page', [after])).page;
    read += p.schedules.length;
    schedules.push(...p.schedules.filter((s) => s.state === 'quarantined'));
    after = p.next;
    if (after === null) break;
  }
  const unread = after === null ? [] : [`schedules: unknown beyond the first ${int(read)} by name, where the check stops; the rest: ripresa schedules --after ${encodeCursor(after)}`];
  if (count.count === 0 && schedules.length === 0) {
    if (unread.length > 0) {
      return result('quarantine', 'warn', `no quarantined task, and no quarantined schedule among the first ${int(read)}: unknown beyond ${int(read)}`, unread,
        'list the remaining schedules with `ripresa schedules --after <cursor>`, page by page, and look for the state quarantined');
    }
    return result('quarantine', 'ok', 'no quarantined task or schedule');
  }
  const details = [
    ...page.tasks.map((t) => `task ${t.task_id} (${t.task}@${t.version} in ${t.queue}): ripresa tasks show ${t.task_id}`),
    ...(count.count > page.tasks.length ? [`... ${count.capped ? 'more than ' : ''}${int(count.count - page.tasks.length)} more: ripresa tasks list --state quarantined`] : []),
    ...schedules.slice(0, 5).map((s) => `schedule ${s.name}: ripresa schedules show ${s.name}`),
    ...(schedules.length > 5 ? [`... ${int(schedules.length - 5)} more quarantined schedule(s)`] : []),
    ...unread,
  ];
  const what = [count.count > 0 ? `${int(count.count)}${count.capped ? '+' : ''} quarantined task(s)` : '', schedules.length > 0 ? `${int(schedules.length)}${unread.length > 0 ? '+' : ''} quarantined schedule(s)` : '']
    .filter(Boolean).join(' and ');
  return result('quarantine', 'problem', `${what}: an operator must look at them`, details,
    'see why with `ripresa tasks show <id>` (a payload or checkpoint the code can\'t decode, a nondeterministic replay, an exhausted recovery budget), fix the cause, then `ripresa tasks resume <id>` or `ripresa tasks cancel <id>`; for a schedule, `ripresa schedules resume <name>`');
}

export async function checkVersions(db: Db, f: Facts): Promise<CheckResult> {
  if (!f.engine) return result('versions', 'skip', SKIP_ENGINE);
  if (!f.reads) return result('versions', 'skip', SKIP_READS);
  // E11: the version inventory, every live state (a version with only sleeping or waiting tasks needs
  // its workers as much as one with ready tasks), with stranded proven or unknown (version_inventory).
  type Version = {
    queue: string; task: string; version: number; ready: number; scheduled: number; sleeping: number; held: number; waiting: number;
    running: number | null; quarantined: number; capped: string[]; oldest: { enqueued_at: string | null; exact: boolean } | null;
    workers: number; stranded: boolean | null;
  };
  type Page = { versions: Version[]; next: unknown; running_exact: boolean; workers_exact: boolean };
  // Pages of routing keys, each within the call's budget: ten at most.
  const rows: Version[] = [];
  let after: unknown = null;
  let workersExact = true;
  for (let page = 0; page < 10; page++) {
    const p: Page = (await db.one<{ page: Page }>('select ripresa_v1.version_inventory(null, $1, $2::jsonb, 100) as page', [
      LIVE_MS, after === null ? null : JSON.stringify(after),
    ])).page;
    rows.push(...p.versions);
    workersExact &&= p.workers_exact;
    after = p.next;
    if (after === null) break;
  }
  const keys = `${int(rows.length)}${after === null ? '' : '+'} routing key(s)`;
  const unread = after === null ? [] : [`checked the first ${int(rows.length)} routing keys (ten pages); more remain`];
  const live = (r: Version): string => {
    const parts = (['ready', 'scheduled', 'sleeping', 'held', 'waiting'] as const).filter((s) => r[s] > 0).map((s) => `${int(r[s])}${r.capped.includes(s) ? '+' : ''} ${s}`);
    if (r.running !== null && r.running > 0) parts.push(`${int(r.running)} running`);
    return parts.join(', ') || 'live tasks';
  };
  const since = (r: Version): string => (r.oldest === null ? '' : `, the oldest enqueued ${r.oldest.exact ? '' : '≥ '}${time(r.oldest.enqueued_at)}`);
  const stranded = rows.filter((r) => r.stranded === true);
  const unknown = rows.filter((r) => r.stranded === null && r.workers === 0);
  if (rows.length === 0) return result('versions', 'ok', 'no live tasks');
  const fix = 'start workers that register these tasks at these versions on these queues (`ripresa workers` shows what each live worker serves), or deploy the code that had them; `ripresa versions` shows every version';
  if (stranded.length > 0) {
    const details = [...stranded.slice(0, 10).map((r) => `queue ${r.queue}: ${r.task}@${r.version}, ${live(r)}${since(r)}`), ...unread];
    return result('versions', 'problem', `${stranded.length} version(s) have live tasks and no live worker to run them`, details, fix);
  }
  if (unknown.length > 0 && !workersExact) {
    const details = [...unknown.slice(0, 10).map((r) => `queue ${r.queue}: ${r.task}@${r.version}, ${live(r)}${since(r)}`), ...unread];
    return result('versions', 'warn', `${unknown.length} version(s) have live tasks and no live worker among the 2,500 one call reads; there are more live workers`, details, fix);
  }
  return result('versions', 'ok', `every version with live tasks has a live worker (${keys})`, unread);
}

export async function checkRetention(db: Db, f: Facts): Promise<CheckResult> {
  if (!f.engine) return result('retention', 'skip', SKIP_ENGINE);
  if (!f.reads) return result('retention', 'skip', SKIP_READS);
  const queues: Array<{ queue: string; retention_ms: number }> = [];
  let after: string | null = null;
  for (let page = 0; page < 10; page++) {
    const p: { queues: Array<{ queue: string; retention_ms: number }>; next: string | null } = (await db.one<{ page: { queues: Array<{ queue: string; retention_ms: number }>; next: string | null } }>(
      'select ripresa_v1.list_queues($1, 100, 1) as page', [after])).page;
    queues.push(...p.queues);
    after = p.next;
    if (after === null) break;
  }
  const retention = (await maintenanceLag(db)).filter((l) => l.job === 'retention');
  const behind = overdue(retention).filter((l) => l.lag_ms > RETENTION_LAG_MS);
  // The probe stopped before it found the head: whether retention keeps up is unknown, never "ok".
  const blind = retention.filter((l) => l.capped && l.due_at === null);
  const details = [
    ...blind.map((l) => `retention's probe: ${l.item}`),
    ...queues.map((q) => `queue ${q.queue}: finished tasks kept ${q.retention_ms === 0 ? 'not at all' : duration(q.retention_ms)}`),
  ];
  if (behind.length > 0) {
    // E17: a head past the settled retention fence waits for the backend maintenance_lag names
    // (430_tick_retention.sql, retention_fence_text): a long transaction, or an old snapshot.
    const fenced = behind.some((l) => l.item.includes('held by the retention fence'));
    return result('retention', 'problem', `retention is ${duration((behind[0] as (typeof behind)[number]).lag_ms)} behind: finished tasks outlive their queue's retention`,
      [...behind.map((l) => `oldest past retention: ${l.item}, due ${time(l.due_at)}`), ...details],
      [
        fenced ? 'the retention fence deletes nothing until every transaction and snapshot older than its publication has ended: end the backend it names (its transaction, or the session holding the snapshot), as its owner or a superuser: select pg_terminate_backend(<pid>); without pg_read_all_stats the engine\'s owner can\'t tell autovacuum workers apart and waits for them too (a backend whose type isn\'t visible): grant it to the owner, as a superuser: GRANT pg_read_all_stats TO <owner>' : '',
        'tick runs retention: make sure it is called (see tick); with a huge backlog of finished tasks, call tick more often or with a larger p_max_ms',
      ].filter(Boolean).join('; '));
  }
  const none = queues.filter((q) => q.retention_ms === 0);
  const long = queues.filter((q) => q.retention_ms > 90 * 86_400_000);
  if (blind.length > 0 || none.length > 0 || long.length > 0) {
    const what = [
      blind.length ? 'whether retention keeps up is unknown: the finished tasks that expire first are all set aside by retention, and the probe reads no further' : '',
      none.length ? `${none.map((q) => q.queue).join(', ')} delete${none.length === 1 ? 's' : ''} finished tasks at once: results and idempotency keys don't outlive completion` : '',
      long.length ? `${long.map((q) => q.queue).join(', ')} keep${long.length === 1 ? 's' : ''} finished tasks over 90 days: the history grows with the workload` : '',
    ].filter(Boolean).join('; ');
    const fixes = [
      blind.length ? 'see why retention sets them aside, as the engine\'s owner: select task_id, recheck_at, backoff_ms from ripresa.retention_deferred order by recheck_at, task_id limit 20 (a task whose history or reservation another transaction holds goes once it is released, tick retrying it at recheck_at; one the keep rule keeps is asked again after backoff_ms; a failing one is in ripresa.maintenance_errors)' : '',
      none.length || long.length ? 'set each queue\'s retention_ms to how long producers need results, as an administrator: ripresa queues set <queue> retention_ms=604800000 (7 days)' : '',
    ].filter(Boolean).join('; ');
    return result('retention', 'warn', what, details, fixes);
  }
  if (queues.length === 0) return result('retention', 'ok', 'no queues yet');
  return result('retention', 'ok', `retention keeps up${queues.length > 0 ? ` in ${queues.length} queue(s)` : ''}`, details);
}
