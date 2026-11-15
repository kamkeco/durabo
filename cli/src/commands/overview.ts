// status, queues, workers and version.

import { PROTOCOL, SDK_VERSION } from 'ripresa/admin';

import type { CommandSpec } from '../args.ts';
import type { Ctx } from '../context.ts';
import { CLI_VERSION, type Db } from '../db.ts';
import { engineSql } from '../engine-sql.ts';
import { usage } from '../errors.ts';
import { bounded, duration, encodeCursor, int, table, text, time } from '../output.ts';

export interface Count {
  readonly count: number;
  readonly capped: boolean;
}

export const STATES = ['ready', 'scheduled', 'running', 'waiting', 'held', 'quarantined', 'failed', 'cancelled', 'finished'] as const;
export const STATUS_CAP = 10_000;
export const QUEUE_CAP = 1_000;
export const LIVE_MS = 30_000;
const COUNTS_NOTE = 'counts stop at their cap ("10,000+") or their share of the call\'s 10,000 index entries: exact backlog metrics come with E18';

export interface Lag {
  readonly job: string;
  /** null on a row that only says the call's budget stopped the job's probe (capped). */
  readonly due_at: string | null;
  readonly lag_ms: number | null;
  readonly item: string;
  readonly capped: boolean;
}

/** What tick's jobs have overdue (ripresa_v1.maintenance_lag), most overdue first. */
export async function maintenanceLag(db: Db): Promise<Lag[]> {
      // due_at as the engine's JSON reads write times (UTC, microseconds), like every time in --json.
      const rows = await db.query<{ job: string; due_at: string | null; lag_ms: number | null; item: string; capped: boolean }>(
        `select job, to_char(due_at at time zone 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') as due_at, lag_ms::float8 as lag_ms, item, capped
       from ripresa_v1.maintenance_lag()`);
      return rows
        .map((r) => ({ job: r.job, due_at: r.due_at, lag_ms: r.lag_ms, item: r.item, capped: r.capped }))
        .sort((a, b) => (b.lag_ms ?? -1) - (a.lag_ms ?? -1));
}

/** The rows of maintenanceLag that found something due. */
export function overdue(lag: readonly Lag[]): Array<Lag & { due_at: string; lag_ms: number }> {
  return lag.filter((l): l is Lag & { due_at: string; lag_ms: number } => l.due_at !== null && l.lag_ms !== null);
}

export const status: CommandSpec<Ctx> = {
  path: ['status'],
  summary: 'the engine at a glance: tasks per state, queues, live workers, schedules, tick',
  details: `Task counts stop at ${int(STATUS_CAP)} per state, shown "${int(STATUS_CAP)}+": nothing counts a whole backlog until E18's metrics.`,
  async run(ctx) {
    const db = await ctx.db();
    const hello = await db.hello();
    const server = await db.one<{ version: string }>("select current_setting('server_version') as version");
    const counts = await db.query<{ state: string; count: number; capped: boolean }>(
      'select state, count, capped from ripresa_v1.task_counts(null, $1)', [STATUS_CAP]);
    const queues = await db.one<{ page: { queues: unknown[]; next: string | null } }>('select ripresa_v1.list_queues(null, 100, 1) as page');
    const workers = await db.one<{ page: { workers: unknown[]; next: unknown } }>('select ripresa_v1.list_workers(false, $1, null, 1000) as page', [LIVE_MS]);
    const schedules = await db.one<{ page: { schedules: Array<{ state: string }>; next: string | null } }>('select ripresa_v1.list_schedules(null, 1000) as page');
    const lag = await maintenanceLag(db);
    const byState = Object.fromEntries(counts.map((c) => [c.state, { count: c.count, capped: c.capped }]));
    const scheduleStates: Record<string, number> = {};
    for (const s of schedules.page.schedules) scheduleStates[s.state] = (scheduleStates[s.state] ?? 0) + 1;
    const doc = {
      target: db.target.description,
      server_version: server.version,
      protocol: { cli: PROTOCOL, engine_min: hello.min, engine_max: hello.max },
      source_hash: hello.source_hash,
      test_install: hello.test_install,
      tasks: byState,
      count_cap: STATUS_CAP,
      queues: { count: queues.page.queues.length, capped: queues.page.next !== null },
      workers: { live: workers.page.workers.length, capped: workers.page.next !== null, live_ms: LIVE_MS },
      schedules: { count: schedules.page.schedules.length, capped: schedules.page.next !== null, by_state: scheduleStates },
      maintenance: lag,
    };
    if (ctx.json) return ctx.emit(doc);
    const worst = overdue(lag)[0];
    // A probe the call's budget stopped before it found anything due: unknown, never "nothing overdue".
    const blind = lag.filter((l) => l.capped && (l.due_at === null || l.lag_ms === null));
    const unknown = blind.map((l) => `            unknown: ${l.job}: ${l.item} (run \`ripresa doctor\`)`);
    const tick = worst !== undefined
      ? `${worst.job} has had ${worst.item} due for ${duration(worst.lag_ms)}${worst.lag_ms > 30_000 ? ' (run `ripresa doctor`)' : ''}`
      : blind.length > 0 ? 'nothing overdue found, but not everything was looked at:' : 'nothing overdue';
    ctx.out([
      `Ripresa at ${db.target.description}`,
      `PostgreSQL ${server.version}, protocol ${PROTOCOL} (the engine speaks ${hello.min} to ${hello.max}), engine sources ${hello.source_hash ?? 'unrecorded'}${hello.test_install ? ', test install' : ''}`,
      '',
      table([byState], STATES.map((s) => ({ header: s, value: (r: Record<string, Count>) => bounded(r[s]), right: true }))),
      COUNTS_NOTE,
      '',
      `queues:     ${int(doc.queues.count)}${doc.queues.capped ? '+' : ''}`,
      `workers:    ${int(doc.workers.live)}${doc.workers.capped ? '+' : ''} live (seen within ${duration(LIVE_MS)})`,
      `schedules:  ${int(doc.schedules.count)}${doc.schedules.capped ? '+' : ''}${Object.keys(scheduleStates).length ? ` (${Object.entries(scheduleStates).map(([k, v]) => `${v} ${k}`).join(', ')})` : ''}`,
      `tick:       ${tick}`,
      ...unknown,
    ].join('\n'));
  },
};

interface QueueItem {
  readonly queue: string;
  readonly paused: boolean;
  readonly retention_ms: number;
  readonly default_max_attempts: number;
  readonly default_lease_ms: number;
  readonly counts: Record<string, Count>;
  readonly oldest_finished_at: string | null;
  /** Flow control's settings (E09), null for no limit. */
  readonly flow: {
    readonly max_running: number | null;
    readonly max_running_per_key: number | null;
    readonly keep_slots: boolean;
    readonly keep_slots_per_key: boolean;
    readonly max_outstanding: number | null;
    /** Rate limits: starts per interval, with a burst; interval and burst null without a limit. */
    readonly rate_limit?: number | null;
    readonly rate_interval_ms?: number | null;
    readonly rate_burst?: number | null;
    readonly rate_limit_per_key?: number | null;
    readonly rate_interval_ms_per_key?: number | null;
    readonly rate_burst_per_key?: number | null;
  };
}

/** A queue's flow-control limits, for the queues table: `-` for none. */
export function limits(f: QueueItem['flow']): string {
  const keep = (k: boolean) => (k ? ' (keeps slots)' : '');
  // "rate 10 / 1 s", with "burst 20" when the burst isn't the limit.
  const rate = (limit: number | null | undefined, interval: number | null | undefined, burst: number | null | undefined) =>
    limit === null || limit === undefined
      ? ''
      : `${int(limit)} / ${(interval ?? 1000) % 1000 === 0 ? duration(interval ?? 1000) : `${int(interval ?? 1000)} ms`}${burst !== null && burst !== undefined && burst !== limit ? ` burst ${int(burst)}` : ''}`;
  const queueRate = rate(f.rate_limit, f.rate_interval_ms, f.rate_burst);
  const keyRate = rate(f.rate_limit_per_key, f.rate_interval_ms_per_key, f.rate_burst_per_key);
  const parts = [
    f.max_running === null ? '' : `running ${int(f.max_running)}${keep(f.keep_slots)}`,
    f.max_running_per_key === null ? '' : `per key ${int(f.max_running_per_key)}${keep(f.keep_slots_per_key)}`,
    f.max_outstanding === null ? '' : `outstanding ${int(f.max_outstanding)}`,
    queueRate === '' ? '' : `rate ${queueRate}`,
    keyRate === '' ? '' : `rate per key ${keyRate}`,
  ].filter(Boolean);
  return parts.length === 0 ? '-' : parts.join(', ');
}

export const queues: CommandSpec<Ctx> = {
  path: ['queues'],
  summary: 'queues with their settings, flow control\'s limits included, and task counts per state',
  flags: [
    { name: 'limit', type: 'int', value: '<n>', help: 'queues per page, 1 to 100 (default 50)' },
    { name: 'after', type: 'string', value: '<cursor>', help: 'the next page, from the cursor the previous page printed' },
  ],
  details: `Counts stop at ${int(QUEUE_CAP)} per state and queue, shown "${int(QUEUE_CAP)}+", until E18's metrics.`,
  async run(ctx) {
    const db = await ctx.db();
    const after = ctx.cursor('queues');
    if (after !== null && typeof after !== 'string') throw usage('--after is not a cursor from `ripresa queues`', 'pass the cursor the previous page printed, unchanged');
    const page = (await db.one<{ page: { queues: QueueItem[]; next: string | null; capped: boolean } }>(
      'select ripresa_v1.list_queues($1, $2, $3) as page', [after, ctx.int('limit', 1, 100, 50), QUEUE_CAP])).page;
    const next = page.next === null ? null : encodeCursor(page.next);
    if (ctx.json) return ctx.emit({ queues: page.queues, next, capped: page.capped, count_cap: QUEUE_CAP });
    if (page.queues.length === 0) return ctx.out(after === null ? 'no queues yet: a queue is created by its first enqueue or put_queue' : 'no more queues');
    const c = (s: string) => (q: QueueItem) => bounded(q.counts[s]);
    ctx.out(table(page.queues, [
      { header: 'QUEUE', value: (q) => q.queue },
      { header: 'PAUSED', value: (q) => (q.paused ? 'yes' : 'no') },
      ...['ready', 'scheduled', 'running', 'waiting', 'held', 'quarantined', 'failed'].map((s) => ({ header: s.toUpperCase(), value: c(s), right: true })),
      { header: 'RETENTION', value: (q) => duration(q.retention_ms), right: true },
      { header: 'LIMITS', value: (q) => limits(q.flow) },
        { header: 'OLDEST FINISHED', value: (q) => time(q.oldest_finished_at) },
    ]));
    ctx.out(`\ncounts stop at ${int(QUEUE_CAP)} ("${int(QUEUE_CAP)}+") per state until E18's metrics`);
    if (page.capped) ctx.out('(this page read 10,000 index entries, its budget, and stopped early: the next page counts the rest)');
    if (next !== null) ctx.out(`more: ripresa queues --after ${next}`);
  },
};

interface WorkerItem {
  readonly worker_id: string;
  readonly queues: string[];
  readonly capabilities: Array<{ task: string; version: number }>;
  readonly sdk: string | null;
  readonly host: string | null;
  readonly pid: number | null;
  readonly draining: boolean;
  readonly last_seen_at: string;
  readonly seen_ms_ago: number;
  readonly live: boolean;
  readonly running: number;
}

export const workers: CommandSpec<Ctx> = {
  path: ['workers'],
  summary: 'workers, from register_worker and heartbeat_worker: live ones by default',
  flags: [
    { name: 'all', type: 'bool', help: 'every registration, the dead too, by worker id: pages that miss and repeat no one' },
    { name: 'live-ms', type: 'int', value: '<ms>', help: `seen within this long counts as live, 1000 to 3600000 (default ${LIVE_MS})` },
    { name: 'limit', type: 'int', value: '<n>', help: 'workers per page, 1 to 1000 (default 1000: the live list is one page)' },
    { name: 'after', type: 'string', value: '<cursor>', help: 'the next page, from the cursor the previous page printed' },
  ],
  details: 'Live workers come most recently seen first, and each heartbeat moves a worker up the list, so a worker that heartbeats between two pages can be missed: the live list is one page, up to 1,000, and says when more workers are live. --all lists every registration by worker id, which never changes, so its pages miss and repeat no one.',
  async run(ctx) {
    const db = await ctx.db();
    const all = ctx.bool('all');
    const liveMs = ctx.int('live-ms', 1000, 3_600_000, LIVE_MS);
    const limit = ctx.int('limit', 1, 1000, 1000);
    const page = (await db.one<{ page: { workers: WorkerItem[]; next: unknown; running_capped: boolean } }>(
      'select ripresa_v1.list_workers($1, $2, $3::jsonb, $4) as page',
      [all, liveMs, ctx.cursorJson('workers'), limit])).page;
    const next = page.next === null ? null : encodeCursor(page.next);
    // The live list has more workers than the page shows (CLI review 2, N2).
    const capped = !all && next !== null;
    if (ctx.json) return ctx.emit({ workers: page.workers, next, capped, running_capped: page.running_capped, live_ms: liveMs });
    if (page.workers.length === 0) {
      return ctx.out(ctx.bool('all') ? 'no worker has ever registered' : `no live worker (none seen within ${duration(liveMs)}); --all shows every registration`);
    }
    ctx.out(table(page.workers, [
      { header: 'WORKER', value: (w) => w.worker_id },
      { header: 'STATE', value: (w) => (!w.live ? 'gone' : w.draining ? 'draining' : 'live') },
      { header: 'SEEN', value: (w) => `${duration(w.seen_ms_ago)} ago`, right: true },
      { header: 'RUNNING', value: (w) => `${int(w.running)}${page.running_capped ? '+' : ''}`, right: true },
      { header: 'HOST', value: (w) => text(w.host) },
      { header: 'PID', value: (w) => text(w.pid), right: true },
      { header: 'SDK', value: (w) => text(w.sdk) },
      { header: 'QUEUES', value: (w) => (w.queues.length ? w.queues.join(',') : '-') },
      { header: 'TASKS', value: (w) => (w.capabilities.length ? w.capabilities.map((c) => `${c.task}@${c.version}`).join(',') : '-') },
    ]));
    if (page.running_capped) ctx.out('(running counts read the first 10,000 or so tasks of the running set, the call\'s budget: "+" marks them)');
    if (capped) {
      // No `more:` line: each heartbeat moves a worker up the list, so a second page can miss some.
      ctx.out(`(capped: more than ${int(limit)} workers are live, and these are the ${int(limit)} seen most recently. Each heartbeat moves a worker up the list, so pages after this one could miss some: \`ripresa workers --all\` lists every registration by worker id, in pages that miss no one${limit < 1000 ? '; --limit 1000 shows up to 1,000 live workers in one page' : ''})`);
    } else if (next !== null) {
      ctx.out(`more: ripresa workers --all --after ${next}`);
    }
  },
};

export const version: CommandSpec<Ctx> = {
  path: ['version'],
  summary: 'the CLI\'s version, the protocol it speaks and the engine it installs; with --url, the server\'s too',
  async run(ctx) {
    const engine = engineSql();
    const doc: Record<string, unknown> = {
      cli: CLI_VERSION,
      protocol: PROTOCOL,
      sdk: SDK_VERSION,
      node: process.versions.node,
      engine_sources: engine.hash,
      engine_files: engine.files.length,
    };
    // Only when asked for a database: `version` must work with none.
    if (ctx.invocation.url !== undefined || process.env.RIPRESA_URL) {
      const db = await ctx.db({ hello: false });
      const server = await db.one<{ version: string }>("select current_setting('server_version') as version");
      doc.server = { target: db.target.description, version: server.version };
      const hello = await db.hello();
      doc.server = { ...(doc.server as object), engine_protocols: [hello.min, hello.max], engine_sources: hello.source_hash };
    }
    if (ctx.json) return ctx.emit(doc);
    ctx.out(`ripresa ${CLI_VERSION} (protocol ${PROTOCOL}, TypeScript SDK ${SDK_VERSION}, Node ${process.versions.node})`);
    ctx.out(`engine sources ${engine.hash} (${engine.files.length} files), installed by \`ripresa migrate\``);
    const server = doc.server as { target: string; version: string; engine_protocols: number[]; engine_sources: string | null } | undefined;
    if (server) ctx.out(`server ${server.target}: PostgreSQL ${server.version}, engine protocols ${server.engine_protocols.join(' to ')}, sources ${server.engine_sources ?? 'unrecorded'}`);
  },
};
