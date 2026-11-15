// versions, versions drain, undrain and status (CLI slice 9; E11; contract "Changing workflow code
// (E11)", "Versions and drains"; docs/design/versioning.md, sections 2.5 and 2.6).
//
// `versions` pages version_inventory: each routing key's live tasks by state, the oldest, the live
// workers that register it, whether its work is stranded, and its drain. Every field says what it
// knows: a capped count prints with `+`, an unknown one as `?`, an oldest that isn't proven as
// `≥ <time>` (nothing may be inferred from it: retiring a patch needs `ripresa export --live` and
// `python -m ripresa replay`). The running set may be read across calls: the CLI pages until both the
// keys and the running set are done, and adds the keys met only there as lower bounds.
//
// `versions drain` and `undrain` are the administrator's drain_version and undrain_version (audited);
// `versions status` is drain_status, at READ COMMITTED in its own transaction, called again at once on
// 40001 (Db.query reruns it: the drain changed during the call), and with --wait polled until the
// drain is empty, saying when its generation changes between two calls (an undrain and a re-drain).

import type { CommandSpec, FlagSpec } from '../args.ts';
import type { Ctx } from '../context.ts';
import type { Db } from '../db.ts';
import { CliError, EXIT, usage } from '../errors.ts';
import { duration, int, table, time } from '../output.ts';

const LIVE_MS = 30_000;
/** Pages of the inventory a run reads at most: the keys and the running set, 100 keys and 1,250 running entries a page. */
const PAGES = 200;

interface Oldest {
  readonly task_id: string;
  readonly state: string;
  readonly enqueued_at: string | null;
  readonly exact: boolean;
}

interface Version {
  readonly queue: string;
  readonly task: string;
  readonly version: number;
  readonly ready: number | null;
  readonly scheduled: number | null;
  readonly sleeping: number | null;
  readonly held: number | null;
  readonly waiting: number | null;
  running: number | null;
  readonly quarantined: number | null;
  readonly capped: string[];
  readonly oldest: Oldest | null;
  readonly ready_since: string | null;
  readonly workers: number | null;
  readonly stranded: boolean | null;
  readonly drain: { state: string; since: string } | null;
  /** The CLI's: running counted only in the running set's pages read across calls, a lower bound. */
  running_seen?: number;
}

interface InventoryPage {
  readonly versions: Version[];
  readonly running_seen: Array<{ key: [string, string, number]; count: number }>;
  readonly next: unknown;
  readonly capped: boolean;
  readonly running_exact: boolean;
  readonly workers_exact: boolean;
}

const STATES = ['ready', 'scheduled', 'sleeping', 'held', 'waiting', 'running', 'quarantined'] as const;

const keyOf = (q: string, t: string, v: number): string => JSON.stringify([q, t, v]);

/** Every page of the inventory, merged by key: what `versions` prints and emits. */
export async function inventory(ctx: Ctx, queue: string | null, liveMs: number): Promise<{ versions: Version[]; running_exact: boolean; workers_exact: boolean; complete: boolean }> {
  const db = await ctx.db();
  const rows = new Map<string, Version>();
  const seen = new Map<string, number>();
  let after: unknown = null;
  let runningExact = true;
  let workersExact = true;
  let pages = 0;
  for (; pages < PAGES; pages++) {
    const { page } = await db.one<{ page: InventoryPage }>('select ripresa_v1.version_inventory($1, $2, $3::jsonb, 100) as page', [
      queue, liveMs, after === null ? null : JSON.stringify(after),
    ]);
    runningExact &&= page.running_exact;
    workersExact &&= page.workers_exact;
    for (const v of page.versions) {
      const key = keyOf(v.queue, v.task, v.version);
      const before = rows.get(key);
      // A key the budget couldn't finish comes again on the next page: the later row has read further.
      rows.set(key, before === undefined ? { ...v } : { ...v, running: v.running ?? before.running });
    }
    for (const s of page.running_seen) {
      const key = keyOf(...s.key);
      seen.set(key, (seen.get(key) ?? 0) + s.count);
    }
    after = page.next;
    if (after === null) break;
  }
  if (!runningExact) {
    // The running set was read across calls: running is a lower bound, the sum of what each call met.
    for (const [key, count] of seen) {
      const row = rows.get(key);
      if (row !== undefined) {
        row.running = null;
        row.running_seen = count;
      } else {
        const [q, t, v] = JSON.parse(key) as [string, string, number];
        rows.set(key, {
          queue: q, task: t, version: v, ready: null, scheduled: null, sleeping: null, held: null, waiting: null, running: null,
          quarantined: null, capped: [], oldest: null, ready_since: null, workers: null, stranded: null, drain: null, running_seen: count,
        });
      }
    }
    for (const row of rows.values()) if (row.running === null && row.running_seen === undefined) row.running_seen = 0;
  }
  const versions = [...rows.values()].sort((a, b) => (a.queue < b.queue ? -1 : a.queue > b.queue ? 1 : a.task < b.task ? -1 : a.task > b.task ? 1 : a.version - b.version));
  return { versions, running_exact: runningExact, workers_exact: workersExact, complete: after === null };
}

/**
 * One key's drain as the inventory shows it (drain_status's recorded state), or null: the queue's keys
 * in key order, from just before the key when its version is above 1 (a cursor's version is 1 or more),
 * a page at a time until the key is found, ten pages at most.
 */
export async function drainOf(db: Db, q: string, t: string, v: number): Promise<{ state: string; since: string } | null> {
  let after: unknown = v > 1 ? { key: [q, t, v - 1], running_after: null } : null;
  for (let page = 0; page < 10; page++) {
    const { page: p } = await db.one<{ page: InventoryPage }>('select ripresa_v1.version_inventory($1, 30000, $2::jsonb, 100) as page', [
      q, after === null ? null : JSON.stringify(after),
    ]);
    // Key order is the index's collation, which JavaScript's comparison may not share: look, don't compare.
    for (const row of p.versions) if (row.task === t && row.version === v) return row.drain;
    after = p.next;
    if (after === null) return null;
  }
  return null;
}

/** A count as `versions` prints it: `+` after a lower bound, `?` for an unknown. */
function count(v: Version, state: (typeof STATES)[number]): string {
  if (state === 'running' && v.running === null) return v.running_seen === undefined ? '?' : `${int(v.running_seen)}+`;
  const n = v[state];
  if (n === null) return '?';
  return v.capped.includes(state) ? `${int(n)}+` : int(n);
}

function oldest(v: Version): string {
  if (v.oldest === null) return '-';
  return v.oldest.exact ? time(v.oldest.enqueued_at) : `≥ ${time(v.oldest.enqueued_at)}`;
}

function drain(v: Version): string {
  return v.drain === null ? '-' : `${v.drain.state} since ${time(v.drain.since)}`;
}

/** A lower bound on a key's live tasks other than quarantined ones, and whether it is exact. */
function live(v: Version): { n: number; exact: boolean } {
  let n = 0;
  let exact = true;
  for (const s of STATES) {
    if (s === 'quarantined') continue;
    if (s === 'running' && v.running === null) {
      n += v.running_seen ?? 0;
      exact = false;
      continue;
    }
    n += v[s] ?? 0;
    if (v[s] === null || v.capped.includes(s)) exact = false;
  }
  return { n, exact };
}

const LIST_FLAGS: readonly FlagSpec[] = [
  { name: 'queue', type: 'string', value: '<queue>', help: 'only this queue' },
  { name: 'live-ms', type: 'int', value: '<ms>', help: `a worker seen within this long counts as live, 1000 to 3600000 (default ${LIVE_MS})` },
];

export const versions: CommandSpec<Ctx> = {
  path: ['versions'],
  summary: 'the live tasks of each (queue, task, version) by state, the oldest, the live workers that serve it, stranded work and drains',
  flags: LIST_FLAGS,
  details: [
    'A count with + is a lower bound (its source was capped), ? unknown; an oldest shown as ≥ <time> isn\'t proven the',
    'oldest, so it authorizes nothing (to retire a patch: `ripresa export --live` and `python -m ripresa replay`).',
    'A stranded line names a version with live tasks and, proven, no live worker that registers it.',
    'Needs the observer or administrator role. Exit 0.',
  ].join('\n'),
  async run(ctx) {
    const liveMs = ctx.int('live-ms', 1000, 3_600_000, LIVE_MS);
    const inv = await inventory(ctx, ctx.str('queue') ?? null, liveMs);
    if (ctx.json) return ctx.emit(inv);
    if (inv.versions.length === 0) {
      ctx.out('no live tasks and no drains');
      return EXIT.ok;
    }
    ctx.out(table(inv.versions, [
      { header: 'QUEUE', value: (v) => v.queue },
      { header: 'TASK', value: (v) => v.task },
      { header: 'VERSION', value: (v) => String(v.version), right: true },
      { header: 'READY', value: (v) => count(v, 'ready'), right: true },
      { header: 'SCHED', value: (v) => count(v, 'scheduled'), right: true },
      { header: 'SLEEP', value: (v) => count(v, 'sleeping'), right: true },
      { header: 'HELD', value: (v) => count(v, 'held'), right: true },
      { header: 'WAIT', value: (v) => count(v, 'waiting'), right: true },
      { header: 'RUN', value: (v) => count(v, 'running'), right: true },
      { header: 'QUAR', value: (v) => count(v, 'quarantined'), right: true },
      { header: 'OLDEST', value: oldest },
      { header: 'WORKERS', value: (v) => (v.workers === null ? '?' : `${int(v.workers)}${inv.workers_exact ? '' : '+'}`), right: true },
      { header: 'DRAIN', value: drain },
    ]));
    for (const v of inv.versions) {
      const n = live(v);
      const tasks = `${int(n.n)}${n.exact ? '' : '+'} live task(s)`;
      if (v.stranded === true) ctx.out(`stranded: ${v.queue} ${v.task} version ${v.version} has ${tasks} and no live worker registers it (every live worker read)`);
      else if (v.stranded === null && n.n > 0 && (v.workers ?? 0) === 0) ctx.out(`stranded: ${v.queue} ${v.task} version ${v.version}: unknown (more than 2,500 live workers)`);
    }
    if (inv.versions.some((v) => v.oldest !== null && !v.oldest.exact)) {
      ctx.out('≥: not proven the oldest (the version has more ready tasks than one read counts, or the running set was read across calls): it authorizes no retirement; use `ripresa export --live` and `python -m ripresa replay`');
    }
    if (!inv.complete) ctx.out(`(the first ${PAGES} pages; more remain: --queue narrows it)`);
    return EXIT.ok;
  },
};

const ADMIN_FLAGS: readonly FlagSpec[] = [
  { name: 'reason', type: 'string', value: '<text>', help: 'why, for the audit log (1 to 1,000 bytes)' },
  { name: 'on-behalf-of', type: 'string', value: '<who>', help: 'who asked, for the audit log (default: RIPRESA_ON_BEHALF_OF, else the OS user)' },
];

const KEY_ARGS = [
  { name: 'queue', help: 'the queue' },
  { name: 'task', help: 'the task\'s name' },
  { name: 'version', help: 'the handler version, 1 to 2147483647' },
];

function key(ctx: Ctx): [string, string, number] {
  const version = ctx.arg(2);
  if (!/^[1-9]\d{0,9}$/.test(version) || Number(version) > 2_147_483_647) throw usage(`version ${JSON.stringify(version)} isn't a handler version`, 'give a whole number from 1 to 2147483647');
  return [ctx.arg(0), ctx.arg(1), Number(version)];
}

const describeKey = (q: string, t: string, v: number): string => `${q} ${t} version ${v}`;

export const versionsDrain: CommandSpec<Ctx> = {
  path: ['versions', 'drain'],
  summary: 'drain a version: every new task of it is refused (RP004) while its workers finish the live ones (audited)',
  args: KEY_ARGS,
  flags: ADMIN_FLAGS,
  details: [
    'Needs the administrator role. Enqueues, spawns, schedule occurrences and continue_as_new into the version raise',
    'RP004 (the SDKs\' VersionDrained); claims go on. `ripresa versions status` says when it is empty; `versions undrain`',
    'undoes it. Exit 0 draining (or already draining).',
  ].join('\n'),
  async run(ctx) {
    const [q, t, v] = key(ctx);
    const db = await ctx.db();
    const { status } = await db.one<{ status: string }>('select ripresa_v1.drain_version($1, $2, $3, $4::jsonb) as status', [q, t, v, JSON.stringify(ctx.adminOptions())]);
    if (ctx.json) ctx.emit({ queue: q, task: t, version: v, status });
    else ctx.out(`${describeKey(q, t, v)}: ${status === 'draining' ? 'draining' : 'already draining'}: new tasks of it are refused; \`ripresa versions status ${q} ${t} ${v} --wait\` says when it is empty`);
    return EXIT.ok;
  },
};

export const versionsUndrain: CommandSpec<Ctx> = {
  path: ['versions', 'undrain'],
  summary: 'undo a drain: new tasks of the version are accepted again (audited)',
  args: KEY_ARGS,
  flags: ADMIN_FLAGS,
  details: 'Needs the administrator role. Exit 0 undrained, 7 not draining.',
  async run(ctx) {
    const [q, t, v] = key(ctx);
    const db = await ctx.db();
    const { status } = await db.one<{ status: string }>('select ripresa_v1.undrain_version($1, $2, $3, $4::jsonb) as status', [q, t, v, JSON.stringify(ctx.adminOptions())]);
    if (ctx.json) ctx.emit({ queue: q, task: t, version: v, status });
    else ctx.out(`${describeKey(q, t, v)}: ${status === 'undrained' ? 'undrained: new tasks of it are accepted again' : 'not draining: nothing to undo'}`);
    return status === 'undrained' ? EXIT.ok : EXIT.refused;
  },
};

interface DrainStatus {
  readonly state: 'settling' | 'draining' | 'empty' | 'not_draining';
  readonly generation: string | null;
  readonly live: Record<string, boolean | null> | null;
  readonly waiting_for: { pid?: number; xmin?: string | null; xid?: string | null; prepared?: string } | null;
  readonly schedules: number | null;
  readonly drained_at: string | null;
  readonly settled_at: string | null;
}

/** drain_status, its own READ COMMITTED transaction; Db.query calls it again at once on 40001. */
async function drainStatus(ctx: Ctx, q: string, t: string, v: number): Promise<DrainStatus> {
  const db = await ctx.db();
  return (await db.one<{ s: DrainStatus }>('select ripresa_v1.drain_status($1, $2, $3) as s', [q, t, v])).s;
}

function statusLines(q: string, t: string, v: number, s: DrainStatus): string[] {
  const head = `${describeKey(q, t, v)}: ${s.state}${s.generation === null ? '' : ` (generation ${s.generation})`}`;
  if (s.state === 'not_draining') return [`${describeKey(q, t, v)}: not draining`];
  const lines = [head];
  if (s.state === 'settling') {
    const w = s.waiting_for;
    const who = w === null ? 'transactions that began before the drain' : w.prepared !== undefined
      ? `prepared transaction ${JSON.stringify(w.prepared)} (xid ${w.xid ?? '?'}): COMMIT PREPARED or ROLLBACK PREPARED it`
      : `backend ${w.pid ?? '?'}${w.xmin ? ` (snapshot xmin ${w.xmin})` : ''}${w.xid ? ` (xid ${w.xid})` : ''}: a transaction that may have missed the drain; it settles once that ends`;
    lines.push(`  waiting for: ${who}`);
  }
  if (s.live !== null) {
    const parts = Object.entries(s.live).map(([state, has]) => `${state} ${has === null ? 'unknown' : has ? 'yes' : 'no'}`);
    lines.push(`  live tasks: ${parts.join(', ')}`);
  }
  if ((s.schedules ?? 0) > 0) lines.push(`  schedules: ${int(s.schedules ?? 0)}${(s.schedules ?? 0) >= 100 ? '+' : ''} still name this version: redeclare them at the new one`);
  lines.push(`  drained at ${time(s.drained_at)}${s.settled_at ? `, settled at ${time(s.settled_at)}` : ''}`);
  return lines;
}

export const versionsStatus: CommandSpec<Ctx> = {
  path: ['versions', 'status'],
  summary: 'a drain\'s state: settling, then draining while live tasks of the version remain, then empty',
  args: KEY_ARGS,
  flags: [
    { name: 'wait', type: 'bool', help: 'poll until the drain is empty, saying what changes' },
    { name: 'interval-ms', type: 'int', value: '<ms>', help: 'with --wait: between two calls, 100 to 600000 (default 1000)' },
    { name: 'timeout-ms', type: 'int', value: '<ms>', help: 'with --wait: give up after this many milliseconds, exit 7 (default 0: never)' },
  ],
  details: [
    'Needs the administrator role; runs on a primary. settling: transactions that may have missed the drain are still open',
    '(the one it waits for is named); draining: live tasks of the version remain (or the running set is too large to read',
    'whole); empty: none is left, and no enqueue that missed the drain can still commit one. Each call works for one drain,',
    'its generation; one undone or redone during the call is called again at once. Exit 0 (with --wait: once empty), 6 not',
    'draining, 7 --wait timed out or the drain was undone while waiting.',
  ].join('\n'),
  async run(ctx) {
    const [q, t, v] = key(ctx);
    const wait = ctx.bool('wait');
    const interval = ctx.int('interval-ms', 100, 600_000, 1000);
    const timeout = ctx.int('timeout-ms', 0, 31_536_000_000, 0);
    let s = await drainStatus(ctx, q, t, v);
    if (s.state === 'not_draining') {
      if (ctx.json) ctx.emit({ queue: q, task: t, version: v, status: s });
      throw new CliError('not_found', `${describeKey(q, t, v)} isn't draining`, `\`ripresa versions drain ${q} ${t} ${v}\` drains it; \`ripresa versions\` shows each version's drain`);
    }
    if (!wait) {
      if (ctx.json) ctx.emit({ queue: q, task: t, version: v, status: s });
      else ctx.out(statusLines(q, t, v, s).join('\n'));
      return EXIT.ok;
    }
    const started = Date.now();
    const changes: Array<{ at: string; state: string; generation: string | null; note?: string }> = [];
    const say = (note: string | undefined): void => {
      changes.push({ at: new Date().toISOString().replace(/(\.\d{3})Z$/, '$1000Z'), state: s.state, generation: s.generation, ...(note === undefined ? {} : { note }) });
      if (!ctx.json) {
        if (note !== undefined) ctx.out(note);
        ctx.out(statusLines(q, t, v, s).join('\n'));
      }
    };
    say(undefined);
    while (s.state !== 'empty') {
      if (timeout > 0 && Date.now() - started >= timeout) {
        if (ctx.json) ctx.emit({ queue: q, task: t, version: v, status: s, changes, timed_out: true });
        throw new CliError('refused', `${describeKey(q, t, v)} is still ${s.state} after ${duration(timeout)}`, 'run it again, or look at what it waits for (`ripresa versions status` without --wait)');
      }
      await new Promise((resolve) => setTimeout(resolve, interval));
      const before = s;
      s = await drainStatus(ctx, q, t, v);
      if (s.state === 'not_draining') {
        if (ctx.json) ctx.emit({ queue: q, task: t, version: v, status: s, changes });
        throw new CliError('refused', `${describeKey(q, t, v)} was undrained while waiting`, `\`ripresa versions drain ${q} ${t} ${v}\` drains it again`);
      }
      if (s.generation !== before.generation) say(`the drain was undone and done again: generation ${before.generation ?? '-'} became ${s.generation ?? '-'}, and its wait starts over`);
      else if (s.state !== before.state || JSON.stringify(s.waiting_for) !== JSON.stringify(before.waiting_for)) say(undefined);
    }
    if (ctx.json) ctx.emit({ queue: q, task: t, version: v, status: s, changes });
    return EXIT.ok;
  },
};
