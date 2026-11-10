// Helpers for E11's tests (contract section "Changing workflow code (E11)"; design
// docs/design/versioning.md): typed calls to patched, replay_outline and the drain functions, and
// what the engine stored, read as the owner.

import type { Lease } from '../engine/helpers.ts';
import type { Runner } from '../waits/helpers.ts';

export interface Patched {
  status: string;
  seq: number | null;
  kind: string | null;
  name: string | null;
}

export const PATCHED_SQL = 'select * from ripresa_v1.patched($1, $2, $3, $4, $5)';
export const PUT_SQL = 'select * from ripresa_v1.put_checkpoint($1, $2, $3, $4, $5, $6, $7)';

export const patchedArgs = (l: Lease, seq: number, name: string): unknown[] => [l.task_id, l.epoch, l.lease_token, seq, name];
export const stepArgs = (l: Lease, seq: number, name: string): unknown[] => [
  l.task_id,
  l.epoch,
  l.lease_token,
  seq,
  'step',
  name,
  JSON.stringify({ ok: seq }),
];

export function patched(r: Runner, l: Lease, seq: number, name: string): Promise<Patched> {
  return r.one<Patched>(PATCHED_SQL, patchedArgs(l, seq, name));
}

export function outline(r: Runner, taskId: string): Promise<{ last_seq: number; patches: string[] }> {
  return r.one('select * from ripresa_v1.replay_outline($1)', [taskId]);
}

export interface Barrier {
  horizon: string | null;
  passed: boolean;
  waiting_for: Record<string, string | number | null> | null;
}

const BARRIER_SQL = 'select horizon::text as horizon, passed, waiting_for from ripresa.xact_barrier($1::xid8, $2::xid8, $3)';

/**
 * ripresa.xact_barrier, in a READ COMMITTED transaction of its own (`own`, whatever the database's
 * default level), or else as a statement of the caller's.
 */
export async function barrier(r: Runner, mark: string, horizon: string | null = null, xids = true, own = true): Promise<Barrier> {
  if (!own) return r.one<Barrier>(BARRIER_SQL, [mark, horizon, xids]);
  await r.query('begin isolation level read committed');
  try {
    const row = await r.one<Barrier>(BARRIER_SQL, [mark, horizon, xids]);
    await r.query('commit');
    return row;
  } catch (err) {
    await r.query('rollback').catch(() => undefined);
    throw err;
  }
}

/** A committed change whose mark is its own transaction's xid, as drain_version records it. */
export async function change(r: Runner): Promise<string> {
  await r.query('begin');
  const { mark } = await r.one<{ mark: string }>('select pg_current_xact_id()::text as mark');
  await r.query('commit');
  return mark;
}

/** The xid of the runner's transaction, assigned if it has none. */
export async function xidOf(r: Runner): Promise<string> {
  return (await r.one<{ xid: string }>('select pg_current_xact_id()::text as xid')).xid;
}

/** An xid8 as the activity views show it: its 32-bit xid. */
export const xid32 = (xid8: string): string => (BigInt(xid8) % 2n ** 32n).toString();

/** Every row of the task's history, patches included, in seq order. */
export function history(r: Runner, taskId: string) {
  return r.query<{ seq: number; kind: string; name: string; value: unknown }>(
    'select seq, kind, name, value from ripresa.checkpoints where task_id = $1 order by seq',
    [taskId],
  );
}

/** drain_version, as the runner's role. */
export async function drain(r: Runner, queue: string, task: string, version: number, options: Record<string, unknown> = {}): Promise<string> {
  const sql = 'select ripresa_v1.drain_version($1, $2, $3, $4) as s';
  return (await r.one<{ s: string }>(sql, [queue, task, version, JSON.stringify(options)])).s;
}

/** undrain_version, as the runner's role. */
export async function undrain(r: Runner, queue: string, task: string, version: number, options: Record<string, unknown> = {}): Promise<string> {
  const sql = 'select ripresa_v1.undrain_version($1, $2, $3, $4) as s';
  return (await r.one<{ s: string }>(sql, [queue, task, version, JSON.stringify(options)])).s;
}

export type Live = Record<'ready' | 'scheduled' | 'held' | 'waiting' | 'quarantined' | 'running', boolean | null>;

export interface DrainStatus {
  state: 'settling' | 'draining' | 'empty' | 'not_draining';
  generation: string | null;
  live: Live | null;
  waiting_for: Record<string, string | number | null> | null;
  schedules: number;
  drained_at: string | null;
  settled_at: string | null;
}

export const DRAIN_STATUS_SQL = 'select ripresa_v1.drain_status($1, $2, $3) as s';

/**
 * drain_status, as the CLI calls it: at READ COMMITTED in a transaction of its own (whatever the
 * database's default level), or else as a statement of the caller's open transaction.
 */
export async function drainStatus(r: Runner, queue: string, task: string, version: number, own = true): Promise<DrainStatus> {
  if (!own) return (await r.one<{ s: DrainStatus }>(DRAIN_STATUS_SQL, [queue, task, version])).s;
  await r.query('begin isolation level read committed');
  try {
    const { s } = await r.one<{ s: DrainStatus }>(DRAIN_STATUS_SQL, [queue, task, version]);
    await r.query('commit');
    return s;
  } catch (err) {
    await r.query('rollback').catch(() => undefined);
    throw err;
  }
}

/** The key's drain row as stored, read as the owner; null when the key isn't drained. */
export async function drainRow(r: Runner, queue: string, task: string, version: number) {
  const rows = await r.query<{ mark: string; horizon: string | null; settled_at: Date | null; actor: string; on_behalf_of: string | null; reason: string | null }>(
    `select mark::text as mark, horizon::text as horizon, settled_at, actor, on_behalf_of, reason
       from ripresa.version_drains where queue = $1 and task = $2 and version = $3`,
    [queue, task, version],
  );
  return rows[0] ?? null;
}

/** A row of version_inventory's page. */
export interface InventoryRow {
  queue: string;
  task: string;
  version: number;
  ready: number;
  scheduled: number;
  sleeping: number;
  held: number;
  waiting: number;
  running: number | null;
  quarantined: number;
  capped: string[];
  oldest: { task_id: string; state: string; enqueued_at: string; exact: boolean } | null;
  ready_since: string | null;
  workers: number;
  stranded: boolean | null;
  drain: { state: string; since: string } | null;
}

export interface Inventory {
  versions: InventoryRow[];
  running_seen: Array<{ key: [string, string, number]; count: number }>;
  next: { key: [string, string, number] | null; running_after: string | null } | null;
  capped: boolean;
  running_exact: boolean;
  workers_exact: boolean;
}

export const INVENTORY_SQL = 'select ripresa_v1.version_inventory($1, $2, $3::jsonb, $4) as v';

/** version_inventory, as the runner's role. */
export async function inventory(r: Runner, queue: string | null = null, after: unknown = null, limit = 100, liveMs = 30_000): Promise<Inventory> {
  return (await r.one<{ v: Inventory }>(INVENTORY_SQL, [queue, liveMs, after === null ? null : JSON.stringify(after), limit])).v;
}

/** SQL for the id of row g (an SQL expression) of a series: series order first, then g. */
export const seriesId = (series: number, g: string): string =>
  `('00000000-0000-7000-${series.toString(16).padStart(4, '0')}-' || lpad(to_hex(${g}), 12, '0'))::uuid`;

/** The id of row g of a series, as text. */
export const seriesIdText = (series: number, g: number): string =>
  `00000000-0000-7000-${series.toString(16).padStart(4, '0')}-${g.toString(16).padStart(12, '0')}`;

export interface Grown {
  queue: string;
  task?: string;
  version?: number;
  state: 'ready' | 'scheduled' | 'held' | 'waiting' | 'quarantined' | 'running';
  series: number;
  /** Rows from + 1 to to. */
  from?: number;
  to: number;
  /** SQL for the priority, given g. */
  priority?: string;
  /** Whether the run has started (started_at set): a scheduled task that slept, not a delayed one. */
  started?: boolean;
}

/**
 * Tasks straight into ripresa.tasks, as the owner, without the attempts, leases and waits the engine
 * writes behind them; their queue must exist. Ready ones become ready in id order, a millisecond
 * apart, at T0 less an hour.
 */
export async function grow(r: Runner, b: Grown): Promise<void> {
  const at = "'2030-01-01T00:00:00Z'::timestamptz - interval '1 hour' + g * interval '1 ms'";
  const running = b.state === 'running';
  const started = running || b.started === true;
  for (let start = b.from ?? 0; start < b.to; start += 25_000) {
    await r.query(`
      insert into ripresa.tasks (id, queue, task, state, priority, run_at, handler_version, payload, max_attempts, retry,
        enqueued_at, root_id, epoch, started_at, worker_id, lease_token)
      select ${seriesId(b.series, 'g')}, $1, $2, $3, ${b.priority ?? '0'}, ${b.state === 'scheduled' ? `${at} + interval '1 day'` : at}, $4, '{}', 1,
        '{"kind": "none"}', ${at}, ${seriesId(b.series, 'g')}, ${started ? 1 : 0}, ${started ? at : 'null'},
        ${running ? "'00000000-0000-4000-8000-0000000000c1'::uuid" : 'null'}, ${running ? 'md5(g::text)::uuid' : 'null'}
      from generate_series($5::int, $6::int) as g`,
      [b.queue, b.task ?? 'job', b.state, b.version ?? 1, start + 1, Math.min(b.to, start + 25_000)],
    );
  }
}

/** A line of export format 1. */
export type Line = { type: string; task_id?: string } & Record<string, unknown>;

export interface PageLine {
  type: 'page';
  next: { filter: Record<string, unknown>; path: string; key: unknown; task: Record<string, unknown> | null; txn: string | null } | null;
  scanned: number;
  bytes: number;
}

/** export_page, as the runner's role: the lines and the page line apart. */
export async function exportPage(r: Runner, filter: unknown, after: unknown = null, limit = 100): Promise<{ lines: Line[]; page: PageLine }> {
  const rows = await r.query<{ l: Line }>('select l from ripresa_v1.export_page($1::jsonb, $2::jsonb, $3) as e (l)', [
    JSON.stringify(filter),
    after === null ? null : JSON.stringify(after),
    limit,
  ]);
  const last = rows.pop()?.l as unknown as PageLine;
  if (last?.type !== 'page') throw new Error('export_page ended without its page line');
  return { lines: rows.map((x) => x.l), page: last };
}

/** The queue's drains counter. */
export async function drainsOf(r: Runner, queue: string): Promise<number | null> {
  const rows = await r.query<{ drains: number }>('select drains from ripresa.queues where name = $1', [queue]);
  return rows[0]?.drains ?? null;
}
