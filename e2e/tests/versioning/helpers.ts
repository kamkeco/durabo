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

/** The queue's drains counter. */
export async function drainsOf(r: Runner, queue: string): Promise<number | null> {
  const rows = await r.query<{ drains: number }>('select drains from ripresa.queues where name = $1', [queue]);
  return rows[0]?.drains ?? null;
}
