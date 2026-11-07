// Helpers for E22's engine tests (contract section "Durable AI agents (E22)"): typed calls to the
// message log's functions.

import type { Lease } from '../engine/helpers.ts';
import type { Runner } from '../waits/helpers.ts';

export interface Appended {
  status: string;
  first_position: string | null;
  count: number | null;
}

export interface Entry {
  position: string;
  run: number;
  seq: number;
  value: unknown;
  created_at: Date;
}

export const APPEND_SQL = 'select * from ripresa_v1.log_append($1, $2, $3, $4, $5, $6::jsonb)';

export function appendArgs(l: Lease, seq: number, log: string, entries: unknown[]): unknown[] {
  return [l.task_id, l.epoch, l.lease_token, seq, log, JSON.stringify(entries)];
}

/** log_append; bigint first_position arrives as a string. */
export function append(r: Runner, l: Lease, seq: number, log: string, entries: unknown[]): Promise<Appended> {
  return r.one<Appended>(APPEND_SQL, appendArgs(l, seq, log, entries));
}

export function entries(r: Runner, taskId: string, log: string, after = -1, limit = 100): Promise<Entry[]> {
  return r.query<Entry>('select * from ripresa_v1.log_entries($1, $2, $3, $4)', [taskId, log, after, limit]);
}

export function tail(r: Runner, taskId: string, log: string, limit = 100): Promise<Entry[]> {
  return r.query<Entry>('select * from ripresa_v1.log_tail($1, $2, $3)', [taskId, log, limit]);
}

export async function head(r: Runner, taskId: string, log: string): Promise<number> {
  return Number((await r.one<{ h: string }>('select ripresa_v1.log_head($1, $2) as h', [taskId, log])).h);
}

/** The values stored in a log, in position order, read from the table. */
export async function stored(r: Runner, taskId: string, log: string): Promise<Array<[number, unknown]>> {
  const rows = await r.query<{ position: string; value: unknown }>(
    'select position, value from ripresa.log_entries where task_id = $1 and log = $2 order by position',
    [taskId, log],
  );
  return rows.map((row) => [Number(row.position), row.value]);
}

/** Rows of a task in each of the log tables. */
export async function logRows(r: Runner, taskId: string): Promise<{ entries: number; logs: number; counts: number | null }> {
  return r.one(
    `select (select count(*)::int from ripresa.log_entries where task_id = $1) as entries,
            (select count(*)::int from ripresa.logs where task_id = $1) as logs,
            (select logs from ripresa.log_counts where task_id = $1) as counts`,
    [taskId],
  );
}
