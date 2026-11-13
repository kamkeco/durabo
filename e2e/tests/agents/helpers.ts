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

export interface StreamAppended {
  status: string;
  first_position: string | null;
  last_position: string | null;
}

export interface Chunk {
  position: string;
  run: number;
  seq: number;
  epoch: string;
  try: number;
  value: unknown;
  created_at: Date;
  first_position: string;
}

export const STREAM_APPEND_SQL = 'select * from ripresa_v1.stream_append($1, $2, $3, $4, $5, $6::jsonb)';

export function streamArgs(l: Lease, seq: number, tryNo: number, chunks: unknown[]): unknown[] {
  return [l.task_id, l.epoch, l.lease_token, seq, tryNo, JSON.stringify(chunks)];
}

/** stream_append; bigint positions arrive as strings. */
export function streamAppend(r: Runner, l: Lease, seq: number, tryNo: number, chunks: unknown[]): Promise<StreamAppended> {
  return r.one<StreamAppended>(STREAM_APPEND_SQL, streamArgs(l, seq, tryNo, chunks));
}

export function streamRead(r: Runner, taskId: string, after = -1, limit = 100): Promise<Chunk[]> {
  return r.query<Chunk>('select * from ripresa_v1.stream_read($1, $2, $3)', [taskId, after, limit]);
}

/** E22's history members (E17's layout): two rows members and three heads. */
export const MEMBERS = ['log_entries', 'logs', 'log_counts', 'stream_chunks', 'stream_heads'] as const;
export const HEADS = ['logs', 'log_counts', 'stream_heads'] as const;

export type Places = Record<string, { live: number; finished: number }>;

/** A task's rows in each of E22's members, live and in the finished twins. */
export async function members(r: Runner, id: string): Promise<Places> {
  const out: Places = {};
  for (const m of MEMBERS) {
    out[m] = await r.one<{ live: number; finished: number }>(
      `select (select count(*) from ripresa.${m} where task_id = $1)::int as live,
              (select count(*) from ripresa.finished_${m} where task_id = $1)::int as finished`,
      [id],
    );
  }
  return out;
}

/** Rows of E22's members, in either place, whose task is in no place (the orphan check). */
export async function orphans(r: Runner): Promise<number> {
  return (await r.one<{ n: number }>(
    `select (${MEMBERS.map((m) => `(select count(*)::int from ripresa_test.${m} as x where not exists (select 1 from ripresa_test.tasks as t where t.id = x.task_id))`).join(' + ')}) as n`,
  )).n;
}


/** The stream's stored chunks as [position, value], and its head (null when it never streamed). */
export async function streamStored(r: Runner, taskId: string): Promise<{ chunks: Array<[number, unknown]>; head: number | null }> {
  const rows = await r.query<{ position: string; value: unknown }>(
    'select position, value from ripresa.stream_chunks where task_id = $1 order by position',
    [taskId],
  );
  const h = await r.query<{ n: string }>('select next_position as n from ripresa.stream_heads where task_id = $1', [taskId]);
  return { chunks: rows.map((row) => [Number(row.position), row.value]), head: h[0] ? Number(h[0].n) : null };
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
