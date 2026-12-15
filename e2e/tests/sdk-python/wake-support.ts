// Helpers for the Python worker's wake-up tests (wake.e2e.ts, wake-faults.e2e.ts): queues on
// distinct shards, the listener's backend from the worker's log, and the wake keys a backend holds,
// read from pg_locks: shard s's arm is the advisory key (lock_space(), 1000 + s), held exclusively,
// its cover (lock_space(), 1100 + s), held shared.

import type { FxEntry, TestDb } from '../../fixtures/index.ts';
import { expect } from '../../fixtures/index.ts';
import type { ManagedProcess } from '../../support/processes.ts';
import { waitUntil } from '../../support/wait.ts';
import { shardOf, wakeChannels } from '../notify/helpers.ts';
import { quoteIdent, withRoles } from '../security/helpers.ts';
import { taskRow, waitForEffect } from './support.ts';

/** An idle worker that polls every 30 s: a task that starts within a second or two was woken. */
export const IDLE = ['--poll', '30', '--lease', '10', '--concurrency', '2', '--debug'];

/** Queue names on `count` distinct shards, with their channels. */
export async function onShards(db: TestDb, count: number): Promise<{ queue: string; channel: string; shard: number }[]> {
  const names = Array.from({ length: 64 }, (_, i) => `wq-${i}`);
  const map = await wakeChannels(db, names);
  const picked: { queue: string; channel: string; shard: number }[] = [];
  for (const queue of names) {
    const channel = map.get(queue) ?? '';
    if (picked.length < count && !picked.some((p) => p.channel === channel)) picked.push({ queue, channel, shard: shardOf(channel) ?? -1 });
  }
  expect(picked).toHaveLength(count);
  return picked;
}

const LISTENING = /durabo\.listener: listening for wake-ups on \S+, backend pid (\d+)/;

/** The listener backend's PID, from the worker's latest "listening" line (after `after`). */
export async function listenerPid(worker: ManagedProcess, after = 0): Promise<number> {
  const line = await worker.waitForLine(LISTENING, { timeoutMs: 20_000, after });
  return Number(line.match[1]);
}

/** The PID of the worker's current listener backend, from its last "listening" line. */
export function latestPid(worker: ManagedProcess): number {
  const found = [...worker.output().matchAll(new RegExp(LISTENING.source, 'g'))].at(-1);
  return Number(found?.[1] ?? 0);
}

/** How many sessions the worker's listener has opened so far ("listening" lines). */
export function sessions(worker: ManagedProcess): number {
  return [...worker.output().matchAll(new RegExp(LISTENING.source, 'g'))].length;
}

/** The wake keys a backend holds, as "arm <s>" or "cover <s>". */
export async function keys(db: TestDb, pid: number): Promise<string[]> {
  const rows = await db.query<{ objid: number; mode: string }>(
    "select objid::int as objid, mode from pg_locks where locktype = 'advisory' and pid = $1 and classid = durabo.lock_space()::oid and granted order by objid",
    [pid],
  );
  return rows.map((r) => (r.objid >= 1100 ? `cover ${r.objid - 1100}` : `arm ${r.objid - 1000}`));
}

export async function holds(db: TestDb, pid: number, key: string, what: string): Promise<void> {
  await waitUntil(async () => ((await keys(db, pid)).includes(key) ? true : undefined), `${what} holding ${key}`, { timeoutMs: 20_000, intervalMs: 20 });
}

/** Milliseconds from the task's enqueue to its handler's first line, both by the database's clock. */
export async function wokenIn(db: TestDb, fx: Parameters<typeof waitForEffect>[0], id: string): Promise<number> {
  const started = await waitForEffect(fx, id, 'start', { timeoutMs: 20_000 });
  const row = (await taskRow(db, id)) as unknown as { enqueued_at: string };
  return started.at.getTime() - new Date(row.enqueued_at).getTime();
}

/**
 * Makes every handover fail: `notify_enabled(null, 'wake')`, which only a handover asks (inside
 * `wake_release` and `wake_handover`), raises as a full lock table would (53200), or with
 * `errcode`. Returns the function that puts the real one back; calling it again does nothing.
 */
export async function failHandovers(db: TestDb, errcode = '53200'): Promise<() => Promise<void>> {
  if (!/^[0-9A-Z]{5}$/.test(errcode)) throw new Error(`not an SQLSTATE: ${errcode}`);
  await db.query('alter function durabo.notify_enabled(text, text) rename to notify_enabled_real');
  await db.query(
    `create function durabo.notify_enabled(p_queue text, p_kind text) returns boolean language plpgsql as $$
     begin
       if p_queue is null then raise exception 'out of shared memory' using errcode = '${errcode}'; end if;
       return durabo.notify_enabled_real(p_queue, p_kind);
     end $$`,
  );
  let restored = false;
  return async () => {
    if (restored) return;
    restored = true;
    await db.query('drop function durabo.notify_enabled(text, text)');
    await db.query('alter function durabo.notify_enabled_real(text, text) rename to notify_enabled');
  };
}

/** The advisory lock a held `wake_release` holds while it is out (`holdReleaseBesideClaim`). */
const RELEASE_OUT = [20261101, 13] as const;

/**
 * A rendezvous between `wake_release` and the claim of a task of `queue`, which finds whether the two
 * were out at once whichever reaches PostgreSQL first (Astra's round-12 follow-up: the earlier helper
 * recorded nothing when the parallel claim had already taken the task as the release began).
 *
 * - `wake_release` sees the ready task before signalling the claim with an advisory lock. It holds
 *   its answer while the task is ready, up to 3 s (inside the listener's 5 s deadline), and records in
 *   `public.release_seen` whether the task was claimed by then and when it answered.
 * - A claim that finds a task of `queue` ready waits, up to 2 s (inside the worker's statement
 *   timeout), until that lock is held, records in `public.claim_seen` whether it saw it, then claims.
 *
 * Sent together, the claim proceeds once the release is out and takes the task while the release
 * waits: `claimed` and `saw_release` are both true, in either arrival order. Sent in series, one of the
 * two waits for the other in vain and records false. A release with no ready task, and a claim with
 * none, run as the engine's do and record nothing.
 */
export async function holdReleaseBesideClaim(db: TestDb, queue: string): Promise<void> {
  const ready = `exists (select 1 from durabo.tasks t where t.queue = ${quoteLiteral(queue)} and t.state = 'ready')`;
  const out = `exists (select 1 from pg_catalog.pg_locks l where l.locktype = 'advisory' and l.granted
    and l.database = (select d.oid from pg_catalog.pg_database d where d.datname = current_database())
    and l.classid = ${RELEASE_OUT[0]} and l.objid = ${RELEASE_OUT[1]} and l.objsubid = 2)`;
  await db.query('create table public.release_seen (claimed boolean not null, answered timestamptz not null)');
  await db.query('create table public.claim_seen (saw_release boolean not null, at timestamptz not null)');
  await db.query('alter function durabo_v1.wake_release(text[], text[]) rename to wake_release_real');
  await db.query(
    `create function durabo_v1.wake_release(p_armed text[], p_covered text[]) returns setof text
     language plpgsql volatile security definer set search_path = pg_catalog, durabo, pg_temp as $$
     declare
       ready boolean;
       waited boolean;
     begin
       ready := ${ready};
       waited := ready;
       if ready then
         perform pg_advisory_xact_lock(${RELEASE_OUT[0]}, ${RELEASE_OUT[1]});
       end if;
       for i in 1..150 loop
         exit when not ready;
         perform pg_sleep(0.02);
         ready := ${ready};
       end loop;
       return query select * from durabo_v1.wake_release_real(p_armed, p_covered);
       if waited then
         insert into public.release_seen values (not ready, clock_timestamp());
       end if;
     end $$`,
  );
  await db.query('alter function durabo_v1.claim(uuid, text, jsonb, int, int) rename to claim_real');
  await db.query(
    `create function durabo_v1.claim(p_worker_id uuid, p_queue text, p_capabilities jsonb, p_limit int, p_lease_ms int)
     returns table (
       task_id uuid, epoch bigint, lease_token uuid, lease_expires_at timestamptz, queue text,
       task text, handler_version int, payload jsonb, headers jsonb, failures int, max_attempts int,
       enqueued_at timestamptz, parent_id uuid, root_id uuid, deadline_at timestamptz, now timestamptz,
       more boolean, run int)
     language plpgsql volatile security definer set search_path = pg_catalog, durabo, pg_temp as $$
     #variable_conflict use_column
     declare
       saw boolean := false;
     begin
       if ${ready} then
         for i in 1..100 loop
           saw := ${out};
           exit when saw;
           perform pg_sleep(0.02);
         end loop;
         insert into public.claim_seen values (saw, clock_timestamp());
       end if;
       return query select * from durabo_v1.claim_real(p_worker_id, p_queue, p_capabilities, p_limit, p_lease_ms);
     end $$`,
  );
}

function quoteLiteral(text: string): string {
  return `'${text.replaceAll("'", "''")}'`;
}

/**
 * Login roles named `<database>_<suffix>` (password `secret`), each mapped as a worker by
 * configure_grants, with a URL for each; none can see or signal another's sessions. Dropped
 * afterwards, pass or fail: stop the processes that use them inside `fn`.
 */
export async function withWorkerRoles<T>(db: TestDb, suffixes: readonly string[], fn: (urls: Record<string, string>) => Promise<T>): Promise<T> {
  return withRoles(db, suffixes, async (roles) => {
    const urls: Record<string, string> = {};
    for (const suffix of suffixes) {
      const role = roles[suffix] as string;
      await db.query(`alter role ${quoteIdent(role)} login password 'secret'`);
      const url = new URL(db.directUrl);
      url.username = role;
      url.password = 'secret';
      urls[suffix] = url.toString();
    }
    await db.query('select * from durabo_v1.configure_grants($1)', [JSON.stringify({ worker: Object.values(roles) })]);
    return fn(urls);
  });
}

/** The worker process's CPU time so far, in seconds: worker.py prints it on SIGUSR1. */
export async function cpuSeconds(worker: ManagedProcess): Promise<number> {
  const mark = worker.cursor;
  worker.signal('SIGUSR1');
  const line = await worker.waitForLine(/cpu seconds (\d+(?:\.\d+)?)/, { after: mark, timeoutMs: 10_000 });
  return Number(line.match[1]);
}

/** Renames every overload of `durabo_v1.<from>` to `<to>`, so calls to `<from>` fail with 42883. */
export async function renameFunction(db: TestDb, from: string, to: string): Promise<void> {
  await db.query(
    `do $$ declare r regprocedure; begin
       for r in select p.oid::regprocedure from pg_proc p join pg_namespace n on n.oid = p.pronamespace
                where n.nspname = 'durabo_v1' and p.proname = '${from}' loop
         execute format('alter function %s rename to ${to}', r);
       end loop;
     end $$`,
  );
}

/** What `wake_awaits` recorded: how late each of its awaits returned, and the worker's CPU in cores. */
export function awaitsOf(entry: FxEntry): { late_ms: number[]; cores: number } {
  return entry.detail as { late_ms: number[]; cores: number };
}
