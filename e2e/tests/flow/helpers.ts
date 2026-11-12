// Helpers for the flow-control tests (E09, contract: "Flow control (E09)"): invariant I7's catalog queries and
// shortcuts for limits and slots.

import type pg from 'pg';

import { Engine, type Lease } from '../engine/helpers.ts';

/**
 * I7's catalog queries (docs/spec/invariants.md), each returning the rows that break it:
 * - conservation: for each limit, tokens + holders - owed = max_running, no slot both a token and a
 *   holder, and so never more holders than max_running plus what a lowered limit still owes;
 * - ownership: a holder belongs to its task's current attempt, which is running, or ended suspended
 *   or waiting and the task is suspended, woken or held: the slot was kept under keep_slots, and
 *   stays kept whatever the setting says now (review F8);
 * - running: a running task holds a slot of every limit it is under (valid while no limit was set
 *   after its claim, as in these tests);
 * - token_beside_debt: a limit with both a token and an owed row. A free that overlapped a lowering
 *   leaves one, and so does a raise of a limit that still owes, until the limit's next claims pay
 *   the debt with the tokens; these tests check where no such free or raise is in flight, or after
 *   those claims;
 * - running_over_limit: more tasks running under a limit than its max_running plus what it owes
 *   (valid while no limit was set after the claims of the tasks running);
 * - orphans: a token or an owed row of a limit that no longer exists. A free that overlapped a
 *   removal leaves a token, until the flow job's next sweep; these tests check after it.
 */
export const I7_QUERIES = {
  conservation: `
    select k.id, k.queue, k.key, k.max_running, f.n as free, s.n as held, o.n as owed
    from ripresa.flow_keys as k
    cross join lateral (select count(*)::int as n from ripresa.flow_free as x where x.key_id = k.id) as f
    cross join lateral (select count(*)::int as n from ripresa.flow_slots as x where x.key_id = k.id) as s
    cross join lateral (select count(*)::int as n from ripresa.flow_owed as x where x.key_id = k.id) as o
    where f.n + s.n - o.n <> k.max_running
       or exists (select 1 from ripresa.flow_free as x join ripresa.flow_slots as y using (key_id, slot)
                  where x.key_id = k.id)`,
  ownership: `
    select s.key_id, s.slot, s.task_id, s.epoch, t.state
    from ripresa.flow_slots as s
    join ripresa.flow_keys as k on k.id = s.key_id
    left join ripresa.tasks as t on t.id = s.task_id and t.epoch = s.epoch
    where t.id is null
       or not (t.state = 'running'
               or (t.state in ('scheduled', 'ready', 'waiting', 'held')
                   and (t.state = 'waiting'
                        or exists (select 1 from ripresa.attempts as a
                                   where a.task_id = t.id and a.epoch = t.epoch
                                     and a.outcome in ('suspended', 'waiting')))))`,
  running: `
    select t.id, k.id as key_id
    from ripresa.tasks as t
    join ripresa.flow_keys as k on k.queue = t.queue and (k.key is null or k.key = t.flow_key)
    where t.state = 'running'
      and not exists (select 1 from ripresa.flow_slots as s
                      where s.key_id = k.id and s.task_id = t.id and s.epoch = t.epoch)`,
  token_beside_debt: `
    select k.id, k.queue, k.key
    from ripresa.flow_keys as k
    where exists (select 1 from ripresa.flow_free as f where f.key_id = k.id)
      and exists (select 1 from ripresa.flow_owed as o where o.key_id = k.id)`,
  running_over_limit: `
    select k.id, k.queue, k.key, k.max_running, r.n as running, o.n as owed
    from ripresa.flow_keys as k
    cross join lateral (select count(*)::int as n from ripresa.tasks as t
                        where t.queue = k.queue and t.state = 'running' and (k.key is null or t.flow_key = k.key)) as r
    cross join lateral (select count(*)::int as n from ripresa.flow_owed as x where x.key_id = k.id) as o
    where r.n > k.max_running + o.n`,
  orphans: `
    select 'free' as kind, f.key_id, f.slot from ripresa.flow_free as f
    where not exists (select 1 from ripresa.flow_keys as k where k.id = f.key_id)
    union all
    select 'owed', o.key_id, o.slot from ripresa.flow_owed as o
    where not exists (select 1 from ripresa.flow_keys as k where k.id = o.key_id)`,
} as const;

/** Every I7 violation, by query; empty when the invariant holds. */
export async function i7Violations(client: pg.ClientBase): Promise<Record<string, unknown[]>> {
  const out: Record<string, unknown[]> = {};
  for (const [name, sql] of Object.entries(I7_QUERIES)) {
    const { rows } = await client.query(sql);
    if (rows.length > 0) out[name] = rows;
  }
  return out;
}

export interface LimitStatus {
  queue: string;
  key: string | null;
  kind: string;
  max_running: string;
  keep_slots: boolean | null;
  in_use: string;
  owed: string | null;
  held: string | null;
}

export async function flowStatus(e: Engine, queue = 'q', key: string | null = null): Promise<LimitStatus[]> {
  return e.query<LimitStatus>('select * from ripresa_v1.flow_status($1, $2)', [queue, key]);
}

/** The status of one key's limit as numbers: slots in use, held tasks and owed slots. */
export async function keyUse(e: Engine, key: string | null, queue = 'q'): Promise<{ inUse: number; held: number; owed: number; max: number }> {
  const rows = (await flowStatus(e, queue)).filter((r) => r.key === key && r.kind !== 'admission');
  const r = rows[0];
  if (r === undefined) throw new Error(`no limit for key ${key} in ${queue}`);
  return { inUse: Number(r.in_use), held: Number(r.held), owed: Number(r.owed), max: Number(r.max_running) };
}

/** States of the given tasks, in order, live or finished (E17's history layout: ripresa_test.tasks). */
export async function states(e: Engine, ids: string[]): Promise<string[]> {
  const rows = await e.query<{ id: string; state: string }>('select id, state from ripresa_test.tasks where id = any ($1)', [ids]);
  const by = new Map(rows.map((r) => [r.id, r.state]));
  return ids.map((id) => by.get(id) ?? 'missing');
}

/**
 * Enqueues `n` tasks with concurrency key `key` (null: none), and returns them in claim order, which
 * is also the order admission takes them in. That is enqueue order, except for tasks enqueued in one
 * millisecond under a frozen clock: their run_at is equal and their ids, uuidv7, are ordered by
 * their random bits.
 */
export async function enqueueKeyed(e: Engine, n: number, key: string | null, queue = 'q', extra: Record<string, unknown> = {}): Promise<string[]> {
  const ids: string[] = [];
  for (let i = 0; i < n; i++) {
    ids.push(await e.enqueue(queue, 'job', { i, key }, key === null ? extra : { ...extra, concurrency_key: key }));
  }
  const rows = await e.query<{ id: string }>(
    'select id from ripresa.tasks where id = any ($1) order by claim_rank, run_at, id',
    [ids],
  );
  return rows.map((r) => r.id);
}

/** A lease from a claimed row. */
export function lease(c: { task_id: string; epoch: string; lease_token: string }): Lease {
  return { task_id: c.task_id, epoch: c.epoch, lease_token: c.lease_token };
}
