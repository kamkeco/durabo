// Counts computed from ripresa.metric_deltas directly (E18 round 1a): the fold and metrics() are
// round 1b's, so these sums are what they will publish. Each is one statement, so at READ COMMITTED
// it judges one snapshot.

import type pg from 'pg';

export const LIVE_STATES = ['scheduled', 'ready', 'held', 'running', 'waiting', 'quarantined'];

/**
 * The rows where a live gauge summed from the deltas (in less out, over kinds m, o, i and r) differs
 * from the table's count, per queue, routing key and live state. No rows: every gauge is exact.
 */
export const GAUGE_DIFF_SQL = `
  with d as (
    select queue, task, version, to_state as state, n from ripresa.metric_deltas
    where kind in ('m', 'i', 'r') and to_state <> '-'
    union all
    select queue, task, version, from_state, -n from ripresa.metric_deltas
    where kind in ('m', 'o') and from_state <> '-'
  ), g as (
    select queue, task, version, state, sum(n)::bigint as n from d
    where state in ('scheduled', 'ready', 'held', 'running', 'waiting', 'quarantined')
    group by 1, 2, 3, 4
  ), t as (
    select queue, task, handler_version as version, state, count(*)::bigint as n from ripresa.tasks
    where state in ('scheduled', 'ready', 'held', 'running', 'waiting', 'quarantined')
    group by 1, 2, 3, 4
  )
  select coalesce(g.queue, t.queue) as queue, coalesce(g.task, t.task) as task,
         coalesce(g.version, t.version) as version, coalesce(g.state, t.state) as state,
         coalesce(g.n, 0) as gauge, coalesce(t.n, 0) as tasks
  from g full join t on (g.queue, g.task, g.version, g.state) = (t.queue, t.task, t.version, t.state)
  where coalesce(g.n, 0) <> coalesce(t.n, 0)
  order by 1, 2, 3, 4`;

export interface GaugeDiff {
  queue: string;
  task: string;
  version: number;
  state: string;
  gauge: string;
  tasks: string;
}

type Querier = Pick<pg.ClientBase, 'query'>;

export async function gaugeDiffs(c: Querier): Promise<GaugeDiff[]> {
  return (await c.query<GaugeDiff>(GAUGE_DIFF_SQL)).rows;
}

/** A count of events over the deltas: `where` filters them (aliases: op is its name), grouped by `by`. */
export async function events(c: Querier, where: string, by = "''"): Promise<Record<string, number>> {
  const rows = (
    await c.query<{ k: string; n: string }>(
      `select (${by})::text as k, sum(n)::bigint as n
       from (select d.*, ripresa.entered_name(d.op) as op_name from ripresa.metric_deltas as d) as d
       where ${where} group by 1 order by 1`,
    )
  ).rows;
  return Object.fromEntries(rows.map((r) => [r.k, Number(r.n)]));
}

export interface Delta {
  kind: string;
  from_state: string;
  to_state: string;
  op: string;
  cause: string;
  ms: string | null;
  version: number;
}

/** Something that runs a query and returns its rows (Engine, the waits tests' Runner). */
export interface RowQuerier {
  query<R extends pg.QueryResultRow = Record<string, unknown>>(text: string, params?: unknown[]): Promise<R[]>;
}

const SHAPE_SQL = `select id::text as id, state, queue || '/' || task || '/' || handler_version as key from ripresa.tasks`;
const FINAL = new Set(['succeeded', 'failed', 'cancelled']);

/**
 * Rule (f) leaves the metric deltas out of a tick batch's row count (contract section 8), bounded
 * by two a transition: this witness, taken before a call in the same transaction, says after it how
 * many deltas the call wrote and how many it should have (one a transition, two for a routing-key
 * move, one for an insert or a live task's delete, none for a finished task's delete).
 */
export async function deltaWitness(c: RowQuerier): Promise<{ check(): Promise<{ deltas: number; transitions: number }> }> {
  const shape = async () => new Map((await c.query<{ id: string; state: string; key: string }>(SHAPE_SQL)).map((r) => [r.id, r]));
  const before = await shape();
  const [mark] = await c.query<{ id: string }>('select coalesce(max(id), 0) as id from ripresa.metric_deltas');
  return {
    async check() {
      const after = await shape();
      let transitions = 0;
      for (const [id, a] of after) {
        const b = before.get(id);
        if (!b) transitions += 1;
        else if (b.key !== a.key) transitions += 2;
        else if (b.state !== a.state) transitions += 1;
      }
      for (const [id, b] of before) if (!after.has(id) && !FINAL.has(b.state)) transitions += 1;
      const [d] = await c.query<{ n: string }>('select count(*) as n from ripresa.metric_deltas where id > $1', [mark?.id ?? 0]);
      return { deltas: Number(d?.n ?? 0), transitions };
    },
  };
}

/** The newest delta's id, 0 with none: a mark for deltasSince. */
export async function lastDeltaId(c: Querier): Promise<number> {
  return Number((await c.query<{ id: string }>('select coalesce(max(id), 0) as id from ripresa.metric_deltas')).rows[0]?.id);
}

/** The deltas written after the mark, in order, op by name. A delta names a routing key, not a task. */
export async function deltasSince(c: Querier, mark: number): Promise<Delta[]> {
  return (
    await c.query<Delta>(
      `select d.kind, d.from_state, d.to_state, ripresa.entered_name(d.op) as op, d.cause, d.ms, d.version
       from ripresa.metric_deltas as d where d.id > $1 order by d.id`,
      [mark],
    )
  ).rows;
}
