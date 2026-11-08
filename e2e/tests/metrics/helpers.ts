// Counts as the fold keeps them (E18, design 2.2): each key's newest cut row of any generation, its
// live pending row of the open round (the newest published generation's next) and every delta from
// the low-water mark, uncapped. Each is one statement, so at READ COMMITTED it judges one snapshot,
// as invariant M1 does (docs/spec/invariant-catalog.ts).

import type pg from 'pg';

export const LIVE_STATES = ['scheduled', 'ready', 'held', 'running', 'waiting', 'quarantined'];

/** Per routing key and live state, its exact-now gauge, n (one statement's CTEs: pub, keys). */
const KEY_GAUGES = `
  pub as (select gen, low from ripresa.metric_published order by gen desc limit 1),
  cut as (
    select c.queue, c.task, c.version, x.state, x.n from ripresa.metric_key_cut as c
    cross join lateral (values ('scheduled', c.scheduled), ('ready', c.ready), ('held', c.held), ('running', c.running),
                               ('waiting', c.waiting), ('quarantined', c.quarantined)) as x(state, n)
    where c.gen = (select max(c2.gen) from ripresa.metric_key_cut as c2
                   where (c2.queue, c2.task, c2.version) = (c.queue, c.task, c.version))
  ), pend as (
    select p.queue, p.task, p.version, x.state, x.n from ripresa.metric_pending as p
    cross join lateral (values ('scheduled', p.scheduled), ('ready', p.ready), ('held', p.held), ('running', p.running),
                               ('waiting', p.waiting), ('quarantined', p.quarantined)) as x(state, n)
    where p.version > 0 and p.round = (select gen + 1 from pub)
      and p.batch = (select max(p2.batch) from ripresa.metric_pending as p2
                     where (p2.round, p2.queue, p2.task, p2.version) = (p.round, p.queue, p.task, p.version))
  ), d as (
    select queue, task, version, to_state as state, n from ripresa.metric_deltas
    where kind in ('m', 'i', 'r') and to_state <> '-' and id >= (select low from pub)
    union all
    select queue, task, version, from_state, -n from ripresa.metric_deltas
    where kind in ('m', 'o') and from_state <> '-' and id >= (select low from pub)
    union all select * from cut
    union all select * from pend
  )`;

/**
 * The rows where a live gauge as the counts keep it (in less out, over kinds m, o, i and r) differs
 * from the table's count, per queue, routing key and live state. No rows: every gauge is exact.
 */
export const GAUGE_DIFF_SQL = `
  with ${KEY_GAUGES}, g as (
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

/**
 * A count of events as the counts keep them: the transitions of each queue's newest cut row of any
 * generation and of its live pending row (as kind m), and the deltas from the low-water mark.
 * `where` filters them (op_name is the op's name), grouped by `by`.
 */
export async function events(c: Querier, where: string, by = "''"): Promise<Record<string, number>> {
  const rows = (
    await c.query<{ k: string; n: string }>(
      `with pub as (select gen, low from ripresa.metric_published order by gen desc limit 1),
       t as (
         select c.t from ripresa.metric_queue_cut as c
         where c.gen = (select max(c2.gen) from ripresa.metric_queue_cut as c2 where c2.queue = c.queue)
         union all
         select p.t from ripresa.metric_pending as p
         where p.version = 0 and p.round = (select gen + 1 from pub)
           and p.batch = (select max(p2.batch) from ripresa.metric_pending as p2
                          where (p2.round, p2.queue, p2.task, p2.version) = (p.round, p.queue, p.task, p.version))
       ), e as (
         select 'm'::"char" as kind, split_part(j.key, ':', 2) as from_state, split_part(j.key, ':', 3) as to_state,
                split_part(j.key, ':', 4)::"char" as op, split_part(j.key, ':', 5) as cause, j.value::bigint as n
         from t cross join lateral jsonb_each(t.t) as j where j.key like 'e:%'
         union all
         select d.kind, d.from_state, d.to_state, d.op, d.cause, d.n from ripresa.metric_deltas as d
         where d.id >= (select low from pub) and d.kind <> 'r'
       )
       select (${by})::text as k, sum(n)::bigint as n
       from (select e.*, ripresa.entered_name(e.op) as op_name from e) as d
       where ${where} and kind in ('m', 'o') group by 1 order by 1`,
    )
  ).rows;
  return Object.fromEntries(rows.map((r) => [r.k, Number(r.n)]));
}

/** One sample of metrics(). */
export interface Sample {
  name: string;
  queue: string | null;
  label: string | null;
  le: number | null;
  value: number;
}

/** metrics() as rows; `key` names each sample `name{queue,label,le}`. */
export async function scrape(c: Querier, opts: { queue?: string; fresh?: boolean; histograms?: boolean } = {}): Promise<Sample[]> {
  return (
    await c.query<Sample>('select * from ripresa_v1.metrics($1, $2, $3)', [opts.queue ?? null, opts.histograms ?? true, opts.fresh ?? false])
  ).rows;
}

export const sampleKey = (s: Sample) => `${s.name}{${s.queue ?? ''},${s.label ?? ''},${s.le ?? ''}}`;

/** The scrape's samples by key, the install-wide freshness and lag samples left out. */
export function samples(rows: Sample[]): Record<string, number> {
  const skip = new Set(['ripresa_metrics_age_seconds', 'ripresa_metrics_exact', 'ripresa_metrics_unfolded', 'ripresa_tick_lag_seconds', 'ripresa_ready_oldest_age_seconds']);
  return Object.fromEntries(rows.filter((s) => !skip.has(s.name)).map((s) => [sampleKey(s), s.value]));
}

/** The sum of one metric's samples whose label is in `labels` (all with none), over every queue. */
export function total(rows: Sample[], name: string, labels?: string[]): number {
  return rows.filter((s) => s.name === name && (!labels || labels.includes(s.label ?? ''))).reduce((a, s) => a + s.value, 0);
}

/** One metric's samples by label, over every queue, zeros left out. */
export function byLabel(rows: Sample[], name: string): Record<string, number> {
  const out: Record<string, number> = {};
  for (const s of rows) if (s.name === name && s.value !== 0) out[s.label ?? ''] = (out[s.label ?? ''] ?? 0) + s.value;
  return out;
}

/** Runs the metrics job directly, as tick runs it. */
export async function runFold(c: Querier, maxMs = 1000): Promise<Record<string, unknown>> {
  return (
    await c.query<{ r: Record<string, unknown> }>(
      "select ripresa.tick_metrics(ripresa.now(), clock_timestamp() + $1 * interval '1 millisecond', 0) as r",
      [maxMs],
    )
  ).rows[0]?.r as Record<string, unknown>;
}

/**
 * Runs the metrics job, each run its own transaction, until a run has nothing to do (the round is
 * closed, nothing new to fold and the mark where it can be): every committed delta is then folded,
 * published, and the published cut is the table.
 */
export async function settle(c: Querier, maxRuns = 2000): Promise<number> {
  for (let i = 0; i < maxRuns; i++) {
    const r = await runFold(c);
    if (r.batches === 0) return i;
  }
  throw new Error(`the fold didn't settle in ${maxRuns} runs`);
}

/** The newest published generation and its mark. */
export async function published(c: Querier): Promise<{ gen: number; low: number; as_of: Date }> {
  const r = (await c.query<{ gen: string; low: string; as_of: Date }>('select gen, low, as_of from ripresa.metric_published order by gen desc limit 1')).rows[0];
  return { gen: Number(r?.gen), low: Number(r?.low), as_of: r?.as_of as Date };
}

/** Live deltas below the low-water mark: none, ever (invariant LowSound of MetricRounds). */
export async function belowLow(c: Querier): Promise<number> {
  return Number(
    (await c.query<{ n: string }>('select count(*) as n from ripresa.metric_deltas where id < (select low from ripresa.metric_published order by gen desc limit 1)'))
      .rows[0]?.n,
  );
}

/**
 * The rows where the published cut (per key its newest cut row at or below the newest published
 * generation) differs from the table: none once the fold has settled with no transition since.
 */
export const PUBLISHED_DIFF_SQL = `
  with pub as (select gen from ripresa.metric_published order by gen desc limit 1),
  g as (
    select c.queue, c.task, c.version, x.state, x.n from ripresa.metric_key_cut as c
    cross join lateral (values ('scheduled', c.scheduled), ('ready', c.ready), ('held', c.held), ('running', c.running),
                               ('waiting', c.waiting), ('quarantined', c.quarantined)) as x(state, n)
    where x.n <> 0 and c.gen = (select max(c2.gen) from ripresa.metric_key_cut as c2
                   where (c2.queue, c2.task, c2.version) = (c.queue, c.task, c.version) and c2.gen <= (select gen from pub))
  ), t as (
    select queue, task, handler_version as version, state, count(*)::bigint as n from ripresa.tasks
    where state in ('scheduled', 'ready', 'held', 'running', 'waiting', 'quarantined')
    group by 1, 2, 3, 4
  )
  select coalesce(g.queue, t.queue) as queue, coalesce(g.task, t.task) as task, coalesce(g.version, t.version) as version,
         coalesce(g.state, t.state) as state, coalesce(g.n, 0) as gauge, coalesce(t.n, 0) as tasks
  from g full join t on (g.queue, g.task, g.version, g.state) = (t.queue, t.task, t.version, t.state)
  where coalesce(g.n, 0) <> coalesce(t.n, 0)
  order by 1, 2, 3, 4`;

export async function publishedDiffs(c: Querier): Promise<GaugeDiff[]> {
  return (await c.query<GaugeDiff>(PUBLISHED_DIFF_SQL)).rows;
}

/** Live pending rows of the open round per key: at most one each. */
export async function pendingPerKey(c: Querier): Promise<number> {
  return Number(
    (await c.query<{ n: string }>('select coalesce(max(n), 0) as n from (select count(*) as n from ripresa.metric_pending group by round, queue, task, version) as x'))
      .rows[0]?.n,
  );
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
