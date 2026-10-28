// The side-effect ledger: an `fx` table in the test database where workers record what they did
// to the outside world, so a test can assert that an effect happened exactly once, or at least
// once. Record each effect on its own autocommit connection straight to the database (never
// through a fault proxy, never inside the worker's transaction), the way an external API call
// lands even while the worker is partitioned or its transaction rolls back.
//
// From any process:   select e2e.fx_record('charge:order-42')                  -- phase 'done'
//                     select e2e.fx_record('task-1/s2', 'start', 'task-1', 3)  -- effect, phase, task, attempt
// From Python:        support/fx.py         From Node: recordEffect() below.
//
// The table lives in its own schema, e2e, so it never collides with a table a test creates itself
// or with the engine's objects. Every suite records its effects here, the Python SDK's tests
// included: they use e2e.fx too.

import pg from 'pg';

import type { TestDb } from '../fixtures/db.ts';
import { EVIDENCE, type EvidenceSource } from './evidence.ts';
import { waitUntil } from './wait.ts';

export const FX_DDL = `
create schema if not exists e2e;
create table if not exists e2e.fx (
  id      bigint generated always as identity primary key,
  effect  text not null,                 -- what happened, e.g. 'charge:order-42' or '<task>/<step>'
  phase   text not null default 'done',  -- 'done', or 'start', 'end', 'cancelled' for long effects
  task_id text,                          -- the task or workflow it belongs to, if any
  attempt bigint,                        -- the epoch or attempt that did it, if known
  pid     int,                           -- the OS pid of the process that recorded it
  source  text default nullif(current_setting('application_name'), ''),
  detail  jsonb,
  at      timestamptz not null default clock_timestamp()
);
create index if not exists fx_effect on e2e.fx (effect, phase);

create or replace function e2e.fx_record(
  p_effect text, p_phase text default 'done', p_task_id text default null,
  p_attempt bigint default null, p_pid int default null, p_detail jsonb default null
) returns bigint language sql as $$
  insert into e2e.fx (effect, phase, task_id, attempt, pid, detail)
  values (p_effect, coalesce(p_phase, 'done'), p_task_id, p_attempt, p_pid, p_detail)
  returning id
$$;
`;

export interface FxEntry {
  readonly id: number;
  readonly effect: string;
  readonly phase: string;
  readonly taskId: string | null;
  readonly attempt: number | null;
  readonly pid: number | null;
  readonly source: string | null;
  readonly detail: unknown;
  readonly at: Date;
}

export interface RecordOptions {
  /** Default 'done'. */
  readonly phase?: string;
  readonly taskId?: string;
  readonly attempt?: number;
  /** Default: this process's pid. */
  readonly pid?: number;
  readonly detail?: unknown;
}

/** Which entries count. `phase` defaults to 'done'; '*' counts every phase. */
export interface FxFilter {
  readonly phase?: string;
  readonly taskId?: string;
}

const RECORD_SQL = 'select e2e.fx_record($1::text, $2::text, $3::text, $4::bigint, $5::int, $6::jsonb) as id';

/** Records an effect on its own connection to `url`: usable from any Node process. */
export async function recordEffect(url: string, effect: string, options: RecordOptions = {}): Promise<number> {
  const client = new pg.Client({ connectionString: url, connectionTimeoutMillis: 10_000 });
  client.on('error', () => {});
  await client.connect();
  try {
    const { rows } = await client.query<{ id: string }>(RECORD_SQL, [
      effect,
      options.phase ?? 'done',
      options.taskId ?? null,
      options.attempt ?? null,
      options.pid ?? process.pid,
      options.detail === undefined ? null : JSON.stringify(options.detail),
    ]);
    return Number((rows[0] as { id: string }).id);
  } finally {
    await client.end();
  }
}

interface FxRow {
  id: string;
  effect: string;
  phase: string;
  task_id: string | null;
  attempt: string | null;
  pid: number | null;
  source: string | null;
  detail: unknown;
  at: Date;
}

function toEntry(row: FxRow): FxEntry {
  return {
    id: Number(row.id),
    effect: row.effect,
    phase: row.phase,
    taskId: row.task_id,
    attempt: row.attempt === null ? null : Number(row.attempt),
    pid: row.pid,
    source: row.source,
    detail: row.detail,
    at: row.at,
  };
}

function describeEntry(entry: FxEntry): string {
  const parts = [
    `#${entry.id}`,
    entry.at.toISOString().slice(11, 23),
    entry.phase,
    entry.taskId === null ? '' : `task ${entry.taskId}`,
    entry.attempt === null ? '' : `attempt ${entry.attempt}`,
    entry.pid === null ? '' : `pid ${entry.pid}`,
    entry.source === null ? '' : `from ${entry.source}`,
    entry.detail === null ? '' : JSON.stringify(entry.detail).slice(0, 120),
  ];
  return parts.filter((part) => part !== '').join(' ');
}

/** The `fx` fixture. */
export class Ledger implements EvidenceSource {
  readonly #db: TestDb;

  constructor(db: TestDb) {
    this.#db = db;
  }

  /** Where processes record effects: the test database, directly (never through a pooler or proxy). */
  get url(): string {
    return this.#db.directUrl;
  }

  /** Creates e2e.fx and e2e.fx_record(); the fixture does it before the test starts. */
  async install(): Promise<void> {
    await this.#db.query(FX_DDL);
  }

  /** Records an effect from the test itself, on its own connection. */
  record(effect: string, options: RecordOptions = {}): Promise<number> {
    return recordEffect(this.url, effect, options);
  }

  /** Recorded entries in recording order, optionally of one effect and phase. */
  entries(effect?: string, filter: FxFilter = {}): Promise<FxEntry[]> {
    return this.#entries(effect, filter);
  }

  async #entries(effect: string | undefined, filter: FxFilter, signal?: AbortSignal): Promise<FxEntry[]> {
    const phase = filter.phase ?? (effect === undefined ? '*' : 'done');
    const rows = await this.#db.query<FxRow>(
      `select id, effect, phase, task_id, attempt, pid, source, detail, at from e2e.fx
          where ($1::text is null or effect = $1) and ($2::text = '*' or phase = $2)
            and ($3::text is null or task_id = $3)
          order by id`,
      [effect ?? null, phase, filter.taskId ?? null],
      { signal },
    );
    return rows.map(toEntry);
  }

  /** How many times `effect` was recorded (in phase 'done', unless the filter says otherwise). */
  async count(effect: string, filter: FxFilter = {}): Promise<number> {
    return (await this.entries(effect, filter)).length;
  }

  /** Waits until `effect` was recorded at least `count` times; returns its entries. */
  async waitFor(effect: string, options: FxFilter & { count?: number; timeoutMs?: number } = {}): Promise<FxEntry[]> {
    const count = options.count ?? 1;
    let seen = 0;
    return waitUntil(
      async (signal) => {
        const entries = await this.#entries(effect, options, signal);
        seen = entries.length;
        return entries.length >= count ? entries : undefined;
      },
      () => `effect ${JSON.stringify(effect)} (phase ${options.phase ?? 'done'}) was recorded ${seen} time(s), waiting for ${count}`,
      { timeoutMs: options.timeoutMs ?? 10_000, intervalMs: 50 },
    );
  }

  /**
   * Each effect was recorded exactly once, all judged on one snapshot. A terminal check: stop the
   * writers first (kill or drain the workers), or a later record can still make it false.
   */
  expectExactlyOnce(effects: string | readonly string[], filter: FxFilter = {}): Promise<void> {
    return this.#expect(effects, filter, 'exactly once', (n) => n === 1);
  }

  /**
   * Each effect was recorded at least once (duplicates allowed: external effects are at least once).
   * The ledger is append-only, so once this holds it keeps holding, writers running or not.
   */
  expectAtLeastOnce(effects: string | readonly string[], filter: FxFilter = {}): Promise<void> {
    return this.#expect(effects, filter, 'at least once', (n) => n >= 1);
  }

  /** None of the effects was recorded. */
  expectNever(effects: string | readonly string[], filter: FxFilter = {}): Promise<void> {
    return this.#expect(effects, filter, 'never', (n) => n === 0);
  }

  /** No effect was recorded more than once (in phase 'done', unless the filter says otherwise). */
  async expectNoDuplicates(filter: FxFilter = {}): Promise<void> {
    const all = await this.entries(undefined, { ...filter, phase: filter.phase ?? 'done' });
    const byEffect = Map.groupBy(all, (entry) => entry.effect);
    const repeated = [...byEffect].filter(([, entries]) => entries.length > 1);
    if (repeated.length > 0) {
      const lines = repeated.map(([effect, entries]) => `${JSON.stringify(effect)} ${entries.length} times:\n    ${entries.map(describeEntry).join('\n    ')}`);
      throw new Error(`${repeated.length} effect(s) recorded more than once:\n  ${lines.join('\n  ')}`);
    }
  }

  async #expect(effects: string | readonly string[], filter: FxFilter, want: string, ok: (count: number) => boolean): Promise<void> {
    const list = typeof effects === 'string' ? [effects] : [...effects];
    // One statement, so one snapshot: every effect is counted at the same instant. Separate reads
    // let a writer land in between and pass a set that was never right at any one time.
    const rows = await this.#db.query<FxRow>(
      `select id, effect, phase, task_id, attempt, pid, source, detail, at from e2e.fx
        where effect = any($1::text[]) and ($2::text = '*' or phase = $2)
          and ($3::text is null or task_id = $3)
        order by id`,
      [list, filter.phase ?? 'done', filter.taskId ?? null],
    );
    const byEffect = Map.groupBy(rows.map(toEntry), (entry) => entry.effect);
    const failures: string[] = [];
    for (const effect of list) {
      const entries = byEffect.get(effect) ?? [];
      if (!ok(entries.length)) {
        const detail = entries.length === 0 ? '' : `:\n    ${entries.map(describeEntry).join('\n    ')}`;
        failures.push(`${JSON.stringify(effect)} (phase ${filter.phase ?? 'done'}) was recorded ${entries.length} time(s), expected ${want}${detail}`);
      }
    }
    if (failures.length > 0) throw new Error(failures.join('\n  '));
  }

  async [EVIDENCE](): Promise<string> {
    const rows = await this.#db.query<FxRow>(
      'select id, effect, phase, task_id, attempt, pid, source, detail, at from e2e.fx order by id desc limit 12',
    );
    if (rows.length === 0) return '';
    const { total } = (await this.#db.query<{ total: string }>('select count(*) as total from e2e.fx'))[0] as { total: string };
    const recent = rows.reverse().map(toEntry);
    return `fx ledger: ${total} entr${total === '1' ? 'y' : 'ies'}; latest:\n  ${recent.map((e) => `${JSON.stringify(e.effect)} ${describeEntry(e)}`).join('\n  ')}`;
  }
}
