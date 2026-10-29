// Histories: what the database recorded for each task, normalized so that two runs of a scenario,
// by any runner, compare equal when they behaved the same. No ids, no wall-clock times: only
// order, counters, outcomes and values. conformance/normalization.md lists the rules.
//
// The engine keeps a task's current state, its attempts and its checkpoints, but not the states it
// went through, so the suite installs a trigger on ripresa.tasks in the test database (in its own
// schema, `conformance`) that logs every state change in the transaction that makes it. Changes one
// transaction makes are one transition: nobody can see a state a transaction passes through, and an
// engine may update a row twice where another updates it once.

import type pg from 'pg';

import { isObject, type Json, type JsonObject, Num, obj, parseJson } from './json.ts';
import { normalizeError, normalizeValue } from './trace.ts';

type Sql = pg.Client | pg.Pool;

export async function installTransitionLog(sql: Sql): Promise<void> {
  await sql.query(`
    create schema if not exists conformance;
    create table if not exists conformance.transitions (
      n bigint generated always as identity primary key,
      task_id uuid not null,
      from_state text,
      to_state text,
      epoch bigint,
      cancel_requested boolean,
        xact xid8 not null default pg_current_xact_id()
    );
    create or replace function conformance.log_transition() returns trigger
    language plpgsql as $$
    begin
      if tg_op = 'INSERT' then
        insert into conformance.transitions (task_id, from_state, to_state, epoch, cancel_requested)
        values (new.id, null, new.state, new.epoch, new.cancel_requested);
      elsif tg_op = 'DELETE' then
        insert into conformance.transitions (task_id, from_state, to_state, epoch, cancel_requested)
        values (old.id, old.state, null, old.epoch, old.cancel_requested);
      else
        insert into conformance.transitions (task_id, from_state, to_state, epoch, cancel_requested)
        values (new.id, old.state, new.state, new.epoch, new.cancel_requested and not old.cancel_requested);
      end if;
      return null;
    end $$;
    drop trigger if exists conformance_log on ripresa.tasks;
    create trigger conformance_log after insert or delete on ripresa.tasks
      for each row execute function conformance.log_transition();
    drop trigger if exists conformance_log_update on ripresa.tasks;
    create trigger conformance_log_update after update on ripresa.tasks
      for each row when (old.state is distinct from new.state
                         or old.cancel_requested is distinct from new.cancel_requested)
      execute function conformance.log_transition();
  `);
}

export interface Effect {
  alias: string;
  attempt: number;
  op: number;
  name: string;
}

/** Fields of ripresa.tasks a history keeps, in golden order. Counters the engine adds later join here. */
const TASK_FIELDS = ['state', 'epoch', 'failures', 'losses', 'cancel_requested', 'payload', 'result', 'error'] as const;

/** One task's normalized history; `null` when the task doesn't exist (never enqueued, or deleted). */
export async function readHistory(
  sql: Sql, id: string | undefined, alias: string, effects: readonly Effect[], known: ReadonlySet<string>,
): Promise<JsonObject> {
  if (id === undefined) return obj([['state', 'never enqueued']]);
  const task = await sql.query<{ row: string }>('select to_jsonb(t)::text as row from ripresa.tasks as t where t.id = $1', [id]);
  const logged = await sql.query<{ from_state: string | null; to_state: string | null; epoch: string; cancel_requested: boolean; xact: string }>(
    'select from_state, to_state, epoch::text, cancel_requested, xact::text from conformance.transitions where task_id = $1 order by n', [id]);
  // One transaction, one transition: from its first state to its last.
  const transitions = { rows: [] as typeof logged.rows };
  for (const t of logged.rows) {
    const last = transitions.rows.at(-1);
    if (last !== undefined && last.xact === t.xact && last.to_state !== null) {
      Object.assign(last, { to_state: t.to_state, epoch: t.epoch, cancel_requested: last.cancel_requested || t.cancel_requested });
    } else transitions.rows.push({ ...t });
  }
  const attempts = await sql.query<{ epoch: string; outcome: string; error: string | null }>(
    'select epoch::text, outcome, error::text from ripresa.attempts where task_id = $1 order by epoch', [id]);
  const checkpoints = await sql.query<{ seq: number; kind: string; name: string; value: string; epoch: string }>(
    'select seq, kind, name, value::text, epoch::text from ripresa.checkpoints where task_id = $1 order by seq', [id]);

  const entries: Array<[string, Json | undefined]> = [];
  const row = task.rows[0] === undefined ? undefined : parseJson(task.rows[0].row);
  if (!isObject(row)) {
    entries.push(['state', 'absent']);
  } else {
    for (const field of TASK_FIELDS) {
      if (!(field in row)) continue;
      let value: Json = row[field] ?? null;
      if (field === 'error') value = normalizeError(value, known);
      if (field === 'cancel_requested' && value === false) continue;
      entries.push([field, value]);
    }
  }
  entries.push(['transitions', transitions.rows.map((t) => {
    if (t.from_state === null) return `enqueued ${t.to_state}`;
    if (t.to_state === null) return `deleted from ${t.from_state}`;
    if (t.from_state === t.to_state) return t.cancel_requested ? `cancel requested while ${t.to_state}` : `${t.to_state}`;
    const suffix = t.to_state === 'running' ? ` (attempt ${t.epoch})` : '';
    const cancel = t.cancel_requested ? ', cancel requested' : '';
    return `${t.from_state} → ${t.to_state}${suffix}${cancel}`;
  })]);
  entries.push(['attempts', attempts.rows.map((a) => obj([
    ['attempt', new Num(a.epoch)],
    ['outcome', a.outcome],
    ['error', a.error === null ? undefined : normalizeError(parseJson(a.error), known)],
  ]))]);
  entries.push(['checkpoints', checkpoints.rows.map((c) => obj([
    ['seq', new Num(String(c.seq))],
    ['kind', c.kind],
    ['name', c.name],
    ['value', normalizeValue(c.kind, parseJson(c.value), known)],
    ['attempt', new Num(c.epoch)],
  ]))]);
  entries.push(['effects', effects
    .filter((e) => e.alias === alias)
    .map((e) => obj([['step', e.name], ['op', new Num(String(e.op))], ['attempt', new Num(String(e.attempt))]]))]);
  return obj(entries);
}
