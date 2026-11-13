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

import { overBothPlaces, testViews } from '../../../support/invariants.ts';
import { isObject, type Json, type JsonObject, Num, obj, parseJson } from './json.ts';
import { aliasIds, normalizeError, normalizeValue } from './trace.ts';

type Sql = pg.Client | pg.Pool;

export async function installTransitionLog(sql: Sql): Promise<void> {
  await sql.query(`
    create schema if not exists conformance;
    -- E08: the rows a scenario's transactional steps write, the step's own SQL (scenario-format.md, transaction).
    create table if not exists conformance.ledger (
      n bigint generated always as identity primary key,
      task_id uuid not null,
      name text not null,
      epoch bigint not null,
      value jsonb
    );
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
      -- E17's history layout: the move of a finished task out of ripresa.tasks and back (resume) is
      -- no transition; it runs with ripresa.moving naming the task (070_history.sql, history_moving).
      if split_part(coalesce(current_setting('ripresa.moving', true), ''), '@', 1)
         = (case when tg_op = 'DELETE' then old.id else new.id end)::text then
        return null;
      end if;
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
    -- E17 B3: retention deletes a finished task from the finished tables (the row-delete cursor), and
    -- a resume or a keep-move leaves them with ripresa.moving set, which the function passes over.
    drop trigger if exists conformance_log_finished on ripresa.finished;
    create trigger conformance_log_finished after delete on ripresa.finished
      for each row execute function conformance.log_transition();
    drop trigger if exists conformance_log_overflow on ripresa.finished_overflow;
    create trigger conformance_log_overflow after delete on ripresa.finished_overflow
      for each row execute function conformance.log_transition();

    -- Every change of an attempt's outcome, for T12: an attempt's outcome is written once.
    create table if not exists conformance.attempt_outcomes (
      n bigint generated always as identity primary key,
      task_id uuid not null,
      epoch bigint not null,
      from_outcome text,
      to_outcome text not null,
      xact xid8 not null default pg_current_xact_id()
    );
    create or replace function conformance.log_attempt() returns trigger
    language plpgsql as $$
    begin
      -- An attempt moved back with its task (resume, E17) is the same attempt, not a new one.
      if split_part(coalesce(current_setting('ripresa.moving', true), ''), '@', 1) = new.task_id::text then
        return null;
      end if;
      insert into conformance.attempt_outcomes (task_id, epoch, from_outcome, to_outcome)
      values (new.task_id, new.epoch, case when tg_op = 'UPDATE' then old.outcome end, new.outcome);
      return null;
    end $$;
    drop trigger if exists conformance_log_attempt on ripresa.attempts;
    create trigger conformance_log_attempt after insert on ripresa.attempts
      for each row execute function conformance.log_attempt();
    drop trigger if exists conformance_log_attempt_update on ripresa.attempts;
    create trigger conformance_log_attempt_update after update on ripresa.attempts
      for each row when (old.outcome is distinct from new.outcome)
      execute function conformance.log_attempt();
  `);
}

/**
 * T12: every attempt is created `running`, once, and its outcome then changes once, to how it ended,
 * and never again (state-machine section 7). One transaction's changes count as one, as for task
 * states. An attempt row inserted again, after a delete the log doesn't see, is created more than
 * once (review 3 N4). Returns a line for each attempt that broke it.
 */
export async function attemptRewrites(sql: Sql, aliases: ReadonlyMap<string, string>): Promise<string[]> {
  const { rows } = await sql.query<{ task_id: string; epoch: string; from_outcome: string | null; to_outcome: string; xact: string }>(
    'select task_id, epoch::text, from_outcome, to_outcome, xact::text from conformance.attempt_outcomes order by n');
  const changes = new Map<string, Array<{ from: string | null; to: string; xact: string }>>();
  for (const r of rows) {
    const key = `${aliases.get(r.task_id) ?? r.task_id} attempt ${r.epoch}`;
    const list = changes.get(key) ?? [];
    const last = list.at(-1);
    if (last !== undefined && last.from !== null && r.from_outcome !== null && last.xact === r.xact) last.to = r.to_outcome;
    else list.push({ from: r.from_outcome, to: r.to_outcome, xact: r.xact });
    changes.set(key, list);
  }
  const out: string[] = [];
  for (const [key, list] of changes) {
    const path = [list[0]!.from ?? 'created', ...list.flatMap((c, i) => (i > 0 && c.from === null ? ['created', c.to] : [c.to]))].join(' → ');
    if (list[0]!.from === null && list[0]!.to !== 'running') out.push(`attempt created ${list[0]!.to}, not running (T12): ${key} went ${path}`);
    else if (list.slice(1).some((c) => c.from === null)) out.push(`attempt created more than once (T12): ${key} went ${path}`);
    else if (list.some((c) => c.from !== null && c.from !== 'running' && c.from !== c.to)) out.push(`attempt outcome written more than once (T12): ${key} went ${path}`);
  }
  return out;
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
  aliases: ReadonlyMap<string, string> = new Map(),
): Promise<JsonObject> {
  if (id === undefined) return obj([['state', 'never enqueued']]);
  // E17's history layout: a finished task and its history are read over both places (the test views).
  const views = await testViews(sql);
  const both = (text: string): string => overBothPlaces(text, views);
  const task = await sql.query<{ row: string }>(both("select (to_jsonb(t) - 'place')::text as row from ripresa.tasks as t where t.id = $1"), [id]);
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
    both('select epoch::text, outcome, error::text from ripresa.attempts where task_id = $1 order by epoch'), [id]);
  const checkpoints = await sql.query<{ seq: number; kind: string; name: string; value: string; epoch: string; resolver: boolean }>(
    both("select seq, kind, name, value::text, epoch::text, to_jsonb(c) ->> 'written_by' = 'resolver' as resolver from ripresa.checkpoints as c where task_id = $1 order by seq"), [id]);
  // E06: what each resolved child wait recorded, and the messages no receive has taken yet.
  const results = await sql.query<{ seq: number; idx: number; child: string; state: string; result: string | null; error: string | null }>(
    both(`select seq, idx, child_id::text as child, state, result::text, error::text from ripresa.wait_results where task_id = $1 order by seq, idx`), [id])
    .catch(() => ({ rows: [] }));
  const mailbox = await sql.query<{ topic: string; payload: string }>(
    both('select topic, payload::text from ripresa.messages where task_id = $1 order by position'), [id]).catch(() => ({ rows: [] }));
  const ledger = await sql.query<{ name: string; epoch: string; value: string | null }>(
    'select name, epoch::text, value::text from conformance.ledger where task_id = $1 order by n', [id]).catch(() => ({ rows: [] }));
  // E22: the task's own budgets (its enqueue's budgets option), where its calls' reservations and
  // settlements land. Not history: they stay in ripresa.budgets until the task is deleted.
  const budgets = await sql.query<{ scope: string; unit: string; budget_limit: string; spent: string; reserved: string; overrun: string }>(
    'select scope, unit, budget_limit::text, spent::text, reserved::text, overrun::text from ripresa.budgets where owner = $1 order by scope, unit', [id])
    .catch(() => ({ rows: [] }));

  const entries: Array<[string, Json | undefined]> = [];
  const row = task.rows[0] === undefined ? undefined : parseJson(task.rows[0].row);
  if (!isObject(row)) {
    entries.push(['state', 'absent']);
  } else {
    for (const field of TASK_FIELDS) {
      if (!(field in row)) continue;
      let value: Json = row[field] ?? null;
      if (field === 'error') value = normalizeError(value, known);
      if (field === 'result' || field === 'payload') value = aliasIds(value, aliases);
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
    ['value', aliasIds(normalizeValue(c.kind, parseJson(c.value), known), aliases)],
    ['attempt', new Num(c.epoch)],
    // Written after the registering attempt ended, by a send, a child's final transition, tick or cancel (T2).
    ['written_by', c.resolver ? 'resolver' : undefined],
  ]))]);
  if (results.rows.length > 0) {
    entries.push(['wait_results', results.rows.map((r) => obj([
      ['seq', new Num(String(r.seq))],
      ['idx', new Num(String(r.idx))],
      ['child', aliases.get(r.child) ?? '<unknown task>'],
      ['state', r.state],
      ['result', r.result === null ? undefined : parseJson(r.result)],
      ['error', r.error === null ? undefined : normalizeError(parseJson(r.error), known)],
    ]))]);
  }
  if (mailbox.rows.length > 0) entries.push(['mailbox', mailbox.rows.map((m) => obj([['topic', m.topic], ['payload', parseJson(m.payload)]]))]);
  // E08: what the task's transactional steps committed of their own SQL, in commit order.
  if (ledger.rows.length > 0) {
    entries.push(['ledger', ledger.rows.map((l) => obj([['name', l.name], ['attempt', new Num(l.epoch)], ['value', l.value === null ? null : parseJson(l.value)]]))]);
  }
  if (budgets.rows.length > 0) {
    entries.push(['budgets', budgets.rows.map((b) => obj([['scope', b.scope], ['unit', b.unit], ['limit', new Num(b.budget_limit)],
      ['spent', new Num(b.spent)], ['reserved', new Num(b.reserved)], ['overrun', new Num(b.overrun)]]))]);
  }
  entries.push(['effects', effects
    .filter((e) => e.alias === alias)
    .map((e) => obj([['step', e.name], ['op', new Num(String(e.op))], ['attempt', new Num(String(e.attempt))]]))]);
  return obj(entries);
}
