// What SIGINT and SIGTERM do to the command's sessions before the CLI exits 130 or 143 (STATUS, "A
// migration client exits only once its server session has ended"; contract, "The loop"). Closing
// a socket proves nothing while a statement runs: node-postgres destroys it, and the server goes on
// with the statement, holding its locks, until it next checks the connection. So the stop:
//
//   1. halts every session: the program's later calls are refused, so nothing it does after the
//      signal (a step's report, a retry, a back-off's next try) reaches the server;
//   2. for a session with a statement in flight, cancels that statement from a second, short
//      connection with the same settings (pg_cancel_backend of its own pid), and waits up to 1 s
//      for it to end; if it hasn't, ends the session from there (pg_terminate_backend: a role may
//      end its own sessions);
//   3. on a session whose statement ended, or that was idle, runs the normal cleanup: ROLLBACK if
//      a transaction is open, the session's own last statement (migrate_unlock() on a
//      migration's), and a close, which on an idle session the server answers once it has ended
//      the backend;
//   4. confirms from the second connection that every pid is gone from pg_stat_activity, looking
//      every 50 ms, within 5 s of the signal in all.
//
// What the report says is only what this confirmed: a session still there at 5 s is named, and
// so is a second connection that couldn't be opened, in which case nothing could be confirmed. A
// signal sent is said to be sent ("requested cancellation", "sent pg_terminate_backend"): a
// statement is said to be canceled only once it ended, and a session to have ended only once
// pg_stat_activity no longer shows it (CLI Astra review 3, S8).

import { connect, type Db, type Halted, type Settings } from './db.ts';

/** How long a canceled statement has to end before its session is ended. */
export const CANCEL_GRACE_MS = 1_000;
/** How long, from the signal, the stop has to confirm that every session has ended. */
export const CONFIRM_MS = 5_000;
const POLL_MS = 50;
const TIMEOUT: unique symbol = Symbol('timeout');

/** What the stop did to one session, and what it confirmed. */
export interface SessionStop {
  readonly pid: number | null;
  readonly target: string;
  /** Whether it ran a migration (its last statement was migrate_unlock()). */
  readonly migration: boolean;
  /** none: no statement was in flight; canceled: it ended after its cancel; terminated: it didn't end within 1 s, so the session was ended. */
  readonly statement: 'none' | 'canceled' | 'terminated';
  readonly rolledBack: boolean;
  /** migrate_unlock()'s answer (released, not held), when it ran. */
  readonly unlocked: string | undefined;
  /** Confirmed gone from pg_stat_activity. */
  readonly gone: boolean;
}

export interface StopReport {
  readonly sessions: readonly SessionStop[];
  /** Why nothing could be confirmed: the second connection couldn't be opened. */
  readonly unconfirmed?: string;
}

const now = (): number => performance.now();
const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

/** `p`'s value, or TIMEOUT after `ms`; a rejection is returned as TIMEOUT too, for a stop never throws. */
async function within<T>(p: Promise<T>, ms: number): Promise<T | typeof TIMEOUT> {
  let timer: NodeJS.Timeout | undefined;
  try {
    return await Promise.race([p.catch((): typeof TIMEOUT => TIMEOUT), new Promise<typeof TIMEOUT>((resolve) => {
      timer = setTimeout(() => resolve(TIMEOUT), Math.max(0, ms));
    })]);
  } finally {
    clearTimeout(timer);
  }
}

/** Stops `dbs`, the command's open sessions, for a signal received at `started` (performance.now()). */
export async function stopSessions(dbs: readonly Db[], settings: Settings, started: number): Promise<StopReport> {
  const deadline = started + CONFIRM_MS;
  const left = (): number => Math.max(0, deadline - now());
  const halted: Array<{ db: Db } & Halted> = dbs.map((db) => ({ db, ...db.halt() }));
  if (halted.length === 0) return { sessions: [] };
  // The second connection: same settings, TLS included; never longer than what is left.
  const second = connect(settings, {
    limits: { connectMs: Math.max(1, Math.ceil(left())), statementMs: 0, queryMs: 0, keepAliveMs: 10_000, idleInTransactionMs: 0 },
    applicationName: 'ripresa-stop',
    connectBound: true,
  }).then((db) => ({ db }), (error: unknown) => ({ error }));
  const aux = async (): Promise<Db | string> => {
    const got = await within(second, left());
    if (got === TIMEOUT) return `it didn't connect within ${CONFIRM_MS / 1000} s of the signal`;
    return 'db' in got ? got.db : got.error instanceof Error ? got.error.message : String(got.error);
  };

  const stopOne = async (h: { db: Db } & Halted): Promise<Omit<SessionStop, 'gone'>> => {
    const base = { pid: h.pid, target: h.db.target.description, migration: h.db.onStop !== undefined };
    let statement: SessionStop['statement'] = 'none';
    if (h.inFlight !== undefined && h.pid !== null) {
      const other = await aux();
      if (typeof other === 'string') {
        await h.db.end();
        return { ...base, statement, rolledBack: false, unlocked: undefined };
      }
      await within(other.stopQuery('select pg_cancel_backend($1)', [h.pid]), left());
      statement = 'canceled';
      if ((await within(h.inFlight, Math.min(CANCEL_GRACE_MS, left()))) === TIMEOUT) {
        await within(other.stopQuery('select pg_terminate_backend($1)', [h.pid]), left());
        await h.db.end();
        return { ...base, statement: 'terminated', rolledBack: false, unlocked: undefined };
      }
    }
    let rolledBack = false;
    let unlocked: string | undefined;
    if (h.db.client.getTransactionStatus() !== 'I') rolledBack = (await within(h.db.stopQuery('rollback'), left())) !== TIMEOUT;
    if (h.db.onStop !== undefined) {
      const answer = await within(h.db.stopQuery(h.db.onStop), left());
      if (answer !== TIMEOUT) unlocked = String(Object.values(answer.rows[0] ?? {})[0] ?? '');
    }
    await within(h.db.end(), left());
    return { ...base, statement, rolledBack, unlocked };
  };

  const done = await Promise.all(halted.map(stopOne));
  const other = await aux();
  if (typeof other === 'string') return { sessions: done.map((s) => ({ ...s, gone: false })), unconfirmed: other };
  const pids = done.flatMap((s) => (s.pid === null ? [] : [s.pid]));
  let there = new Set<number>(pids);
  for (;;) {
    const rows = await within(other.stopQuery('select pid from pg_stat_activity where pid = any($1::int[])', [pids]), left());
    if (rows !== TIMEOUT) there = new Set(rows.rows.map((r) => Number((r as { pid: number }).pid)));
    if (there.size === 0 || left() === 0) break;
    await sleep(Math.min(POLL_MS, left()));
  }
  // An idle close: the server answers once this connection's backend has ended too.
  await within(other.end(), 1_000);
  return { sessions: done.map((s) => ({ ...s, gone: s.pid !== null && !there.has(s.pid) })) };
}

/** The message and fix for a stop's report: what was done, and only what was confirmed. */
export function stopMessage(signal: 'SIGINT' | 'SIGTERM', report: StopReport): { message: string; fix: string } {
  const how = signal === 'SIGINT' ? 'interrupted by SIGINT' : 'stopped by SIGTERM';
  const rerun = 'run the command again: a stopped `ripresa migrate` resumes where it stopped';
  if (report.sessions.length === 0) return { message: `${how}: no database session was open`, fix: rerun };
  const migration = report.sessions.some((s) => s.migration);
  const pids = (list: readonly SessionStop[]): string => list.map((s) => (s.pid === null ? '?' : String(s.pid))).join(', ');
  const did = report.sessions.flatMap((s) => {
    const steps: string[] = [];
    if (s.statement === 'canceled') steps.push(`canceled the statement session ${s.pid} was running`);
    if (s.statement === 'terminated') {
      steps.push(`requested cancellation of the statement session ${s.pid} was running, then, with it still running ${CANCEL_GRACE_MS / 1000} s later, sent pg_terminate_backend to session ${s.pid} (requested termination)`);
    }
    if (s.rolledBack) steps.push(`rolled back session ${s.pid}'s transaction`);
    if (s.unlocked === 'released') steps.push('released the migration lock (migrate_unlock)');
    return steps;
  });
  const what = did.length === 0 ? '' : `${did.join(', ')}; `;
  if (report.unconfirmed !== undefined) {
    return {
      message: `${how}: ${what}closed the connection of session(s) ${pids(report.sessions)}, but couldn't confirm that the server ended them: a second connection to look failed (${report.unconfirmed})${migration ? '; the migration lock, if this run held it, is released when its session ends' : ''}`,
      fix: `check pg_stat_activity for session(s) ${pids(report.sessions)} (they end once the server notices the closed connection), then ${rerun}`,
    };
  }
  const left = report.sessions.filter((s) => !s.gone);
  if (left.length > 0) {
    return {
      message: `${how}: ${what}session(s) ${pids(left)} at ${left[0]?.target} still there ${CONFIRM_MS / 1000} s after the signal (pg_stat_activity)${migration ? ': the migration lock, if this run held it, is released when that session ends' : ''}`,
      fix: `see what it waits on (select pid, state, wait_event_type, wait_event, query from pg_stat_activity where pid in (${pids(left)})): a backend blocked writing to a program or a client ends once that returns; then ${rerun}`,
    };
  }
  return {
    message: `${how}: ${what}session(s) ${pids(report.sessions)} ended (gone from pg_stat_activity)${migration ? ', so this run holds no lock' : ''}`,
    fix: rerun,
  };
}
