// Helpers for the schedule tests: a session on the virtual clock (the engine tests' Engine) with
// typed calls to the ripresa_v1 schedule functions.

import type { TestDb } from '../../fixtures/index.ts';
import { Engine, T0 } from '../engine/helpers.ts';

export { sqlError, T0 } from '../engine/helpers.ts';

export const MINUTE = 60_000;
export const HOUR = 60 * MINUTE;
export const DAY = 24 * HOUR;

export interface StoreResult {
  name: string;
  status: string;
  next_fire_at: Date | null;
}

/** ripresa_v1.schedule(); bigint counters arrive as strings. */
export interface ScheduleInfo {
  name: string;
  owner: string | null;
  state: string;
  spec: Record<string, unknown>;
  next_fire_at: Date | null;
  pending_fire_at: Date | null;
  last_fire_at: Date | null;
  last_task_id: string | null;
  fired: string;
  overlapped: string;
  dropped: string;
  missed_through: Date | null;
  handled_through: Date | null;
  error: Record<string, unknown> | null;
  created_at: Date;
  updated_at: Date;
}

export interface FireTime {
  fire_at: Date;
  local_time: string;
}

/** An occurrence: a task a schedule created. */
export interface Occurrence {
  task_id: string;
  state: string;
  run_at: Date;
  fire_at: string;
  idempotency_key: string;
  payload: unknown;
}

/** The schedules job's report. */
export type ScheduleReport = Record<string, unknown> & {
  fired: number;
  existed: number;
  overlapped: number;
  missed: number;
  quarantined: number;
  errors: number;
  more: boolean;
  next_due_at: string | null;
};

export class Scheduler {
  private constructor(readonly e: Engine) {}

  static async open(db: TestDb, start: string = T0): Promise<Scheduler> {
    return new Scheduler(await Engine.open(db, start));
  }

  get now(): Date {
    return this.e.now;
  }

  setNow(at: string | Date): Promise<void> {
    return this.e.setNow(at);
  }

  advance(ms: number): Promise<void> {
    return this.e.advance(ms);
  }

  async put(name: string, spec: Record<string, unknown>): Promise<StoreResult> {
    return this.e.one<StoreResult>('select * from ripresa_v1.put_schedule($1, $2)', [name, JSON.stringify(spec)]);
  }

  async reconcile(owner: string, items: Record<string, unknown>[]): Promise<StoreResult[]> {
    return this.e.query<StoreResult>('select * from ripresa_v1.reconcile_schedules($1, $2)', [owner, JSON.stringify(items)]);
  }

  async pause(name: string, options: Record<string, unknown> = {}): Promise<string> {
    return (await this.e.one<{ s: string }>('select ripresa_v1.pause_schedule($1, $2) as s', [name, JSON.stringify(options)])).s;
  }

  async resume(name: string, options: Record<string, unknown> = {}): Promise<string> {
    return (await this.e.one<{ s: string }>('select ripresa_v1.resume_schedule($1, $2) as s', [name, JSON.stringify(options)])).s;
  }

  async remove(name: string, options: Record<string, unknown> = {}): Promise<string> {
    return (await this.e.one<{ s: string }>('select ripresa_v1.delete_schedule($1, $2) as s', [name, JSON.stringify(options)])).s;
  }

  async get(name: string): Promise<ScheduleInfo> {
    return this.e.one<ScheduleInfo>('select * from ripresa_v1.schedule($1)', [name]);
  }

  async list(owner: string | null = null): Promise<ScheduleInfo[]> {
    return this.e.query<ScheduleInfo>('select * from ripresa_v1.schedules($1)', [owner]);
  }

  async preview(spec: Record<string, unknown>, count = 10, after: string | Date | null = null): Promise<FireTime[]> {
    return this.e.query<FireTime>('select * from ripresa_v1.preview_schedule($1, $2, $3)', [
      JSON.stringify(spec),
      count,
      after instanceof Date ? after.toISOString() : after,
    ]);
  }

  async nextFireTimes(name: string, count = 10): Promise<FireTime[]> {
    return this.e.query<FireTime>('select * from ripresa_v1.next_fire_times($1, $2)', [name, count]);
  }

  /**
   * Runs tick and returns its schedules report and next_due_at. Its time budget is a minute, so no
   * test depends on how fast the machine is: the jobs before schedules share it, and a session's
   * first call also compiles every job.
   */
  async tick(): Promise<{ report: ScheduleReport; next_due_at: Date | null }> {
    const { report, next_due_at } = await this.e.tick(60_000);
    return { report: report.schedules as ScheduleReport, next_due_at };
  }

  /**
   * Ticks until a call fires nothing and leaves nothing due, as workers ticking once a second do
   * (a schedule creates at most 10 occurrences a call), and returns how many occurrences it fired.
   * Nothing due means the job's next_due_at is later than now: a schedule held by another
   * transaction, or capped, is still due, and the job must come back to it.
   */
  async drain(): Promise<number> {
    let fired = 0;
    for (let i = 0; i < 1000; i += 1) {
      const { report } = await this.tick();
      fired += report.fired;
      const due = report.next_due_at !== null && Date.parse(report.next_due_at) <= this.now.getTime();
      if (report.fired === 0 && !report.more && !due) return fired;
    }
    throw new Error('the schedules job still had work after 1000 ticks');
  }

  /** A schedule's occurrences, oldest first, live or finished (E17's history layout: ripresa_test.tasks). */
  async occurrences(name: string): Promise<Occurrence[]> {
    return this.e.query<Occurrence>(
      `select id as task_id, state, run_at, headers ->> 'ripresa-fire-at' as fire_at, idempotency_key, payload
         from ripresa_test.tasks where headers ->> 'ripresa-schedule' = $1 order by run_at, id`,
      [name],
    );
  }

  /** The ISO fire times of a schedule's occurrences. */
  async fired(name: string): Promise<string[]> {
    return (await this.occurrences(name)).map((o) => o.run_at.toISOString());
  }

  /** Finishes a task the way a worker would: claim it and complete it. */
  async finish(taskId: string, queue = 'q'): Promise<void> {
    const claimed = await this.e.claim(queue, { limit: 1000, caps: [{ task: 'job', version: 1 }] });
    const lease = claimed.find((c) => c.task_id === taskId);
    if (lease === undefined) throw new Error(`task ${taskId} was not claimable in ${queue}`);
    for (const other of claimed) if (other.task_id !== taskId) await this.e.release(other);
    const status = await this.e.complete(lease, 'done');
    if (status !== 'ok') throw new Error(`complete ${taskId}: ${status}`);
  }
}

/** ISO strings of `count` instants `stepMs` apart from `from` (inclusive). */
export function every(from: string, stepMs: number, count: number): string[] {
  const start = Date.parse(from);
  return Array.from({ length: count }, (_, i) => new Date(start + i * stepMs).toISOString());
}
