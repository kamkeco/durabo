// The soak's workload: it sets the queues up (limits, rates, short retention), then enqueues the
// seed's tasks (plan.ts) through the SDKs' producers or, with a concurrency key, itself; sends
// messages to tasks that receive them, cancels and resumes tasks, repeats idempotency keys, drains
// a Python version for a while and rolls the Python workers forward to a deploy with one more patch.
// It tracks every task it enqueued through the public reads (ripresa_v1.task) until it ends, and
// judges each end: the state the program and the cancellations allow, never quarantined, never
// past its deadline, and a succeeded task's effects all in the ledger and its transactional
// writes all in soak.tx. A finished task must then be deleted by retention.

import type { TestDb } from '../../fixtures/db.ts';
import { Rng } from '../../support/random.ts';
import { sleep } from '../../support/wait.ts';
import type { Fleet } from './fleet.ts';
import type { Journal } from './journal.ts';
import { type PlanOptions, type Sdk, type TaskPlan, taskPlan } from './plan.ts';

export interface WorkloadOptions {
  readonly plan?: PlanOptions;
  /** Tasks enqueued a second, at most. */
  readonly ratePerSec: number;
  /** No new task while this many are unfinished. */
  readonly maxInFlight: number;
  /** The queues' retention: how long a finished task is kept. */
  readonly retentionMs: number;
  /** A task unfinished this long after its nominal duration is stuck. */
  readonly stuckSlackMs: number;
  /**
   * A task observed finished must be gone this long after its retention: retention sets aside a
   * task its keep rule keeps (E06: a child its parent may still read) and looks again only after
   * retention_recheck_ms() (60 s), so the bound is at least that.
   */
  readonly deleteSlackMs: number;
  /** Chances, per task enqueued, of a cancel of a random unfinished task and of a repeated key. */
  readonly cancelShare: number;
  readonly repeatShare: number;
  /** The chance a cancelled or failed task is resumed when it is seen so. */
  readonly resumeShare: number;
  /** A message to a random task receiving on `ext`, this often (0: never). */
  readonly sendEveryMs: number;
  /** Python's version 1 of `flow` is drained for drainForMs this often (0: never). */
  readonly drainEveryMs: number;
  readonly drainForMs: number;
  /** The Python workers roll forward to a new deploy this often (0: never). */
  readonly deployEveryMs: number;
  /** How often the tracker reads the unfinished tasks. */
  readonly pollMs: number;
}

export const DEFAULT_WORKLOAD: WorkloadOptions = {
  ratePerSec: 4,
  maxInFlight: 120,
  retentionMs: 60_000,
  stuckSlackMs: 300_000,
  deleteSlackMs: 120_000,
  cancelShare: 0.05,
  repeatShare: 0.05,
  resumeShare: 0.5,
  sendEveryMs: 2_000,
  drainEveryMs: 120_000,
  drainForMs: 20_000,
  deployEveryMs: 240_000,
  pollMs: 2_000,
};

/**
 * The ledger's whole-table check: effects run again after their step committed (a done at an epoch
 * above the one the step returned), twice by the committing epoch, missing at it, or acks that
 * disagree on it. checks.ts runs it incrementally.
 */
export const AT_MOST_ONCE = `
  with acks as (
    select effect, min((detail ->> 'by')::bigint) as lo, max((detail ->> 'by')::bigint) as hi
      from e2e.fx where phase = 'ack' group by effect),
  dones as (select effect, attempt, count(*) as n from e2e.fx where phase = 'done' group by effect, attempt)
  select a.effect, a.lo, a.hi, (select jsonb_object_agg(d.attempt, d.n) from dones d where d.effect = a.effect) as dones
    from acks a
   where a.lo <> a.hi
      or exists (select 1 from dones d where d.effect = a.effect and (d.attempt > a.hi or (d.attempt = a.hi and d.n <> 1)))
      or not exists (select 1 from dones d where d.effect = a.effect and d.attempt = a.hi)`;

/** The soak's queues: limits on the plain ones, per-key limits on the keyed ones. */
export function queueSettings(retentionMs: number): Record<string, Record<string, unknown>> {
  const common = {
    retention_ms: retentionMs,
    default_max_attempts: 30,
    default_max_losses: 1000,
    default_retry: { kind: 'fixed', delay_ms: 300 },
  };
  const out: Record<string, Record<string, unknown>> = {};
  for (const sdk of ['py', 'ts'] as const) {
    out[`soak_${sdk}`] = { ...common, max_running: 12, rate_limit: 40, rate_interval_ms: 1_000 };
    out[`soak_${sdk}_keyed`] = { ...common, max_running_per_key: 1, rate_limit_per_key: 5, rate_interval_ms_per_key: 1_000 };
    out[`soak_${sdk}_kids`] = common;
  }
  return out;
}

/** Creates the soak's queues and soak.tx, before any worker starts. */
export async function setUp(db: TestDb, retentionMs: number): Promise<void> {
  for (const [name, options] of Object.entries(queueSettings(retentionMs))) {
    await db.query('select ripresa_v1.put_queue($1, $2::jsonb)', [name, JSON.stringify(options)]);
  }
  await db.query(`
    create schema if not exists soak;
    create table if not exists soak.tx (
      id bigint generated always as identity primary key,
      key text not null, task_id uuid not null, epoch bigint not null,
      at timestamptz not null default clock_timestamp());
    create index if not exists tx_key on soak.tx (key);`);
}

interface Tracked {
  readonly plan: TaskPlan;
  readonly id: string;
  readonly enqueuedAt: number;
  deadline: number;
  cancelRequested: boolean;
  /** Resumed from cancelled: a replayed wait that recorded the cancellation fails it (wait_cancelled). */
  resumedFromCancel: boolean;
}

interface TaskRow {
  id: string;
  state: string | null;
  result: { keys?: string[]; tx?: string[] } | null;
  error: { type?: string; message?: string } | null;
  epoch: string | null;
  failures: number | null;
  losses: number | null;
}

/** An enqueue's answer: the task, or the error's class (SDK) or SQLSTATE (SQL). */
interface Answer {
  readonly id?: string | undefined;
  readonly created?: boolean | undefined;
  readonly error?: string | undefined;
  readonly message?: string | undefined;
}

interface DrainWindow {
  readonly start: number;
  end?: number;
}

const FINAL = new Set(['succeeded', 'failed', 'cancelled']);

export class Workload {
  readonly #db: TestDb;
  readonly #fleet: Fleet;
  readonly #journal: Journal;
  readonly #options: WorkloadOptions;
  readonly #seed: number;
  readonly #rng: Rng;
  readonly #tracked = new Map<string, Tracked>();
  /**
   * Tasks seen finished, oldest first: retention must delete each. `cursor`: E17's history layout
   * routed it to the row-delete cursor (in ripresa.retention_due), else it goes with its bucket.
   */
  readonly #finished: { id: string; at: number; cursor: boolean }[] = [];
  /** The soak queues' own width (ripresa.history_queue_width): a task routed to its bucket goes within it. */
  #queueWidthMs: number | undefined;
  readonly #drains: DrainWindow[] = [];
  #next = 0;
  #producing = false;
  readonly #loops: Promise<void>[] = [];
  #stop = new AbortController();
  #maxPopulation = 0;
  #maxLive = 0;

  constructor(deps: { db: TestDb; fleet: Fleet; journal: Journal; seed: number }, options: WorkloadOptions) {
    this.#db = deps.db;
    this.#fleet = deps.fleet;
    this.#journal = deps.journal;
    this.#options = options;
    this.#seed = deps.seed;
    this.#rng = new Rng(deps.seed).fork('workload');
  }

  /** Tasks enqueued and not seen finished yet. */
  get unfinished(): number {
    return this.#tracked.size;
  }

  get enqueued(): number {
    return this.#next;
  }

  /** The most tasks the engine held at once, live and finished (both places). */
  get maxPopulation(): number {
    return this.#maxPopulation;
  }

  /** The most tasks ripresa.tasks (the live ones) held at once. */
  get maxLive(): number {
    return this.#maxLive;
  }

  /** Starts producing, tracking and the timed events (sends, drains, deploys). */
  start(): void {
    this.#producing = true;
    const signal = this.#signal();
    this.#loop('produce', () => this.#produce(signal));
    this.#loop('track', () => this.#track(signal));
    if (this.#options.sendEveryMs > 0) this.#loop('send', () => this.#every(this.#options.sendEveryMs, signal, () => this.#sendOne()));
    if (this.#options.drainEveryMs > 0) this.#loop('drain', () => this.#every(this.#options.drainEveryMs, signal, () => this.#drain(signal)));
    if (this.#options.deployEveryMs > 0) this.#loop('deploy', () => this.#every(this.#options.deployEveryMs, signal, () => this.#fleet.rollPython()));
  }

  /** The quiet period: no new task, send, drain or deploy; tracking goes on. */
  async quiet(): Promise<void> {
    this.#producing = false;
    const drain = this.#drains.at(-1);
    if (drain !== undefined && drain.end === undefined) await this.#undrain(drain);
  }

  /** Waits until every task enqueued has finished (or `timeoutMs`); returns how many haven't. */
  async settle(timeoutMs: number): Promise<number> {
    const end = Date.now() + timeoutMs;
    while (this.#tracked.size > 0 && Date.now() < end && !this.#journal.signal.aborted) await sleep(500);
    return this.#tracked.size;
  }

  /** Stops every loop. */
  async stop(): Promise<void> {
    this.#producing = false;
    this.#stop.abort();
    await Promise.allSettled(this.#loops);
  }

  /** The unfinished tasks, for the report and a violation's evidence. */
  unfinishedTasks(limit = 20): { id: string; n: number; sdk: Sdk; queue: string; ageMs: number }[] {
    const now = Date.now();
    return [...this.#tracked.values()].slice(0, limit).map((t) => ({ id: t.id, n: t.plan.n, sdk: t.plan.sdk, queue: t.plan.queue, ageMs: now - t.enqueuedAt }));
  }

  /**
   * Once every task has finished: their ends judged once more, and retention's deletions waited for,
   * up to `timeoutMs`; a finished task still there past its bound (retention + deleteSlackMs) is a
   * violation. Returns how many finished tasks routed to the row-delete cursor it hasn't deleted
   * yet, within their bound.
   */
  async finalCheck(timeoutMs: number): Promise<number> {
    await this.#pollTracked();
    // Only the row-delete cursor's tasks are waited for: a task routed to its bucket goes with it.
    const end = Date.now() + timeoutMs;
    while (Date.now() < end && !this.#journal.signal.aborted) {
      if ((await this.#checkDeleted(true, true)) === 0) return 0;
      await sleep(1_000);
    }
    return this.#checkDeleted(false, true);
  }

  #signal(): AbortSignal {
    return AbortSignal.any([this.#stop.signal, this.#journal.signal]);
  }

  #loop(name: string, fn: () => Promise<void>): void {
    this.#loops.push(
      fn().catch((error: Error) => {
        if (!this.#signal().aborted) this.#journal.violate('workload', `the ${name} loop failed: ${error.message}`, error.stack);
      }),
    );
  }

  async #every(ms: number, signal: AbortSignal, fn: () => Promise<void>): Promise<void> {
    while (!signal.aborted) {
      await sleep(ms, signal);
      if (signal.aborted || !this.#producing) return;
      await fn();
    }
  }

  async #produce(signal: AbortSignal): Promise<void> {
    while (!signal.aborted && this.#producing) {
      if (this.#tracked.size >= this.#options.maxInFlight) {
        await sleep(100, signal);
        continue;
      }
      const n = this.#next;
      this.#next += 1;
      const plan = taskPlan(this.#seed, n, this.#options.plan);
      for (const feature of plan.features) this.#journal.count(`feature:${feature}`);
      this.#journal.count(`enqueue:${plan.sdk}:${plan.via}`);
      await this.#enqueue(plan, false);
      const side = this.#rng.fork(`side:${n}`);
      if (side.bool(this.#options.cancelShare)) await this.#cancelOne(side);
      if (side.bool(this.#options.repeatShare)) await this.#repeatOne(side);
      await sleep(1_000 / this.#options.ratePerSec, signal);
    }
  }

  async #enqueue(plan: TaskPlan, repeat: boolean, attempt = 1): Promise<string | undefined> {
    const started = Date.now();
    let answer: Answer;
    try {
      answer = plan.via === 'sql' ? await this.#enqueueSql(plan) : await this.#enqueueSdk(plan);
    } catch (error) {
      // No answer (the producer died, or didn't answer in time): the enqueue may have committed.
      // The same key again returns the task if it did.
      this.#journal.count('enqueue:in-doubt');
      this.#journal.note(`enqueue of task ${plan.n} in doubt (${(error as Error).message.split('\n')[0]}); try ${attempt + 1}`);
      if (attempt >= 5 || this.#signal().aborted) {
        if (!this.#signal().aborted) this.#journal.violate('enqueue', `task ${plan.n} (${plan.key}) could not be enqueued in ${attempt} tries`, (error as Error).message);
        return undefined;
      }
      await sleep(500);
      return this.#enqueue(plan, repeat, attempt + 1);
    }
    if (answer.error !== undefined) {
      if ((answer.error === 'VersionDrained' || answer.error === 'RP004') && this.#drainedAt(started)) {
        this.#journal.count('drain:refused-enqueue');
        return undefined;
      }
      this.#journal.violate('enqueue', `task ${plan.n} (${plan.sdk} via ${plan.via}, ${plan.queue} v${plan.version}): ${answer.error}: ${answer.message ?? ''}`, { plan: plan.key, drains: this.#drains });
      return undefined;
    }
    const id = String(answer.id);
    const known = [...this.#tracked.values()].find((t) => t.plan.key === plan.key);
    if (repeat || attempt > 1) {
      if (known !== undefined && known.id !== id) {
        this.#journal.violate('idempotency', `key ${plan.key} returned task ${id}, but it holds task ${known.id}`);
        return undefined;
      }
      if (repeat) {
        this.#journal.count('feature:idempotent-repeat');
        return id;
      }
    }
    if (known === undefined) {
      this.#tracked.set(id, {
        plan,
        id,
        enqueuedAt: Date.now(),
        deadline: Date.now() + plan.nominalMs + this.#options.stuckSlackMs,
        cancelRequested: false,
        resumedFromCancel: false,
      });
    }
    return id;
  }

  async #enqueueSdk(plan: TaskPlan): Promise<Answer> {
    const producer = await this.#fleet.producer(plan.sdk);
    return (await producer.request({
      op: 'enqueue',
      version: plan.version,
      queue: plan.queue,
      payload: plan.payload,
      key: plan.key,
      priority: plan.priority,
      delay_ms: plan.delayMs,
    })) as Answer;
  }

  async #enqueueSql(plan: TaskPlan): Promise<Answer> {
    const options = {
      idempotency_key: plan.key,
      handler_version: plan.version,
      ...(plan.concurrencyKey === undefined ? {} : { concurrency_key: plan.concurrencyKey }),
      ...(plan.priority === 0 ? {} : { priority: plan.priority }),
      ...(plan.delayMs === 0 ? {} : { delay_ms: plan.delayMs }),
    };
    try {
      const [row] = await this.#db.query<{ task_id: string; created: boolean }>(
        "select task_id, created from ripresa_v1.enqueue($1, 'flow', $2::jsonb, $3::jsonb)",
        [plan.queue, JSON.stringify(plan.payload), JSON.stringify(options)],
      );
      return { id: row?.task_id, created: row?.created };
    } catch (error) {
      const code = (error as { code?: string }).code;
      if (code === undefined) throw error;
      return { error: code, message: (error as Error).message };
    }
  }

  #drainedAt(started: number): boolean {
    // Refused while a drain was in force: from before its call to after its undrain committed.
    return this.#drains.some((d) => d.start - 1_000 <= Date.now() && (d.end === undefined || started <= d.end + 1_000));
  }

  async #cancelOne(rng: Rng): Promise<void> {
    const candidates = [...this.#tracked.values()];
    if (candidates.length === 0) return;
    const task = rng.pick(candidates);
    const [row] = await this.#db.query<{ status: string }>("select ripresa_v1.cancel($1, '{\"reason\": \"soak\"}') as status", [task.id]);
    this.#journal.count(`cancel:${row?.status}`);
    if (row?.status === 'cancelled' || row?.status === 'cancel_requested') task.cancelRequested = true;
  }

  async #repeatOne(rng: Rng): Promise<void> {
    const candidates = [...this.#tracked.values()];
    if (candidates.length === 0) return;
    await this.#enqueue(rng.pick(candidates).plan, true);
  }

  async #sendOne(): Promise<void> {
    const receivers = [...this.#tracked.values()].filter((t) => t.plan.external);
    if (receivers.length === 0) return;
    const rng = this.#rng.fork(`send:${Date.now()}`);
    const task = rng.pick(receivers);
    const sdk: Sdk = rng.bool() ? 'py' : 'ts';
    try {
      const producer = await this.#fleet.producer(sdk);
      const answer = await producer.request({ op: 'send', queue: task.plan.queue, key: task.plan.key, topic: 'ext', payload: { from: sdk } });
      if (answer.error !== undefined) {
        this.#journal.violate('send', `a send to task ${task.plan.n} failed: ${String(answer.error)}: ${String(answer.message)}`);
        return;
      }
      this.#journal.count(`send:${String(answer.delivery)}`);
    } catch (error) {
      this.#journal.count('send:in-doubt');
      this.#journal.note(`send in doubt: ${(error as Error).message.split('\n')[0]}`);
    }
  }

  async #drain(signal: AbortSignal): Promise<void> {
    const window: DrainWindow = { start: Date.now() };
    this.#drains.push(window);
    for (const queue of ['soak_py', 'soak_py_keyed']) {
      await this.#db.query("select ripresa_v1.drain_version($1, 'flow', 1, '{\"reason\": \"soak\"}')", [queue]);
    }
    this.#journal.count('drain:drained');
    this.#journal.note('drained flow v1 of the Python queues');
    await sleep(this.#options.drainForMs, signal);
    await this.#undrain(window);
  }

  async #undrain(window: DrainWindow): Promise<void> {
    for (const queue of ['soak_py', 'soak_py_keyed']) {
      await this.#db.query("select ripresa_v1.undrain_version($1, 'flow', 1, '{\"reason\": \"soak\"}')", [queue]);
    }
    window.end = Date.now();
    this.#journal.note('undrained flow v1 of the Python queues');
  }

  async #track(signal: AbortSignal): Promise<void> {
    while (!signal.aborted) {
      await this.#pollTracked();
      await this.#checkDeleted(false);
      await sleep(this.#options.pollMs, signal);
    }
  }

  async #pollTracked(): Promise<void> {
    if (this.#tracked.size === 0) return;
    const rows = await this.#db.query<TaskRow>(
      `select u.id, t.state, t.result, t.error, t.epoch, t.failures, t.losses
         from unnest($1::uuid[]) as u (id) left join lateral ripresa_v1.task(u.id) as t on true`,
      [[...this.#tracked.keys()]],
    );
    // E17's history layout: ripresa.tasks holds the live tasks, a finished one is in ripresa.finished
    // (or the overflow table) until retention's cursor deletes it; the test view reads both places.
    const [{ live, all }] = (await this.#db.query<{ live: string; all: string }>(
      'select (select count(*) from ripresa.tasks) as live, (select count(*) from ripresa_test.tasks) as all',
    )) as [{ live: string; all: string }];
    this.#maxPopulation = Math.max(this.#maxPopulation, Number(all));
    this.#maxLive = Math.max(this.#maxLive, Number(live));
    const succeeded: { task: Tracked; keys: string[]; tx: string[] }[] = [];
    const ended: string[] = [];
    for (const row of rows) {
      const task = this.#tracked.get(row.id);
      if (task === undefined) continue;
      const where = `task ${task.plan.n} ${task.id} (${task.plan.sdk}, ${task.plan.queue} v${task.plan.version})`;
      if (row.state === null) {
        this.#journal.violate('outcome', `${where} is gone, never seen finished`);
        return;
      }
      if (row.state === 'quarantined') {
        this.#journal.violate('outcome', `${where} is quarantined: ${JSON.stringify(row.error)}`, { task: task.id, error: row.error, plan: task.plan.payload });
        return;
      }
      if (!FINAL.has(row.state)) {
        if (Date.now() > task.deadline) {
          const [explained] = await this.#db.query<{ e: unknown }>('select ripresa_v1.explain($1) as e', [task.id]);
          this.#journal.violate('stuck', `${where} is still ${row.state} ${Math.round((Date.now() - task.enqueuedAt) / 1000)} s after its enqueue`, {
            task: task.id,
            row,
            explain: explained?.e,
            plan: task.plan.payload,
          });
          return;
        }
        continue;
      }
      const allowed =
        row.state === (task.plan.expectFail ? 'failed' : 'succeeded') ||
        (row.state === 'cancelled' && task.cancelRequested) ||
        (row.state === 'failed' && task.resumedFromCancel && row.error?.type === 'wait_cancelled');
      if (!allowed) {
        this.#journal.violate('outcome', `${where} ended ${row.state}, expected ${task.plan.expectFail ? 'failed' : 'succeeded'}${task.cancelRequested ? ' or cancelled' : ''}: ${JSON.stringify(row.error)}`, {
          task: task.id,
          row,
          plan: task.plan.payload,
        });
        return;
      }
      if ((row.state === 'cancelled' || row.state === 'failed') && this.#rng.fork(`resume:${task.id}:${row.epoch}`).bool(this.#options.resumeShare)) {
        const [resumed] = await this.#db.query<{ status: string }>("select ripresa_v1.resume($1, '{\"reason\": \"soak\"}') as status", [task.id]);
        this.#journal.count(`resume:${resumed?.status}`);
        if (resumed?.status === 'resumed') {
          if (row.state === 'cancelled') task.resumedFromCancel = true;
          task.cancelRequested = false;
          task.deadline = Date.now() + task.plan.nominalMs + this.#options.stuckSlackMs;
          continue;
        }
      }
      this.#journal.count(`outcome:${row.state}`);
      this.#tracked.delete(task.id);
      this.#finished.push({ id: task.id, at: Date.now(), cursor: true });
      ended.push(task.id);
      if (row.state === 'succeeded') succeeded.push({ task, keys: row.result?.keys ?? [], tx: row.result?.tx ?? [] });
    }
    if (ended.length > 0) await this.#route(ended);
    if (succeeded.length > 0) await this.#checkEffects(succeeded);
  }

  /** A succeeded task's effects are in the ledger (phase done) and its transactional writes in soak.tx. */
  async #checkEffects(tasks: { task: Tracked; keys: string[]; tx: string[] }[]): Promise<void> {
    const keys = tasks.flatMap((t) => t.keys);
    const tx = tasks.flatMap((t) => t.tx);
    this.#journal.count('effects:checked', keys.length);
    this.#journal.count('effects:tx-checked', tx.length);
    const missing = await this.#db.query<{ key: string; kind: string }>(
      `select k as key, 'effect' as kind from unnest($1::text[]) as k
        where not exists (select 1 from e2e.fx as f where f.effect = k and f.phase = 'done')
       union all
       select k, 'tx' from unnest($2::text[]) as k
        where not exists (select 1 from soak.tx as t where t.key = k)`,
      [keys, tx],
    );
    if (missing.length > 0) {
      const owner = (key: string): string | undefined => tasks.find((t) => t.keys.includes(key) || t.tx.includes(key))?.task.id;
      this.#journal.violate('ledger', `${missing.length} effect(s) of succeeded tasks are missing`, missing.slice(0, 20).map((m) => ({ ...m, task: owner(m.key) })));
    }
  }

    /**
       * Retention deletes every finished task (E17's history layout, contract section 8): one the final
       * transition routed to the row-delete cursor within retention + deleteSlackMs of being seen
       * finished, one routed to its bucket within its queue's own width more (it goes when its bucket
       * does). One still there past its bound is a violation. With `quietly`, returns how many seen
       * finished and routed to the cursor are still there, without judging; with `strict`, every task
       * seen finished is looked at, not only those past their retention.
       */
      async #checkDeleted(quietly: boolean, strict = false): Promise<number> {
        const now = Date.now();
        const due = now - this.#options.retentionMs;
        const ripe = strict ? this.#finished : this.#finished.filter((f) => f.at <= due);
        if (ripe.length === 0) return 0;
        // Through the public read, which finds a finished task wherever the engine keeps it.
        const rows = await this.#db.query<{ id: string }>(
          'select u.id::text as id from unnest($1::uuid[]) as u (id) where exists (select 1 from ripresa_v1.task(u.id))',
          [ripe.map((f) => f.id)],
        );
        const present = new Set(rows.map((r) => r.id));
        const gone = ripe.filter((f) => !present.has(f.id));
        this.#journal.count('feature:retention-deleted', gone.length);
        for (const f of gone) this.#journal.count(f.cursor ? 'retention:deleted-by-cursor' : 'retention:deleted-with-bucket');
        const goneIds = new Set(gone.map((f) => f.id));
        for (let i = this.#finished.length - 1; i >= 0; i -= 1) if (goneIds.has((this.#finished[i] as { id: string }).id)) this.#finished.splice(i, 1);
        const waiting = this.#finished.filter((f) => f.cursor && present.has(f.id)).length;
        if (quietly) return waiting;
        this.#queueWidthMs ??= Number(
          (await this.#db.query<{ ms: string }>('select (extract(epoch from ripresa.history_queue_width($1)) * 1000)::bigint as ms', [this.#options.retentionMs]))[0]?.ms,
        );
        const bound = (f: { cursor: boolean }): number => this.#options.retentionMs + this.#options.deleteSlackMs + (f.cursor ? 0 : this.#queueWidthMs ?? 0);
        const late = this.#finished.filter((f) => present.has(f.id) && f.at + bound(f) <= now);
        if (late.length > 0) {
          this.#journal.violate(
            'retention',
            `${late.length} finished task(s) not deleted within their bound (by the cursor: retention + ${Math.round(this.#options.deleteSlackMs / 1000)} s; with their bucket: the queue's own width more)`,
            late.slice(0, 20),
          );
        }
        return waiting;
      }

      /**
       * E17's history layout: a finished task leaves by the row-delete cursor (the final transition put
       * it in ripresa.retention_due) when its bucket ends more than its queue's own width (a day) after
       * its expiry, else with its bucket; which one depends on where the run falls in its bucket (two
       * days wide at the default cap). A task already gone counts as the cursor's.
       */
      async #route(ids: string[]): Promise<void> {
        const rows = await this.#db.query<{ id: string }>(
          `select u.id::text as id from unnest($1::uuid[]) as u (id)
        where not exists (select 1 from ripresa.retention_due as d where d.task_id = u.id)
          and exists (select 1 from ripresa_v1.task(u.id))`,
          [ids],
        );
        const withBucket = new Set(rows.map((r) => r.id));
        for (const f of this.#finished) if (withBucket.has(f.id)) f.cursor = false;
        this.#journal.count('retention:with-bucket', withBucket.size);
        this.#journal.count('retention:by-cursor', ids.length - withBucket.size);
      }
}
