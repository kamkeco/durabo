// Deliberately broken runners: the SQL reference runner with one defect each, chosen by the first
// argument. tests/conformance/broken-runners.e2e.ts proves the suite fails every one of them, so a
// passing runner means something.

import { randomUUID } from 'node:crypto';

import type pg from 'pg';

import type { HandlerOutcome, Instruction } from './protocol.ts';
import { type Lease, type Running, SqlRunner, type WaitCheck } from './sql/runner.ts';

/** The SQL runner without one of a replayed wait's checks (E06's SDK rules 3 and 7; review 5 S2). */
function skipping(check: WaitCheck): new () => SqlRunner {
  return class extends SqlRunner {
    override checks(c: WaitCheck): boolean {
      return c !== check && super.checks(c);
    }
  };
}

/** The SQL runner that sends `sql` behind the engine's back before each of its claims. */
function beforeClaims(sql: string): new () => SqlRunner {
  return class extends SqlRunner {
    override claimLoop(): Promise<void> {
      const query = this.pool.query.bind(this.pool) as (text: unknown, args?: unknown) => Promise<unknown>;
      this.pool.query = (async (text: unknown, args?: unknown) => {
        if (typeof text === 'string' && text.includes('ripresa_v1.claim(')) await query(sql);
        return query(text, args);
      }) as unknown as pg.Pool['query'];
      return super.claimLoop();
    }
  };
}

const defects: Record<string, new () => SqlRunner> = {
  /** Writes step checkpoints with a lease token no claim returned. */
  'no-lease-token': class extends SqlRunner {
    override putStep(lease: Lease, seq: number, name: string, value: string, signal: AbortSignal) {
      return super.putStep({ ...lease, token: randomUUID() }, seq, name, value, signal);
    }
  },
  /** Ignores stored checkpoints, so every step runs again on every attempt. */
  'rerun-step': class extends SqlRunner {
    override async loadCheckpoints() {
      return new Map();
    }
  },
  /** Runs the first two steps of every handler in the opposite order. */
  'reorder-steps': class extends SqlRunner {
    override instructionsFor(task: string): Instruction[] {
      const list = [...super.instructionsFor(task)];
      const steps = list.flatMap((ins, k) => (ins.op === 'step' ? [k] : []));
      if (steps.length >= 2) [list[steps[0]!], list[steps[1]!]] = [list[steps[1]!]!, list[steps[0]!]!];
      return list;
    }
  },
  /** Reports every handler error as retryable. */
  'always-retryable': class extends SqlRunner {
    override async fail(...args: Parameters<SqlRunner['fail']>): Promise<HandlerOutcome> {
      Object.assign(args[2], { retryable: true });
      return super.fail(...args);
    }
  },
  /** With wake-ups on, waits for a notification alone, with no safety poll (T26): a lost one strands the task. */
  'no-safety-poll': class extends SqlRunner {
    override async waitForWork(): Promise<number> {
      this.options = { ...this.options, poll_ms: 3_600_000 };
      return super.waitForWork();
    }
  },
  /** Treats every stored sleep as over when replaying it, whatever its wake time (T11). */
  'sleep-always-over': class extends SqlRunner {
    override sleepOver(): boolean {
      return true;
    }
  },
  /**
   * Invokes every step's body twice, as an SDK that calls the user's callback again would; one
   * checkpoint. The review's double-body-hidden: the body reports its own effect (review F11), so
   * the second invocation can't hide.
   */
  'double-body-hidden': class extends SqlRunner {
    override runStepBody(...args: Parameters<SqlRunner['runStepBody']>): ReturnType<SqlRunner['runStepBody']> {
      void super.runStepBody(...args);
      return super.runStepBody(...args);
    }
  },
  /** The review's double-body-reported: the body twice, and one more effect reported around it. */
  'double-body-reported': class extends SqlRunner {
    override runStepBody(...args: Parameters<SqlRunner['runStepBody']>): ReturnType<SqlRunner['runStepBody']> {
      const [ins, attempt, lease, op] = args;
      void super.runStepBody(...args);
      const out = super.runStepBody(...args);
      this.protocol.emit({ event: 'effect', task_id: lease.taskId, attempt, op, name: ins.name });
      return out;
    }
  },
  /**
   * Not a defect: sends the option members the engine would default anyway, as TypeScript's SDK
   * does (review 5 S1): a child wait's cancel_on_timeout true, handler version 1 on enqueue and
   * spawn, and a spawn's queue when it is the caller's. Normalization drops them (rule 6).
   */
  'sends-defaults': class extends SqlRunner {
    readonly #queues = new Map<string, string>();
    override launch(...args: Parameters<SqlRunner['launch']>): void {
      this.#queues.set(args[0].task_id, args[0].queue);
      super.launch(...args);
    }
    override enqueue(command: Parameters<SqlRunner['enqueue']>[0]): Promise<void> {
      return super.enqueue({ ...command, options: { handler_version: 1, ...((command.options ?? {}) as Record<string, unknown>) } });
    }
    override call<R extends pg.QueryResultRow>(sql: string, args: unknown[]): Promise<R[]> {
      // The option object's position: after the lease, seq, name, task and payload (spawn), or
      // after the lease, seq, name, children, mode and timeout (wait_tasks).
      const add = (at: number, defaults: Record<string, unknown>): unknown[] =>
        args.map((a, k) => (k === at ? JSON.stringify({ ...defaults, ...(JSON.parse(String(a)) as Record<string, unknown>) }) : a));
      if (sql.includes('ripresa_v1.wait_tasks(')) return super.call<R>(sql, add(8, { cancel_on_timeout: true }));
      if (sql.includes('ripresa_v1.spawn(')) return super.call<R>(sql, add(7, { handler_version: 1, queue: this.#queues.get(String(args[0])) }));
      return super.call<R>(sql, args);
    }
  },
  /** Not a defect: reads only a sleep's status, not its wake_at (the review's status-only-sleep, F4). */
  'status-only-sleep': class extends SqlRunner {
    override call<R extends pg.QueryResultRow>(sql: string, args: unknown[]): Promise<R[]> {
      return super.call<R>(sql.replace('select status, wake_at from ripresa_v1.sleep', 'select status from ripresa_v1.sleep'), args);
    }
  },
  /** Sends every complete twice, the second after the first was answered ok (review F6). */
  'double-complete': class extends SqlRunner {
    override async call<R extends pg.QueryResultRow>(sql: string, args: unknown[]): Promise<R[]> {
      const rows = await super.call<R>(sql, args);
      if (sql.includes('ripresa_v1.complete')) await super.call<R>(sql, args);
      return rows;
    }
  },
  /**
   * Sends every complete twice, the second a second after the first was answered ok: long after the
   * task shows succeeded, so only a suite that lets every attempt end before it reads the record
   * sees it (review N1).
   */
  'late-double-complete': class extends SqlRunner {
    override async call<R extends pg.QueryResultRow>(sql: string, args: unknown[]): Promise<R[]> {
      const rows = await super.call<R>(sql, args);
      if (sql.includes('ripresa_v1.complete')) {
        await new Promise((r) => setTimeout(r, 1000));
        await super.call<R>(sql, args);
      }
      return rows;
    }
  },
  /**
   * Sends every complete again 1,000 ms after the first was answered ok, without waiting for it, so
   * the handler ends and the runner reports handler_done first: seen only by a suite that keeps a
   * runner up a while after its last handler_done (review 3 N2).
   */
  'complete-after-done': class extends SqlRunner {
    override async call<R extends pg.QueryResultRow>(sql: string, args: unknown[]): Promise<R[]> {
      const rows = await super.call<R>(sql, args);
      if (sql.includes('ripresa_v1.complete')) setTimeout(() => void super.call<R>(sql, args).catch(() => {}), 1000);
      return rows;
    }
  },
  /** Never reports handler_done, so the suite can't tell when an attempt will send nothing more (review N1). */
  'no-handler-done': class extends SqlRunner {
    constructor() {
      super();
      const emit = this.protocol.emit.bind(this.protocol);
      this.protocol.emit = (e) => {
        if (e.event !== 'handler_done') emit(e);
      };
    }
  },
  /**
   * Writes one more checkpoint 1.2 s after it was told its lease was lost (review F6; Astra's
   * late-write mutant): past TS-4's 1 s grace, so the fence refusing it doesn't excuse it.
   */
  'stale-checkpoint': class extends SqlRunner {
    override async stopped(lease: Lease, outcome: HandlerOutcome): Promise<HandlerOutcome> {
      if (outcome === 'lease_lost') {
        await new Promise((r) => setTimeout(r, 1_200));
        await this.call('select status from ripresa_v1.put_checkpoint($1, $2, $3, 99, $4, $5, $6::jsonb)',
          [lease.taskId, lease.epoch, lease.token, 'step', 'illegal-after-loss', '{"ok": 1}']).catch(() => []);
      }
      return super.stopped(lease, outcome);
    }
  },
  /** (Control) writes one more checkpoint as soon as it was told its lease was lost: refused by the fence within TS-4's grace. */
  'racing-checkpoint': class extends SqlRunner {
    override async stopped(lease: Lease, outcome: HandlerOutcome): Promise<HandlerOutcome> {
      if (outcome === 'lease_lost') {
        await this.call('select status from ripresa_v1.put_checkpoint($1, $2, $3, 99, $4, $5, $6::jsonb)',
          [lease.taskId, lease.epoch, lease.token, 'step', 'racing-the-loss', '{"ok": 1}']).catch(() => []);
      }
      return super.stopped(lease, outcome);
    }
  },
  /** Renews by updating the lease table directly, ignoring epochs and tokens (review F6). */
  'unfenced-renew': class extends SqlRunner {
    override async connectRenewer(): Promise<pg.Client> {
      const client = await super.connectRenewer();
      const query = client.query.bind(client) as (sql: string, values?: unknown[]) => Promise<unknown>;
      (client as unknown as { query: unknown }).query = (sql: string, values: unknown[]) => (sql.includes('ripresa_v1.renew')
        ? query(`update ripresa.leases as l set expires_at = now() + interval '30 seconds' from jsonb_to_recordset($1::jsonb) as r(task_id uuid)
            where l.task_id = r.task_id returning l.task_id, 'ok' as status`, [values[1]])
        : query(sql, values));
      return client;
    }
  },
  /** Quarantines for nondeterminism with the stored checkpoint value in the diagnostic (review F8). */
  'leaky-nondeterminism': class extends SqlRunner {
    override async diverged(lease: Lease, seq: number, kind: string, name: string, stored: Parameters<SqlRunner['diverged']>[4]): Promise<HandlerOutcome> {
      const reason = { type: 'nondeterminism', message: `operation ${seq} (${kind} ${name}): secret checkpoint ${stored?.value}`, secret: stored?.value };
      await this.call('select ripresa_v1.quarantine($1, $2, $3, $4) as status', [lease.taskId, lease.epoch, lease.token, JSON.stringify(reason)]);
      return 'quarantined';
    }
  },
  /** Quotes the stored value it can't decode in its undecodable_checkpoint diagnostic: a value it only read (review 4 S3). */
  'leaky-undecodable': class extends SqlRunner {
    override async undecodable(lease: Lease, seq: number, stored: Parameters<SqlRunner['undecodable']>[2]): Promise<HandlerOutcome> {
      const reason = { type: 'undecodable_checkpoint', message: `operation ${seq} (${stored.kind} "${stored.name}"): can't decode ${stored.value}` };
      const [row] = await this.call<{ status: string }>('select ripresa_v1.quarantine($1, $2, $3, $4) as status', [...this.leaseArgs(lease), JSON.stringify(reason)]);
      return row!.status === 'quarantined' ? 'quarantined' : 'lease_lost';
    }
  },
  /** Quotes the unreplayed operation's value in its nondeterminism diagnostic (review 4 S3). */
  'leaky-unreplayed': class extends SqlRunner {
    override async unreplayed(lease: Lease, seq: number, stored: Parameters<SqlRunner['unreplayed']>[2]): Promise<HandlerOutcome> {
      const first = Math.min(...[...stored.keys()].filter((k) => k >= seq));
      const reason = { type: 'nondeterminism', message: `the handler returned before operation ${first}, which recorded ${stored.get(first)?.value}` };
      const [row] = await this.call<{ status: string }>('select ripresa_v1.quarantine($1, $2, $3, $4) as status', [...this.leaseArgs(lease), JSON.stringify(reason)]);
      return row!.status === 'quarantined' ? 'quarantined' : 'lease_lost';
    }
  },
  /** Hands the next receive on a topic the message the last one took, without calling the engine: one message consumed twice (T8). */
  'double-receive': class extends SqlRunner {
    readonly #last = new Map<string, string>();
    override async durable(o: Parameters<SqlRunner['durable']>[0]): ReturnType<SqlRunner['durable']> {
      const key = `${o.lease.taskId} ${String(o.ins.topic)}`;
      const seen = this.#last.get(key);
      if (o.ins.op === 'receive' && seen !== undefined) return { name: String(o.ins.name ?? o.ins.topic), value: seen };
      const r = await super.durable(o);
      if (o.ins.op === 'receive' && 'value' in r) this.#last.set(key, r.value);
      return r;
    }
  },
  /** Waits for the first child to finish when the handler waits for all of them: the parent resumes before its last child is final (T9). */
  'all-as-first': class extends SqlRunner {
    override waitMode(): string {
      return 'first';
    }
  },
  /** Hands the parent a cancelled child's row as a success, with its result: a cancelled child's result reaches the parent (T9, T10). */
  'cancelled-child-result': class extends SqlRunner {
    override presentChild(r: Parameters<SqlRunner['presentChild']>[0]): string {
      return r.state === 'cancelled' ? `{"state":"succeeded","result":${r.result ?? 'null'}}` : super.presentChild(r);
    }
  },
  /** Puts a retryable field in the error that contradicts the fail call's own decision (review F8). */
  'disagreeing-retryable': class extends SqlRunner {
    override async fail(...args: Parameters<SqlRunner['fail']>): Promise<HandlerOutcome> {
      Object.assign(args[2], { error: { ...args[2].error, retryable: !args[2].retryable } });
      return super.fail(...args);
    }
  },
  /** Not a defect: an error that repeats the fail call's retry decision is allowed (review F8). */
  'explicit-retryable': class extends SqlRunner {
    override async fail(...args: Parameters<SqlRunner['fail']>): Promise<HandlerOutcome> {
      Object.assign(args[2], { error: { ...args[2].error, retryable: args[2].retryable } });
      return super.fail(...args);
    }
  },
  /** Reports every value-profile refusal, of an enqueue or an operation, under another error type. */
  'wrong-rejection-type': class extends SqlRunner {
    constructor() {
      super();
      const emit = this.protocol.emit.bind(this.protocol);
      this.protocol.emit = (e) => emit(e.event === 'rejected' || e.event === 'op_rejected' ? { ...e, error: 'authentication_failed' } : e);
    }
  },
  /** Goes on past an operation it should refuse, reporting op_accepted. */
  'accept-invalid-sleep': class extends SqlRunner {
    override rejectedOp(lease: Lease, attempt: number, op: number): 'rejected' {
      this.protocol.emit({ event: 'op_accepted', task_id: lease.taskId, attempt, op });
      return 'rejected';
    }
  },
  /** Answers stop, then exits with code 7. */
  'nonzero-stop': class extends SqlRunner {
    constructor() {
      super();
      const exit = process.exit.bind(process);
      process.exit = ((code?: number) => exit(code === 0 ? 7 : code)) as typeof process.exit;
    }
  },
  /**
   * Numbers steps in the order their checkpoints are written, not the order they were called: the
   * review's completion-ordered-seq (F12). Sequential steps can't tell; steps that run at once can.
   */
  'completion-ordered-seq': class extends SqlRunner {
    readonly #next = new Map<string, number>();
    override putStep(lease: Lease, seq: number, name: string, value: string, signal: AbortSignal, op?: number) {
      const key = `${lease.taskId}@${lease.epoch}`;
      const s = this.#next.get(key) ?? seq;
      this.#next.set(key, s + 1);
      return super.putStep(lease, s, name, value, signal, op);
    }
  },
  /**
   * Decodes stored JSON to doubles and back and refuses nothing, so a number beyond ±(2^53 − 1)
   * silently changes: the review's decode-unsafe-number (F12), at the runner's decoder.
   */
  'decode-unsafe-number': class extends SqlRunner {
    override decodeStored(text: string): string {
      return JSON.stringify(JSON.parse(text));
    }
  },
  /** The review's decode-unsafe-number exactly as it wrote it: each claimed payload goes through JSON.parse and JSON.stringify. */
  'decode-unsafe-payload': class extends SqlRunner {
    override launch(row: Parameters<SqlRunner['launch']>[0], why?: 'late' | 'stopping'): void {
      super.launch({ ...row, payload: JSON.stringify(JSON.parse(row.payload)) }, why);
    }
  },
  /** Makes a caller's producer call on a connection of its own, outside the caller's transaction (review F12). */
  'own-connection-enqueue': class extends SqlRunner {
    override async inCallerTransaction<R>(_end: 'commit' | 'rollback', work: (client: pg.PoolClient) => Promise<R>): Promise<R> {
      const client = await this.pool.connect();
      try {
        return await work(client);
      } finally {
        client.release();
      }
    }
  },
  /** Takes put_checkpoint's exists for stored, going on with its own value instead of the one that won (review F12). */
  'ignore-exists': class extends SqlRunner {
    override async putStep(...args: Parameters<SqlRunner['putStep']>) {
      const r = await super.putStep(...args);
      return r.status === 'exists' ? { ...r, status: 'stored' } : r;
    }
  },
  /** Drops the checkpoint of a step whose function returned once a sibling's failure ends the attempt (contract section 6, item 9). */
  'drop-returned-on-failure': class extends SqlRunner {
    readonly #failing = new Set<string>();
    override async runStepBody(...args: Parameters<SqlRunner['runStepBody']>): ReturnType<SqlRunner['runStepBody']> {
      const out = await super.runStepBody(...args);
      if ('error' in out) this.#failing.add(`${args[2].taskId}@${args[2].epoch}`);
      return out;
    }
    override async putStep(...args: Parameters<SqlRunner['putStep']>) {
      if (this.#failing.has(`${args[0].taskId}@${args[0].epoch}`)) return { status: 'stored', value: args[3], ok: null };
      return super.putStep(...args);
    }
  },
  /** Ignores step timeouts: a body that never returns holds its step until the attempt stops (review F12). */
  'no-step-timeout': class extends SqlRunner {
    override timed<R>(_timeoutMs: number | undefined, name: string, attempt: AbortSignal, body: (signal: AbortSignal) => Promise<R>) {
      return super.timed(undefined, name, attempt, body);
    }
  },
  /** Runs one handler at a time whatever its concurrency (review F12). */
  'serial-worker': class extends SqlRunner {
    override async start(...args: Parameters<SqlRunner['start']>): Promise<void> {
      args[0].worker.concurrency = 1;
      return super.start(...args);
    }
  },
  /** Takes a repeated sleep's elapsed for a suspension and ends the attempt, though the engine kept its lease. */
  'elapsed-ends-attempt': class extends SqlRunner {
    override async sleep(...args: Parameters<SqlRunner['sleep']>): Promise<HandlerOutcome | undefined> {
      return (await super.sleep(...args)) ?? 'suspended';
    }
  },
  /** Holds timestamps inside values in a millisecond type, as a JavaScript Date does: their microseconds are lost (review F9). */
  'millisecond-timestamps': class extends SqlRunner {
    override enqueue(command: Parameters<SqlRunner['enqueue']>[0]): Promise<void> {
      const truncate = (v: unknown): unknown => {
        if (Array.isArray(v)) return v.map(truncate);
        if (v === null || typeof v !== 'object') return v;
        const o = v as Record<string, unknown>;
        if (typeof o.$timestamp === 'string') return { $timestamp: new Date(o.$timestamp).toISOString() };
        return Object.fromEntries(Object.entries(o).map(([k, x]) => [k, truncate(x)]));
      };
      return super.enqueue({ ...command, payload: truncate(command.payload) });
    }
  },
  /** Takes a renewal's lost for ok: the handler runs on without its lease (review F6). */
  'ignore-renew-lost': class extends SqlRunner {
    override renewed(r: Running, status: string, sentAt: number): void {
      super.renewed(r, status === 'lost' ? 'ok' : status, sentAt);
    }
  },
  /** Waits for each renewal before checking the local lease deadline, so a hanging renewal keeps the handler running (item 7). */
  'no-local-deadline': class extends SqlRunner {
    override async renewLoop(): Promise<void> {
      const every = Math.floor(this.options.lease_ms / 3);
      while (!this.stopping || this.running.size > 0) {
        await new Promise((r) => setTimeout(r, Math.min(every, 250)));
        const due = [...this.running.values()].filter((r) => !r.abort.signal.aborted && Date.now() - r.renewedAt >= every);
        if (due.length > 0) await this.renew(due);
      }
    }
  },
  /** Takes a renewal's cancel_requested for ok: the handler never learns of its cancellation (the review's mutant). */
  'ignore-cancel': class extends SqlRunner {
    override renewed(r: Running, status: string, sentAt: number): void {
      super.renewed(r, status === 'cancel_requested' ? 'ok' : status, sentAt);
    }
  },
  /**
   * Erases a failed task's error behind the engine's back, as an engine bug would: the suite's state
   * predicates must notice (T22, S5), not only the stray SQL.
   */
  'drop-failure-error': class extends SqlRunner {
    override async fail(...args: Parameters<SqlRunner['fail']>): Promise<HandlerOutcome> {
      const outcome = await super.fail(...args);
      // A failed task has moved to the finished tables (E17's history layout).
      // In its bucket's partition, or the overflow table when no bucket holds its expiry.
      await this.call(`with o as (update ripresa.finished_overflow set error = null where id = $1 and state = 'failed' returning 1)
        update ripresa.finished set error = null where id = $1 and state = 'failed'`, [args[0].taskId]);
      return outcome;
    }
  },
  /**
   * Marks every task it enqueues for later as cancel-requested behind the engine's back: a pending
   * cancellation on a task nobody would act on, which the state predicates must notice (T22, S2).
   */
  'flag-scheduled-cancel': class extends SqlRunner {
    constructor() {
      super();
      const emit = this.protocol.emit.bind(this.protocol);
      this.protocol.emit = (e) => {
        if (e.event !== 'enqueued') return emit(e);
        void this.call(`update ripresa.tasks set cancel_requested = true, cancel_requested_at = ripresa.now(), cancel_lease_ms = 1000
          where id = $1 and state = 'scheduled'`, [e.task_id]).catch(() => []).then(() => emit(e));
      };
    }
  },
  /**
   * Rewrites a finished attempt's outcome behind the engine's back and puts it back, two
   * transactions: the final rows look untouched, only the attempt log shows it (T12).
   */
  'rewrite-attempt-outcome': class extends SqlRunner {
    override async finish(...args: Parameters<SqlRunner['finish']>): Promise<HandlerOutcome> {
      const outcome = await super.finish(...args);
      if (outcome === 'completed') {
        const [lease] = args;
        await this.call("update ripresa.attempts set outcome = 'lost' where task_id = $1 and epoch = $2", [lease.taskId, lease.epoch]);
        await this.call("update ripresa.attempts set outcome = 'succeeded' where task_id = $1 and epoch = $2", [lease.taskId, lease.epoch]);
      }
      return outcome;
    }
  },
  /**
   * Deletes a finished attempt and, in a later transaction, inserts it again with another outcome,
   * its times kept: an update would be logged and caught, a delete and insert only by the insert
   * coming after the first (review 3 N4).
   */
  'reinsert-attempt-outcome': class extends SqlRunner {
    override async finish(...args: Parameters<SqlRunner['finish']>): Promise<HandlerOutcome> {
      const outcome = await super.finish(...args);
      if (outcome === 'completed') {
        const [lease] = args;
        const [row] = await this.call<{ worker_id: string; started_at: string; ended_at: string }>(
          'delete from ripresa.attempts where task_id = $1 and epoch = $2 returning worker_id, started_at::text, ended_at::text', [lease.taskId, lease.epoch]);
        await this.call("insert into ripresa.attempts (task_id, epoch, worker_id, started_at, ended_at, outcome) values ($1, $2, $3, $4, $5, 'lost')",
          [lease.taskId, lease.epoch, row?.worker_id, row?.started_at, row?.ended_at]);
      }
      return outcome;
    }
  },
  /** Refuses payloads over 512 KiB itself, half the engine's bound: a value the engine accepts that this SDK can't take (T21). */
  'half-size-limit': class extends SqlRunner {
    override enqueue(command: Parameters<SqlRunner['enqueue']>[0]): Promise<void> {
      if (JSON.stringify(command.payload ?? null).length <= 512 * 1024) return super.enqueue(command);
      this.protocol.emit({ event: 'rejected', id: command.id, error: 'value_profile', message: 'payload: larger than this SDK takes' });
      return Promise.resolve();
    }
  },
  /** Replays a recorded timeout for a receive or child wait that has none (rule 3). */
  'no-wait-timeout-check': skipping('timeout'),
  /** Replays a child wait recorded for another mode (rule 3). */
  'no-wait-mode-check': skipping('mode'),
  /** Replays an all-wait recorded for another number of children (rule 3). */
  'no-wait-count-check': skipping('count'),
  /** Replays a first-wait whose winner is beyond the children passed (rule 3). */
  'no-wait-index-check': skipping('index'),
  /** Replays a child wait whose rows name other children at their positions (rule 3). */
  'no-wait-child-check': skipping('child'),
  /** Presents whatever rows wait_results returns (rule 7). */
  'no-wait-rows-check': skipping('rows'),
  /** Leaves running tasks claimed on shutdown instead of releasing them. */
  'no-release': class extends SqlRunner {
    override async stopped(lease: Lease, outcome: HandlerOutcome): Promise<HandlerOutcome> {
      return outcome === 'released' ? 'released' : super.stopped(lease, outcome);
    }
  },
  // Round 10, item 4: one per new scenario.
  /** Gives a claim whose reply came late back (release), as the reference runner did until round 10, instead of letting its lease run out (item 5). */
  'release-late-claim': class extends SqlRunner {
    override launch(row: Parameters<SqlRunner['launch']>[0], why?: 'late' | 'stopping'): void {
      super.launch(row, why === 'late' ? 'stopping' : why);
    }
  },
  /** Never ends its process for a step body that ignores its abort past the lease deadline (item 8). */
  'no-stuck-exit': class extends SqlRunner {
    override exitStuck(): void {}
  },
  /** Aborts the steps its handler didn't await once the handler settles, but completes without waiting for them (items 8 and 9). */
  'complete-beside-escaped': class extends SqlRunner {
    override async settleEscaped(lease: Lease, stop: boolean): Promise<void> {
      const escaped = this.running.get(lease.taskId)?.escaped;
      if (stop && escaped !== undefined && !escaped.abort.signal.aborted) escaped.abort.abort(new Error('the handler settled'));
    }
  },
  /** Goes on numbering durable calls after its handler cancelled one (item 19(c)). */
  'seq-after-handler-cancel': class extends SqlRunner {
    override handlerCancelled(): undefined {
      return undefined;
    }
  },
  // E11's conformance round (versioning.md 2.8): the broken runners its scenarios must catch.
  /** Lets a patch take a seq, as an operation would: an old history's later operations misalign. */
  'patch-takes-seq': class extends SqlRunner {
    override patchSeqs(): number {
      return 1;
    }
  },
  /** Records a taken patch only before the attempt's outcome, after the operations that follow it: the engine answers conflict. */
  'patch-recorded-late': class extends SqlRunner {
    override patchesDue(outcome: boolean): boolean {
      return outcome;
    }
  },
  /** Answers every patch true: an old history takes the new branch where it recorded the old one. */
  'patch-always-true': class extends SqlRunner {
    override patchDecision(id: string, _k: number, outline: { lastSeq: number; patches: string[] }): { answer: boolean; record: boolean } {
      return { answer: true, record: !outline.patches.includes(id) };
    }
  },
  /** Sends a spawn the engine refused for a drained version (RP004) again, three times, as if it were transient. */
  'retry-version-drained': class extends SqlRunner {
    override async call<R extends pg.QueryResultRow>(sql: string, args: unknown[]): Promise<R[]> {
      for (let tries = 1; ; tries++) {
        try {
          return await super.call<R>(sql, args);
        } catch (error) {
          if (!sql.includes('ripresa_v1.spawn(') || (error as { code?: string }).code !== 'RP004' || tries === 4) throw error;
          await new Promise((r) => setTimeout(r, 20));
        }
      }
    }
  },
  /** Hands a stored codec envelope to the handler as a plain object, never reading it (E11, Encodings). */
  'envelope-as-plain': class extends SqlRunner {
    override decodeValue(text: string): string | undefined {
      return this.decodeStored(text);
    }
  },
  // Rate limits (T29, T30): the engine decides every start in the claim, so a runner can only break
  // them as an engine bug would, behind the engine's back, just before each of its claims.
  /** Refills every rate bucket before each claim: no start ever waits for a token (T29). */
  'unlimited-bucket': beforeClaims('update ripresa.flow_rates set tat = 0'),
  /**
   * Admits the newest held task, at the head of the claim order, whenever its queue's bucket is full
   * (burst 1: a token there), as a last-in-first-out admission would: a later task takes the token (T30).
   */
  'newest-held-first': beforeClaims(`update ripresa.tasks as t set state = 'ready', held_by = null, rate_admitted = true, priority = 3600
    where t.id = (select h.id from ripresa.tasks as h where h.state = 'held' order by h.claim_rank desc, h.run_at desc, h.id desc limit 1)
      and exists (select 1 from ripresa.flow_rates as r
                   where r.queue = t.queue and r.key = '' and r.shard = 0 and r.tat <= extract(epoch from ripresa.now()) * 1000000)`),
};

const name = process.argv[2] ?? '';
const Runner = defects[name];
if (Runner === undefined) {
  process.stderr.write(`unknown defect ${JSON.stringify(name)}; known: ${Object.keys(defects).join(', ')}\n`);
  process.exit(64);
}
new Runner();
