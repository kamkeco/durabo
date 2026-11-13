// The randomised soak's TypeScript side (E15, Done-when line 2; e2e/tests/soak/), the twin of
// e2e/workers/python/soak.py, which documents the interpreter and the ledger records.
//
//   node soak.ts worker [--lease ms] [--concurrency n] [--poll ms]
//     A worker of soak_ts, soak_ts_keyed and soak_ts_kids until SIGTERM; reconciles the soak's
//     schedule first and prints "soak worker ready".
//   node soak.ts produce
//     A producer: JSON requests on stdin, JSON answers on stdout, as soak.py's.
//
// Not here, as the TypeScript SDK has none yet (its README, "Known limits of this slice"):
// transactional steps (tx), patches (patch) and versions beside each other, so every task is version 1.

import { createInterface } from 'node:readline';
import { setTimeout as delay } from 'node:timers/promises';
import { parseArgs } from 'node:util';

import pg from 'pg';

import { type Child, connect, type Context, NonRetryableError } from '../../../sdk/typescript/src/index.ts';

type Op = Record<string, unknown> & { o: string };
interface Program {
  readonly ops: readonly Op[];
  readonly keys?: readonly string[];
  readonly tx?: readonly string[];
}
interface Outcome {
  readonly keys: string[];
  readonly tx: string[];
  readonly run: number;
  readonly v: number;
}

const Q = 'soak_ts';
const KEYED = 'soak_ts_keyed';
const KIDS = 'soak_ts_kids';
const SCHEDULE_EVERY_MS = Number(process.env.SOAK_SCHEDULE_EVERY_MS ?? '10000');

export const app = connect({});
const FX_URL = process.env.FX_URL ?? app.url;
// The ledger, straight to the database (never through the worker's fault proxy). One connection
// for the process's records, never retried: see soak.py's _ledger.
const fxPool = new pg.Pool({ connectionString: FX_URL, max: 2, application_name: 'soak-fx', connectionTimeoutMillis: 10_000 });
fxPool.on('error', () => undefined);

async function record(ctx: Context, effect: string, phase: string, detail?: unknown): Promise<void> {
  await fxPool.query('select e2e.fx_record($1, $2, $3, $4, $5, $6::jsonb)', [
    effect, phase, ctx.taskId, ctx.epoch, process.pid, detail === undefined ? null : JSON.stringify(detail),
  ]);
}

async function effect(ctx: Context, name: string, key: string, ms = 0): Promise<string> {
  const by = await ctx.step(name, async ({ signal }) => {
    if (ms > 0) await delay(ms, undefined, { signal });
    ctx.ensureLease();
    await record(ctx, key, 'done');
    return ctx.epoch;
  });
  await record(ctx, key, 'ack', { by });
  return key;
}

async function flaky(ctx: Context, key: string, k: number): Promise<number> {
  const { rows } = await fxPool.query<{ n: number }>("select count(*)::int as n from e2e.fx where effect = $1 and phase = 'try'", [key]);
  const tried = rows[0]?.n ?? 0;
  await record(ctx, key, 'try');
  if (tried < k) throw new Error(`flaky: try ${tried + 1} of ${k + 1}`);
  return tried;
}

async function program(ctx: Context, p: Program, version: number): Promise<Outcome> {
  const keys = [...(p.keys ?? [])];
  const tx = [...(p.tx ?? [])];
  const run = ctx.run;
  for (const [i, op] of p.ops.entries()) {
    const tag = `${ctx.taskId}/r${run}/${i}`;
    switch (op.o) {
      case 'step':
        keys.push(await effect(ctx, `s${i}`, `${tag}/s`, Number(op.ms ?? 0)));
        break;
      case 'sleep':
        await ctx.sleep(Number(op.ms), { name: `z${i}` });
        break;
      case 'until': {
        const ms = Number(op.ms);
        const wake = await ctx.step(`w${i}`, () => new Date(Date.now() + ms).toISOString());
        await ctx.sleepUntil(wake, { name: `u${i}` });
        break;
      }
      case 'flaky':
        await ctx.step(`f${i}`, () => flaky(ctx, `${tag}/flaky`, Number(op.k)));
        break;
      case 'send':
        await ctx.send(ctx.taskId, String(op.topic), { i }, { name: `x${i}` });
        break;
      case 'recv':
        await ctx.receive(String(op.topic), { name: `r${i}`, timeoutMs: Number(op.ms) });
        break;
      case 'kids': {
        const fails = new Set((op.fail as number[] | undefined) ?? []);
        const children: Array<Child<Outcome>> = [];
        for (let j = 0; j < Number(op.n); j += 1) {
          const ops: Op[] = [{ o: 'step' }, ...(fails.has(j) ? [{ o: 'fail' }] : [])];
          children.push(await ctx.spawn(kid, { ops }, { name: `k${i}.${j}` }));
        }
        const timeout = op.ms === undefined || op.ms === null ? {} : { timeoutMs: Number(op.ms) };
        const outcomes: Array<{ state: string; result?: Outcome }> = [];
        if (op.mode === 'first') {
          const done = await ctx.waitFirst(children, { name: `w${i}`, ...timeout });
          if (done.outcome !== 'timeout') outcomes.push(done.child as { state: string; result?: Outcome });
        } else {
          const done = await ctx.waitAll(children, { name: `w${i}`, ...timeout });
          if (done.outcome !== 'timeout') outcomes.push(...(done.children as unknown as Array<{ state: string; result?: Outcome }>));
        }
        for (const child of outcomes) if (child.state === 'succeeded' && child.result !== undefined) keys.push(...child.result.keys);
        break;
      }
      case 'can':
        return ctx.continueAsNew({ ops: op.rest as Op[], keys, tx }, { handlerVersion: Number(op.v ?? version) });
      case 'fail':
        throw new NonRetryableError('the program fails here');
      default:
        throw new NonRetryableError(`unknown operation ${JSON.stringify(op.o)}`);
    }
  }
  return { keys, tx, run, v: version };
}

export const flow = app.task<Program, Outcome>('flow', { queue: Q }, (ctx, p) => program(ctx, p, 1));
export const kid = app.task<Program, Outcome>('kid', { queue: KIDS }, (ctx, p) => program(ctx, p, 1));

function answer(out: Record<string, unknown>): void {
  process.stdout.write(`${JSON.stringify(out)}\n`);
}

async function produce(): Promise<void> {
  console.log('soak producer ready');
  for await (const line of createInterface({ input: process.stdin })) {
    if (line.trim() === '') continue;
    const req = JSON.parse(line) as Record<string, unknown> & { n: number; op: string };
    try {
      if (req.op === 'enqueue') {
        const ref = await flow.enqueue(req.payload as Program, {
          queue: String(req.queue),
          idempotencyKey: String(req.key),
          ...(req.priority ? { priority: Number(req.priority) } : {}),
          ...(req.delay_ms ? { delayMs: Number(req.delay_ms) } : {}),
        });
        answer({ n: req.n, id: ref.taskId, created: ref.created });
      } else if (req.op === 'send') {
        const sent = await app.send({ queue: String(req.queue), idempotencyKey: String(req.key) }, String(req.topic), req.payload);
        answer({ n: req.n, delivery: sent.delivery });
      } else {
        answer({ n: req.n, error: 'Unknown', message: `unknown op ${req.op}` });
      }
    } catch (error) {
      answer({ n: req.n, error: (error as Error).name ?? 'Error', message: String((error as Error).message ?? error).slice(0, 500) });
    }
  }
}

async function work(values: { lease: string; concurrency: string; poll: string }): Promise<void> {
  await app.reconcileSchedules('soak-ts', {
    'soak-ts-every': { everyMs: SCHEDULE_EVERY_MS, task: flow, payload: { ops: [{ o: 'step' }] }, overlap: 'allow', missed: 'latest' },
  });
  const worker = app.worker({
    queues: [Q, KEYED, KIDS],
    leaseMs: Number(values.lease),
    concurrency: Number(values.concurrency),
    pollIntervalMs: Number(values.poll),
    shutdownGraceMs: 5000,
  });
  console.log(`soak worker ready pid=${process.pid}`);
  await worker.run();
}

const { values, positionals } = parseArgs({
  allowPositionals: true,
  options: {
    lease: { type: 'string', default: '10000' },
    concurrency: { type: 'string', default: '8' },
    poll: { type: 'string', default: '500' },
  },
});

if (positionals[0] === 'produce') await produce();
else await work(values);
await fxPool.end().catch(() => undefined);
await app.close();
process.exit(0);
