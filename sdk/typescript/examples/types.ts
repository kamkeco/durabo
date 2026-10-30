// Compile tests for the durable API's types. `npm run typecheck` checks this file (examples/
// tsconfig.json): every line marked `@ts-expect-error` is a wrong call that tsc must reject (if it
// compiled, tsc would fail on the unused directive), and every other line must compile.

import { type Child, connect, type Context, type ReceiveOptions, type TimedOut, type WaitOptions } from '../src/index.ts';

const app = connect(process.env.DATABASE_URL ?? 'postgresql://localhost/app');
const double = app.task<{ n: number }, number>('types_double', { queue: 'types' }, (_ctx, p) => p.n * 2);

// Review 7's S2: options typed as the exported WaitOptions and ReceiveOptions, as a helper that
// forwards them has them, reach waitAll, waitFirst and receive, and give the outcome with the timeout.
async function allOf(ctx: Context, children: ReadonlyArray<Child<number>>, options: WaitOptions): Promise<number> {
  const all = await ctx.waitAll(children, options);
  // @ts-expect-error: options typed WaitOptions may carry a timeout: rule it out first
  void all.children;
  if (all.outcome === 'timeout') return -1;
  return all.children.reduce((sum, c) => sum + (c.state === 'succeeded' ? c.result : 0), 0);
}

async function firstOf(ctx: Context, children: ReadonlyArray<Child<number>>, options?: WaitOptions): Promise<number> {
  const first = await ctx.waitFirst(children, options);
  // @ts-expect-error: options typed WaitOptions may carry a timeout: rule it out first
  void first.index;
  const timedOut: TimedOut | undefined = first.outcome === 'timeout' ? first : undefined;
  if (timedOut !== undefined || first.outcome === 'timeout') return -1;
  return first.child.state === 'succeeded' ? first.child.result : first.index;
}

async function next(ctx: Context, topic: string, options: ReceiveOptions): Promise<string> {
  const got = await ctx.receive<string>(topic, options);
  // @ts-expect-error: options typed ReceiveOptions may carry a timeout: rule it out first
  void got.value;
  return got.outcome === 'timeout' ? '' : got.value;
}

// Review 7's S3: a stored schedule's spec is putSchedule's shape, camelCase and typed.
export async function copySchedule(from: string, to: string): Promise<string | null> {
  const info = await app.schedule(from);
  if (info === null) return null;
  const zone: string | undefined = info.spec.timeZone;
  // @ts-expect-error: the spec is camelCase
  void info.spec.time_zone;
  return `${zone ?? 'UTC'} ${(await app.putSchedule(to, info.spec)).status}`;
}

export const fanIn = app.task<{ n: number }, number>('types_fan_in', { queue: 'types' }, async (ctx, p) => {
  const children = [await ctx.spawn(double, { n: p.n }), await ctx.spawn(double, { n: p.n + 1 })] as const;

  // Review 7's N1: a definition of this app has its version; only a task given by its name takes one.
  // @ts-expect-error: handlerVersion is for a task given by its name
  await ctx.spawn(double, { n: 1 }, { handlerVersion: 2 });
  await ctx.spawn<number>('elsewhere', { n: 1 }, { queue: 'other', handlerVersion: 2 });
  await ctx.spawn(double, { n: 1 }, { name: 'again', idempotencyKey: `${ctx.taskId}:again` });

  // Literal options keep their precise outcomes.
  const all = await ctx.waitAll(children);
  const [a, b] = all.children;
  const sum = (a.state === 'succeeded' ? a.result : 0) + (b.state === 'succeeded' ? b.result : 0);
  // @ts-expect-error: without timeoutMs there's no timeout outcome
  if (all.outcome === 'timeout') return 0;
  const timed = await ctx.waitAll(children, { timeoutMs: 1_000 });
  // @ts-expect-error: with timeoutMs the timeout must be ruled out first
  void timed.children;
  const message = await ctx.receive<string>('note');
  const note: string = message.value;

  // Forwarded options, typed as the exported types, compile and give the union.
  const wo: WaitOptions = p.n > 0 ? { timeoutMs: p.n } : { name: 'no_timeout' };
  const ro: ReceiveOptions = { name: 'next_note' };
  const total = sum + (await allOf(ctx, children, wo)) + (await firstOf(ctx, children)) + (await firstOf(ctx, children, wo));
  const text = note + (await next(ctx, 'note', ro));
  // @ts-expect-error: WaitOptions has no such option
  await ctx.waitAll(children, { timeout: 5 });
  // @ts-expect-error: ReceiveOptions takes timeoutMs as a number
  await ctx.receive('note', { timeoutMs: '5' });
  return total + text.length;
});
