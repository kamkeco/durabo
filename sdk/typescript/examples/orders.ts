// A typed producer and worker. `npm run typecheck` checks this file: every line marked
// `@ts-expect-error` is a wrong call that tsc must reject (if it compiled, tsc would fail).

import pg from 'pg';

import { type Context, connect, isControlFlow, NonRetryableError, registerError, rethrowControlFlow } from '../src/index.ts';

interface Order {
  orderId: string;
  cents: number;
  placedAt: string;
}

interface Receipt {
  orderId: string;
  charged: number;
}

class CardDeclined extends Error {
  override name = 'CardDeclined';
}
registerError(CardDeclined); // a replayed step failure is rebuilt as a CardDeclined

const app = connect(process.env.DATABASE_URL ?? 'postgresql://localhost/app');

async function sendReceipt(order: Order, signal: AbortSignal): Promise<void> {
  await fetch('https://mail.example/receipts', { method: 'POST', body: JSON.stringify(order), signal });
}

export const charge = app.task<Order, Receipt>('charge', { queue: 'orders', version: 1, maxAttempts: 5 }, async (ctx, order) => {
  const charged = await ctx.step(
    'charge',
    async ({ signal, idempotencyKey }) => {
      const res = await fetch('https://payments.example/charge', {
        method: 'POST',
        headers: { 'Idempotency-Key': idempotencyKey },
        body: JSON.stringify(order),
        signal, // aborted on a lost lease, a cancellation, a stop or the step timeout
      });
      if (res.status === 402) throw new NonRetryableError('card declined');
      return order.cents;
    },
    { retry: { maxAttempts: 3, delayMs: 500 }, timeoutMs: 10_000 },
  );
  await ctx.sleep(60_000); // durable: the worker lets go of the task, any worker resumes it
  await ctx.step('email', ({ signal }) => sendReceipt(order, signal));
  // @ts-expect-error: the step's value is a number
  const wrong: string = await ctx.step('again', () => 1);
  void wrong;
  // @ts-expect-error: step options are checked (timeoutMs, not timeout)
  await ctx.step('x', () => 1, { timeout: 5 });
  return { orderId: order.orderId, charged };
});

// Types inferred from the handler's annotations.
export const refund = app.task('refund', { queue: 'orders' }, async (_ctx: Context, p: { orderId: string }) => p.orderId.length);

export const nap = app.task<{ ms: number }, string>('nap', async (ctx, p) => {
  try {
    await ctx.sleep(p.ms);
  } catch (err) {
    rethrowControlFlow(err); // a suspension, a cancellation or a lost lease: let it through
    throw err;
  }
  try {
    await ctx.step('maybe', () => {
      throw new CardDeclined('no');
    });
  } catch (err) {
    if (isControlFlow(err)) throw err;
    if (!(err instanceof CardDeclined)) throw err;
  }
  return 'woke';
});

export async function producer(): Promise<void> {
  const ref = await charge.enqueue({ orderId: 'o-1', cents: 1250, placedAt: new Date().toISOString() }, { idempotencyKey: 'o-1' });
  const receipt: Receipt = await ref.result(120_000);
  void receipt;

  // @ts-expect-error: the payload lacks cents
  await charge.enqueue({ orderId: 'o-2', placedAt: '2030-01-01T00:00:00Z' });
  // @ts-expect-error: cents must be a number
  await charge.enqueue({ orderId: 'o-3', cents: '12.50', placedAt: '2030-01-01T00:00:00Z' });
  // @ts-expect-error: refund takes { orderId: string }
  await refund.enqueue({ id: 42 });
  // @ts-expect-error: the result is a Receipt, not a string
  const text: string = await ref.result();
  void text;
  // @ts-expect-error: an unknown enqueue option
  await charge.enqueue({ orderId: 'o-4', cents: 1, placedAt: '2030-01-01T00:00:00Z' }, { priorty: 1 });
  // @ts-expect-error: runAt is a Date or ISO text, not a number
  await nap.enqueue({ ms: 5 }, { runAt: 1_700_000_000_000 });

  // Several task types at once, all or nothing.
  await app.enqueueMany([charge.item({ orderId: 'o-5', cents: 99, placedAt: '2030-01-01T00:00:00Z' }), refund.item({ orderId: 'o-1' })]);

  // Inside the caller's transaction: a rollback removes the task.
  const client = new pg.Client(app.url);
  await client.connect();
  await client.query('begin');
  await nap.enqueue({ ms: 1000 }, { client });
  await client.query('rollback');
  await client.end();
}

export async function worker(): Promise<void> {
  await app.migrate();
  await app.worker({ queues: ['orders', 'default'], concurrency: 16, leaseMs: 30_000 }).run();
  // @ts-expect-error: stuckHandler is 'exit' or 'warn'
  app.worker({ stuckHandler: 'ignore' });
}
