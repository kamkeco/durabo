// Snapshots (contract section 3, "Snapshots"): an engine call decides from rows as committed, at
// every isolation level. A transaction at REPEATABLE READ or SERIALIZABLE reads every row as of its
// snapshot, and locking one row doesn't refresh another: a renewal changes only the lease row, and
// can shorten the lease, so a call whose snapshot predates it, holding the unchanged task row, would
// see the expiry or the length the renewal replaced. A lease-owned call reads the lease under a
// share lock (lock_lease), as does a cancellation request (request_cancel): a lease row changed
// since the snapshot raises 40001, which SDKs and tick's caller retry. Review B3 (the fence) and
// tick review B6 (the length a request records).

import { expect, test } from '../../fixtures/index.ts';
import { continueAsNew, receive, send, sendDurable, spawn, waitTasks } from '../waits/helpers.ts';
import { Engine, LEASE_OWNED, type Lease, type PgError, lost, snapshot, sqlError } from './helpers.ts';

/** A's isolation level, then B's: B commits a renewal after A's snapshot. */
const PAIRS: [string, string][] = [
  ['read committed', 'read committed'],
  ['repeatable read', 'read committed'],
  ['serializable', 'read committed'],
  ['serializable', 'serializable'],
];

type Call = (e: Engine, l: Lease) => Promise<string>;

/** What a call returned, or the SQLSTATE it raised. */
function outcome(call: Promise<string>): Promise<string> {
  return call.then(
    (status) => status,
    (err: PgError) => err.code ?? String(err),
  );
}

/**
 * Every lease-owned function through lock_lease, after the setup it needs before A's snapshot, so
 * that each would write something with a live lease: a step or a transaction's checkpoint, a send to
 * another task, a receive of a message already there, a spawn, a wait for a child already finished.
 */
const CALLS: [string, (e: Engine, l: Lease) => Promise<Call>][] = [
  ...LEASE_OWNED.map(([name, call]): [string, () => Promise<Call>] => [name, async () => call]),
  [
    'transaction_checkpoint',
    async () => async (e, l) =>
      (
        await e.one<{ status: string }>(
          'select * from ripresa_v1.transaction_checkpoint($1, $2, $3, 0, $4, $5, pg_current_xact_id())',
          [l.task_id, l.epoch, l.lease_token, 'tx', JSON.stringify({ ok: 'stale' })],
        )
      ).status,
  ],
  [
    'send',
    async (e) => {
      const to = await e.enqueue('elsewhere', 'job', {});
      return async (e2, l) => (await sendDurable(e2, l, 0, 's', to, 'topic', 'stale')).status;
    },
  ],
  [
    'receive',
    async (e, l) => {
      expect((await send(e, l.task_id, 'topic', 'early')).status).toBe('queued');
      return async (e2, l2) => (await receive(e2, l2, 0, 'r', 'topic')).status;
    },
  ],
  ['spawn', async () => async (e, l) => (await spawn(e, l, 0, 'kid', 'job', {}, { queue: 'kids' })).status],
  [
    'wait_tasks',
    async (e, l) => {
      const kid = (await spawn(e, l, 0, 'kid', 'job', {}, { queue: 'kids' })).child_id as string;
      expect(await e.complete(await e.claimOne('kids'), 'done')).toBe('ok');
      return async (e2, l2) => (await waitTasks(e2, l2, 1, 'w', [kid])).status;
    },
  ],
  ['continue_as_new', async () => async (e, l) => (await continueAsNew(e, l, { next: true })).status],
];

test.describe('snapshots: the lease fence', () => {
  for (const [name, prepare] of CALLS) {
    test(`${name} whose snapshot predates a renewal that shortened its lease, expired since, changes nothing`, async ({ db }) => {
      const a = await Engine.open(db);
      const b = await Engine.open(db);
      const reader = await Engine.open(db);
      // Every pair runs, and the whole table is compared at the end.
      const seen: Record<string, { status: string; changed: boolean }> = {};
      const want: Record<string, { status: string; changed: boolean }> = {};
      let n = 0;
      for (const [levelA, levelB] of PAIRS) {
        // A clock both sessions agree on, set outside any transaction.
        await a.advance(60_000);
        await b.setNow(a.now);
        const queue = `q${++n}`;
        const id = await a.enqueue(queue, 'job', {}, { retry: { kind: 'fixed', delay_ms: 0 } });
        const lease = await a.claimOne(queue, { leaseMs: 3_600_000 });
        const call = await prepare(a, lease);

        await a.query(`begin isolation level ${levelA}`);
        await a.query('select 1'); // A's snapshot
        await b.query(`begin isolation level ${levelB}`);
        expect((await b.renew([lease], 1000))[0]?.status).toBe('ok');
        await b.query('commit');
        const renewed = await snapshot(reader, id);
        // Past the shortened lease, which nothing reaps: A's call is the only check.
        await a.advance(2000);
        const got = await outcome(call(a, lease));
        // A really commits: what it wrote, if anything, would stay.
        await a.query('commit');

        const pair = `${levelA} against ${levelB}`;
        seen[pair] = { status: got, changed: JSON.stringify(await snapshot(reader, id)) !== JSON.stringify(renewed) };
        want[pair] = { status: levelA === 'read committed' ? lost(name) : '40001', changed: false };
      }
      expect(seen).toEqual(want);
    });
  }
});

test.describe('snapshots: the lease length a cancellation request records', () => {
  const SHAPES = [
    ['shortened', 3_600_000, 1000],
    ['lengthened', 1000, 3_600_000],
  ] as const;

  /** A running task (with its lease of `leaseMs`) and how A asks to cancel it, in A's transaction. */
  type Setup = (a: Engine, queue: string, leaseMs: number) => Promise<{ lease: Lease; request: () => Promise<unknown> }>;
  const CALLERS: [string, Setup][] = [
    [
      "tick's cascade",
      async (a, queue, leaseMs) => {
        await a.enqueue(queue, 'job', {});
        const parent = await a.claimOne(queue, { leaseMs: 3_600_000 });
        expect((await spawn(a, parent, 0, 'kid', 'job', {}, { queue: `${queue}-kids` })).status).toBe('stored');
        const lease = await a.claimOne(`${queue}-kids`, { leaseMs });
        // The parent's end leaves the running child to the cascade, which asks it to cancel.
        expect(await a.complete(parent)).toBe('ok');
        return { lease, request: () => a.tick(60_000) };
      },
    ],
    [
      "an administrator's cancel",
      async (a, queue, leaseMs) => {
        await a.enqueue(queue, 'job', {});
        const lease = await a.claimOne(queue, { leaseMs });
        return { lease, request: async () => expect(await a.cancel(lease.task_id)).toBe('cancel_requested') };
      },
    ],
  ];

  for (const [caller, setup] of CALLERS) {
    for (const [shape, from, to] of SHAPES) {
      test(`${caller} records the length in force when a renewal ${shape} the lease after its snapshot`, async ({ db }) => {
        const a = await Engine.open(db);
        const b = await Engine.open(db);
        const seen: Record<string, unknown> = {};
        const want: Record<string, unknown> = {};
        let n = 0;
        for (const [levelA, levelB] of PAIRS) {
          await a.advance(3_600_000);
          await b.setNow(a.now);
          const { lease, request } = await setup(a, `c${++n}`, from);

          await a.query(`begin isolation level ${levelA}`);
          await a.query('select 1'); // A's snapshot
          await b.query(`begin isolation level ${levelB}`);
          expect((await b.renew([lease], to))[0]?.status).toBe('ok');
          await b.query('commit');
          // Both leases are still live.
          await a.advance(500);
          const failed = await sqlError(request());
          await a.query('commit');
          if (failed) {
            // A stale snapshot isn't recorded; the call is retried in a new transaction.
            await a.setNow(a.now);
            await request();
          }
          const row = await a.one(
            `select t.cancel_requested as requested, t.cancel_lease_ms as recorded, l.lease_ms as current
             from ripresa.tasks as t join ripresa.leases as l on l.task_id = t.id where t.id = $1`,
            [lease.task_id],
          );
          const pair = `${levelA} against ${levelB}`;
          seen[pair] = { first: failed?.code ?? 'ok', ...row };
          want[pair] = { first: levelA === 'read committed' ? 'ok' : '40001', requested: true, recorded: to, current: to };
        }
        expect(seen).toEqual(want);
      });
    }
  }

  test('tick never waits for a lease row: one it cannot lock defers the request', async ({ db }) => {
    const a = await Engine.open(db);
    const holder = await db.session();
    await a.enqueue('q', 'job', {});
    const parent = await a.claimOne('q', { leaseMs: 3_600_000 });
    const kid = (await spawn(a, parent, 0, 'kid', 'job', {}, { queue: 'kids' })).child_id as string;
    await a.claimOne('kids', { leaseMs: 60_000 });
    expect(await a.complete(parent)).toBe('ok');

    // No engine call holds a lease row without its task's row; this session stands in for one.
    await holder.query('begin');
    await holder.query('select 1 from ripresa.leases where task_id = $1 for update', [kid]);
    await a.tick(60_000);
    const deferred = await a.query('select reason, sqlstate from ripresa.tick_deferrals where task_id = $1', [kid]);
    expect(deferred).toEqual([{ reason: 'locked', sqlstate: '55P03' }]);
    expect((await a.task(kid)).cancel_requested).toBe(false);
    await holder.query('commit');

    await a.advance(1000);
    await a.tick(60_000);
    expect(await a.one('select cancel_requested, cancel_lease_ms from ripresa.tasks where id = $1', [kid])).toEqual({
      cancel_requested: true,
      cancel_lease_ms: 60_000,
    });
  });
});
