// Flow decisions and snapshots (contract section 3, "Snapshots"; "Flow control (E09)"; invariant
// I7; review B1). A free decides whether to pay a debt or return a token, and a take whether a token
// is there to take, from the limit and its debts as committed. Under REPEATABLE READ or SERIALIZABLE
// a transaction reads its snapshot, which can predate a lowering committed since: a free that missed
// it returned a token instead of paying the new debt, and a take in the same transaction then
// granted that slot over the limit in force. ripresa.flow_fresh makes both lock the limit's row
// first (without waiting), so a change committed since the snapshot raises 40001, which the caller
// retries in a new transaction, and one under way leaves the task ready. The claim reads the queue's
// settings the same way (review A4): a limit set, changed or removed since its snapshot raises 40001.

import { expect, test } from '../../fixtures/index.ts';
import { type Claimed, Engine, type PgError } from '../engine/helpers.ts';
import { enqueueKeyed, keyUse, lease } from './helpers.ts';

/** The claimer's isolation levels for a change of the queue's settings, made at READ COMMITTED. */
const LEVELS = ['read committed', 'repeatable read', 'serializable'] as const;

const DAILY_RATE = { rate_limit: 1, rate_interval_ms: 86_400_000, rate_burst: 1 };

/**
 * A change of the queue's settings between a claimer's snapshot and its claim (review A4): the
 * settings `before`, `running` tasks claimed under them, then `after` committed in turn; then a claim
 * of up to `ready` tasks, which may start `claimed` under the settings in force. Every task has key k.
 */
const SETTINGS_CHANGES: {
  what: string;
  before: Record<string, unknown>;
  after: Record<string, unknown>[];
  running: number;
  ready: number;
  claimed: number;
}[] = [
  { what: 'a queue limit set', before: {}, after: [{ max_running: 1 }], running: 0, ready: 2, claimed: 1 },
  { what: 'a key limit set', before: {}, after: [{ max_running_per_key: 1 }], running: 0, ready: 2, claimed: 1 },
  { what: 'a rate set', before: {}, after: [DAILY_RATE], running: 0, ready: 2, claimed: 1 },
  { what: 'a rate lowered', before: { rate_limit: 1000 }, after: [DAILY_RATE], running: 0, ready: 2, claimed: 1 },
  { what: 'a queue limit removed', before: { max_running: 1 }, after: [{ max_running: null }], running: 1, ready: 1, claimed: 1 },
  { what: 'a key limit removed', before: { max_running_per_key: 1 }, after: [{ max_running_per_key: null }], running: 1, ready: 1, claimed: 1 },
  { what: 'a rate removed', before: DAILY_RATE, after: [{ rate_limit: null }], running: 1, ready: 1, claimed: 1 },
  // A limit set again is a new limit: the task running under the removed one holds none of its slots
  // (contract, "Settings and isolation levels"), so it starts one, not the two the old one allowed.
  {
    what: 'a queue limit removed and set again lower',
    before: { max_running: 3 },
    after: [{ max_running: null }, { max_running: 1 }],
    running: 1,
    ready: 2,
    claimed: 1,
  },
  {
    what: 'a key limit removed and set again lower',
    before: { max_running_per_key: 3 },
    after: [{ max_running_per_key: null }, { max_running_per_key: 1 }],
    running: 1,
    ready: 2,
    claimed: 1,
  },
];

/** How many of the queue's tasks are running. */
async function runningIn(e: Engine, queue: string): Promise<number> {
  return (await e.one<{ n: number }>("select count(*)::int as n from ripresa.tasks where queue = $1 and state = 'running'", [queue])).n;
}

/** A's isolation level, then the administrator's: the administrator lowers after A's snapshot. */
const PAIRS: [string, string][] = [
  ['read committed', 'read committed'],
  ['repeatable read', 'read committed'],
  ['serializable', 'read committed'],
  ['serializable', 'serializable'],
];
/** The pairs for a change of the per-key settings, which put_queue makes at READ COMMITTED only. */
const KEY_PAIRS = PAIRS.filter(([, levelB]) => levelB === 'read committed');

const KINDS = [
  { kind: 'queue', limit: 'max_running', keep: 'keep_slots', pairs: PAIRS },
  { kind: 'key', limit: 'max_running_per_key', keep: 'keep_slots_per_key', pairs: KEY_PAIRS },
] as const;

/** The SQLSTATE `run` raised, or 'ok'. */
async function attempt(run: () => Promise<unknown>): Promise<string> {
  return run().then(
    () => 'ok',
    (err: PgError) => err.code ?? String(err),
  );
}

/**
 * Runs `work` in a transaction at `level` begun before `between` commits a change, then commits;
 * when that raised (40001), runs it again in a new transaction, as an SDK retries. Returns the first
 * outcome and what the run that committed returned.
 */
async function staleThenRetried<T>(
  a: Engine,
  level: string,
  between: () => Promise<void>,
  work: () => Promise<T>,
): Promise<{ first: string; result: T }> {
  await a.query(`begin isolation level ${level}`);
  await a.query('select 1'); // A's snapshot
  await between();
  let result: T | undefined;
  const first = await attempt(async () => {
    result = await work();
  });
  await a.query('commit');
  if (first !== 'ok') {
    await a.setNow(a.now); // an aborted transaction took its clock setting with it
    await a.query(`begin isolation level ${level}`);
    result = await work();
    await a.query('commit');
  }
  return { first, result: result as T };
}

test.describe('flow decisions and snapshots', () => {
  for (const { kind, limit, pairs } of KINDS) {
    test(`${kind} limit: a free and a claim in one transaction whose snapshot predates a lowering grant nothing over it`, async ({ db }) => {
      const a = await Engine.open(db);
      const admin = await Engine.open(db);
      const seen: Record<string, unknown> = {};
      const want: Record<string, unknown> = {};
      let n = 0;
      for (const [levelA, levelB] of pairs) {
        const queue = `q${++n}`;
        await a.putQueue(queue, { [limit]: 3 });
        await enqueueKeyed(a, 3, 'k', queue);
        const held = await a.claim(queue, { limit: 2, leaseMs: 3_600_000 });
        expect(held.length).toBe(2);
        const lower = async () => {
          await admin.query(`begin isolation level ${levelB}`);
          await admin.putQueue(queue, { [limit]: 1 });
          await admin.query('commit');
        };
        const { first, result } = await staleThenRetried(a, levelA, lower, async () => ({
          completed: await a.complete(lease(held[0] as Claimed)),
          claimed: (await a.claim(queue, { limit: 1, leaseMs: 3_600_000 })).filter((r) => r.task_id !== null).length,
        }));
        const pair = `${levelA} against ${levelB}`;
        seen[pair] = { first, ...result, ...(await keyUse(a, kind === 'queue' ? null : 'k', queue)) };
        want[pair] = {
          first: levelA === 'read committed' ? 'ok' : '40001',
          completed: 'ok',
          claimed: 0,
          inUse: 1,
          held: 1,
          owed: 0,
          max: 1,
        };
      }
      expect(seen).toEqual(want);
    });

    test(`${kind} limit: one claim that fails an expired head keeping its slot takes no slot over a lowering its snapshot predates`, async ({
      db,
    }) => {
      const a = await Engine.open(db);
      const admin = await Engine.open(db);
      const seen: Record<string, unknown> = {};
      const want: Record<string, unknown> = {};
      let n = 0;
      for (const [levelA, levelB] of pairs) {
        await a.advance(60_000);
        const queue = `d${++n}`;
        await a.putQueue(queue, { [limit]: 3, [kind === 'queue' ? 'keep_slots' : 'keep_slots_per_key']: true });
        // The first in claim order, with a total deadline of 1 s, then two more.
        const first = await a.enqueue(queue, 'job', {}, { concurrency_key: 'k', priority: 100, deadlines: { total_ms: 1000 } });
        await enqueueKeyed(a, 2, 'k', queue);
        const held = await a.claim(queue, { limit: 2, leaseMs: 3_600_000 });
        expect(held.map((c) => c.task_id)).toContain(first);
        const sleeper = held.find((c) => c.task_id === first);
        // Ready again at once, keeping its slot.
        expect((await a.sleep(lease(sleeper as Claimed), 0, 'nap', { delayMs: 0 })).status).toBe('suspended');
        const lower = async () => {
          await admin.query(`begin isolation level ${levelB}`);
          await admin.putQueue(queue, { [limit]: 1 });
          await admin.query('commit');
          await a.advance(2000); // past the first task's deadline
        };
        const { first: outcome, result } = await staleThenRetried(a, levelA, lower, async () => ({
          claimed: (await a.claim(queue, { limit: 1, leaseMs: 3_600_000 })).filter((r) => r.task_id !== null).length,
        }));
        const pair = `${levelA} against ${levelB}`;
        const state = (await a.task(first)).state;
        seen[pair] = { first: outcome, ...result, state, ...(await keyUse(a, kind === 'queue' ? null : 'k', queue)) };
        want[pair] = {
          first: levelA === 'read committed' ? 'ok' : '40001',
          claimed: 0,
          state: 'failed',
          inUse: 1,
          held: 1,
          owed: 0,
          max: 1,
        };
      }
      expect(seen).toEqual(want);
    });

    for (const keep of [false, true]) {
      test(`${kind} limit, slots ${keep ? '' : 'not '}kept: a free whose snapshot predates a lowering, then a claim of its own, grant nothing over it`, async ({
        db,
      }) => {
        // The negative control: the free and the claim in separate transactions, as SDK workers make
        // them, never granted over the limit, before the fix or after.
        const a = await Engine.open(db);
        const admin = await Engine.open(db);
        let n = 0;
        for (const [levelA, levelB] of pairs) {
          for (const levelC of ['read committed', 'repeatable read']) {
            const queue = `s${++n}`;
            await a.putQueue(queue, { [limit]: 3, [kind === 'queue' ? 'keep_slots' : 'keep_slots_per_key']: keep });
            await enqueueKeyed(a, 3, 'k', queue);
            const held = await a.claim(queue, { limit: 2, leaseMs: 3_600_000 });
            const lower = async () => {
              await admin.query(`begin isolation level ${levelB}`);
              await admin.putQueue(queue, { [limit]: 1 });
              await admin.query('commit');
            };
            await staleThenRetried(a, levelA, lower, () => a.complete(lease(held[0] as Claimed)));
            await a.query(`begin isolation level ${levelC}`);
            const claimed = (await a.claim(queue, { limit: 1, leaseMs: 3_600_000 })).filter((r) => r.task_id !== null);
            await a.query('commit');
            const what = `${levelA} against ${levelB}, then a claim at ${levelC}`;
            expect(claimed, what).toEqual([]);
            expect(await keyUse(a, kind === 'queue' ? null : 'k', queue), what).toMatchObject({ inUse: 1, owed: 0, max: 1 });
          }
        }
      });
    }
  }

  test('a claim whose snapshot predates a lowering takes no token a free returned while the lowering ran', async ({ db }) => {
    // The token isn't the claim's own: a free that overlapped the lowering returned it beside the
    // new debt, and the claim's snapshot, taken before the lowering committed, has the token and
    // not the debt. So a take that only checked its own transaction's frees would still grant.
    const a = await Engine.open(db);
    const admin = await Engine.open(db);
    const worker = await Engine.open(db);
    const seen: Record<string, unknown> = {};
    const want: Record<string, unknown> = {};
    let n = 0;
    for (const [levelA, levelB] of PAIRS) {
      const queue = `o${++n}`;
      await a.putQueue(queue, { max_running: 2 });
      await enqueueKeyed(a, 3, null, queue);
      const held = await a.claim(queue, { limit: 2, leaseMs: 3_600_000 });
      await admin.query(`begin isolation level ${levelB}`);
      await admin.putQueue(queue, { max_running: 1 });
      // While the lowering runs, a worker's free returns its slot as a token: it can't see the debt.
      // At READ COMMITTED whatever the database's default (RIPRESA_E2E_ISOLATION): under
      // SERIALIZABLE, SSI may abort this free or the lowering instead, which proves nothing here.
      await worker.query('begin isolation level read committed');
      expect(await worker.complete(lease(held[0] as Claimed))).toBe('ok');
      await worker.query('commit');
      const { first, result } = await staleThenRetried(
        a,
        levelA,
        async () => void (await admin.query('commit')),
        async () => (await a.claim(queue, { limit: 1, leaseMs: 3_600_000 })).filter((r) => r.task_id !== null).length,
      );
      const pair = `${levelA} against ${levelB}`;
      seen[pair] = { first, claimed: result, ...(await keyUse(a, null, queue)) };
      want[pair] = { first: levelA === 'read committed' ? 'ok' : '40001', claimed: 0, inUse: 1, held: 1, owed: 0, max: 1 };
    }
    expect(seen).toEqual(want);
  });

  test("a put_queue whose snapshot predates a key's limit a claim made changes that limit too", async ({ db }) => {
    // put_queue changes every key limit it sees; one a claim made after put_queue's snapshot, and
    // before put_queue got the queue's flow lock, it couldn't see, and left at the old settings.
    // Under READ COMMITTED its statement after the lock sees the limit. Under REPEATABLE READ and
    // SERIALIZABLE nothing would, so put_queue refuses the change there (25000) and changes
    // nothing, and the change made again at READ COMMITTED, as SDKs make it, reaches the limit.
    const admin = await Engine.open(db);
    const worker = await Engine.open(db);
    const seen: Record<string, unknown> = {};
    const want: Record<string, unknown> = {};
    let n = 0;
    for (const level of ['read committed', 'repeatable read', 'serializable']) {
      const queue = `p${++n}`;
      await admin.putQueue(queue, { max_running_per_key: 3 });
      await enqueueKeyed(admin, 3, 'k', queue);
      await admin.query(`begin isolation level ${level}`);
      await admin.query('select 1'); // the administrator's snapshot
      // A worker's claim makes key k's limit, with the settings before the change.
      await worker.query('begin isolation level read committed');
      expect(await worker.claim(queue, { limit: 1, leaseMs: 3_600_000 })).toHaveLength(1);
      await worker.query('commit');
      const first = await attempt(() => admin.putQueue(queue, { max_running_per_key: 1 }));
      await admin.query(first === 'ok' ? 'commit' : 'rollback');
      const keyMaxAfterFirst = (await keyUse(admin, 'k', queue)).max;
      // Refused: the same change in a READ COMMITTED transaction of its own (Engine.putQueue).
      if (first !== 'ok') await admin.putQueue(queue, { max_running_per_key: 1 });
      const more = (await worker.claim(queue, { limit: 10, leaseMs: 3_600_000 })).filter((r) => r.task_id !== null).length;
      seen[level] = { first, keyMaxAfterFirst, more, ...(await keyUse(admin, 'k', queue)) };
      want[level] = {
        first: level === 'read committed' ? 'ok' : '25000',
        keyMaxAfterFirst: level === 'read committed' ? 1 : 3,
        more: 0,
        inUse: 1,
        held: 2,
        owed: 0,
        max: 1,
      };
    }
    expect(seen).toEqual(want);
  });

  for (const change of SETTINGS_CHANGES) {
    test(`a claim whose snapshot predates ${change.what} starts no task the settings in force refuse (review A4)`, async ({ db }) => {
      // The claim reads the queue's row once, from its snapshot, and asks the limits only when that
      // row names one: under REPEATABLE READ and SERIALIZABLE a limit set after the snapshot was never
      // asked (two tasks started under a limit of one), and one removed since still held a task. The
      // claim now share-locks the row at those levels, which every put_queue writes: a change
      // committed since the snapshot raises 40001, and the retry decides from the settings in force.
      const a = await Engine.open(db);
      const admin = await Engine.open(db);
      const seen: Record<string, unknown> = {};
      const want: Record<string, unknown> = {};
      let n = 0;
      for (const level of LEVELS) {
        const queue = `c${++n}`;
        await admin.putQueue(queue, change.before);
        await enqueueKeyed(admin, change.ready + change.running, 'k', queue);
        if (change.running > 0) {
          expect(await admin.claim(queue, { limit: change.running, leaseMs: 3_600_000 })).toHaveLength(change.running);
        }
        const apply = async () => {
          for (const options of change.after) await admin.putQueue(queue, options);
        };
        const { first, result } = await staleThenRetried(a, level, apply, async () =>
          (await a.claim(queue, { limit: change.ready, leaseMs: 3_600_000 })).filter((r) => r.task_id !== null).length,
        );
        seen[level] = { first, claimed: result, running: await runningIn(a, queue) };
        want[level] = { first: level === 'read committed' ? 'ok' : '40001', claimed: change.claimed, running: change.running + change.claimed };
      }
      expect(seen).toEqual(want);
    });
  }

  test("a claim at REPEATABLE READ or SERIALIZABLE doesn't wait for a put_queue under way: it returns the give-up row (review A4)", async ({ db }) => {
    // put_queue holds the queue's row from its lock until it commits; the claim's share lock skips
    // it, so the claim leaves the queue's tasks ready and tells the caller to claim again soon.
    const a = await Engine.open(db);
    const admin = await Engine.open(db);
    await a.query("set lock_timeout = '5s'"); // a wait shows as 55P03, never as a hung test
    const seen: Record<string, unknown> = {};
    const want: Record<string, unknown> = {};
    let n = 0;
    for (const level of LEVELS) {
      const queue = `w${++n}`;
      await admin.putQueue(queue, {});
      await enqueueKeyed(admin, 1, null, queue);
      await admin.query('begin isolation level read committed');
      await admin.putQueue(queue, { max_running: 1 });
      await a.query(`begin isolation level ${level}`);
      const rows = await a.claim(queue, { limit: 1, leaseMs: 3_600_000 });
      await a.query('commit');
      await admin.query('commit');
      seen[level] = rows.map((r) => ({ claimed: r.task_id !== null, more: (r as Claimed & { more: boolean }).more }));
      // Under READ COMMITTED the uncommitted change isn't in force yet, as for any call it overlaps.
      want[level] = [{ claimed: level === 'read committed', more: level !== 'read committed' }];
    }
    expect(seen).toEqual(want);
  });

  test("a key's limit a claim creates takes the per-key settings as committed, not as its snapshot has them", async ({ db }) => {
    const a = await Engine.open(db);
    const admin = await Engine.open(db);
    const seen: Record<string, unknown> = {};
    const want: Record<string, unknown> = {};
    let n = 0;
    for (const [levelA, levelB] of KEY_PAIRS) {
      const queue = `k${++n}`;
      // No limit for key k yet: its first claim makes it, from the queue's settings.
      await a.putQueue(queue, { max_running_per_key: 3 });
      await enqueueKeyed(a, 3, 'k', queue);
      const lower = async () => {
        await admin.query(`begin isolation level ${levelB}`);
        await admin.putQueue(queue, { max_running_per_key: 1 });
        await admin.query('commit');
      };
      const { first } = await staleThenRetried(a, levelA, lower, () => a.claim(queue, { limit: 1, leaseMs: 3_600_000 }));
      // Fresh claims after it: the key's limit is the one in force.
      const more = (await a.claim(queue, { limit: 10, leaseMs: 3_600_000 })).filter((r) => r.task_id !== null).length;
      const pair = `${levelA} against ${levelB}`;
      seen[pair] = { first, more, ...(await keyUse(a, 'k', queue)) };
      want[pair] = { first: levelA === 'read committed' ? 'ok' : '40001', more: 0, inUse: 1, held: 2, owed: 0, max: 1 };
    }
    expect(seen).toEqual(want);
  });
});
