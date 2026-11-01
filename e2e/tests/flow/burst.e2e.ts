// A burst of new concurrency keys (contract: "Flow control (E09)"; review B7). A key's first claim
// makes its limit (flow_new_key). 7b062cc made each such claim write the queue's row, so claims
// making different keys of one queue conflicted on that row: at READ COMMITTED all but one skipped
// their heads and came back empty, and under REPEATABLE READ each creation's commit raised 40001 in
// the others. Astra measured 1,000 fresh keys with 32 claimers 15 times slower with tight retries,
// 8.9 times with the SDKs' back-off. Claims making keys now share the queue's row (FOR SHARE) and its
// flow lock, so a burst of fresh keys claims as a burst of keys whose limits exist does.
//
// The measure is structural, not a time: empty claims (no row, or the give-up row) returned while
// more than twice the claimers' number of tasks were left. A claim then always has a ready task no
// other claim holds, unless something serializes the claims. The tail, where claimers spin while the
// last tasks are taken, depends on scheduling and isn't counted.

import { randomUUID } from 'node:crypto';

import { expect, test } from '../../fixtures/index.ts';
import { sleep } from '../../support/wait.ts';
import { record } from '../claims/helpers.ts';
import { Engine, type PgError } from '../engine/helpers.ts';
import { i7Violations } from './helpers.ts';

const TASKS = 1000;
const CLAIMERS = 32;
/** Tasks left at or below which an empty claim is the tail's. */
const TAIL = 2 * CLAIMERS;

interface Mode {
  name: string;
  isolation: 'read committed' | 'repeatable read';
  /** The SDKs' back-off after an empty claim: 10 ms, doubling to 1 s, reset after a task. */
  backoff: boolean;
}

const MODES: Mode[] = [
  { name: 'rc_tight', isolation: 'read committed', backoff: false },
  { name: 'rc_backoff', isolation: 'read committed', backoff: true },
  { name: 'rr_tight', isolation: 'repeatable read', backoff: false },
];

interface Burst {
  queue: string;
  claimed: number;
  duplicates: number;
  calls: number;
  empty: number;
  emptyWithWork: number;
  giveUps: number;
  serializationFailures: number;
  inFlowNewKey: number;
  ms: number;
}

/** Enqueues TASKS tasks of `queue`, task i with concurrency key `${prefix}${i}`. */
async function enqueueKeys(e: Engine, queue: string, prefix: string): Promise<void> {
  const items = Array.from({ length: TASKS }, (_, i) => ({ queue, task: 'job', payload: i, options: { concurrency_key: `${prefix}${i}` } }));
  for (let i = 0; i < items.length; i += 1000) {
    await e.query('select * from ripresa_v1.enqueue_many($1)', [JSON.stringify(items.slice(i, i + 1000))]);
  }
}

/** The claimers claim one task at a time until they have taken all TASKS of `queue`. */
async function burst(claimers: Engine[], queue: string, mode: Mode): Promise<Burst> {
  for (const w of claimers) {
    await w.query(`set default_transaction_isolation = '${mode.isolation}'`);
  }
  const seen = new Set<string>();
  const m = { duplicates: 0, calls: 0, empty: 0, emptyWithWork: 0, giveUps: 0, serializationFailures: 0, inFlowNewKey: 0 };
  let failure: unknown;
  // Ends every back-off once the burst is over.
  const over = new AbortController();
  const start = performance.now();
  const deadline = start + 150_000;
  await Promise.all(
    claimers.map(async (w) => {
      const worker = randomUUID();
      let delay = 10;
      try {
        while (failure === undefined && seen.size < TASKS) {
          if (performance.now() > deadline) throw new Error(`${queue}: ${seen.size} of ${TASKS} claimed in 150 s`);
          m.calls++;
          let rows: { task_id: string | null }[];
          try {
            rows = await w.claim(queue, { worker, limit: 1, leaseMs: 3_600_000 });
          } catch (err) {
            const e = err as PgError & { where?: string };
            // Under REPEATABLE READ a claim whose snapshot predates another's commit raises 40001,
            // and the SDK claims again.
            if (e.code !== '40001' || mode.isolation === 'read committed') throw err;
            m.serializationFailures++;
            if (e.where?.includes('flow_new_key')) m.inFlowNewKey++;
            continue;
          }
          const ids = rows.flatMap((r) => (r.task_id === null ? [] : [r.task_id]));
          if (ids.length === 0) {
            m.empty++;
            if (rows.length > 0) m.giveUps++;
            if (TASKS - seen.size > TAIL) m.emptyWithWork++;
            if (mode.backoff) {
              await sleep(delay, over.signal);
              delay = Math.min(1000, delay * 2);
            }
            continue;
          }
          delay = 10;
          for (const id of ids) {
            if (seen.has(id)) m.duplicates++;
            seen.add(id);
          }
        }
      } catch (err) {
        failure ??= err;
      }
      over.abort();
    }),
  );
  if (failure !== undefined) throw failure;
  return { queue, claimed: seen.size, ...m, ms: Math.round(performance.now() - start) };
}

test.describe('a burst of new concurrency keys', () => {
  test(`${CLAIMERS} claimers take ${TASKS} tasks of fresh keys with no more empty claims than tasks of keys whose limits exist`, { timeout: 600_000 }, async ({ db }) => {
    const e = await Engine.open(db);
    const claimers = await Promise.all(Array.from({ length: CLAIMERS }, () => Engine.open(db)));
    const seen: Record<string, unknown> = {};
    const want: Record<string, unknown> = {};
    const bursts: Record<string, unknown> = {};
    /** Completes every running task of `queue`, in one statement. */
    const completeAll = (queue: string) =>
      e.query(
        `select ripresa_v1.complete(t.id, t.epoch, t.lease_token, 'null') from ripresa.tasks as t
         where t.queue = $1 and t.state = 'running'`,
        [queue],
      );
    for (const mode of MODES) {
      const existing = `existing_${mode.name}`;
      const fresh = `fresh_${mode.name}`;
      for (const queue of [existing, fresh]) await e.putQueue(queue, { max_running_per_key: 1 });
      // The existing keys' limits, made by one claim of a task of each, which then completes.
      await enqueueKeys(e, existing, 'k');
      expect(await e.claim(existing, { limit: 1000, leaseMs: 3_600_000 })).toHaveLength(TASKS);
      await completeAll(existing);
      await enqueueKeys(e, existing, 'k');
      await enqueueKeys(e, fresh, 'f');
      const before = await burst(claimers, existing, mode);
      const after = await burst(claimers, fresh, mode);
      for (const b of [before, after]) record({ test: 'a burst of new concurrency keys', mode: mode.name, claimers: CLAIMERS, ...b });
      bursts[mode.name] = { existing: before, fresh: after };
      const [keys] = await e.query<{ n: number }>('select count(*)::int as n from ripresa.flow_keys where queue = $1', [fresh]);
      for (const queue of [existing, fresh]) await completeAll(queue);
      seen[mode.name] = {
        claimed: [before.claimed, after.claimed],
        duplicates: [before.duplicates, after.duplicates],
        freshKeyLimits: keys?.n,
        // A claim of a fresh key may come back empty about as often as one of an existing key.
        emptyWithWorkWithinBound: after.emptyWithWork <= before.emptyWithWork + TASKS / 20,
        inFlowNewKey: after.inFlowNewKey,
      };
      want[mode.name] = {
        claimed: [TASKS, TASKS],
        duplicates: [0, 0],
        freshKeyLimits: TASKS,
        emptyWithWorkWithinBound: true,
        inFlowNewKey: 0,
      };
    }
    expect(seen, JSON.stringify(bursts)).toEqual(want);
    expect(await i7Violations(e.client)).toEqual({});
  });
});
