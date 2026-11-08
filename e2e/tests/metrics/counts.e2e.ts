// Counts maintained incrementally (E18 round 1a, contract "Observability (E18)", design 2.1 and
// 2.9): every transition of a task writes one delta from the row trigger of 900_metrics_counts.sql.
// The fold and metrics() are round 1b's, so every gauge and event here is summed from
// ripresa.metric_deltas directly (helpers.ts) and compared with the tasks table, the attempts and
// what each call answered.
import { expect, test } from '../../fixtures/index.ts';
import { type Claimed, Engine, type Lease, Rng, seedFromEnv } from '../engine/helpers.ts';
import { byLabel, deltasSince, events, gaugeDiffs, GAUGE_DIFF_SQL, lastDeltaId, samples, scrape, settle, total } from './helpers.ts';
import { patched } from "../versioning/helpers.ts";

const CAPS = [
  { task: 'job', version: 1 },
  { task: 'job', version: 2 },
];
const RETRY0 = { max_attempts: 3, retry: { kind: 'fixed', delay_ms: 0 } };

async function continueAsNew(e: Engine, l: Lease, options: Record<string, unknown>): Promise<string> {
  const sql = 'select status from ripresa_v1.continue_as_new($1, $2, $3, $4, $5)';
  return (await e.one<{ status: string }>(sql, [l.task_id, l.epoch, l.lease_token, JSON.stringify({ next: true }), JSON.stringify(options)])).status;
}

test.describe("B1's cases, as deltas", () => {
  test('a zero-backoff failure is a retry with its cause, not a release', async ({ db }) => {
    const e = await Engine.open(db);
    await e.enqueue('q', 'job', {}, RETRY0);
    const l = await e.claimOne();
    await e.advance(250);
    const mark = await lastDeltaId(e.client);
    expect((await e.fail(l, { type: 'step_timeout', message: 'slow' })).status).toBe('retry_scheduled');
    expect(await deltasSince(e.client, mark)).toEqual([
      { kind: 'm', from_state: 'running', to_state: 'ready', op: 'failed', cause: 'step_timeout', ms: '250', version: 1 },
    ]);
  });

  test('a zero-delay sleep is suspended; a release is released', async ({ db }) => {
    const e = await Engine.open(db);
    await e.enqueue('q', 'job', {});
    let l = await e.claimOne();
    let mark = await lastDeltaId(e.client);
    expect((await e.sleep(l, 1, 'nap', { delayMs: 0 })).status).toBe('suspended');
    expect(await deltasSince(e.client, mark)).toMatchObject([{ from_state: 'running', to_state: 'ready', op: 'suspended', cause: '' }]);
    l = await e.claimOne();
    mark = await lastDeltaId(e.client);
    expect(await e.release(l)).toBe('ok');
    expect(await deltasSince(e.client, mark)).toMatchObject([{ from_state: 'running', to_state: 'ready', op: 'released', cause: '' }]);
  });

  test('a quarantine has its cause', async ({ db }) => {
    const e = await Engine.open(db);
    await e.enqueue('q', 'job', {});
    const l = await e.claimOne();
    const mark = await lastDeltaId(e.client);
    expect(await e.quarantine(l, { type: 'nondeterminism', message: 'diverged' })).toBe('quarantined');
    expect(await deltasSince(e.client, mark)).toMatchObject([
      { kind: 'm', from_state: 'running', to_state: 'quarantined', op: 'quarantined', cause: 'nondeterminism' },
    ]);
  });

  test('continue_as_new into another version makes two deltas and no creation; into the same version one', async ({ db }) => {
    const e = await Engine.open(db);
    await e.enqueue('q', 'job', {});
    let l = await e.claimOne('q', { caps: CAPS });
    let mark = await lastDeltaId(e.client);
    expect(await continueAsNew(e, l, { handler_version: 2 })).toBe('continued');
    expect(await deltasSince(e.client, mark)).toEqual([
      { kind: 'o', from_state: 'running', to_state: 'ready', op: 'succeeded', cause: '', ms: '0', version: 1 },
      { kind: 'i', from_state: 'running', to_state: 'ready', op: 'succeeded', cause: '', ms: null, version: 2 },
    ]);
    l = await e.claimOne('q', { caps: CAPS });
    mark = await lastDeltaId(e.client);
    expect(await continueAsNew(e, l, {})).toBe('continued');
    expect(await deltasSince(e.client, mark)).toMatchObject([{ kind: 'm', op: 'succeeded', version: 2 }]);
    expect(await events(e.client, "op_name = 'create'")).toEqual({ '': 1 });
    expect(await gaugeDiffs(e.client)).toEqual([]);
  });

  test("patched's corrupt-replay quarantine (E11) is one transition with corrupt_checkpoint, its attempt quarantined", async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    const l = await e.claimOne();
    expect((await patched(e, l, 1, 'p')).status).toBe('stored');
    await e.query(`update ripresa.checkpoints set value = '{"seq": "one"}' where task_id = $1 and seq = -1`, [id]);
    await e.advance(40);
    const mark = await lastDeltaId(e.client);
    expect((await patched(e, l, 1, 'p')).status).toBe('quarantined');
    expect(await deltasSince(e.client, mark)).toEqual([
      { kind: 'm', from_state: 'running', to_state: 'quarantined', op: 'quarantined', cause: 'corrupt_checkpoint', ms: '40', version: 1 },
    ]);
    expect(await e.attempts(id)).toMatchObject([{ outcome: 'quarantined' }]);
  });

  test('a lost lease is lost, with lease_expired', async ({ db }) => {
    const e = await Engine.open(db);
    await e.enqueue('q', 'job', {}, RETRY0);
    await e.claimOne();
    await e.advance(10_001);
    const mark = await lastDeltaId(e.client);
    await e.tick();
    expect(await deltasSince(e.client, mark)).toMatchObject([
      { from_state: 'running', to_state: 'ready', op: 'lost', cause: 'lease_expired', ms: '10001' },
    ]);
  });

  test('a writer that skips entered_by (a test-only update) is counted unknown', async ({ db, invariants }) => {
    invariants.optOut('ends a running task by a bare UPDATE, leaving its attempt and lease behind', ['I1', 'S', 'I7']);
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    await e.claimOne();
    const mark = await lastDeltaId(e.client);
    await e.query("update ripresa.tasks set state = 'ready', worker_id = null, lease_token = null where id = $1", [id]);
    expect(await deltasSince(e.client, mark)).toMatchObject([{ from_state: 'running', to_state: 'ready', op: 'unknown' }]);
  });
});

test.describe('what the trigger counts', () => {
  test('an insert, a state change and a live delete count; other updates, a finished delete and a rollback do not', async ({ db, invariants }) => {
    invariants.optOut('deletes a live task by hand, as only an owner can', ['S']);
    const e = await Engine.open(db);
    const a = await e.enqueue('q', 'job', { a: 1 });
    const b = await e.enqueue('q', 'job', { b: 1 });
    let mark = await lastDeltaId(e.client);
    // Not a transition: a flag, a progress time, the wait version.
    await e.query('update ripresa.tasks set wait_version = wait_version + 1, progress_at = now() where id = $1', [a]);
    await e.query('begin');
    await e.enqueue('q', 'job', { rolled: 'back' });
    await e.query('rollback');
    expect(await deltasSince(e.client, mark)).toEqual([]);
    // A finished task's delete (retention, purge) counts nothing.
    const l = await e.claimOne();
    expect(await e.complete(l)).toBe('ok');
    mark = await lastDeltaId(e.client);
    // E17's history layout: the finished task has moved; purge deletes it from its partition.
    expect(await e.query("select status from ripresa_v1.purge(array[$1]::uuid[], 'test')", [l.task_id])).toEqual([{ status: 'purged' }]);
    expect(await deltasSince(e.client, mark)).toEqual([]);
    // A live task's delete keeps the gauges exact.
    const live = l.task_id === a ? b : a;
    await e.query('delete from ripresa.tasks where id = $1', [live]);
    expect(await deltasSince(e.client, mark)).toMatchObject([{ kind: 'm', from_state: 'ready', to_state: '-', op: 'delete' }]);
    expect(await gaugeDiffs(e.client)).toEqual([]);
  });

  test('TRUNCATE ripresa.tasks truncates the deltas', async ({ db }) => {
    const e = await Engine.open(db);
    await e.enqueue('q', 'job', {});
    expect(await lastDeltaId(e.client)).toBeGreaterThan(0);
    await e.query('truncate ripresa.tasks cascade');
    expect((await e.one<{ n: string }>('select count(*) as n from ripresa.metric_deltas')).n).toBe('0');
    expect(await gaugeDiffs(e.client)).toEqual([]);
  });
});

/** A randomized workload of every transition, with ground truth kept from each call's response. */
test('a randomized workload of every transition: every gauge equals the table and every event its ground truth', { timeout: 280_000 }, async ({ db, invariants }) => {
  invariants.optOut(
    "I5's count of charged attempts counts a lease lost after a cancel request again once the task is resumed (the catalog's gap, reported; the engine charges it nothing)",
    ['I5'],
  );
  const seed = seedFromEnv();
  const rng = new Rng(seed);
  const steps = Number(process.env.RIPRESA_E2E_STEPS ?? 400);
  const e = await Engine.open(db);
  const producer = await Engine.open(db);
  await e.putQueue('q', {});
  await e.putQueue('f', { max_running_per_key: 1 });
  await e.query(`select * from ripresa_v1.put_schedule('every', '{"cron": "* * * * *", "queue": "q", "task": "job"}')`);
  const note = `seed ${seed}`;

  const running = new Map<string, Claimed>();
  const waiting = new Map<string, string>();
  const seqs = new Map<string, number>();
  const nextSeq = (id: string) => {
    const n = (seqs.get(id) ?? 0) + 1;
    seqs.set(id, n);
    return n;
  };
  const retries: Record<string, number> = {};
  const resumedFrom: Record<string, number> = {};
  const countedLost = new Set<string>();
  let resumes = 0;
  let claimWaitMs = 0;
  const bump = (r: Record<string, number>, k: string) => {
    r[k] = (r[k] ?? 0) + 1;
  };

  const claim = async (queue: string) => {
    const before = new Map(
      (await e.query<{ id: string; run_at: Date }>("select id, run_at from ripresa.tasks where queue = $1 and state = 'ready'", [queue])).map((r) => [r.id, r.run_at.getTime()]),
    );
    for (const c of await e.claim(queue, { caps: CAPS, limit: rng.int(1, 3), leaseMs: 5_000 })) {
      const readyAt = before.get(c.task_id);
      if (readyAt === undefined) throw new Error(`${note}: claimed ${c.task_id}, not ready before the claim`);
      claimWaitMs += e.now.getTime() - readyAt;
      running.set(c.task_id, c);
    }
  };

  const act = async (l: Claimed) => {
    const id = l.task_id;
    const op = rng.pick(['complete', 'fail', 'fail', 'fatal', 'release', 'sleep0', 'sleep', 'quarantine', 'continue', 'receive', 'spawn', 'abandon', 'ack']);
    running.delete(id);
    let status = '';
    switch (op) {
      case 'complete':
        status = await e.complete(l, { ok: true });
        break;
      case 'fail':
      case 'fatal': {
        const type = rng.pick(['step_timeout', 'Boom']);
        status = (await e.fail(l, { type, message: 'x' }, op === 'fail')).status;
        if (status === 'retry_scheduled') bump(retries, type === 'Boom' ? 'error' : type);
        break;
      }
      case 'release':
        status = await e.release(l);
        break;
      case 'sleep0':
      case 'sleep':
        status = (await e.sleep(l, nextSeq(id), 'nap', { delayMs: op === 'sleep0' ? 0 : 2_000 })).status;
        break;
      case 'quarantine':
        status = await e.quarantine(l, { type: rng.pick(['nondeterminism', 'Weird']), message: 'q' });
        break;
      case 'continue':
        status = await continueAsNew(e, l, { handler_version: rng.int(1, 2), delay_ms: rng.pick([0, 1_000]) });
        break;
      case 'receive': {
        const topic = `t-${id}`;
        const r = await e.one<{ status: string }>('select * from ripresa_v1.receive($1, $2, $3, $4, $5, $6, $7)', [
          id, l.epoch, l.lease_token, nextSeq(id), 'r', topic, rng.pick([null, 1_000]),
        ]);
        status = r.status;
        if (status === 'waiting') waiting.set(id, topic);
        else if (status === 'resolved') running.set(id, l);
        break;
      }
      case 'spawn': {
        const s = await e.one<{ status: string; child_id: string }>('select * from ripresa_v1.spawn($1, $2, $3, $4, $5, $6, $7, $8)', [
          id, l.epoch, l.lease_token, nextSeq(id), 'c', 'job', '{}', '{}',
        ]);
        if (s.status !== 'stored') {
          status = s.status;
          break;
        }
        const w = await e.one<{ status: string }>('select * from ripresa_v1.wait_tasks($1, $2, $3, $4, $5, $6::uuid[], $7, $8, $9)', [
          id, l.epoch, l.lease_token, nextSeq(id), 'w', [s.child_id], 'all', rng.pick([null, 3_000]), '{}',
        ]);
        status = w.status;
        if (status === 'resolved') running.set(id, l);
        break;
      }
      case 'abandon':
        // Left to expire: tick reaps it once fake_now passes its lease.
        status = 'abandoned';
        break;
      case 'ack':
        if ((await e.task(id)).cancel_requested) status = await e.acknowledgeCancel(l);
        else {
          status = 'skipped';
          running.set(id, l);
        }
        break;
    }
    if (status === 'lease_lost') running.delete(id);
  };

  const tick = async () => {
    // Leases tick reaps into a retry: the reaper's rule (contract section 2) applied to the running
    // tasks as they were before the tick, whatever later jobs of the same tick do to them.
    const before = await e.query<{ id: string; epoch: string; retry: boolean }>(
      "select id, epoch, not cancel_requested and failures + 1 < max_attempts as retry from ripresa.tasks where state = 'running'",
    );
    await e.tick();
    const lost = new Set(
      (await e.query<{ k: string }>("select task_id || '/' || epoch as k from ripresa_test.attempts where outcome = 'lost'")).map((r) => r.k),
    );
    for (const r of before) {
      const k = `${r.id}/${r.epoch}`;
      if (r.retry && lost.has(k) && !countedLost.has(k)) {
        countedLost.add(k);
        bump(retries, 'lease_expired');
      }
    }
    const still = new Set(
      (await e.query<{ id: string }>("select id from ripresa.tasks where state = 'running' and id = any ($1::uuid[])", [[...running.keys()]])).map((r) => r.id),
    );
    for (const id of running.keys()) if (!still.has(id)) running.delete(id);
    const stillWaiting = new Set(
      (await e.query<{ id: string }>("select id from ripresa.tasks where state = 'waiting' and id = any ($1::uuid[])", [[...waiting.keys()]])).map((r) => r.id),
    );
    for (const id of waiting.keys()) if (!stillWaiting.has(id)) waiting.delete(id);
  };

  for (let step = 0; step < steps; step++) {
    const r = rng.next();
    if (r < 0.18) {
      const queue = rng.pick(['q', 'f']);
      const opts: Record<string, unknown> = { max_attempts: 3, retry: { kind: 'fixed', delay_ms: rng.pick([0, 1_500]) } };
      if (rng.chance(0.3)) opts.delay_ms = 2_000;
      if (queue === 'f') opts.concurrency_key = `k${rng.int(0, 1)}`;
      // A start deadline: one that a claim clears, so it never ends a reaped retry before the check.
      if (rng.chance(0.1)) opts.deadlines = { start_ms: 2_000 };
      await producer.setNow(e.now);
      await producer.enqueue(queue, 'job', { step }, opts);
    } else if (r < 0.38) {
      await claim(rng.pick(['q', 'f']));
    } else if (r < 0.7) {
      const ls = [...running.values()];
      if (ls.length > 0) await act(rng.pick(ls));
    } else if (r < 0.75) {
      const t = await e.query<{ id: string }>('select id from ripresa_test.tasks order by random() limit 1');
      if (t[0]) await e.cancel(t[0].id);
    } else if (r < 0.8) {
      const ws = [...waiting.entries()];
      if (ws.length > 0) {
        const [id, topic] = rng.pick(ws);
        await producer.setNow(e.now);
        await producer.one('select * from ripresa_v1.send($1::jsonb, $2, $3::jsonb)', [JSON.stringify({ task_id: id }), topic, '{"m": 1}']);
      }
    } else if (r < 0.8 + 0.05 * 0.3) {
      // The CLI's rerun (950_admin.sql): a new task through enqueue_checked, entered by create.
      const t = await e.query<{ id: string }>("select id from ripresa_test.tasks where state in ('succeeded', 'failed', 'cancelled') order by random() limit 1");
      if (t[0]) expect((await e.one<{ status: string }>('select status from ripresa_v1.rerun($1)', [t[0].id])).status).toBe('rerun');
    } else if (r < 0.85) {
      const t = await e.query<{ id: string; state: string }>(
        "select id, state from ripresa_test.tasks where state in ('quarantined', 'failed', 'cancelled') order by random() limit 1",
      );
      if (t[0] && (await e.one<{ s: string }>('select ripresa_v1.resume($1) as s', [t[0].id])).s === 'resumed') {
        resumes++;
        bump(resumedFrom, t[0].state);
      }
    } else {
      await e.advance(rng.pick([0, 500, 1_000, 3_000, 6_000, 61_000]));
      await tick();
    }
    if (step % 25 === 24) {
      expect(await gaugeDiffs(e.client), `${note}, step ${step}`).toEqual([]);
    }
  }
  await tick();

  // Every gauge, and no delta of a writer that forgot its provenance.
  expect(await gaugeDiffs(e.client), note).toEqual([]);
  expect(await events(e.client, "op_name = 'unknown'"), note).toEqual({});
  // Attempts by outcome, durations included: every transition out of running, as attempts.outcome.
  const ended = await e.query<{ outcome: string; n: string; ms: string }>(
    `select outcome, count(*) as n, sum(ripresa.ms_between(started_at, ended_at)) as ms from ripresa_test.attempts
     where outcome <> 'running' group by 1 order by 1`,
  );
  const OUT = "from_state = 'running' and kind in ('m', 'o')";
  const byOutcome = Object.fromEntries(ended.map((a) => [a.outcome, Number(a.n)]));
  expect(await events(e.client, OUT, 'op_name'), note).toEqual(byOutcome);
  // The scrape, exact now (metrics(p_fresh)): attempts by outcome and their durations' histogram,
  // claims and their waits' (schedule-to-start), each +Inf bucket its _count.
  const now = await scrape(e.client, { fresh: true });
  expect(total(now, 'ripresa_metrics_exact'), note).toBe(1);
  expect(byLabel(now, 'ripresa_attempts_total'), note).toEqual(byOutcome);
  expect(total(now, 'ripresa_attempt_duration_seconds_count'), note).toBe(ended.reduce((s, a) => s + Number(a.n), 0));
  expect(Math.round(total(now, 'ripresa_attempt_duration_seconds_sum') * 1000), note).toBe(ended.reduce((s, a) => s + Number(a.ms), 0));
  expect(total(now, 'ripresa_schedule_to_start_seconds_count'), note).toBe(Number((await e.one<{ n: string }>('select count(*) as n from ripresa_test.attempts')).n));
  expect(Math.round(total(now, 'ripresa_schedule_to_start_seconds_sum') * 1000), note).toBe(claimWaitMs);
  for (const h of ['ripresa_attempt_duration_seconds', 'ripresa_schedule_to_start_seconds']) {
    const inf = now.filter((s) => s.name === `${h}_bucket` && s.le === Number.POSITIVE_INFINITY).reduce((a, s) => a + s.value, 0);
    expect(inf, `${note}, ${h}`).toBe(total(now, `${h}_count`));
  }
  // Enqueued: the tasks created, never a key move.
  expect(await events(e.client, "op_name = 'create'"), note).toEqual({ '': Number((await e.one<{ n: string }>('select count(*) as n from ripresa_test.tasks')).n) });
  // Retries by cause, as the calls answered and tick reaped.
  expect(await events(e.client, "op_name in ('failed', 'lost') and from_state = 'running' and to_state in ('scheduled', 'ready') and kind in ('m', 'o')", 'cause'), note).toEqual(retries);
  // Finished by state: what is final now, and what resume took out of it.
  const finals = await e.query<{ state: string; n: string }>(
    "select state, count(*) as n from ripresa_test.tasks where state in ('succeeded', 'failed', 'cancelled') group by 1",
  );
  const finished = Object.fromEntries(finals.map((f) => [f.state, Number(f.n) + (resumedFrom[f.state] ?? 0)]));
  for (const s of ['succeeded', 'failed', 'cancelled']) if (!(s in finished) && resumedFrom[s]) finished[s] = resumedFrom[s] as number;
  expect(await events(e.client, "to_state in ('succeeded', 'failed', 'cancelled') and kind in ('m', 'o')", 'to_state'), note).toEqual(finished);
  expect(await events(e.client, "op_name = 'resume'"), note).toEqual(resumes > 0 ? { '': resumes } : {});
  // Quarantines by cause: every one in this workload ends an attempt, whose error has the type.
  const q = await e.query<{ cause: string; n: string }>(
    "select ripresa.metric_cause(error ->> 'type') as cause, count(*) as n from ripresa_test.attempts where outcome = 'quarantined' group by 1",
  );
  expect(await events(e.client, "op_name = 'quarantined'", 'cause'), note).toEqual(Object.fromEntries(q.map((x) => [x.cause, Number(x.n)])));

  // Retention's and purge's deletes of finished tasks count nothing.
  const mark = await lastDeltaId(e.client);
  await e.query(
    "select * from ripresa_v1.purge(array(select id from ripresa_test.tasks where state in ('succeeded', 'failed', 'cancelled')), 'test')",
  );
  for (let i = 0; i < 5; i++) await tick();
  expect(await deltasSince(e.client, mark), note).toEqual(
    (await deltasSince(e.client, mark)).filter((d) => d.op !== 'delete' && d.to_state !== '-'),
  );
  expect(await gaugeDiffs(e.client), note).toEqual([]);
  // Right after the last round publishes, the default read is the exact-now read.
  await settle(e.client);
  expect(samples(await scrape(e.client)), note).toEqual(samples(await scrape(e.client, { fresh: true })));
});

test('8 writers and 300 one-statement comparisons: the gauges equal the table in every snapshot', { timeout: 240_000 }, async ({ db }) => {
  const writers = await Promise.all(Array.from({ length: 8 }, () => Engine.open(db)));
  const checker = await db.session();
  let done = false;
  const work = async (e: Engine, i: number) => {
    const queue = `w${i % 2}`;
    let n = 0;
    while (!done) {
      await e.enqueue(queue, 'job', { i, n: n++ }, RETRY0);
      const [l] = await e.claim(queue, { limit: 1 });
      if (!l) continue;
      const k = n % 3;
      if (k === 0) await e.complete(l);
      else if (k === 1) await e.fail(l);
      else await e.release(l);
    }
  };
  const running = writers.map((w, i) => work(w, i));
  const diffs: number[] = [];
  try {
    for (let i = 0; i < 300; i++) {
      diffs.push(Number((await checker.query<{ n: string }>(`select count(*) as n from (${GAUGE_DIFF_SQL}) as d`)).rows[0]?.n));
    }
  } finally {
    done = true;
    await Promise.all(running);
  }
  expect(diffs.filter((d) => d !== 0)).toEqual([]);
  expect(await gaugeDiffs(checker)).toEqual([]);
});

for (const level of ['read committed', 'repeatable read', 'serializable']) {
  test(`a producer at ${level} commits after another's enqueue to its queue: the delta conflicts with nothing`, async ({ db }) => {
    const a = await Engine.open(db);
    const b = await Engine.open(db);
    await a.enqueue('q', 'job', 'first');
    await a.query(`begin isolation level ${level}`);
    await a.query('select count(*) from ripresa.metric_deltas');
    await b.enqueue('q', 'job', 'between');
    const l = await b.claimOne();
    expect(await b.complete(l)).toBe('ok');
    await a.enqueue('q', 'job', 'mine');
    await a.query('commit');
    expect(await gaugeDiffs(a.client)).toEqual([]);
    expect(await events(a.client, "op_name = 'create'")).toEqual({ '': 3 });
  });
}

test('no new wait: with transitions left open in another session, worker-facing calls run under lock_timeout 1ms', async ({ db }) => {
  const open = await Engine.open(db);
  const w = await Engine.open(db);
  await w.enqueue('q', 'job', 'a', RETRY0);
  await w.enqueue('q', 'job', 'b', RETRY0);
  await open.query('begin');
  await open.enqueue('q', 'job', 'open');
  const held = await open.claimOne();
  await w.query("set lock_timeout = '1ms'");
  await w.enqueue('q', 'job', 'c');
  await w.one("select count(*) from ripresa_v1.enqueue_many($1)", [JSON.stringify([{ queue: 'q', task: 'job', payload: 1 }, { queue: 'q', task: 'job', payload: 2 }])]);
  const ls = await w.claim('q', { limit: 3 });
  expect(ls.length).toBeGreaterThanOrEqual(2);
  const [x, y, z] = ls as [Claimed, Claimed, Claimed | undefined];
  expect(await w.complete(x)).toBe('ok');
  expect((await w.fail(y)).status).toBe('retry_scheduled');
  if (z) expect(await w.release(z)).toBe('ok');
  await w.tick();
  expect(await open.complete(held)).toBe('ok');
  // The open transaction's deltas are invisible to the others until it commits, then counted.
  expect(await gaugeDiffs(w.client)).toEqual([]);
  await open.query('commit');
  expect(await gaugeDiffs(w.client)).toEqual([]);
});

// Types only.
