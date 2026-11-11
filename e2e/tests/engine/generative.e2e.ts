// Seeded generative tests of every public function's inputs (E03's exit gate). Values come from
// both sides of every bound in the value profile, through enqueue, put_queue, claim, every
// lease-owned call, cancel, resume, the worker registry, reads and tick, with the virtual clock
// jumping between them. Whatever the engine rejects, it rejects with 22023 and writes nothing;
// whatever it accepts, claims, every transition and tick process without an error or a
// quarantine, and a final drain finishes. Results and checkpoints are often the payload after an
// SDK's decode and encode (JavaScript, and Python's int and float rules).
//
// The seed is printed and in every failure; RIPRESA_E2E_SEED=<seed> replays a run, and
// RIPRESA_E2E_STEPS sets its length (default 2000).
//
// E17's history layout: buckets exist for the run's first days, as tick's bucket job would make
// them, so the transitions there move their task and history into a bucket (tick's within what
// its batch reserved, rule f), and those after the clock passes them go to the overflow table.
// The teardown's invariants read both places.

import { expect, test } from '../../fixtures/index.ts';
import {
  type Claimed,
  Engine,
  type PgError,
  Rng,
  javascriptRoundTrip,
  nested,
  pythonRoundTrip,
  seedFromEnv,
} from './helpers.ts';

/** Text to send, and whether the value profile accepts it. */
interface Gen {
  text: string;
  valid: boolean;
  /** Containers nested in a JSON value, for envelopes that add one. */
  depth?: number;
}

const GOOD_NUMBERS = [
  '0', '-0', '1', '-1', '42', '1.5', '-2.25', '0.1', '1e3', '1E2', '2.5e-3', '-7.25E+2', '9007199254740991',
  '-9007199254740991', '9007199254740990.9', '-9007199254740990.5', '4503599627370495.5', '1e-1000', '1e-400', '5e-324',
  '2.2250738585072014e-308', '123456789.123456789123456789', '0.30000000000000004', '1e15', '99999999999999.99', '1.0',
];
const BAD_NUMBERS = [
  '9007199254740992', '-9007199254740992', '9007199254740991.5', '9007199254740992.0', '1e16', '1e20',
  '123456789012345678901234567890.5', '1e400', '-1e300',
];
const STRINGS = ['', 'a', 'é', 'emoji 🎉', 'quote " and \\ backslash', 'tab\tnew\nline', '\u001f', '</script>', 'null', '\u2028', 'x'.repeat(300)];
const NAMES = ['q0', 'q1', 'q2'];
const TASKS = ['job', 'other', 'T.x:y-z_9'];
const VERSIONS = [1, 2, 2_147_483_647];

function genString(rng: Rng): string {
  return JSON.stringify(rng.pick(STRINGS) + (rng.chance(0.3) ? String(rng.int(0, 1e6)) : ''));
}

function genNumber(rng: Rng): string {
  switch (rng.int(0, 3)) {
    case 0:
      return String(rng.int(-9_007_199_254_740, 9_007_199_254_740) * (rng.chance(0.5) ? 1000 : 1));
    case 1:
      return `${rng.int(-999_999, 999_999)}.${rng.int(0, 999_999_999)}e${rng.int(-30, 5)}`;
    default:
      return rng.pick(GOOD_NUMBERS);
  }
}

/** A JSON value in the profile, nested at most `depthLeft` containers deep. */
function genJson(rng: Rng, depthLeft: number): { text: string; depth: number } {
  const r = rng.next();
  if (depthLeft <= 0 || r < 0.45) {
    const scalar = rng.pick([() => genNumber(rng), () => genString(rng), () => 'true', () => 'false', () => 'null']);
    return { text: scalar(), depth: 0 };
  }
  const items = Array.from({ length: rng.int(0, 4) }, () => genJson(rng, depthLeft - 1));
  const depth = 1 + Math.max(0, ...items.map((i) => i.depth));
  if (r < 0.7) return { text: `[${items.map((i) => i.text).join(', ')}]`, depth };
  const keys = items.map((_, k) => JSON.stringify(`${rng.pick(STRINGS)}${k}`));
  return { text: `{${items.map((i, k) => `${keys[k]}: ${i.text}`).join(', ')}}`, depth };
}

/** A JSON value: in the profile, or with one violation of it. */
function genValue(rng: Rng): Gen {
  const base = genJson(rng, 4);
  switch (rng.int(0, 11)) {
    case 0:
      return { text: `[${base.text}, ${rng.pick(BAD_NUMBERS)}]`, valid: false };
    case 1:
      return { text: `{"deep": ${nested(64)}}`, valid: false };
    case 2: {
      const depth = rng.int(1, 64);
      return { text: nested(depth), valid: true, depth };
    }
    default:
      return { text: base.text, valid: true, depth: base.depth };
  }
}

/** How many containers a JSON text nests. */
function jsonDepth(text: string): number {
  let depth = 0;
  let max = 0;
  for (let i = 0; i < text.length; i++) {
    const ch = text[i];
    if (ch === '"') {
      for (i++; text[i] !== '"'; i += text[i] === '\\' ? 2 : 1);
    } else if (ch === '[' || ch === '{') {
      max = Math.max(max, ++depth);
    } else if (ch === ']' || ch === '}') {
      depth--;
    }
  }
  return max;
}

/** An error object: in the profile, or not. */
function genError(rng: Rng): Gen {
  switch (rng.int(0, 9)) {
    case 0:
      return { text: '"boom"', valid: false };
    case 1:
      return { text: '{"message": "m"}', valid: false };
    case 2:
      return { text: '{"type": "E", "message": 5}', valid: false };
    case 3:
      return { text: `{"type": "E", "message": "m", "n": ${rng.pick(BAD_NUMBERS)}}`, valid: false };
    default:
      return { text: `{"type": ${genString(rng)}, "message": ${genString(rng)}, "data": ${genJson(rng, 3).text}}`, valid: true };
  }
}

const JITTERS = ['0', '1', '0.5', '0.1', '1e-1000', '1e-323', '5e-324', '0.999999999999999999999999', '1e-7'];

function genRetry(rng: Rng): Gen {
  switch (rng.int(0, 11)) {
    case 0:
      return { text: '{"kind": "none"}', valid: true };
    case 1:
      return { text: `{"kind": "fixed", "delay_ms": ${rng.pick(['0', '1', '1000', '604800000', '3.0e2'])}}`, valid: true };
    case 2:
      return { text: `{"kind": "fixed", "delay_ms": ${rng.pick(['-1', '604800001', '1.5', '"5"'])}}`, valid: false };
    case 3:
      return { text: `{"kind": "exponential", "base_ms": 1, "factor": ${rng.pick(['0.5', '10.000000000000001', '11'])}}`, valid: false };
    case 4:
      return { text: `{"kind": "exponential", "base_ms": 1, "jitter": ${rng.pick(['1.0000000001', '-0.1', '2'])}}`, valid: false };
    case 5:
      return { text: rng.pick(['{"kind": "sometimes"}', '"none"', '{"kind": "none", "x": 1}']), valid: false };
    default: {
      const parts = ['"kind": "exponential"', `"base_ms": ${rng.pick(['0', '1', '1000', '604800000'])}`];
      if (rng.chance(0.7)) parts.push(`"factor": ${rng.pick(['1', '2', '10', '1.0000000000000000000001', '9.99999999999999999999'])}`);
      if (rng.chance(0.7)) parts.push(`"max_ms": ${rng.pick(['0', '1', '300000', '604800000'])}`);
      if (rng.chance(0.8)) parts.push(`"jitter": ${rng.pick(JITTERS)}`);
      return { text: `{${parts.join(', ')}}`, valid: true };
    }
  }
}

// [valid values, invalid values] of each enqueue option, as JSON text.
const ENQUEUE_OPTIONS: Record<string, [string[], string[]]> = {
  run_at: [
    ['"1970-01-01T00:00:00Z"', '"2030-01-01T00:00:00Z"', '"2030-01-01T00:00:05.5+02:00"', '"2029-12-31 23:59:59.999999-00:30"', '"2100-06-01T12:00:00z"'],
    ['"infinity"', '"2030-01-01T00:00:00"', '"tomorrow"', '"10000-01-01T00:00:00Z"', '"1969-12-31T23:59:59Z"', '5', '"9999-12-31T00:00:00.000001Z"'],
  ],
  delay_ms: [['0', '1', '1000', '60000', '86400000', '3153600000000'], ['-1', '3153600000001', '1.5', '"10"', '1e300']],
  priority: [['0', '-32768', '32767', '5', 'null'], ['32768', '-32769', '0.5', '"1"']],
  max_attempts: [['1', '2', '5', '1000'], ['0', '1001', '2.5']],
  handler_version: [VERSIONS.map(String), ['0', '2147483648', '-1']],
  idempotency_key: [['"k1"', '"k2"', JSON.stringify('é'.repeat(256)), '"🎉"'], ['""', '5', JSON.stringify('é'.repeat(257))]],
  headers: [['{}', '{"traceparent": "00-abc-01"}', '{"a": "", "é": "ü"}'], ['{"a": 1}', '["a"]', '{"a": {"b": "c"}}']],
  deadlines: [
    ['{}', '{"start_ms": 1000}', '{"run_ms": 0, "total_ms": 3153600000000}', '{"progress_ms": 5000, "total_ms": 60000}', '{"run_ms": 2000}'],
    ['{"idle_ms": 1}', '{"run_ms": -1}', '5', '{"total_ms": 3153600000001}'],
  ],
};

function genOptions(rng: Rng, table: Record<string, [string[], string[]]>, retryKey: string | null): Gen {
  const keys = Object.keys(table).filter(() => rng.chance(0.3));
  if (retryKey && rng.chance(0.4)) keys.push(retryKey);
  if (keys.includes('run_at') && keys.includes('delay_ms') && rng.chance(0.7)) keys.splice(keys.indexOf('delay_ms'), 1);
  let valid = !(keys.includes('run_at') && keys.includes('delay_ms'));
  const invalidKey = rng.chance(0.15) && keys.length > 0 ? rng.pick(keys) : null;
  const parts = keys.map((key) => {
    if (key === retryKey) {
      const retry = genRetry(rng);
      valid &&= retry.valid;
      return `"${key}": ${retry.text}`;
    }
    const [good, bad] = table[key] as [string[], string[]];
    if (key === invalidKey) valid = false;
    return `"${key}": ${rng.pick(key === invalidKey ? bad : good)}`;
  });
  if (rng.chance(0.03)) {
    parts.push('"bogus": 1');
    valid = false;
  }
  return { text: `{${parts.join(', ')}}`, valid };
}

const QUEUE_OPTIONS: Record<string, [string[], string[]]> = {
  paused: [['false', 'false', 'true'], ['"yes"', '1']],
  retention_ms: [['0', '1000', '604800000', '3153600000000'], ['-1', '3153600000001', '1e300']],
  default_max_attempts: [['1', '3', '1000'], ['0', '1001']],
  default_max_losses: [['1', '10', '1000'], ['0', '1001', '2.5']],
  default_lease_ms: [['1000', '30000', '3600000'], ['999', '3600001']],
};

interface Live extends Claimed {
  /** The ending call made on this lease, to repeat as after a lost reply. */
  ended?: { call: () => Promise<unknown>; response: unknown };
}

test('seeded: whatever the engine accepts, claims, transitions and tick process', { timeout: 600_000 }, async ({ db }) => {
  const seed = seedFromEnv();
  const steps = Number(process.env.RIPRESA_E2E_STEPS ?? 2000);
  console.log(`generative engine run: RIPRESA_E2E_SEED=${seed} RIPRESA_E2E_STEPS=${steps}`);
  const rng = new Rng(seed);
  const e = await Engine.open(db);
  await e.query('select ripresa.history_ensure_buckets(ripresa.now())');
  let step = 0;
  let where = '';

  type Outcome = { ok: true; value: unknown } | { ok: false; code: string | undefined; message: string | undefined };
  const tally: Record<string, { accepted: number; rejected: number }> = {};
  const run = async (what: string, call: () => Promise<unknown>): Promise<Outcome> => {
    where = what;
    const name = what.replace(/[ (].*$/s, '');
    tally[name] ??= { accepted: 0, rejected: 0 };
    try {
      const value = await call();
      (tally[name] as { accepted: number }).accepted++;
      return { ok: true, value };
    } catch (err) {
      (tally[name] as { rejected: number }).rejected++;
      const { code, message } = err as PgError;
      return { ok: false, code, message };
    }
  };
  /** A valid call must succeed; an invalid one must raise 22023. */
  const check = (valid: boolean, outcome: Outcome) => {
    const got = outcome.ok ? 'accepted' : `${outcome.code}: ${outcome.message}`;
    if (valid) expect({ seed, step, where, got }).toEqual({ seed, step, where, got: 'accepted' });
    else expect({ seed, step, where, got: outcome.ok ? 'accepted' : outcome.code }).toEqual({ seed, step, where, got: '22023' });
  };
  const counts = () =>
    e.one<{ c: string }>(
      `select (select count(*) from ripresa_test.tasks) || '/' || (select count(*) from ripresa.queues)
              || '/' || (select count(*) from ripresa.idempotency_keys) as c`,
    );
  /** An invalid write changes nothing. */
  const unchanged = async (valid: boolean, write: () => Promise<Outcome>) => {
    const before = valid ? null : await counts();
    const outcome = await write();
    check(valid, outcome);
    if (!valid) expect({ seed, step, where, counts: await counts() }).toEqual({ seed, step, where, counts: before });
    return outcome;
  };

  const pairs = new Set<string>(['job/1']);
  const live: Live[] = [];
  const known: string[] = [];
  const quarantinedByUs = new Set<string>();
  const caps = () => [...pairs].map((p) => ({ task: p.split('/')[0], version: Number(p.split('/')[1]) }));

  const tick = async () => {
    const maxMs = rng.pick([1, 10, 100, 1000]);
    const outcome = await run(`tick(${maxMs})`, () => e.tick(maxMs));
    check(true, outcome);
    const { report } = (outcome as { value: { report: Record<string, Record<string, unknown>> } }).value;
    for (const job of ['promote', 'running', 'deadlines', 'retention']) {
      const { errors = 0, quarantined = 0 } = report[job] ?? {};
      expect({ seed, step, job, errors, quarantined }).toEqual({ seed, step, job, errors: 0, quarantined: 0 });
    }
  };

  const enqueueOne = async () => {
    const queue = rng.chance(0.95) ? rng.pick(NAMES) : rng.pick(['bad name', '-q', 'q'.repeat(129)]);
    const task = rng.chance(0.97) ? rng.pick(TASKS) : '';
    const payload = genValue(rng);
    const options = genOptions(rng, ENQUEUE_OPTIONS, 'retry');
    const valid = NAMES.includes(queue) && task !== '' && payload.valid && options.valid;
    const outcome = await unchanged(valid, () =>
      run(`enqueue(${queue}, ${task}, ${payload.text.slice(0, 200)}, ${options.text})`, () =>
        e.one<{ task_id: string }>('select * from ripresa_v1.enqueue($1, $2, $3, $4)', [queue, task, payload.text, options.text]),
      ),
    );
    if (outcome.ok) {
      known.push((outcome.value as { task_id: string }).task_id);
      const version = /"handler_version": (\d+)/.exec(options.text)?.[1] ?? '1';
      pairs.add(`${task}/${version}`);
    }
  };

  const enqueueMany = async () => {
    const items: string[] = [];
    let valid = true;
    for (let i = rng.int(0, 5); i > 0; i--) {
      const payload = genValue(rng);
      const withOptions = rng.chance(0.8);
      const options = genOptions(rng, ENQUEUE_OPTIONS, 'retry');
      const task = rng.pick(TASKS);
      const itemValid = payload.valid && (!withOptions || options.valid);
      valid &&= itemValid;
      const version = withOptions ? /"handler_version": (\d+)/.exec(options.text)?.[1] : undefined;
      if (itemValid) pairs.add(`${task}/${version ?? 1}`);
      items.push(`{"queue": "${rng.pick(NAMES)}", "task": "${task}", "payload": ${payload.text}${withOptions ? `, "options": ${options.text}` : ''}}`);
    }
    const text = `[${items.join(', ')}]`;
    const outcome = await unchanged(valid, () =>
      run(`enqueue_many(${text.slice(0, 300)})`, () => e.query('select * from ripresa_v1.enqueue_many($1)', [text])),
    );
    if (outcome.ok) for (const row of outcome.value as { task_id: string }[]) known.push(row.task_id);
  };

  const putQueue = async () => {
    const options = genOptions(rng, QUEUE_OPTIONS, 'default_retry');
    await unchanged(options.valid, () =>
      run(`put_queue(${options.text})`, () => e.query('select * from ripresa_v1.put_queue($1, $2)', [rng.pick(NAMES), options.text])),
    );
  };

  const claim = async () => {
    const limit = rng.chance(0.95) ? rng.int(1, 20) : rng.pick([0, 1001]);
    const leaseMs = rng.chance(0.95) ? rng.pick([1000, 1500, 10_000, 60_000, 3_600_000, null]) : rng.pick([999, 3_600_001]);
    const valid = limit >= 1 && limit <= 1000 && (leaseMs === null || (leaseMs >= 1000 && leaseMs <= 3_600_000));
    const queue = rng.pick(NAMES);
    const outcome = await run(`claim(${queue}, ${limit}, ${leaseMs})`, () =>
      e.query<Claimed>('select * from ripresa_v1.claim($1, $2, $3, $4, $5)', [
        '00000000-0000-4000-8000-00000000000a',
        queue,
        JSON.stringify(caps()),
        limit,
        leaseMs,
      ]),
    );
    check(valid, outcome);
    if (outcome.ok) live.push(...(outcome.value as Claimed[]));
  };

  /** The payload of a claimed task, as an SDK hands it back after decoding and encoding it. */
  const roundTripped = async (c: Claimed): Promise<string> => {
    const rows = rng.chance(0.5) ? [] : await e.query<{ text: string }>('select payload::text as text from ripresa_test.tasks where id = $1', [c.task_id]);
    // Python's rules need the exact text; once retention has deleted the task, JavaScript's do.
    return rows[0] ? pythonRoundTrip(rows[0].text) : javascriptRoundTrip(JSON.stringify(c.payload));
  };

  const transition = async () => {
    if (live.length === 0) return claim();
    const index = rng.int(0, live.length - 1);
    const c = live[index] as Live;
    if (c.ended && rng.chance(0.5)) {
      // A repeat after a lost reply gets the original response.
      const outcome = await run(`repeat on ${c.task_id}`, c.ended.call);
      check(true, outcome);
      // Retention may have deleted the task and its attempts since: then the lease is just lost.
      const gone = (await e.query('select 1 from ripresa_test.tasks where id = $1', [c.task_id])).length === 0;
      const repeated = (outcome as { value: unknown }).value;
      if (gone) {
        expect({ seed, step, where, lost: JSON.stringify(repeated).includes('lease_lost') }).toEqual({ seed, step, where, lost: true });
      } else {
        expect({ seed, step, where, repeated }).toEqual({ seed, step, where, repeated: c.ended.response });
      }
      return;
    }
    const lease = [c.task_id, c.epoch, c.lease_token];
    const ending = (call: () => Promise<unknown>, response: unknown) => {
      c.ended = { call, response };
    };
    const kind = rng.int(0, 9);
    if (kind === 0 || kind === 1) {
      const result: Gen = rng.chance(0.5) ? { text: await roundTripped(c), valid: true } : genValue(rng);
      const call = () => e.one<{ s: string }>('select ripresa_v1.complete($1, $2, $3, $4) as s', [...lease, result.text]);
      const outcome = await run(`complete(${c.task_id}, ${result.text.slice(0, 200)})`, call);
      check(result.valid, outcome);
      if (outcome.ok) ending(call, outcome.value);
    } else if (kind === 2) {
      const error = genError(rng);
      const retryable = rng.chance(0.8);
      const call = () => e.one('select * from ripresa_v1.fail($1, $2, $3, $4, $5)', [...lease, error.text, retryable]);
      const outcome = await run(`fail(${c.task_id}, ${error.text.slice(0, 200)}, ${retryable})`, call);
      check(error.valid, outcome);
      if (outcome.ok) ending(call, outcome.value);
    } else if (kind === 3) {
      const which = rng.pick(['release', 'acknowledge_cancel']);
      const call = () => e.one(`select ripresa_v1.${which}($1, $2, $3) as s`, lease);
      const outcome = await run(`${which}(${c.task_id})`, call);
      check(true, outcome);
      if (outcome.ok) ending(call, outcome.value);
    } else if (kind === 4) {
      const reason = genError(rng);
      const call = () => e.one('select ripresa_v1.quarantine($1, $2, $3, $4) as s', [...lease, reason.text]);
      const outcome = await run(`quarantine(${c.task_id}, ${reason.text.slice(0, 200)})`, call);
      check(reason.valid, outcome);
      if (outcome.ok && (outcome.value as { s: string }).s === 'quarantined') quarantinedByUs.add(c.task_id);
      if (outcome.ok) ending(call, outcome.value);
    } else if (kind === 5 || kind === 6) {
      let value: string;
      let valid: boolean;
      if (rng.chance(0.8)) {
        const inner: Gen = rng.chance(0.4) ? { text: await roundTripped(c), valid: true } : genValue(rng);
        value = `{"ok": ${inner.text}}`;
        // A value 64 containers deep fits as a payload, not inside an envelope.
        valid = inner.valid && jsonDepth(inner.text) < 64;
      } else {
        const error = genError(rng);
        value = `{"error": ${error.text}}`;
        valid = error.valid;
      }
      const seq = rng.chance(0.95) ? rng.int(0, 5) : rng.pick([-1, 2_147_483_647]);
      const name = rng.pick(['s', 'nap', 'é'.repeat(127)]);
      const outcome = await run(`put_checkpoint(${c.task_id}, ${seq}, ${value.slice(0, 200)})`, () =>
        e.one('select * from ripresa_v1.put_checkpoint($1, $2, $3, $4, $5, $6, $7)', [...lease, seq, 'step', name, value]),
      );
      check(valid && seq >= 0, outcome);
    } else if (kind === 7) {
      const byDelay = rng.chance(0.6);
      const wakeAt = byDelay ? null : rng.pick(['2030-01-01T00:00:00Z', e.now.toISOString(), '2031-06-01T00:00:00+05:00', 'infinity', '10000-01-01T00:00:00Z']);
      const delayMs = byDelay ? rng.pick([0, 1000, 60_000, 86_400_000, 3_153_600_000_000, -1, 3_153_600_000_001]) : null;
      const valid = (wakeAt === null || !['infinity', '10000-01-01T00:00:00Z'].includes(wakeAt)) && (delayMs === null || (delayMs >= 0 && delayMs <= 3_153_600_000_000));
      const seq = rng.int(0, 5);
      const call = () => e.one('select * from ripresa_v1.sleep($1, $2, $3, $4, $5, $6, $7)', [...lease, seq, 'nap', wakeAt, delayMs]);
      const outcome = await run(`sleep(${c.task_id}, ${seq}, ${wakeAt}, ${delayMs})`, call);
      check(valid, outcome);
      // 'elapsed' ends nothing: the attempt goes on and nothing is recorded (310_checkpoints.sql), so
      // once the lease is lost a repeat answers lease_lost (seed 4060268856, at HEAD 1608c593 too).
      const status = outcome.ok ? (outcome.value as { status: string }).status : null;
      if (outcome.ok && status !== 'conflict' && status !== 'elapsed') ending(call, outcome.value);
    } else {
      const batch = live.filter(() => rng.chance(0.5)).slice(0, 20);
      const leaseMs = rng.chance(0.95) ? rng.pick([1000, 10_000, 3_600_000]) : rng.pick([999, null]);
      const valid = leaseMs !== null && leaseMs >= 1000 && new Set(batch.map((b) => b.task_id)).size === batch.length;
      const outcome = await run(`renew(${batch.length} leases, ${leaseMs})`, () => e.renew(batch, leaseMs as number));
      check(valid, outcome);
    }
    if (c.ended && rng.chance(0.3)) live.splice(index, 1);
  };

  const producer = async () => {
    const id = known.length > 0 ? rng.pick(known) : '00000000-0000-4000-8000-000000000001';
    switch (rng.int(0, 5)) {
      case 0:
        return check(true, await run(`cancel(${id})`, () => e.cancel(id)));
      case 1: {
        const options = rng.pick(['{}', '{"on_behalf_of": "duy", "reason": "fixed"}', null, '{"force": true}', '{"reason": ""}']);
        const outcome = await run(`resume(${id}, ${options})`, () => e.query('select ripresa_v1.resume($1, $2)', [id, options]));
        check(options === null || !['{"force": true}', '{"reason": ""}'].includes(options), outcome);
        if (outcome.ok) quarantinedByUs.delete(id);
        return;
      }
      case 2:
        return check(true, await run(`task(${id})`, () => e.query('select * from ripresa_v1.task($1)', [id])));
      case 3: {
        const after = rng.pick([-1, 0, 3, 2_147_483_647, -2]);
        const limit = rng.pick([1, 10, 1000, 0, 1001]);
        const outcome = await run(`checkpoints(${id}, ${after}, ${limit})`, () =>
          e.query('select * from ripresa_v1.checkpoints($1, $2, $3)', [id, after, limit]),
        );
        return check(after >= -1 && limit >= 1 && limit <= 1000, outcome);
      }
      default: {
        const info = rng.pick([
          ['{}', true],
          [`{"queues": ${JSON.stringify(NAMES)}, "capabilities": ${JSON.stringify(caps().slice(0, 1000))}, "sdk": "ts/0.1", "host": "h", "pid": 9007199254740991}`, true],
          ['{"pid": -1}', false],
          ['{"queues": ["bad name"]}', false],
          ['{"sdk": ""}', false],
        ] as [string, boolean][]);
        const outcome = await run(`register_worker(${info[0].slice(0, 200)})`, () =>
          e.query('select ripresa_v1.register_worker($1, $2)', ['00000000-0000-4000-8000-00000000000a', info[0]]),
        );
        check(info[1], outcome);
        return check(true, await run('heartbeat_worker', () => e.query('select ripresa_v1.heartbeat_worker($1, $2)', ['00000000-0000-4000-8000-00000000000a', rng.chance(0.2)])));
      }
    }
  };

  const ACTIONS: [number, () => Promise<unknown>][] = [
    [18, enqueueOne],
    [8, enqueueMany],
    [4, putQueue],
    [14, claim],
    [30, transition],
    [8, producer],
    [8, () => e.advance(rng.pick([0, 1, 500, 1000, 10_000, 60_000, 3_600_000, 86_400_000, 8 * 86_400_000]))],
    [10, tick],
  ];
  const totalWeight = ACTIONS.reduce((sum, [w]) => sum + w, 0);
  for (step = 0; step < steps; step++) {
    let r = rng.int(1, totalWeight);
    for (const [weight, action] of ACTIONS) {
      r -= weight;
      if (r <= 0) {
        await action();
        break;
      }
    }
  }

  // Drain: unpause every queue, then let time pass until everything due by 2200 has finished, each
  // task completing with its payload after an SDK's decode and encode.
  step = steps;
  for (const name of NAMES) await e.putQueue(name, { paused: false });
  const drainRound = async () => {
    await tick();
    let claimedAny = false;
    for (const queue of NAMES) {
      const claimed = await e.claim(queue, { caps: caps(), limit: 1000, leaseMs: 3_600_000 });
      for (const c of claimed) {
        claimedAny = true;
        const result = await roundTripped(c);
        const outcome = await run(`drain complete(${c.task_id}, ${result.slice(0, 200)})`, () =>
          e.one<{ s: string }>('select ripresa_v1.complete($1, $2, $3, $4) as s', [c.task_id, c.epoch, c.lease_token, result]),
        );
        check(true, outcome);
        expect({ seed, step, where, status: (outcome as { value: unknown }).value }).toEqual({ seed, step, where, status: { s: 'ok' } });
      }
    }
    return claimedAny;
  };
  for (let round = 0; round < 20; round++) {
    await e.advance(rng.pick([86_400_000, 8 * 86_400_000]));
    await drainRound();
  }
  await e.setNow('2200-01-01T00:00:00Z');
  for (let round = 0; round < 20 && (await drainRound()); round++) await e.advance(8 * 86_400_000);
  await e.setNow('2200-01-01T00:00:00Z');
  for (let round = 0; round < 20 && (await drainRound()); round++);

  // A task that kept losing its lease in the random phase is quarantined by its recovery budget
  // (revised OI-14), as intended; those aren't stuck either.
  const left = await e.query<{ id: string; state: string; run_at: Date; error_type: string | null }>(
    `select id, state, run_at, error ->> 'type' as error_type from ripresa.tasks
     where state not in ('succeeded', 'failed', 'cancelled') and run_at <= '2200-01-01 00:00:00+00'`,
  );
  const stuck = left
    .filter((t) => !(t.state === 'quarantined' && (quarantinedByUs.has(t.id) || t.error_type === 'recovery_budget_exhausted')))
    .map(({ error_type: _, ...t }) => t);
  expect({ seed, stuck }).toEqual({ seed, stuck: [] });
  const health = await e.one(
    `select (select count(*) from ripresa.maintenance_errors) as maintenance_errors,
            (select count(*) from ripresa.tasks t where (t.state = 'running') <> exists (select 1 from ripresa.leases l where l.task_id = t.id)) as lease_mismatches,
            (select count(*) from ripresa.leases l where not exists (select 1 from ripresa.tasks t where t.id = l.task_id and t.state = 'running')) as stray_leases,
            (select count(*) from ripresa_test.tasks t
              -- A task retention has begun deleting (deleting, B4-R3) lost part of its history: E17's
              -- row-delete cursor deletes a long history over several ticks.
              where not t.deleting and t.epoch <> (select count(*) from ripresa_test.attempts a where a.task_id = t.id)) as attempt_mismatches`,
  );
  expect({ seed, health }).toEqual({
    seed,
    health: { maintenance_errors: '0', lease_mismatches: '0', stray_leases: '0', attempt_mismatches: '0' },
  });
  const states = await e.query<{ state: string; n: string }>('select state, count(*) as n from ripresa_test.tasks group by state order by state');
  console.log(`generative engine run ${seed}: calls ${JSON.stringify(tally)}; tasks ${JSON.stringify(states)}`);
  // Not vacuous: values were both accepted and rejected, and tasks were claimed and finished.
  for (const name of ['enqueue', 'claim', 'complete', 'fail', 'put_checkpoint', 'sleep', 'tick', 'drain']) {
    expect({ seed, name, accepted: (tally[name]?.accepted ?? 0) > 0 }).toEqual({ seed, name, accepted: true });
  }
  expect({ seed, rejected: (tally.enqueue?.rejected ?? 0) > 0 }).toEqual({ seed, rejected: true });
});
