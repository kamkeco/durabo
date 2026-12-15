// Seeded generative tests of the families generative.e2e.ts doesn't draw (E03 Done-when 3): put_queue's
// flow and rate settings and its per-task bounds; enqueue's concurrency keys, budgets and result
// notifications; the producer's send, approvals (decide), cancel, resume and rerun; every durable
// operation a lease holder makes (spawn, the durable send, receive, wait_tasks, patched, log_append,
// stream_append, budget_reserve, budget_settle, transaction_checkpoint, continue_as_new, besides the
// step, sleep and ending calls); schedules (put_schedule with cron, every_ms, anchors, time zones,
// every missed-run and overlap policy, reconcile_schedules, pause, resume, delete, preview); drains
// (drain_version, undrain_version, enqueue against a drained version); key budgets (put_budget); the
// export (export_page); E07's switches, watches and wake arming (configure_notifications,
// watch_result, watch_stream, ping_listener, queue_channels, wake_arm, wake_check, wake_release,
// wake_handover); an operator's purge and recount_metrics; and the reads of logs, streams, budgets
// and child waits. Values come from both
// sides of every bound in each function's value profile (core-contract.md section 4 and each
// function's row), with the virtual clock jumping days at a time so schedules fire, deadlines pass and
// retention runs.
//
// Whatever the engine rejects, it rejects with 22023. Whatever it accepts, it processes: the call
// succeeds or raises an error its contract promises for the state it meets (RP001 a full queue, RP003
// a per-task bound, RP004 a drained version, RP005 a wait that would deadlock a limit), claims, every
// transition and tick go on without an error or a quarantine the engine didn't promise (tick
// quarantines a schedule only for a drained version), and a final drain, with the limits removed,
// every wait answered and the clock at 2200, finishes every task. The invariant catalog runs at
// teardown, as for every test.
//
// The seed is printed and in every failure; DURABO_E2E_SEED=<seed> replays a run, and
// DURABO_E2E_STEPS sets its length (default 2000). The session runs at READ COMMITTED, as SDKs run
// their engine connections, whatever DURABO_E2E_ISOLATION makes the database's default.

import { expect, test } from '../../fixtures/index.ts';
import {
  ENQUEUE_OPTIONS,
  type Gen,
  type OptionTable,
  VERSIONS,
  genError as drawError,
  genJson,
  genOptions as drawOptions,
  genValue as drawValue,
  jsonDepth,
} from './generators.ts';
import { type Claimed, Engine, type PgError, Rng, javascriptRoundTrip, nested, pythonRoundTrip, seedFromEnv } from './helpers.ts';

/** A generator valid more often than the shared mix: an invalid draw is drawn again 60% of the time. */
function often<A extends unknown[]>(draw: (rng: Rng, ...args: A) => Gen): (rng: Rng, ...args: A) => Gen {
  return (rng, ...args) => {
    const first = draw(rng, ...args);
    return first.valid || !rng.chance(0.6) ? first : draw(rng, ...args);
  };
}
const genValue = often(drawValue);
const genError = often(drawError);
const genOptions = often(drawOptions);

const QUEUES = ['f0', 'f1', 'f2'];
const TASKS = ['job', 'agent', 'flow.v:2'];
const KEYS = ['"k1"', '"k2"', JSON.stringify('é'.repeat(127))];
const TOPICS = ['t1', 't2', 'é'.repeat(127)];
const APPROVALS = ['ok', 'deploy'];
const LOGS = ['main', 'tools', 'é'.repeat(127)];
const SCHEDULES = ['s0', 's1', 's2', 's3'];
const BUDGET_KEYS = ['team-a', 'é'.repeat(127)];
const UNITS = ['tokens', 'cost', 'model_calls', 'tool_calls'];
const OWNER = 'gen-owner';
const WORKER = '00000000-0000-4000-8000-00000000000a';
const MAX_MS = 3_153_600_000_000;
/** Step and wait names, topics, log names: 1 to 255 bytes of UTF-8. */
const GOOD_TEXT = ['n', 'step 1', 'é'.repeat(127)];
const BAD_TEXT = ['', 'é'.repeat(128)];

// Values at the size bounds, measured on jsonb's text as the engine measures them.
const MIB = 1_048_576;
/** A JSON string whose text, quotes included, is `bytes` bytes. */
const sized = (bytes: number) => JSON.stringify('x'.repeat(bytes - 2));
/** Headers of 16 KiB as jsonb text, `{"a": "…"}`, and one byte more. */
const HEADERS_AT_BOUND = [`{"a": ${sized(16_384 - 7)}}`, `{"a": ${sized(16_384 - 7 + 1)}}`] as const;

const BUDGETS_TASK = [
  '[]',
  '[{"scope": "task", "unit": "tokens", "limit": 1000}]',
  '[{"scope": "task", "unit": "model_calls", "limit": 0}, {"scope": "task", "unit": "cost", "limit": 9007199254740991}]',
];
const BUDGETS_BAD = [
  '{}',
  '[{"scope": "key", "unit": "tokens", "limit": 1}]',
  '[{"scope": "task", "unit": "tokens", "limit": -1}]',
  '[{"scope": "task", "unit": "tokens", "limit": 1}, {"scope": "task", "unit": "tokens", "limit": 2}]',
  '[{"scope": "task", "unit": "joules", "limit": 1}]',
  '[{"scope": "task", "unit": "tokens"}]',
];
const ENQUEUE: OptionTable = {
  ...ENQUEUE_OPTIONS,
  idempotency_key: [ENQUEUE_OPTIONS.idempotency_key?.[0] ?? [], [...(ENQUEUE_OPTIONS.idempotency_key?.[1] ?? []), '"durabo:schedule:s0@x"']],
  headers: [
    [...(ENQUEUE_OPTIONS.headers?.[0] ?? []), HEADERS_AT_BOUND[0]],
    [...(ENQUEUE_OPTIONS.headers?.[1] ?? []), '{"durabo-schedule": "s0"}', HEADERS_AT_BOUND[1]],
  ],
  concurrency_key: [KEYS, ['""', '5', JSON.stringify('x'.repeat(256))]],
  notify_result: [['true', 'false'], ['"yes"']],
  budgets: [[...BUDGETS_TASK, '[{"scope": "tree", "unit": "tokens", "limit": 5000}, {"scope": "task", "unit": "tool_calls", "limit": 3}]'], BUDGETS_BAD],
};
const { notify_result: _notify, budgets: _budgets, ...SPAWN_BASE } = ENQUEUE;
const SPAWN: OptionTable = {
  ...SPAWN_BASE,
  queue: [QUEUES.map((q) => JSON.stringify(q)), ['"bad name"', '5']],
  budgets: [BUDGETS_TASK, [...BUDGETS_BAD, '[{"scope": "tree", "unit": "tokens", "limit": 1}]']],
};
const QUEUE: OptionTable = {
  paused: [['false', 'false', 'true'], ['"yes"']],
  retention_ms: [['0', '1000', '604800000'], ['-1', '3153600000001']],
  default_max_attempts: [['1', '3', '1000'], ['0']],
  default_lease_ms: [['1000', '30000'], ['999']],
  max_running: [['1', '2', '100000', 'null'], ['0', '100001', '1.5']],
  max_running_per_key: [['1', '3', '1000', 'null'], ['0', '1001']],
  keep_slots: [['true', 'false'], ['"yes"', '1']],
  keep_slots_per_key: [['true', 'false'], ['"no"']],
  max_outstanding: [['3', '1000', '1000000000', 'null', 'null'], ['0', '1000000001']],
  rate_limit: [['1', '10', '1000000', 'null'], ['0', '1000001']],
  rate_interval_ms: [['1', '1000', '86400000', 'null'], ['0', '86400001']],
  rate_burst: [['1', '5', '1000000', 'null'], ['0', '1000001']],
  rate_limit_per_key: [['1', '10', '1000000', 'null'], ['0', '1000001']],
  rate_interval_ms_per_key: [['1', '1000', '86400000', 'null'], ['0', '86400001']],
  rate_burst_per_key: [['1', '5', '1000000', 'null'], ['0', '1000001']],
  max_task_messages: [['1', '2', '10000', '1000000'], ['0', '1000001', 'null']],
  max_task_children: [['1', '2', '10000', '1000000'], ['0', '1000001', 'null']],
  max_log_entries: [['1', '3', '100000', '10000000'], ['0', '10000001', 'null']],
};
const SCHEDULE_TASK: OptionTable = {
  priority: ENQUEUE_OPTIONS.priority ?? [[], []],
  max_attempts: ENQUEUE_OPTIONS.max_attempts ?? [[], []],
  handler_version: ENQUEUE_OPTIONS.handler_version ?? [[], []],
  // Room is left for the two headers the engine adds: {"a", "durabo-fire-at", "durabo-schedule"}
  // with a 128-byte name and the longest fire time is 207 bytes and the value's string.
  headers: [
    [...(ENQUEUE_OPTIONS.headers?.[0] ?? []), `{"a": ${sized(16_384 - 207)}}`],
    ['{"a": 1}', '{"durabo-fire-at": "x"}', `{"a": ${sized(16_384 - 207 + 1)}}`],
  ],
  deadlines: ENQUEUE_OPTIONS.deadlines ?? [[], []],
};
const CRONS: [string[], string[]] = [
  [
    '0 3 * * *', '*/15 2 * * *', '30 2 * * *', '0 0 1,15 * mon', '@hourly', '@daily', '@weekly', '@monthly', '@yearly',
    '@annually', '@midnight', '*/5 * * * * *', '0 0 29 2 *', '59 23 31 12 *', '0 9-17/2 * * MON-FRI', '0\t12\t*\t*\t*',
    '0 0 1-31/2 * mon', '*/30 * * * *', '0 0 * JAN,jul *', '*/60 * * * *', '0 0 * * 7',
  ],
  [
    '5/15 * * * *', '0 0 30 2 *', '* * *', '0 0 */2 * mon', '60 * * * *', '@reboot', '0 0 L * *', '0 0 ? * *', '',
    '0 0 * * 8', '0 24 * * *', '0 0 5-1 * *', '* * * * * * *', '0 0 * 13 *', '*/0 * * * *', '*/61 * * * *',
  ],
];
const ZONES: [string[], string[]] = [
  ['UTC', 'America/New_York', 'Europe/Berlin', 'Asia/Kathmandu', 'Australia/Lord_Howe', 'Pacific/Chatham', 'america/new_york', 'Pacific/Apia', 'Asia/Tehran', 'America/Santiago'],
  ['EST', 'CET', 'MET', '+05:00', 'UTC+3', 'localtime', 'posixrules', 'Factory', 'Mars/Olympus', ''],
];
const EVERY: [string[], string[]] = [['1000', '60000', '3600000', '86400000', '604800000', '3153600000000'], ['999', '0', '3153600000001', '1500.5']];
const ANCHORS: [string[], string[]] = [
  ['"2030-01-01T00:00:00Z"', '"1970-01-01T00:00:00Z"', '"2029-06-30T12:34:56.789+05:45"', '"9999-12-31T00:00:00Z"'],
  ['"2030-01-01T00:00:00"', '"infinity"', '5'],
];
const GRACE: [string[], string[]] = [['1000', '60000', '86400000', '3153600000000'], ['999', '0']];

type Outcome = { ok: true; value: unknown } | { ok: false; code: string | undefined; message: string | undefined };

// e.one returns one row and e.query an array. Inspect only status columns, never user values.
function reportsQuarantine(value: unknown): boolean {
  const rows = Array.isArray(value) ? value : [value];
  return rows.some((row) => row?.status === 'quarantined' || row?.s === 'quarantined');
}

/** An error the contract promises for a valid call, with the message it gives when the code is shared. */
interface Promised {
  code: string;
  message?: RegExp;
}

interface Live extends Claimed {
  /** The call that ended this lease, to repeat as after a lost reply. */
  ended?: { call: () => Promise<unknown>; response: unknown };
}

interface QueueModel {
  /** Whether rate_limit, and rate_limit_per_key, are set. */
  rate: Record<'' | '_per_key', boolean>;
  maxOutstanding: boolean;
}

test('seeded: every family whose accepted inputs feed a claim, a transition or tick is processed', { timeout: 1_800_000 }, async ({ db }) => {
  const seed = seedFromEnv();
  const steps = Number(process.env.DURABO_E2E_STEPS ?? 2000);
  console.log(`generative families run: DURABO_E2E_SEED=${seed} DURABO_E2E_STEPS=${steps}`);
  const rng = new Rng(seed);
  const e = await Engine.open(db);
  await e.query('set session characteristics as transaction isolation level read committed');
  await e.query('select durabo.history_ensure_buckets(durabo.now())');
  let step = 0;
  let where = '';

  const tally: Record<string, { accepted: number; rejected: number; codes: Record<string, number> }> = {};
  const run = async (what: string, call: () => Promise<unknown>): Promise<Outcome> => {
    where = what;
    const name = what.replace(/[ (].*$/s, '');
    const t = (tally[name] ??= { accepted: 0, rejected: 0, codes: {} });
    try {
      const value = await call();
      t.accepted++;
      return { ok: true, value };
    } catch (err) {
      t.rejected++;
      const { code, message } = err as PgError;
      t.codes[code ?? '?'] = (t.codes[code ?? '?'] ?? 0) + 1;
      return { ok: false, code, message };
    }
  };
  /** A valid call succeeds or raises a promised error; an invalid one raises 22023. */
  const check = (valid: boolean, outcome: Outcome, promised: Promised[] = [], intentionalQuarantine = false) => {
    if (!valid) {
      expect({ seed, step, where, got: outcome.ok ? 'accepted' : outcome.code }).toEqual({ seed, step, where, got: '22023' });
      return;
    }
    if (outcome.ok) {
      if (!intentionalQuarantine && reportsQuarantine(outcome.value)) {
        throw new Error(`seed ${seed} step ${step}: ${where} unexpectedly returned quarantined`);
      }
      return;
    }
    const kept = promised.some((p) => p.code === outcome.code && (!p.message || p.message.test(outcome.message ?? '')));
    if (!kept) expect({ seed, step, where, got: `${outcome.code}: ${outcome.message}` }).toEqual({ seed, step, where, got: 'accepted' });
  };
  const counts = () =>
    e.one<{ c: string }>(
      `select (select count(*) from durabo_test.tasks) || '/' || (select count(*) from durabo.queues)
              || '/' || (select count(*) from durabo.schedules) || '/' || (select count(*) from durabo.budgets) as c`,
    );
  /** An invalid write changes nothing. */
  const unchanged = async (valid: boolean, write: () => Promise<Outcome>, promised: Promised[] = []) => {
    const before = valid ? null : await counts();
    const outcome = await write();
    check(valid, outcome, promised);
    if (!valid) expect({ seed, step, where, counts: await counts() }).toEqual({ seed, step, where, counts: before });
    return outcome;
  };
  const value = <T>(outcome: Outcome) => (outcome as { value: T }).value;

  // The model: what the engine was told, so a call's promised errors and validity can be known.
  const queues: Record<string, QueueModel> = {};
  const queueModel = (q: string) => (queues[q] ??= { rate: { '': false, _per_key: false }, maxOutstanding: false });
  const drained = new Set<string>();
  const budgets = new Set<string>();
  const live: Live[] = [];
  const known: string[] = [];
  const children = new Map<string, string[]>();
  const quarantinedByUs = new Set<string>();
  // Check before any operator resume can erase the cause, including in the random phase.
  const checkQuarantines = async (id: string | null = null) => {
    const rows = await e.query<{ id: string; error_type: string | null }>(
      `select id, error ->> 'type' as error_type from durabo.tasks
       where state = 'quarantined' and ($1::uuid is null or id = $1)`, [id],
    );
    const unexpected = rows.filter((t) => !quarantinedByUs.has(t.id) && t.error_type !== 'recovery_budget_exhausted');
    expect({ seed, step, unexpected }).toEqual({ seed, step, unexpected: [] });
    return rows;
  };
  const pickId = () => (known.length > 0 && rng.chance(0.95) ? rng.pick(known) : '00000000-0000-4000-8000-000000000001');
  const versionOf = (options: string) => /"handler_version": (\d+)/.exec(options)?.[1] ?? '1';
  const parse = (text: string): Record<string, unknown> | null => {
    try {
      const v: unknown = JSON.parse(text);
      return v !== null && typeof v === 'object' && !Array.isArray(v) ? (v as Record<string, unknown>) : null;
    } catch {
      return null;
    }
  };
  const enqueuePromises = (queue: string, task: string, options: string): Promised[] => {
    const p: Promised[] = [];
    if (queueModel(queue).maxOutstanding) p.push({ code: 'RP001' });
    if (drained.has(`${queue}/${task}/${versionOf(options)}`)) p.push({ code: 'RP004' });
    return p;
  };

  /** Every (task, version) the tasks not finished have, as capabilities. */
  const caps = async () =>
    (
      await e.query<{ c: string }>(
        `select coalesce(jsonb_agg(jsonb_build_object('task', task, 'version', handler_version)), '[]')::text as c
         from (select distinct task, handler_version from durabo.tasks limit 1000) as d`,
      )
    )[0]?.c ?? '[]';

  const tick = async () => {
    const maxMs = rng.pick([1, 10, 100, 1000]);
    const outcome = await run(`tick(${maxMs})`, () => e.tick(maxMs));
    check(true, outcome);
    const { report } = value<{ report: Record<string, Record<string, unknown>> }>(outcome);
    for (const [job, r] of Object.entries(report)) {
      if (typeof r !== 'object' || r === null) continue;
      const { errors = 0, quarantined = 0 } = r as { errors?: number; quarantined?: number };
      const allowed = job === 'schedules' ? quarantined : 0;
      expect({ seed, step, job, errors, quarantined }).toEqual({ seed, step, job, errors: 0, quarantined: allowed });
    }
    if (Number((report.schedules as { quarantined?: number } | undefined)?.quarantined ?? 0) > 0) await schedulesHealthy();
  };
  /** tick quarantines a schedule only when its occurrence meets a drained version (RP004). */
  const schedulesHealthy = async () => {
    const bad = await e.query(
      `select name, error from durabo_v1.schedules() where state = 'quarantined' and error ->> 'sqlstate' is distinct from 'RP004'`,
    );
    expect({ seed, step, quarantinedSchedules: bad }).toEqual({ seed, step, quarantinedSchedules: [] });
  };

  /** A JSON string at the size bound `max`, one byte under it, or one byte over it. */
  const genBig = (max: number): Gen => {
    const delta = rng.pick([-1, 0, 0, 1]);
    return { text: sized(max + delta), valid: delta <= 0 };
  };

  // Producers.

  const enqueueOne = async () => {
    const queue = rng.chance(0.97) ? rng.pick(QUEUES) : 'bad name';
    const task = rng.chance(0.97) ? rng.pick(TASKS) : '';
    const payload = rng.chance(0.03) ? genBig(MIB) : genValue(rng);
    const options = genOptions(rng, ENQUEUE, 'retry', 0.25);
    const valid = QUEUES.includes(queue) && task !== '' && payload.valid && options.valid;
    const outcome = await unchanged(
      valid,
      () =>
        run(`enqueue(${queue}, ${task}, ${payload.text.slice(0, 200)}, ${options.text.slice(0, 300)})`, () =>
          e.one<{ task_id: string }>('select * from durabo_v1.enqueue($1, $2, $3, $4)', [queue, task, payload.text, options.text]),
        ),
      valid ? enqueuePromises(queue, task, options.text) : [],
    );
    if (outcome.ok) known.push(value<{ task_id: string }>(outcome).task_id);
  };

  const putQueue = async () => {
    const queue = rng.pick(QUEUES);
    const options = genOptions(rng, QUEUE, 'default_retry', 0.2);
    let valid = options.valid;
    const opts = parse(options.text);
    const model = queueModel(queue);
    const after = { ...model.rate };
    for (const suffix of ['', '_per_key'] as const) {
      const limitKey = `rate_limit${suffix}`;
      after[suffix] = opts && limitKey in opts ? opts[limitKey] !== null : model.rate[suffix];
      const extra = opts && [`rate_interval_ms${suffix}`, `rate_burst${suffix}`].some((k) => opts[k] !== undefined && opts[k] !== null);
      if (extra && !after[suffix]) valid = false;
    }
    const outcome = await unchanged(valid, () =>
      run(`put_queue(${queue}, ${options.text})`, () => e.query('select * from durabo_v1.put_queue($1, $2)', [queue, options.text])),
    );
    if (outcome.ok && opts) {
      model.rate = after;
      if ('max_outstanding' in opts) model.maxOutstanding = opts.max_outstanding !== null;
    }
  };

  const genTarget = (): Gen => {
    switch (rng.int(0, 9)) {
      case 0:
        return { text: rng.pick(['{}', '"x"', '{"task_id": "x"}', '{"queue": "bad name", "idempotency_key": "k1"}', '{"queue": "f0", "idempotency_key": ""}']), valid: false };
      case 1:
        return { text: `{"task_id": "${pickId()}", "queue": "f0"}`, valid: false };
      case 2:
      case 3:
        return { text: `{"queue": "${rng.pick(QUEUES)}", "idempotency_key": ${rng.pick(['"k1"', '"k2"', '"nobody"'])}}`, valid: true };
      default:
        return { text: `{"task_id": "${pickId()}"}`, valid: true };
    }
  };
  /** A message: a JSON value that still fits the profile once wrapped in its outcome envelope. */
  const genMessage = (): Gen => {
    // The outcome envelope adds 31 bytes: a message is at most 1,048,545.
    if (rng.chance(0.03)) return genBig(MIB - 31);
    const v = genValue(rng);
    return { text: v.text, valid: v.valid && jsonDepth(v.text) < 64 };
  };
  const genTopic = (): Gen =>
    rng.chance(0.9) ? { text: rng.pick(TOPICS), valid: true } : { text: rng.pick([...BAD_TEXT, 'durabo:approval:ok', 'durabo:x']), valid: false };

  const producerSend = async () => {
    const target = genTarget();
    const topic = genTopic();
    const payload = genMessage();
    const valid = target.valid && topic.valid && payload.valid;
    const outcome = await run(`send(${target.text}, ${topic.text.slice(0, 40)}, ${payload.text.slice(0, 200)})`, () =>
      e.query('select * from durabo_v1.send($1::jsonb, $2, $3::jsonb)', [target.text, topic.text, payload.text]),
    );
    check(valid, outcome, [{ code: 'RP003' }]);
  };

  const decide = async () => {
    const id = pickId();
    const name: Gen = rng.chance(0.92) ? { text: rng.pick(APPROVALS), valid: true } : { text: rng.pick(['', 'é'.repeat(120)]), valid: false };
    const decision = rng.chance(0.95) ? rng.pick(['approve', 'reject']) : 'maybe';
    const options: Gen = rng.pick<Gen>([
      { text: '{}', valid: true },
      { text: '{}', valid: true },
      { text: '{"reason": "ship it"}', valid: true },
      { text: `{"on_behalf_of": "duy", "reason": "looks right", "data": ${genJson(rng, 3).text}}`, valid: true },
      { text: `{"data": ${genJson(rng, 4).text}}`, valid: true },
      // At most 62 levels, so the receive's outcome holding the message fits the profile.
      ((depth: number): Gen => ({ text: `{"data": ${nested(depth)}}`, valid: depth <= 62 }))(rng.int(60, 64)),
      { text: '{"data": 9007199254740992}', valid: false },
      { text: '{"reason": ""}', valid: false },
      { text: '{"bogus": 1}', valid: false },
    ]);
    const valid = name.valid && decision !== 'maybe' && options.valid;
    const outcome = await run(`decide(${id}, ${name.text.slice(0, 40)}, ${decision}, ${options.text.slice(0, 200)})`, () =>
      e.query('select durabo_v1.decide($1, $2, $3, $4) as s', [id, name.text, decision, options.text]),
    );
    check(valid, outcome);
  };

  const admin = async () => {
    const id = pickId();
    const options: Gen = rng.pick<Gen>([
      { text: '{}', valid: true },
      { text: '{"on_behalf_of": "duy", "reason": "fixed"}', valid: true },
      { text: '{"force": true}', valid: false },
      { text: '{"reason": ""}', valid: false },
    ]);
    const which = rng.pick(['cancel', 'resume', 'rerun']);
    if (which === 'resume') await checkQuarantines(id);
    const outcome = await run(`${which}(${id}, ${options.text})`, () => {
      const params = [id, options.text];
      if (which === 'cancel') return e.query('select * from durabo_v1.cancel($1, $2)', params);
      if (which === 'resume') return e.query('select * from durabo_v1.resume($1, $2)', params);
      return e.query('select * from durabo_v1.rerun($1, $2)', params);
    });
    check(options.valid, outcome, which === 'rerun' ? [{ code: 'RP001' }, { code: 'RP004' }] : []);
    if (outcome.ok && which === 'resume') quarantinedByUs.delete(id);
    if (outcome.ok && which === 'rerun') {
      const row = value<{ task_id: string | null }[]>(outcome)[0];
      if (row?.task_id) known.push(row.task_id);
    }
  };

  // Schedules.

  const genSpec = (withTarget: boolean, withOwner: boolean): Gen => {
    let valid = true;
    const parts: string[] = [];
    const add = (key: string, [good, bad]: [string[], string[]], p: number, badP = 0.04) => {
      if (!rng.chance(p)) return;
      const isBad = rng.chance(badP);
      if (isBad) valid = false;
      parts.push(`"${key}": ${rng.pick(isBad ? bad : good)}`);
    };
    const timing = rng.int(0, 19);
    if (timing < 10) {
      add('cron', [CRONS[0].map((c) => JSON.stringify(c)), CRONS[1].map((c) => JSON.stringify(c))], 1, 0.1);
      if (rng.chance(0.03)) {
        parts.push('"anchor": "2030-01-01T00:00:00Z"');
        valid = false;
      }
    } else if (timing < 19) {
      add('every_ms', EVERY, 1, 0.08);
      add('anchor', ANCHORS, 0.6);
    } else {
      valid = false;
      if (rng.chance(0.5)) parts.push('"cron": "@daily"', '"every_ms": 60000');
    }
    add('time_zone', [ZONES[0].map((z) => JSON.stringify(z)), ZONES[1].map((z) => JSON.stringify(z))], 0.7, 0.08);
    if (withTarget) {
      if (rng.chance(0.98)) parts.push(`"queue": "${rng.pick(QUEUES)}"`, `"task": "${rng.pick(TASKS)}"`);
      else {
        parts.push(`"queue": "bad name"`, `"task": "job"`);
        valid = false;
      }
    }
    if (rng.chance(0.5)) {
      const payload = rng.chance(0.03) ? genBig(MIB) : genValue(rng);
      valid &&= payload.valid;
      parts.push(`"payload": ${payload.text}`);
    }
    if (rng.chance(0.5)) {
      const options = genOptions(rng, SCHEDULE_TASK, 'retry', 0.3);
      valid &&= options.valid;
      parts.push(`"options": ${options.text}`);
    }
    const missed = rng.chance(0.95) ? rng.pick(['skip', 'latest', 'catch_up', null]) : 'never';
    if (missed === 'never') valid = false;
    if (missed !== null) parts.push(`"missed": "${missed}"`);
    if (rng.chance(missed === 'catch_up' ? 0.6 : 0.03)) {
      const max = rng.chance(0.9) ? rng.pick([1, 10, 1000]) : rng.pick([0, 1001]);
      if (missed !== 'catch_up' || max < 1 || max > 1000) valid = false;
      parts.push(`"catch_up_max": ${max}`);
    }
    add('grace_ms', GRACE, 0.4);
    add('overlap', [['"allow"', '"skip"', '"queue_one"'], ['"never"']], 0.6);
    if (withOwner && rng.chance(0.15)) {
      const good = rng.chance(0.9);
      if (!good) valid = false;
      parts.push(`"owner": ${good ? `"${OWNER}"` : '"bad name"'}`);
    }
    if (rng.chance(0.02)) {
      parts.push('"bogus": 1');
      valid = false;
    }
    return { text: `{${parts.join(', ')}}`, valid };
  };

  const schedules = async () => {
    const kind = rng.int(0, 9);
    const name = rng.chance(0.97) ? rng.pick(SCHEDULES) : 'bad name';
    const options: Gen = rng.pick<Gen>([
      { text: '{}', valid: true },
      { text: '{"on_behalf_of": "duy", "reason": "ops"}', valid: true },
      { text: '{"reason": ""}', valid: false },
    ]);
    if (kind < 5) {
      const spec = genSpec(true, true);
      const valid = spec.valid && name !== 'bad name';
      await unchanged(valid, () =>
        run(`put_schedule(${name}, ${spec.text.slice(0, 400)})`, () => e.query('select * from durabo_v1.put_schedule($1, $2)', [name, spec.text])),
      );
    } else if (kind < 8) {
      const which = rng.pick(['pause_schedule', 'resume_schedule', 'delete_schedule']);
      const outcome = await run(`${which}(${name}, ${options.text})`, () => {
        const params = [name, options.text];
        if (which === 'pause_schedule') return e.query('select durabo_v1.pause_schedule($1, $2) as s', params);
        if (which === 'resume_schedule') return e.query('select durabo_v1.resume_schedule($1, $2) as s', params);
        return e.query('select durabo_v1.delete_schedule($1, $2) as s', params);
      });
      check(name !== 'bad name' && options.valid, outcome);
    } else if (kind === 8) {
      const names = SCHEDULES.filter(() => rng.chance(0.4));
      let valid = true;
      const items = names.map((n) => {
        const spec = genSpec(true, false);
        valid &&= spec.valid;
        return `{"name": "${n}", ${spec.text.slice(1)}`.replace(/, }$/, '}');
      });
      if (rng.chance(0.05) && items.length > 0) {
        items.push(items[0] as string);
        valid = false;
      }
      const text = `[${items.join(', ')}]`;
      const outcome = await run(`reconcile_schedules(${text.slice(0, 400)})`, () =>
        e.query('select * from durabo_v1.reconcile_schedules($1, $2)', [OWNER, text]),
      );
      check(valid, outcome);
    } else {
      const spec = genSpec(false, false);
      const count = rng.chance(0.95) ? rng.pick([1, 10, 1000]) : rng.pick([0, 1001]);
      const after = rng.pick([null, e.now.toISOString(), '2030-03-10T00:00:00Z', '9999-12-30T00:00:00Z']);
      const outcome = await run(`preview_schedule(${spec.text.slice(0, 300)}, ${count}, ${after})`, () =>
        e.query('select * from durabo_v1.preview_schedule($1, $2, $3)', [spec.text, count, after]),
      );
      check(spec.valid && count >= 1 && count <= 1000, outcome);
    }
  };

  // Versions and drains, key budgets, the export, and the reads.

  const drains = async () => {
    const queue = rng.pick(QUEUES);
    const task = rng.pick(TASKS);
    const version = rng.chance(0.95) ? rng.pick([1, 2, 2_147_483_647]) : 0;
    const which = rng.chance(0.4) ? 'drain_version' : 'undrain_version';
    const options: Gen = rng.chance(0.9) ? { text: '{"reason": "rollout"}', valid: true } : { text: '{"bogus": true}', valid: false };
    const outcome = await run(`${which}(${queue}, ${task}, ${version}, ${options.text})`, () => {
      const params = [queue, task, version, options.text];
      if (which === 'drain_version') return e.query('select durabo_v1.drain_version($1, $2, $3, $4) as s', params);
      return e.query('select durabo_v1.undrain_version($1, $2, $3, $4) as s', params);
    });
    check(version >= 1 && options.valid, outcome);
    if (outcome.ok) {
      if (which === 'drain_version') drained.add(`${queue}/${task}/${version}`);
      else drained.delete(`${queue}/${task}/${version}`);
    }
  };

  const putBudget = async () => {
    const key = rng.chance(0.95) ? rng.pick(BUDGET_KEYS) : rng.pick(['', 'é'.repeat(128)]);
    const unit = rng.chance(0.95) ? rng.pick(UNITS) : 'joules';
    const parts: string[] = [];
    let valid = key !== '' && key.length < 128 && unit !== 'joules';
    const hasLimit = rng.chance(0.8);
    if (hasLimit) {
      const good = rng.chance(0.93);
      valid &&= good;
      parts.push(`"limit": ${good ? rng.pick(['0', '1', '1000', '9007199254740991']) : rng.pick(['-1', '9007199254740992', '1.5'])}`);
    }
    if (rng.chance(0.3)) {
      const good = rng.chance(0.9);
      valid &&= good;
      parts.push(`"currency": ${good ? rng.pick(['"USD"', '"µ"']) : rng.pick(['""', JSON.stringify('x'.repeat(17))])}`);
    }
    if (rng.chance(0.3)) parts.push('"on_behalf_of": "duy", "reason": "quota"');
    const options = `{${parts.join(', ')}}`;
    const outcome = await run(`put_budget(${key.slice(0, 20)}, ${unit}, ${options})`, () =>
      e.query('select * from durabo_v1.put_budget($1, $2, $3)', [key, unit, options]),
    );
    const id = `${key}/${unit}`;
    check(valid, outcome, hasLimit || budgets.has(id) ? [] : [{ code: '22023', message: /required to create a budget/ }]);
    if (outcome.ok) budgets.add(id);
  };

  const exportPages = async () => {
    const filter: Gen = rng.pick<Gen>([
      { text: '{}', valid: true },
      { text: `{"queue": "${rng.pick(QUEUES)}"}`, valid: true },
      { text: `{"queue": "${rng.pick(QUEUES)}", "task": "${rng.pick(TASKS)}"}`, valid: true },
      { text: `{"queue": "${rng.pick(QUEUES)}", "task": "${rng.pick(TASKS)}", "which": "live", "version": ${rng.pick(VERSIONS)}}`, valid: true },
      { text: '{"which": "finished"}', valid: true },
      { text: '{"which": "all", "no_results": true}', valid: true },
      { text: `{"task_ids": ${JSON.stringify([pickId(), pickId(), pickId()])}}`, valid: true },
      { text: `{"task_ids": ${JSON.stringify([pickId()])}, "before_id": "${pickId()}", "which": "all"}`, valid: true },
      { text: '{"which": "some"}', valid: false },
      { text: '{"task_ids": []}', valid: false },
      { text: '{"task_ids": ["x"]}', valid: false },
      { text: '{"queue": "bad name"}', valid: false },
      { text: '{"version": 0}', valid: false },
      { text: '{"bogus": 1}', valid: false },
      { text: '[]', valid: false },
    ]);
    const limit = rng.chance(0.95) ? rng.pick([1, 3, 100, 1000]) : rng.pick([0, 1001]);
    let after: string | null = null;
    let inTask = false;
    for (let page = 0; page < 5; page++) {
      const outcome = await run(`export_page(${filter.text.slice(0, 200)}, ${(after ?? 'null').slice(0, 200)}, ${limit})`, () =>
        e.query<{ line: { type?: string; next?: { task?: unknown } | null } }>('select l as line from durabo_v1.export_page($1, $2, $3) as l', [
          filter.text,
          after,
          limit,
        ]),
      );
      // A cursor that stops inside a task goes on only in the REPEATABLE READ READ ONLY transaction that
      // read the task's first page: at READ COMMITTED, the next call raises 25000.
      check(filter.valid && limit >= 1 && limit <= 1000, outcome, inTask ? [{ code: '25000' }] : []);
      if (!outcome.ok) return;
      const lines = value<{ line: { type?: string; next?: { task?: unknown } | null } }[]>(outcome);
      const last = lines[lines.length - 1]?.line;
      expect({ seed, step, where, last: last?.type }).toEqual({ seed, step, where, last: 'page' });
      if (!last?.next) return;
      after = JSON.stringify(last.next);
      inTask = last.next.task !== null && last.next.task !== undefined;
    }
  };

  const reads = async () => {
    const id = pickId();
    const afterBig = rng.chance(0.93) ? rng.pick([-1, 0, 5, 9_007_199_254_740_991]) : -2;
    const limit = rng.chance(0.93) ? rng.pick([1, 10, 1000]) : rng.pick([0, 1001]);
    const log = rng.chance(0.95) ? rng.pick(LOGS) : rng.pick(BAD_TEXT);
    const ok = afterBig >= -1 && limit >= 1 && limit <= 1000;
    switch (rng.int(0, 6)) {
      case 0:
        return check(ok, await run(`stream_read(${id}, ${afterBig}, ${limit})`, () => e.query('select * from durabo_v1.stream_read($1, $2, $3)', [id, afterBig, limit])));
      case 1:
        return check(
          ok && BAD_TEXT.every((b) => b !== log),
          await run(`log_entries(${id}, ${log.slice(0, 20)}, ${afterBig}, ${limit})`, () =>
            e.query('select * from durabo_v1.log_entries($1, $2, $3, $4)', [id, log, afterBig, limit]),
          ),
        );
      case 2:
        return check(
          limit >= 1 && limit <= 1000 && BAD_TEXT.every((b) => b !== log),
          await run(`log_tail(${id}, ${log.slice(0, 20)}, ${limit})`, () => e.query('select * from durabo_v1.log_tail($1, $2, $3)', [id, log, limit])),
        );
      case 3:
        return check(
          BAD_TEXT.every((b) => b !== log),
          await run(`log_head(${id}, ${log.slice(0, 20)})`, () => e.query('select durabo_v1.log_head($1, $2) as h', [id, log])),
        );
      case 4: {
        const key = rng.chance(0.95) ? rng.pick(BUDGET_KEYS) : '';
        return check(key !== '', await run(`budget_status(${key.slice(0, 20)})`, () => e.query('select * from durabo_v1.budget_status($1)', [key])));
      }
      case 5: {
        const seq = rng.chance(0.95) ? rng.int(0, 7) : -1;
        // p_after_idx has no bound: rows come after it (contract section 5, wait_results).
        const after = rng.pick([-2, -1, 0, 3]);
        return check(
          seq >= 0 && limit >= 1 && limit <= 1000,
          await run(`wait_results(${id}, ${seq}, ${after}, ${limit})`, () => e.query('select * from durabo_v1.wait_results($1, $2, $3, $4)', [id, seq, after, limit])),
        );
      }
      default:
        return check(true, await run(`replay_outline(${id})`, () => e.query('select * from durabo_v1.replay_outline($1)', [id])));
    }
  };

  // Notifications (E07): the switches a final transition, a wake-up and a stream append read, the
  // watches tick's jobs and appends read, and a worker's wake arming, which producers' decisions read.

  // Both watches report the task's current state. Only accept a quarantine the model can explain.
  const checkWatch = async (id: string, valid: boolean, outcome: Outcome) => {
    const expected = outcome.ok && reportsQuarantine(outcome.value) && (await checkQuarantines(id)).length === 1;
    check(valid, outcome, [], expected);
  };

  const notifications = async () => {
    const id = pickId();
    switch (rng.int(0, 5)) {
      case 0: {
        const queue = rng.chance(0.9) ? rng.pick([...QUEUES, null]) : 'bad name';
        const options: Gen = rng.pick<Gen>([
          { text: '{}', valid: true },
          { text: `{"wake": ${rng.chance(0.7)}}`, valid: true },
          { text: `{"results": ${rng.chance(0.5)}, "streams": ${rng.chance(0.5)}, "reason": "quiet hours"}`, valid: true },
          { text: '{"wake": true, "results": true, "streams": true, "on_behalf_of": "duy"}', valid: true },
          { text: '{"wake": "yes"}', valid: false },
          { text: '{"reason": ""}', valid: false },
          { text: '{"bogus": 1}', valid: false },
        ]);
        const outcome = await run(`configure_notifications(${queue}, ${options.text})`, () =>
          e.query('select * from durabo_v1.configure_notifications($1, $2)', [queue, options.text]),
        );
        return check(queue !== 'bad name' && options.valid, outcome);
      }
      case 1: {
        const outcome = await run(`watch_result(${id})`, () => e.query('select durabo_v1.watch_result($1) as s', [id]));
        return checkWatch(id, true, outcome);
      }
      case 2: {
        const ms = rng.chance(0.93) ? rng.pick([1000, 30_000, 600_000]) : rng.pick([999, 600_001]);
        const outcome = await run(`watch_stream(${id}, ${ms})`, () => e.query('select durabo_v1.watch_stream($1, $2) as s', [id, ms]));
        return checkWatch(id, ms >= 1000 && ms <= 600_000, outcome);
      }
      case 3: {
        const channel = rng.chance(0.9) ? `durabo_ping_${rng.pick(['a', 'w_1', 'x'.repeat(48)])}` : rng.pick(['durabo_ping_', 'durabo_ping_A', `durabo_ping_${'x'.repeat(49)}`]);
        const outcome = await run(`ping_listener(${channel})`, () => e.query('select * from durabo_v1.ping_listener($1)', [channel]));
        return check(/^durabo_ping_[a-z0-9_]{1,48}$/.test(channel), outcome);
      }
      default: {
        // queue_channels, then an arm, perhaps a check, and the release (or the handover alone), as a
        // listener does; the session gives every key back in the same action.
        const names = rng.chance(0.95) ? QUEUES.filter(() => rng.chance(0.7)) : ['bad name'];
        const channels = await run(`queue_channels(${JSON.stringify(names)})`, () =>
          e.query<{ queue: string; channel: string }>('select * from durabo_v1.queue_channels($1)', [names]),
        );
        check(!names.includes('bad name'), channels);
        if (!channels.ok) return;
        const wake = [...new Set(value<{ channel: string }[]>(channels).map((c) => c.channel))];
        if (wake.length === 0) return;
        const capabilities = JSON.parse(await caps()) as unknown[];
        const work: Gen = rng.chance(0.93)
          ? { text: JSON.stringify(names.map((q) => ({ queue: q, capabilities }))), valid: true }
          : { text: rng.pick(['{}', '[{"queue": "bad name", "capabilities": []}]', '[{"queue": "f0"}]']), valid: false };
        const arm = await run(`wake_arm(${JSON.stringify(wake)}, ${work.text.slice(0, 200)})`, () =>
          e.query<{ channel: string; key: string | null; state: string }>('select * from durabo_v1.wake_arm($1, $2)', [wake, work.text]),
        );
        check(work.valid, arm);
        if (!arm.ok) return;
        const rows = value<{ channel: string; key: string | null; state: string }[]>(arm);
        const armed = rows.filter((r) => r.key === 'arm').map((r) => r.channel);
        const covered = rows.filter((r) => r.key === 'cover').map((r) => r.channel);
        if (armed.length + covered.length > 0 && rng.chance(0.5)) {
          check(true, await run('wake_check', () => e.query('select * from durabo_v1.wake_check($1, $2)', [[...armed, ...covered], work.text])));
        }
        const release = await run(`wake_release(${armed.length}, ${covered.length})`, () => e.query('select * from durabo_v1.wake_release($1, $2)', [armed, covered]));
        check(true, release);
        if (rng.chance(0.2)) check(true, await run('wake_handover', () => e.query('select * from durabo_v1.wake_handover($1)', [wake])));
        return;
      }
    }
  };

  // An operator's repairs: purge (finished tasks and their history) and recount_metrics.
  const operator = async () => {
    if (rng.chance(0.6)) {
      const ids = Array.from({ length: rng.int(1, 4) }, pickId);
      const reason = rng.chance(0.93) ? rng.pick(['gdpr', 'é'.repeat(500)]) : rng.pick(['', 'x'.repeat(1001)]);
      const outcome = await run(`purge(${ids.length} ids, ${reason.slice(0, 20)})`, () => e.query('select * from durabo_v1.purge($1::uuid[], $2)', [ids, reason]));
      return check(reason !== '' && reason.length <= 1000, outcome);
    }
    const queue = rng.chance(0.95) ? rng.pick(QUEUES) : 'bad name';
    const outcome = await run(`recount_metrics(${queue})`, () => e.query('select * from durabo_v1.recount_metrics($1, $2)', [queue, '{"reason": "drift"}']));
    return check(queue !== 'bad name', outcome);
  };

  // Workers.

  const claim = async () => {
    const limit = rng.chance(0.95) ? rng.int(1, 20) : rng.pick([0, 1001]);
    const leaseMs = rng.chance(0.95) ? rng.pick([1000, 10_000, 60_000, 3_600_000, null]) : rng.pick([999, 3_600_001]);
    const valid = limit >= 1 && limit <= 1000 && (leaseMs === null || (leaseMs >= 1000 && leaseMs <= 3_600_000));
    const queue = rng.pick(QUEUES);
    const capabilities = await caps();
    const outcome = await run(`claim(${queue}, ${limit}, ${leaseMs})`, () =>
      e.query<Claimed>('select * from durabo_v1.claim($1, $2, $3, $4, $5)', [WORKER, queue, capabilities, limit, leaseMs]),
    );
    check(valid, outcome);
    if (outcome.ok) live.push(...value<Claimed[]>(outcome).filter((c) => c.task_id !== null));
  };

  /** The payload of a claimed task, as an SDK hands it back after decoding and encoding it. */
  const roundTripped = async (c: Claimed): Promise<string> => {
    const rows = rng.chance(0.5) ? [] : await e.query<{ text: string }>('select payload::text as text from durabo_test.tasks where id = $1', [c.task_id]);
    return rows[0] ? pythonRoundTrip(rows[0].text) : javascriptRoundTrip(JSON.stringify(c.payload));
  };
  const genName = (): Gen => (rng.chance(0.95) ? { text: rng.pick(GOOD_TEXT), valid: true } : { text: rng.pick(BAD_TEXT), valid: false });
  const genSeq = () => (rng.chance(0.97) ? rng.int(0, 7) : -1);
  const genTimeout = () => (rng.chance(0.95) ? rng.pick([null, 0, 0, 1000, 60_000, 86_400_000, MAX_MS]) : rng.pick([-1, MAX_MS + 1]));
  const timeoutOk = (t: number | null) => t === null || (t >= 0 && t <= MAX_MS);
  const genEnvelope = async (c: Claimed): Promise<Gen & { ok: boolean }> => {
    if (rng.chance(0.8)) {
      // {"ok": <value>} is 8 bytes and the value's, within the profile's 1 MiB.
      const inner: Gen = rng.chance(0.03) ? genBig(MIB - 8) : rng.chance(0.4) ? { text: await roundTripped(c), valid: true } : genValue(rng);
      const text = `{"ok": ${inner.text}}`;
      // A payload near 1 MiB, returned by a step, no longer fits once wrapped: measured as the engine
      // measures it, on jsonb's text.
      const fits = text.length < 500_000 || !inner.valid || (await e.one<{ ok: boolean }>('select octet_length($1::jsonb::text) <= $2 as ok', [text, MIB])).ok;
      return { text, valid: inner.valid && fits && jsonDepth(inner.text) < 64, ok: true };
    }
    if (rng.chance(0.03)) return { text: '{"ok": 1, "error": {"type": "E", "message": "m"}}', valid: false, ok: true };
    const error = genError(rng);
    return { text: `{"error": ${error.text}}`, valid: error.valid, ok: false };
  };

  const transition = async () => {
    if (live.length === 0) return claim();
    // A lease whose task has children, now and then, so child waits have children to wait for.
    const parents = live.flatMap((l, i) => (!l.ended && (children.get(l.task_id)?.length ?? 0) > 0 ? [i] : []));
    const toParent = parents.length > 0 && rng.chance(0.25);
    const index = toParent ? rng.pick(parents) : rng.int(0, live.length - 1);
    const c = live[index] as Live;
    if (c.ended && rng.chance(0.4)) {
      // A repeat after a lost reply gets the original response, or lease_lost once retention deleted the task.
      const outcome = await run(`repeat on ${c.task_id}`, c.ended.call);
      check(true, outcome, [], reportsQuarantine(c.ended.response));
      const gone = (await e.query('select 1 from durabo_test.tasks where id = $1', [c.task_id])).length === 0;
      const repeated = value<unknown>(outcome);
      if (gone) expect({ seed, step, where, lost: JSON.stringify(repeated).includes('lease_lost') }).toEqual({ seed, step, where, lost: true });
      else expect({ seed, step, where, repeated }).toEqual({ seed, step, where, repeated: c.ended.response });
      live.splice(index, 1);
      return;
    }
    const lease = [c.task_id, c.epoch, c.lease_token];
    const ending = (call: () => Promise<unknown>, response: unknown) => {
      c.ended = { call, response };
    };
    const kind = toParent && rng.chance(0.6) ? 11 : rng.int(0, 21);
    if (kind <= 1) {
      const result: Gen = rng.chance(0.03) ? genBig(MIB) : rng.chance(0.6) ? { text: await roundTripped(c), valid: true } : genValue(rng);
      const call = () => e.one('select durabo_v1.complete($1, $2, $3, $4) as s', [...lease, result.text]);
      const outcome = await run(`complete(${c.task_id}, ${result.text.slice(0, 200)})`, call);
      check(result.valid, outcome);
      if (outcome.ok) ending(call, outcome.value);
    } else if (kind === 2) {
      // An error object at its 64 KiB bound: {"type": "E", "message": <string>} is 26 bytes and the string's.
      const big = genBig(65_536 - 26);
      const error = rng.chance(0.04) ? { text: `{"type": "E", "message": ${big.text}}`, valid: big.valid } : genError(rng);
      const retryable = rng.chance(0.8);
      const call = () => e.one('select * from durabo_v1.fail($1, $2, $3, $4, $5)', [...lease, error.text, retryable]);
      const outcome = await run(`fail(${c.task_id}, ${error.text.slice(0, 200)}, ${retryable})`, call);
      check(error.valid, outcome);
      if (outcome.ok) ending(call, outcome.value);
    } else if (kind === 3) {
      const which = rng.pick(['release', 'acknowledge_cancel', 'quarantine']);
      const reason = genError(rng);
      const call =
        which === 'quarantine'
          ? () => e.one('select durabo_v1.quarantine($1, $2, $3, $4) as s', [...lease, reason.text])
          : which === 'release'
            ? () => e.one('select durabo_v1.release($1, $2, $3) as s', lease)
            : () => e.one('select durabo_v1.acknowledge_cancel($1, $2, $3) as s', lease);
      const outcome = await run(`${which}(${c.task_id})`, call);
      check(which !== 'quarantine' || reason.valid, outcome, [], which === 'quarantine');
      if (outcome.ok && which === 'quarantine' && value<{ s: string }>(outcome).s === 'quarantined') quarantinedByUs.add(c.task_id);
      if (outcome.ok) ending(call, outcome.value);
    } else if (kind === 4) {
      const envelope = await genEnvelope(c);
      const seq = genSeq();
      const name = genName();
      const outcome = await run(`put_checkpoint(${c.task_id}, ${seq}, ${envelope.text.slice(0, 200)})`, () =>
        e.one('select * from durabo_v1.put_checkpoint($1, $2, $3, $4, $5, $6, $7)', [...lease, seq, 'step', name.text, envelope.text]),
      );
      check(envelope.valid && seq >= 0 && name.valid, outcome);
    } else if (kind === 5) {
      const delayMs = rng.chance(0.95) ? rng.pick([0, 1000, 60_000, 86_400_000, MAX_MS]) : -1;
      const seq = genSeq();
      const call = () => e.one<{ status: string }>('select * from durabo_v1.sleep($1, $2, $3, $4, $5, $6, $7)', [...lease, seq, 'nap', null, delayMs]);
      const outcome = await run(`sleep(${c.task_id}, ${seq}, ${delayMs})`, call);
      check(delayMs >= 0 && seq >= 0, outcome);
      const status = outcome.ok ? value<{ status: string }>(outcome).status : null;
      if (outcome.ok && status !== 'conflict' && status !== 'elapsed') ending(call, outcome.value);
    } else if (kind === 6 || kind === 7) {
      const seq = genSeq();
      const name = genName();
      const task = rng.chance(0.97) ? rng.pick(TASKS) : 'bad name';
      const payload = rng.chance(0.03) ? genBig(MIB) : genValue(rng);
      const options = genOptions(rng, SPAWN, 'retry', 0.2);
      const valid = seq >= 0 && name.valid && task !== 'bad name' && payload.valid && options.valid;
      const queue = /"queue": "([^"]+)"/.exec(options.text)?.[1] ?? c.queue;
      const promised: Promised[] = [{ code: 'RP003' }, ...enqueuePromises(queue, task, options.text)];
      const outcome = await run(`spawn(${c.task_id}, ${seq}, ${task}, ${payload.text.slice(0, 100)}, ${options.text.slice(0, 300)})`, () =>
        e.one<{ status: string; child_id: string | null; created: boolean | null }>('select * from durabo_v1.spawn($1, $2, $3, $4, $5, $6, $7, $8)', [
          ...lease,
          seq,
          name.text,
          task,
          payload.text,
          options.text,
        ]),
      );
      check(valid, outcome, promised);
      if (outcome.ok) {
        const row = value<{ status: string; child_id: string | null; created: boolean | null }>(outcome);
        if (row.child_id) {
          known.push(row.child_id);
          if (row.status === 'stored' && row.created) children.set(c.task_id, [...(children.get(c.task_id) ?? []), row.child_id]);
        }
      }
    } else if (kind === 8) {
      const seq = genSeq();
      const name = genName();
      const target = genTarget();
      const topic = genTopic();
      const payload = genMessage();
      const valid = seq >= 0 && name.valid && target.valid && topic.valid && payload.valid;
      const outcome = await run(`send durable(${c.task_id}, ${seq}, ${target.text}, ${topic.text.slice(0, 40)}, ${payload.text.slice(0, 100)})`, () =>
        e.one('select * from durabo_v1.send($1, $2, $3, $4, $5, $6::jsonb, $7, $8::jsonb)', [...lease, seq, name.text, target.text, topic.text, payload.text]),
      );
      check(valid, outcome, [{ code: 'RP003' }]);
    } else if (kind === 9 || kind === 10) {
      const seq = genSeq();
      const name = genName();
      const topic: Gen = rng.chance(0.3)
        ? { text: `durabo:approval:${rng.pick(APPROVALS)}`, valid: true }
        : rng.chance(0.93)
          ? { text: rng.pick(TOPICS), valid: true }
          : { text: rng.pick(BAD_TEXT), valid: false };
      const timeout = genTimeout();
      const valid = seq >= 0 && name.valid && topic.valid && timeoutOk(timeout);
      const call = () => e.one<{ status: string }>('select * from durabo_v1.receive($1, $2, $3, $4, $5, $6, $7)', [...lease, seq, name.text, topic.text, timeout]);
      const outcome = await run(`receive(${c.task_id}, ${seq}, ${topic.text.slice(0, 40)}, ${timeout})`, call);
      check(valid, outcome);
      const status = outcome.ok ? value<{ status: string }>(outcome).status : null;
      if (status === 'waiting' || status === 'cancelled') ending(call, value<unknown>(outcome));
    } else if (kind === 11) {
      const mine = children.get(c.task_id) ?? [];
      const existing = (await e.query<{ id: string }>('select id from durabo_test.tasks where parent_id = $1 and id = any($2::uuid[])', [c.task_id, mine])).map(
        (r) => r.id,
      );
      const picked = mine.filter((id) => existing.includes(id) && rng.chance(0.7));
      const seq = genSeq();
      const name = genName();
      const mode = rng.chance(0.95) ? rng.pick(['all', 'first']) : 'some';
      const timeout = genTimeout();
      const options: Gen = rng.pick<Gen>([
        { text: '{}', valid: true },
        { text: '{"cancel_on_timeout": false}', valid: true },
        { text: '{"cancel_on_timeout": true}', valid: true },
        { text: '{"cancel_on_timeout": "yes"}', valid: false },
      ]);
      let list = picked;
      let listOk = picked.length > 0;
      if (rng.chance(0.04) && picked.length > 0) {
        list = [...picked, picked[0] as string];
        listOk = false;
      }
      // No child left to wait for (finished and deleted since): now and then the empty list (22023).
      if (!listOk && list.length === 0 && rng.chance(0.9)) return;
      const valid = listOk && seq >= 0 && name.valid && mode !== 'some' && timeoutOk(timeout) && options.valid;
      const call = () =>
        e.one<{ status: string }>('select * from durabo_v1.wait_tasks($1, $2, $3, $4, $5, $6::uuid[], $7, $8, $9)', [
          ...lease,
          seq,
          name.text,
          list,
          mode,
          timeout,
          options.text,
        ]);
      const outcome = await run(`wait_tasks(${c.task_id}, ${seq}, ${list.length} children, ${mode}, ${timeout}, ${options.text})`, call);
      check(valid, outcome, [{ code: 'RP005' }]);
      const status = outcome.ok ? value<{ status: string }>(outcome).status : null;
      if (status === 'waiting' || status === 'cancelled') ending(call, value<unknown>(outcome));
    } else if (kind === 12) {
      const seq = genSeq();
      const name: Gen = rng.chance(0.93) ? { text: rng.pick(['fix-1', 'p.2', 'A']), valid: true } : { text: rng.pick(['', 'bad name', 'x'.repeat(129)]), valid: false };
      const outcome = await run(`patched(${c.task_id}, ${seq}, ${name.text.slice(0, 20)})`, () =>
        e.one('select * from durabo_v1.patched($1, $2, $3, $4, $5)', [...lease, seq, name.text]),
      );
      check(seq >= 0 && name.valid, outcome, [{ code: 'RP003' }]);
    } else if (kind === 13 || kind === 14) {
      const seq = genSeq();
      const log: Gen = rng.chance(0.95) ? { text: rng.pick(LOGS), valid: true } : { text: rng.pick(BAD_TEXT), valid: false };
      let entries: Gen;
      if (rng.chance(0.9)) {
        const items = Array.from({ length: rng.int(1, 5) }, () => genValue(rng));
        entries = { text: `[${items.map((i) => i.text).join(', ')}]`, valid: items.every((i) => i.valid) };
      } else {
        entries = { text: rng.pick(['[]', '{}', `[${Array(101).fill('0').join(', ')}]`]), valid: false };
      }
      const outcome = await run(`log_append(${c.task_id}, ${seq}, ${log.text.slice(0, 20)}, ${entries.text.slice(0, 200)})`, () =>
        e.one('select * from durabo_v1.log_append($1, $2, $3, $4, $5, $6)', [...lease, seq, log.text, entries.text]),
      );
      check(seq >= 0 && log.valid && entries.valid, outcome, [{ code: 'RP003' }]);
    } else if (kind === 15) {
      const seq = genSeq();
      const tryNo = rng.chance(0.95) ? rng.pick([1, 2, 2_147_483_647]) : rng.pick([0, -1]);
      let chunks: Gen;
      if (rng.chance(0.9)) {
        const items = Array.from({ length: rng.int(1, 8) }, () => genJson(rng, 3).text);
        chunks = { text: `[${items.join(', ')}]`, valid: true };
        if (rng.chance(0.05)) {
          // A chunk at its 64 KiB bound, or one byte over.
          const big = genBig(65_536);
          chunks = { text: `[${items[0]}, ${big.text}]`, valid: big.valid };
        }
      } else {
        chunks = { text: rng.pick(['[]', '"x"', `[${nested(65)}]`, `[${JSON.stringify('x'.repeat(70_000))}]`, `[${Array(1001).fill('0').join(',')}]`]), valid: false };
      }
      const outcome = await run(`stream_append(${c.task_id}, ${seq}, ${tryNo}, ${chunks.text.slice(0, 200)})`, () =>
        e.one('select * from durabo_v1.stream_append($1, $2, $3, $4, $5, $6)', [...lease, seq, tryNo, chunks.text]),
      );
      check(seq >= 0 && tryNo >= 1 && chunks.valid, outcome);
    } else if (kind === 16) {
      const seq = genSeq();
      let amounts: Gen;
      if (rng.chance(0.9)) {
        const units = UNITS.filter(() => rng.chance(0.4));
        if (units.length === 0) units.push('tokens');
        amounts = { text: `{${units.map((u) => `"${u}": ${rng.pick(['0', '1', '100', '9007199254740991'])}`).join(', ')}}`, valid: true };
      } else {
        amounts = { text: rng.pick(['{}', '{"joules": 1}', '{"tokens": -1}', '{"tokens": 1.5}', '[]']), valid: false };
      }
      const keys = rng.chance(0.95) ? BUDGET_KEYS.filter(() => rng.chance(0.5)) : rng.pick([[''], Array.from({ length: 17 }, (_, i) => `k${i}`)]);
      const keysOk = keys.length <= 16 && keys.every((k) => k !== '');
      const outcome = await run(`budget_reserve(${c.task_id}, ${seq}, ${amounts.text}, ${keys.length} keys)`, () =>
        e.query('select * from durabo_v1.budget_reserve($1, $2, $3, $4, $5, $6)', [...lease, seq, amounts.text, keys]),
      );
      // A seq already holding another reservation of this epoch is refused (22023, 340_budgets.sql).
      check(seq >= 0 && amounts.valid && keysOk, outcome, [{ code: '22023', message: /already holds another reservation/ }]);
    } else if (kind === 17) {
      const seq = genSeq();
      const usage: Gen = rng.chance(0.9)
        ? { text: rng.pick(['{}', '{"tokens": 50}', '{"cost": 9007199254740991, "model_calls": 1}', '{"tool_calls": 0}']), valid: true }
        : { text: rng.pick(['{"tokens": -1}', '[]', '{"joules": 2}']), valid: false };
      const outcome = await run(`budget_settle(${c.task_id}, ${seq}, ${usage.text})`, () =>
        e.query('select durabo_v1.budget_settle($1, $2, $3, $4, $5) as s', [...lease, seq, usage.text]),
      );
      check(seq >= 0 && usage.valid, outcome);
    } else if (kind === 18) {
      const seq = genSeq();
      const name = genName();
      const envelope = await genEnvelope(c);
      const xact = rng.chance(0.9) ? 'own' : rng.chance(0.5) ? 'none' : 'other';
      const valid = seq >= 0 && name.valid && envelope.valid && (xact !== 'none' || !envelope.ok);
      const outcome = await run(`transaction_checkpoint(${c.task_id}, ${seq}, ${envelope.text.slice(0, 200)}, ${xact})`, async () => {
        await e.query('begin');
        try {
          const { x } = await e.one<{ x: string }>('select pg_current_xact_id()::text as x');
          const id = xact === 'own' ? x : xact === 'other' ? '3' : null;
          const row = await e.one('select * from durabo_v1.transaction_checkpoint($1, $2, $3, $4, $5, $6, $7::xid8)', [...lease, seq, name.text, envelope.text, id]);
          await e.query('commit');
          return row;
        } catch (err) {
          await e.query('rollback');
          throw err;
        }
      });
      check(valid, outcome);
    } else if (kind === 19) {
      const payload = rng.chance(0.03) ? genBig(MIB) : genValue(rng);
      const parts: string[] = [];
      let valid = payload.valid;
      let version = String(c.handler_version);
      if (rng.chance(0.4)) {
        const good = rng.chance(0.9);
        valid &&= good;
        const v = good ? String(rng.pick(VERSIONS)) : '0';
        if (good) version = v;
        parts.push(`"handler_version": ${v}`);
      }
      if (rng.chance(0.4)) {
        const good = rng.chance(0.9);
        valid &&= good;
        parts.push(`"delay_ms": ${good ? rng.pick(['0', '1000', '86400000']) : '-1'}`);
      }
      const options = `{${parts.join(', ')}}`;
      const call = () => e.one<{ status: string }>('select * from durabo_v1.continue_as_new($1, $2, $3, $4, $5)', [...lease, payload.text, options]);
      const outcome = await run(`continue_as_new(${c.task_id}, ${payload.text.slice(0, 100)}, ${options})`, call);
      check(valid, outcome, drained.has(`${c.queue}/${c.task}/${version}`) ? [{ code: 'RP004' }] : []);
      if (outcome.ok) {
        ending(call, outcome.value);
        if (value<{ status: string }>(outcome).status === 'continued') children.delete(c.task_id);
      }
    } else {
      // Each task once, as an SDK renews, but now and then twice (22023).
      const picked = live.filter(() => rng.chance(0.5));
      const batch = (rng.chance(0.9) ? picked.filter((l, i) => picked.findIndex((o) => o.task_id === l.task_id) === i) : picked).slice(0, 20);
      const leaseMs = rng.chance(0.95) ? rng.pick([1000, 10_000, 3_600_000]) : 999;
      const outcome = await run(`renew(${batch.length} leases, ${leaseMs})`, () => e.renew(batch, leaseMs));
      check(leaseMs >= 1000 && new Set(batch.map((b) => b.task_id)).size === batch.length, outcome);
    }
    if (c.ended && rng.chance(0.4)) live.splice(index, 1);
  };

  const ACTIONS: [number, () => Promise<unknown>][] = [
    [12, enqueueOne],
    [5, putQueue],
    [10, claim],
    [34, transition],
    [4, producerSend],
    [2, decide],
    [3, admin],
    [6, schedules],
    [2, drains],
    [2, putBudget],
    [2, exportPages],
    [3, reads],
    [3, notifications],
    [1, operator],
    [7, () => e.advance(rng.pick([0, 1, 500, 1000, 10_000, 60_000, 3_600_000, 86_400_000, 8 * 86_400_000]))],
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

  // Drain: no schedule fires any more, no version is drained, every queue runs without limits; then
  // time passes until everything due by 2200 has finished, each wait answered (a message on its topic,
  // an approval's decision) and each task completing with its payload after an SDK's decode and encode.
  step = steps;
  const { fired } = await e.one<{ fired: string }>('select coalesce(sum(fired), 0)::text as fired from durabo_v1.schedules()');
  for (const name of SCHEDULES) await e.query('select durabo_v1.delete_schedule($1)', [name]);
  for (const d of drained) {
    const [q, t, v] = d.split('/');
    await e.query('select durabo_v1.undrain_version($1, $2, $3)', [q, t, Number(v)]);
  }
  for (const name of QUEUES) {
    await e.putQueue(name, {
      paused: false,
      max_running: null,
      max_running_per_key: null,
      max_outstanding: null,
      rate_limit: null,
      rate_limit_per_key: null,
      max_task_messages: 1_000_000,
    });
  }
  const answerWaits = async () => {
    const waits = await e.query<{ task_id: string; topic: string }>(`select task_id, topic from durabo.waits where kind = 'receive'`);
    for (const w of waits) {
      const approval = w.topic.startsWith('durabo:approval:');
      const outcome = approval
        ? await run(`drain decide(${w.task_id})`, () =>
            e.query('select durabo_v1.decide($1, $2, $3) as s', [w.task_id, w.topic.slice('durabo:approval:'.length), 'approve']),
          )
        : await run(`drain send(${w.task_id})`, () => e.query('select * from durabo_v1.send($1::jsonb, $2, $3::jsonb)', [JSON.stringify({ task_id: w.task_id }), w.topic, '"go"']));
      check(true, outcome);
    }
  };
  const drainRound = async () => {
    await tick();
    await answerWaits();
    let claimedAny = false;
    const capabilities = await caps();
    for (const queue of QUEUES) {
      const claimed = await e.query<Claimed>('select * from durabo_v1.claim($1, $2, $3, $4, $5)', [WORKER, queue, capabilities, 1000, 3_600_000]);
      for (const c of claimed) {
        if (c.task_id === null) {
          claimedAny = true;
          continue;
        }
        claimedAny = true;
        const result = await roundTripped(c);
        const outcome = await run(`drain complete(${c.task_id}, ${result.slice(0, 200)})`, () =>
          e.one<{ s: string }>('select durabo_v1.complete($1, $2, $3, $4) as s', [c.task_id, c.epoch, c.lease_token, result]),
        );
        check(true, outcome);
        expect({ seed, step, where, status: value<unknown>(outcome) }).toEqual({ seed, step, where, status: { s: 'ok' } });
      }
    }
    return claimedAny;
  };
  for (let round = 0; round < 20; round++) {
    await e.advance(rng.pick([86_400_000, 8 * 86_400_000]));
    await drainRound();
  }
  // A quarantined task stays so until an operator acts, and holds a parent's child wait meanwhile
  // (a quarantined child isn't final: seed 2031374423, a parent waiting on a child its recovery
  // budget quarantined). The operator resumes each one, and the drain finishes them.
  for (const { id } of await checkQuarantines()) {
    const outcome = await run(`drain resume(${id})`, () => e.one<{ s: string }>('select durabo_v1.resume($1) as s', [id]));
    check(true, outcome);
    quarantinedByUs.delete(id);
  }
  await e.setNow('2200-01-01T00:00:00Z');
  for (let round = 0; round < 30 && (await drainRound()); round++) await e.advance(8 * 86_400_000);
  await e.setNow('2200-01-01T00:00:00Z');
  for (let round = 0; round < 30 && (await drainRound()); round++);

  // Every task due by 2200 has finished: the quarantined ones were resumed and drained too.
  const stuck = await e.query<{ id: string; state: string; run_at: Date; error_type: string | null }>(
    `select id, state, run_at, error ->> 'type' as error_type from durabo.tasks
     where state not in ('succeeded', 'failed', 'cancelled') and run_at <= '2200-01-01 00:00:00+00'`,
  );
  expect({ seed, stuck }).toEqual({ seed, stuck: [] });
  await schedulesHealthy();
  const health = await e.one(
    `select (select count(*) from durabo.maintenance_errors where not (job = 'schedules' and sqlstate = 'RP004')) as maintenance_errors,
            (select count(*) from durabo.tasks t where (t.state = 'running') <> exists (select 1 from durabo.leases l where l.task_id = t.id)) as lease_mismatches,
            (select count(*) from durabo.leases l where not exists (select 1 from durabo.tasks t where t.id = l.task_id and t.state = 'running')) as stray_leases,
            (select count(*) from durabo_test.tasks t
              where not t.deleting and t.epoch <> (select count(*) from durabo_test.attempts a where a.task_id = t.id)) as attempt_mismatches,
            (select count(*) from durabo.waits) as open_waits,
            (select count(*) from durabo.budgets where reserved <> 0) as reserved_budgets`,
  );
  expect({ seed, health }).toEqual({
    seed,
    health: { maintenance_errors: '0', lease_mismatches: '0', stray_leases: '0', attempt_mismatches: '0', open_waits: '0', reserved_budgets: '0' },
  });
  const states = await e.query<{ state: string; n: string }>('select state, count(*) as n from durabo_test.tasks group by state order by state');
  console.log(`generative families run ${seed}: calls ${JSON.stringify(tally)}; tasks ${JSON.stringify(states)}; occurrences fired by the schedules left ${fired}`);
  // Not vacuous: every family was accepted at least once.
  for (const name of [
    'enqueue', 'put_queue', 'claim', 'complete', 'spawn', 'send', 'receive', 'patched', 'log_append', 'stream_append',
    'budget_reserve', 'budget_settle', 'transaction_checkpoint', 'continue_as_new', 'put_schedule', 'drain_version', 'put_budget',
    'export_page', 'tick', 'drain',
  ]) {
    expect({ seed, name, accepted: (tally[name]?.accepted ?? 0) > 0 }).toEqual({ seed, name, accepted: true });
  }
});
