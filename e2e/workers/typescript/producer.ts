// Producer scenarios for the e2e tests; each prints one JSON line last.
//
//   node producer.ts rollback|commit|profile|shapes|sqlstates|many|results|migrate|url-settings
//   node producer.ts send <task id> <topic> <payload json> [times]
//   node producer.ts schedules
//   node producer.ts schedules-full

import pg from 'pg';

import { connect, type EnqueueOptions, RipresaError, TaskBoundError, ValueProfileError } from '../../../sdk/typescript/src/index.ts';
import { add, app, closeFx, hold } from './tasks.ts';

const command = process.argv[2];
const out = (value: unknown): void => console.log(JSON.stringify(value));

function failure(err: unknown): { name: string; message: string } {
  return err instanceof Error ? { name: err.name, message: err.message } : { name: typeof err, message: String(err) };
}

async function inTransaction(end: 'rollback' | 'commit'): Promise<void> {
  const client = new pg.Client(app.url);
  await client.connect();
  await client.query('begin');
  const ref = await add.enqueue({ a: 1, b: 2 }, { client });
  const inside = (await client.query<{ state: string }>('select state from ripresa_v1.task($1)', [ref.taskId])).rows[0]?.state;
  const outside = await app.info(ref.taskId); // another connection can't see it yet
  await client.query(end);
  await client.end();
  out({ taskId: ref.taskId, inside, outside: outside?.state ?? null, after: (await app.info(ref.taskId))?.state ?? null });
}

/** Every bad value fails client-side: this app's database can't even be reached. */
async function profile(): Promise<void> {
  const offline = connect('postgresql://nobody@127.0.0.1:1/none');
  const t = offline.task<unknown, unknown>('t', { queue: 'q' }, () => null);
  const deep: unknown[] = [];
  let cur = deep;
  for (let i = 0; i < 64; i += 1) {
    const next: unknown[] = [];
    cur.push(next);
    cur = next;
  }
  const cyclic: Record<string, unknown> = {};
  cyclic.self = cyclic;
  const blowUp = (): never => {
    throw new Error('hostile');
  };
  const cases: Array<[string, unknown, EnqueueOptions?]> = [
    ['throwing getter', { o: Object.defineProperty({}, 'x', { get: blowUp, enumerable: true }) }],
    ['throwing toJSON', { o: { toJSON: blowUp } }],
    ['throwing proxy', { o: new Proxy({}, { get: blowUp, ownKeys: blowUp, getPrototypeOf: blowUp, getOwnPropertyDescriptor: blowUp }) }],
    ['throwing header getter', {}, { headers: Object.defineProperty({}, 'h', { get: blowUp, enumerable: true }) as Record<string, string> }],
    ['bigint', { n: 10n }],
    ['unsafe integer', { n: 2 ** 53 }],
    ['huge fraction', { n: 1e300 }],
    ['NaN', { n: Number.NaN }],
    ['Infinity', [Number.POSITIVE_INFINITY]],
    ['NUL', { s: 'a\u0000b' }],
    ['lone surrogate', { s: '\ud800' }],
    ['Map', { m: new Map() }],
    ['function', { f: () => 1 }],
    ['invalid Date', { d: new Date(Number.NaN) }],
    ['too deep', deep],
    ['circular', cyclic],
    ['too big', Array(4000).fill(1e-300)],
    ['run_at without offset', {}, { runAt: '2030-01-01T00:00:00' }],
    ['run_at before 1970', {}, { runAt: new Date('1969-12-31T23:59:59Z') }],
    ['February 30', {}, { runAt: '2030-02-30T00:00:00Z' }],
    ['hour 24', {}, { runAt: '2030-01-01T24:00:00Z' }],
    ['offset 16 hours', {}, { runAt: '2030-01-01T00:00:00+16:00' }],
    ['past the upper bound by a fraction', {}, { runAt: '9999-12-31T00:00:00.1Z' }],
    ['year 0070', {}, { runAt: '0070-01-01T00:00:00Z' }],
    ['runAt and delayMs', {}, { runAt: new Date(), delayMs: 5 }],
    ['bad queue name', {}, { queue: '-q' }],
    ['idempotency key too long', {}, { idempotencyKey: 'k'.repeat(513) }],
    ['priority', {}, { priority: 40_000 }],
    ['header not a string', {}, { headers: { a: 1 } as unknown as Record<string, string> }],
  ];
  const results = [];
  for (const [name, payload, options] of cases) {
    try {
      await t.enqueue(payload, options);
      results.push({ case: name, accepted: true });
    } catch (err) {
      results.push({ case: name, ...failure(err) });
    }
  }
  out(results);
}

/** Values whose JSON shape is easy to get wrong, enqueued for real and read back as stored. */
async function shapes(): Promise<void> {
  // eslint-disable-next-line no-sparse-arrays
  const sparse = [1, , 3];
  const cases: Array<[string, unknown, EnqueueOptions?]> = [
    ['one hole', new Array(1)],
    ['middle hole', sparse],
    ['nested holes', { a: [, 'x', ,] }],
    ['__proto__ key', JSON.parse('{"__proto__":{"x":1},"y":2}') as unknown],
    ['__proto__ header', {}, { headers: JSON.parse('{"__proto__":"rv","safe":"s"}') as Record<string, string> }],
    ['the upper bound', {}, { runAt: '9999-12-31T00:00:00.000Z' }],
    ['an offset across a month', {}, { runAt: '2030-02-28T23:30:00-01:00' }],
    ['an offset across 1970', {}, { runAt: '1969-12-31T23:30:00.25-01:00' }],
  ];
  const results = [];
  for (const [name, payload, options] of cases) {
    try {
      const ref = await add.enqueue(payload as { a: number; b: number }, options);
      const row = (await app.pool.query('select payload, headers, ripresa.iso(run_at) as run_at from ripresa_test.tasks where id = $1', [ref.taskId])).rows[0] as {
        payload: unknown;
        headers: unknown;
        run_at: string;
      };
      results.push({ case: name, payload: row.payload, headers: row.headers, runAt: row.run_at });
    } catch (err) {
      results.push({ case: name, ...failure(err) });
    }
  }
  out(results);
}

/**
 * Each SQLSTATE the engine documents, raised once by a trigger on ripresa.tasks, against an enqueue
 * on the SDK's pool and on a caller's client in a transaction: what was thrown, and how many times
 * the insert ran.
 */
async function sqlstates(): Promise<void> {
  const admin = new pg.Client(app.url);
  await admin.connect();
  await admin.query('create sequence public.rp_injected');
  const results = [];
  for (const code of ['22023', '22P02', '22P05', '22021', '22003', '22007', '22008', '40001', '40P01']) {
    for (const via of ['pool', 'client'] as const) {
      await admin.query(`create or replace function public.rp_inject() returns trigger language plpgsql as $$
        begin
          if nextval('public.rp_injected') = 1 then raise exception 'injected: %', '${code}' using errcode = '${code}'; end if;
          return new;
        end $$`);
      await admin.query('alter sequence public.rp_injected restart with 1');
      await admin.query('drop trigger if exists rp_inject on ripresa.tasks');
      await admin.query('create trigger rp_inject before insert on ripresa.tasks for each row execute function public.rp_inject()');
      let outcome: Record<string, unknown>;
      const client = new pg.Client(app.url);
      await client.connect();
      try {
        if (via === 'pool') {
          await add.enqueue({ a: 1, b: 1 });
        } else {
          await client.query('begin');
          await add.enqueue({ a: 1, b: 1 }, { client });
          await client.query('commit');
        }
        outcome = { ok: true };
      } catch (err) {
        if (via === 'client') await client.query('rollback');
        outcome = { ...failure(err), sqlstate: (err as { sqlstate?: unknown; code?: unknown }).sqlstate ?? (err as { code?: unknown }).code, profile: err instanceof ValueProfileError };
      } finally {
        await client.end();
      }
      const calls = (await admin.query<{ n: string }>('select case when is_called then last_value else 0 end as n from public.rp_injected')).rows[0]?.n;
      results.push({ code, via, ...outcome, calls: Number(calls) });
    }
  }
  await admin.query('drop trigger rp_inject on ripresa.tasks');
  await admin.end();
  out(results);
}

async function many(): Promise<void> {
  const refs = await app.enqueueMany([
    add.item({ a: 1, b: 1 }, { idempotencyKey: 'k1' }),
    hold.item({ ms: 10 }, { idempotencyKey: 'k2' }),
    add.item({ a: 2, b: 2 }, { idempotencyKey: 'k1' }),
  ]);
  let rejected: unknown = null;
  try {
    await app.enqueueMany([add.item({ a: 3, b: 3 }), { ...add.item({ a: 4, b: 4 }), queue: 'no such queue!' }]);
  } catch (err) {
    rejected = failure(err);
  }
  out({ refs: refs.map((r) => ({ taskId: r.taskId, created: r.created })), rejected, tasks: Number((await app.pool.query('select count(*) from ripresa_test.tasks')).rows[0]?.count) });
}

async function results(): Promise<void> {
  const sum = await (await add.enqueue({ a: 2, b: 5 })).result(20_000);
  const outcome = async (p: Promise<unknown>): Promise<unknown> => p.then((v) => ({ value: v }), (e: unknown) => failure(e));
  const later = await hold.enqueue({ ms: 10 }, { delayMs: 3_600_000 });
  const cancel = await later.cancel();
  const cancelled = await outcome(later.result(5_000));
  const waiting = await hold.enqueue({ ms: 10 }, { delayMs: 3_600_000 });
  const timeout = await outcome(waiting.result(300));
  const info = await waiting.info();
  out({ sum, cancel, cancelled, timeout, info: { state: info?.state, queue: info?.queue, task: info?.task } });
}

async function migrate(): Promise<void> {
  try {
    out({ installed: await app.migrate() });
  } catch (err) {
    const sqlstate = err instanceof ValueProfileError ? err.sqlstate : undefined;
    out({ error: failure(err), ripresa: err instanceof RipresaError, ...(sqlstate === undefined ? {} : { sqlstate }) });
  }
}

/**
 * A value PostgreSQL's input decoding refuses, and quotes in its message, through a caller's
 * connection: a trigger casts the payload's `a` to uuid. Prints what the caller got.
 */
async function quoted(): Promise<void> {
  const admin = new pg.Client(app.url);
  await admin.connect();
  await admin.query("create function public.rp_decode() returns trigger language plpgsql as $$ begin perform (new.payload->>'a')::uuid; return new; end $$");
  await admin.query('create trigger rp_decode before insert on ripresa.tasks for each row execute function public.rp_decode()');
  const client = new pg.Client(app.url);
  await client.connect();
  try {
    await client.query('begin');
    await add.enqueue({ a: process.argv[3] ?? 'malformed' } as unknown as { a: number; b: number }, { client });
    out({ ok: true });
  } catch (err) {
    const e = err as Error & { sqlstate?: string; cause?: unknown };
    out({ ...failure(err), sqlstate: e.sqlstate, profile: err instanceof ValueProfileError, stack: e.stack, cause: e.cause === undefined ? null : String(e.cause) });
  } finally {
    await client.query('rollback');
    await client.end();
    await admin.query('drop trigger rp_decode on ripresa.tasks');
    await admin.query('drop function public.rp_decode()');
    await admin.end();
  }
}

/**
 * The URL's own settings in `pg` (README, Connections): connect refuses each, before any connection.
 * Also prints the password node-postgres itself would use for `pg.password` under a URL without one.
 */
async function urlSettings(): Promise<void> {
  const url = new URL(app.url);
  url.password = '';
  const bare = url.toString();
  const cases: Array<[string, unknown]> = [['password', () => 'secret'], ['password', 'secret'], ['user', 'u'], ['host', 'h'], ['port', 5432], ['database', 'd']];
  const refused: Array<{ key: string; name: string; message: string }> = [];
  for (const [key, value] of cases) {
    try {
      connect({ url: bare, pg: { [key]: value } as never });
      refused.push({ key, name: 'accepted', message: '' });
    } catch (err) {
      refused.push({ key, ...failure(err) });
    }
  }
  const plain = new pg.Client({ connectionString: bare, password: 'secret' }) as unknown as { connectionParameters: { password: unknown } };
  out({ refused, nodePostgresPassword: plain.connectionParameters.password ?? null });
}

/**
 * app.send to a task: first inside a transaction that rolls back, then `times` times (default 1).
 * Prints each result, or the error's name, message and (a TaskBoundError's) bound.
 */
async function send(): Promise<void> {
  const [target = '', topic = '', body = 'null', times = '1'] = process.argv.slice(3);
  const payload = JSON.parse(body) as unknown;
  const failed = (err: unknown): unknown => ({ ...failure(err), bound: err instanceof TaskBoundError ? err.bound : null });
  const client = new pg.Client(app.url);
  await client.connect();
  await client.query('begin');
  const rolledBack = await app.send(target, topic, payload, { client }).catch(failed);
  await client.query('rollback');
  await client.end();
  const results: unknown[] = [];
  for (let i = 0; i < Number(times); i += 1) results.push(await app.send({ taskId: target }, topic, payload).catch(failed));
  out({ rolledBack, results });
}

/** Every schedule call of the App, in order: prints what each returned, or the error's name and message. */
async function schedules(): Promise<void> {
  const tried = async (call: () => Promise<unknown>): Promise<unknown> => {
    try {
      return await call();
    } catch (err) {
      return failure(err);
    }
  };
  const times = (list: Array<{ fireAt: Date; localTime: string }>): string[][] => list.map((t) => [t.fireAt.toISOString(), t.localTime]);
  const nightly = { cron: '0 3 * * *', timeZone: 'europe/berlin', task: add, payload: { a: 1, b: 2 } };
  const r: Record<string, unknown> = {};
  r.created = await app.putSchedule('nightly', nightly);
  r.unchanged = await app.putSchedule('nightly', nightly);
  r.updated = await app.putSchedule('nightly', { ...nightly, payload: { a: 2, b: 2 }, options: { priority: 5 } });
  const info = await app.schedule('nightly');
  r.info = info === null ? null : { state: info.state, owner: info.owner, spec: info.spec, fired: info.fired, next: info.nextFireAt };
  if (info !== null) {
    // The stored spec is putSchedule's shape: passed back, unchanged; copied, the same spec.
    r.roundTrip = await app.putSchedule('nightly', info.spec);
    r.copied = await app.putSchedule('nightly_copy', info.spec);
    r.copySpec = (await app.schedule('nightly_copy'))?.spec ?? null;
    r.listedSpec = (await app.schedules()).find((s) => s.name === 'nightly')?.spec ?? null;
    await app.deleteSchedule('nightly_copy');
  }
  r.missing = await app.schedule('nope');
  r.preview = times(await app.previewSchedule({ cron: '30 2 * * *', timeZone: 'America/New_York' }, { count: 3, after: '2030-03-09T00:00:00Z' }));
  r.next = times(await app.nextFireTimes('nightly', 2));
  r.reconciled = await app.reconcileSchedules('app-1', { a: { everyMs: 60_000, task: add }, b: { cron: '@hourly', task: 'elsewhere', queue: 'other' } });
  r.reconciledAgain = await app.reconcileSchedules('app-1', { a: { everyMs: 60_000, task: add } });
  r.owned = (await app.schedules('app-1')).map((s) => [s.name, s.owner]);
  r.all = (await app.schedules()).map((s) => s.name);
  r.conflict = await app.putSchedule('a', { everyMs: 60_000, task: add });
  r.deleted = await app.deleteSchedule('nightly', { reason: 'the e2e test' });
  r.deletedAgain = await app.deleteSchedule('nightly');
  r.both = await tried(() => app.putSchedule('x', { cron: '* * * * *', everyMs: 1000, task: add } as never));
  r.refused = await tried(() => app.putSchedule('x', { cron: '5/15 * * * *', task: add }));
  r.byName = await tried(() => app.putSchedule('x', { cron: '@daily', task: 'elsewhere' }));
  out(r);
}

/** A task whose codec stores its Date as ISO text, with a tag: a schedule stores the encoded payload. */
const stamped = app.task<{ at: Date; n: number }, null>('stamped', {
  queue: 'stamps',
  version: 3,
  codec: {
    encode: (p) => ({ at: p.at.toISOString(), n: p.n, v: 1 }),
    decode: (json) => {
      const j = json as { at: string; n: number };
      return { at: new Date(j.at), n: j.n };
    },
  },
}, () => null);

/**
 * Review 7's N4: a definition with every field, by interval and by cron; what schedule() returns and
 * putting it back; then putSchedule, reconcileSchedules and deleteSchedule on a client, rolled back.
 */
async function schedulesFull(): Promise<void> {
  const every = {
    everyMs: 90_000,
    anchor: '2030-01-01T00:00:30+01:00',
    timeZone: 'Europe/Rome',
    missed: 'catch_up',
    catchUpMax: 7,
    graceMs: 5_000,
    overlap: 'queue_one',
    task: stamped,
    payload: { at: new Date('2030-05-06T07:08:09.010Z'), n: 4 },
    options: {
      priority: -3,
      maxAttempts: 9,
      retry: { kind: 'exponential', baseMs: 250, factor: 3, maxMs: 60_000, jitter: 0.25 },
      headers: { traceparent: '00-abc-01', tenant: 't1' },
      deadlines: { startMs: 1_000, runMs: 2_000, progressMs: 3_000, totalMs: 4_000 },
    },
  } as const;
  const cron = {
    cron: '*/15 9-17 * * mon-fri',
    timeZone: 'America/New_York',
    missed: 'skip',
    graceMs: 120_000,
    overlap: 'skip',
    task: 'elsewhere',
    queue: 'other',
    payload: { raw: [1, 'two', null] },
    options: { priority: 7, maxAttempts: 2, retry: { kind: 'fixed', delayMs: 1_500 }, handlerVersion: 4, headers: { a: 'b' }, deadlines: { totalMs: 86_400_000 } },
  } as const;
  const r: Record<string, unknown> = {};
  r.every = await app.putSchedule('every_field', every);
  r.cron = await app.putSchedule('cron_field', cron);
  for (const name of ['every_field', 'cron_field']) {
    const spec = (await app.schedule(name))?.spec ?? null;
    r[`${name}_spec`] = spec;
    r[`${name}_again`] = spec === null ? null : await app.putSchedule(name, spec);
  }
  const client = new pg.Client(app.url);
  await client.connect();
  const count = async (names: string[]): Promise<number> =>
    (await client.query<{ n: number }>('select count(*)::int as n from ripresa.schedules where name = any($1)', [names])).rows[0]?.n ?? -1;
  await client.query('begin');
  r.putInTx = await app.putSchedule('rolled_back', cron, { client });
  r.reconcileInTx = await app.reconcileSchedules('tx_owner', { tx_a: every }, { client });
  r.seenInTx = await count(['rolled_back', 'tx_a']);
  await client.query('rollback');
  r.seenAfter = await count(['rolled_back', 'tx_a']);
  await client.query('begin');
  r.deleteInTx = await app.deleteSchedule('cron_field', { client, reason: 'rolled back' });
  r.goneInTx = await count(['cron_field']);
  await client.query('rollback');
  r.keptAfter = (await app.schedule('cron_field'))?.name ?? null;
  await client.end();
  out(r);
}

const commands: Record<string, () => Promise<void>> = {
  quoted,
  rollback: () => inTransaction('rollback'),
  commit: () => inTransaction('commit'),
  profile,
  shapes,
  sqlstates,
  many,
  results,
  migrate,
  'url-settings': urlSettings,
  send,
  schedules,
  'schedules-full': schedulesFull,
};
const run = command === undefined ? undefined : commands[command];
if (run === undefined) {
  console.error(`usage: node producer.ts ${Object.keys(commands).join('|')}`);
  process.exit(64);
}
await run();
await app.close();
await closeFx();
