// Rate limits' bucket (E09, contract: "Flow control (E09)", "Rate limits"; docs/design/rate-limits.md
// sections 1, 4 and 5; sql/ripresa/780_flow_rates.sql): GCRA in numeric, the interval rounded up
// exactly, available tokens clamped before any cast, the take on the locked row, shards, and
// put_queue's six options. The take is driven here by ripresa.flow_rate_take at explicit times
// (microseconds after BASE), the claim's own path by rates.e2e.ts.

import { expect, test } from '../../fixtures/index.ts';
import { Engine, sqlError } from '../engine/helpers.ts';

const BASE = '2030-01-01T00:00:00Z';

/** The places a resolved expression names type double precision (701) or real (700) in a parse-tree dump. */
function floatNodes(dump: string): string[] {
  return dump.match(/:(?:op|func)?(?:result|const|param|var)?type 70[01]\b/g) ?? [];
}

test.describe("rate limits: round 2's item 0 (Astra's review of round 1)", () => {
  test("B1: no expression on the take's path resolves to double precision: every SQL function's inlined body, and every statement the plpgsql ones run", { timeout: 120_000 }, async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { rate_limit: 2, rate_interval_ms: 1000, rate_burst: 2, rate_limit_per_key: 1, rate_burst_per_key: 1 });
    // Held tasks for the admission to walk: the claims park the third and the key's second.
    for (let i = 0; i < 3; i++) await e.enqueue('q', 'job', i, { concurrency_key: 'k' });
    await e.claim('q', { limit: 3 });

    // The SQL functions, each over a table's columns so the planner inlines what it can and shows it.
    const sqlFns = await e.query<{ f: string; name: string; types: string[] }>(
      `select p.oid::regprocedure::text as f, p.proname as name,
              array(select format_type(t, null) from unnest(p.proargtypes) as t) as types
       from pg_proc as p join pg_language as l on l.oid = p.prolang
       where p.pronamespace = 'ripresa'::regnamespace and p.proname like 'flow\\_rate\\_%' and l.lanname = 'sql'
       order by 1`);
    expect(sqlFns.map((f) => f.name)).toEqual(expect.arrayContaining(['flow_rate_t', 'flow_rate_time', 'flow_rate_next', 'flow_rate_tokens', 'flow_rate_allows', 'flow_rate_us']));
    for (const f of sqlFns) {
      const cols = f.types.map((t, i) => `c${i} ${t}`).join(', ');
      await e.query(`create temp table args_${f.name} (${cols})`);
      const rows = await e.query<{ 'QUERY PLAN': string }>(
        `explain (verbose, costs off) select ripresa.${f.name}(${f.types.map((_, i) => `c${i}`).join(', ')}) from args_${f.name}`);
      const plan = rows.map((r) => r['QUERY PLAN']).join('\n');
      expect(plan, f.f).not.toMatch(/double precision|float8|\breal\b|mul_d_interval/);
    }
    // The detector sees round 1's conversion.
    const old = await e.query<{ 'QUERY PLAN': string }>(
      "explain (verbose, costs off) select c0::bigint * interval '1 microsecond' from args_flow_rate_time");
    expect(old.map((r) => r['QUERY PLAN']).join('\n')).toMatch(/double precision/);

    // The plpgsql functions, driven through every statement of the take, the state, the room and the
    // admission in a fresh session, with each statement's parse tree (implicit casts included) sent
    // to the client: plpgsql parses a statement on its first run in a session.
    const p = await Engine.open(db);
    const dumps: string[] = [];
    // The dump is the message's detail; its context's first line names the function whose statement
    // it is. Statements of triggers the admission's task update fires (E07's wake, say) aren't the
    // take's path and are left out.
    p.client.on('notice', (msg: { message?: string | undefined; detail?: string | undefined; where?: string | undefined }) => {
      if (!msg.message?.includes('parse tree')) return;
      const inner = (msg.where ?? '').split('\n')[0] ?? '';
      if (inner === '' || /flow_rate_/.test(inner)) dumps.push(`${inner}\n${msg.detail ?? ''}`);
    });
    await p.query('set debug_pretty_print = off');
    await p.query('set debug_print_parse = on');
    await p.query('set client_min_messages = log');
    const at = (s: number): string => `timestamptz '2030-01-01T00:00:00Z' + interval '${s} seconds'`;
    await p.query(`select ripresa.flow_rate_take('q', null, ${at(10)}), ripresa.flow_rate_take('q', null, ${at(10)}),
                          ripresa.flow_rate_take('q', null, ${at(10)}), ripresa.flow_rate_take('q', 'fresh', ${at(10)})`);
    await p.query(`select * from ripresa.flow_rate_state('q', '', 2, 1000, 2, ${at(10)})`);
    await p.query(`select * from ripresa.flow_rate_state('q', 'none', 2, 1000, 2, ${at(10)})`);
    await p.query(`select * from ripresa.flow_rate_room('q', '', 2, 1000, 2, ${at(20)})`);
    await p.query(`select ripresa.flow_rate_admit('q', '', ${at(30)}, 100), ripresa.flow_rate_admit('q', 'k', ${at(30)}, 100)`);
    await p.query(`select ripresa.flow_rate_claim('q', 'k', 2, 1000, 2, 1, null, 1, ${at(40)})`);
    await p.query('set client_min_messages = notice');
    const all = dumps.join('\n');
    // The trace covers the plpgsql bodies: their bucket statements and their numeric arithmetic.
    expect(dumps.length).toBeGreaterThan(20);
    expect(all).toMatch(/:opresulttype 1700\b/);
    expect(dumps.filter((d) => floatNodes(d).length > 0).map((d) => d.slice(0, 200))).toEqual([]);
    // The detector sees a double: round 1's conversion, traced the same way.
    dumps.length = 0;
    await p.query('set client_min_messages = log');
    await p.query("select 5::bigint * interval '1 microsecond'");
    await p.query('set client_min_messages = notice');
    expect(floatNodes(dumps.join('\n')).length).toBeGreaterThan(0);
    // And the values: the conversion is exact to the microsecond, rounded up.
    expect(await e.one(`select to_char(ripresa.flow_rate_time(1893456000000000.000001) at time zone 'UTC', 'YYYY-MM-DD HH24:MI:SS.US') as a,
                               to_char(ripresa.flow_rate_time(1893459599999999) at time zone 'UTC', 'YYYY-MM-DD HH24:MI:SS.US') as b,
                               to_char(ripresa.flow_rate_time(-1.5) at time zone 'UTC', 'YYYY-MM-DD HH24:MI:SS.US') as c`))
      .toEqual({ a: '2030-01-01 00:00:00.000001', b: '2030-01-01 00:59:59.999999', c: '1969-12-31 23:59:59.999999' });
  });

  test("S2: each of the six rate settings is audited when set, changed and removed; a call that changes nothing writes no row", async ({ db }) => {
    const e = await Engine.open(db);
    const audits = async (): Promise<unknown[]> => (await e.query<{ c: unknown }>(
      "select details -> 'changes' as c from ripresa.audit where action = 'put_queue' and details ->> 'queue' = 'q' order by at, id")).map((r) => r.c);
    await e.putQueue('q', {});
    const ch = (name: string, from: unknown, to: unknown): Record<string, unknown> => ({ [name]: { from, to } });
    for (const sfx of ['', '_per_key']) {
      const [limit, interval, burst] = [`rate_limit${sfx}`, `rate_interval_ms${sfx}`, `rate_burst${sfx}`];
      const start = (await audits()).length;
      const steps: [Record<string, unknown>, Record<string, unknown> | null][] = [
        [{ [limit]: 5 }, ch(limit, null, 5)],
        [{ [interval]: 500 }, ch(interval, null, 500)],
        [{ [burst]: 3 }, ch(burst, null, 3)],
        [{ [limit]: 6 }, ch(limit, 5, 6)],
        [{ [interval]: 600 }, ch(interval, 500, 600)],
        [{ [burst]: 4 }, ch(burst, 3, 4)],
        // Nothing changes: no row.
        [{ [limit]: 6, [interval]: 600, [burst]: 4 }, null],
        [{}, null],
        [{ [interval]: null }, ch(interval, 600, null)],
        [{ [burst]: null }, ch(burst, 4, null)],
        [{ [interval]: 700, [burst]: 2 }, { ...ch(interval, null, 700), ...ch(burst, null, 2) }],
        // Removing the rate removes its interval and burst with it.
        [{ [limit]: null }, { ...ch(limit, 6, null), ...ch(interval, 700, null), ...ch(burst, 2, null) }],
        [{ [limit]: null }, null],
      ];
      for (const [options, change] of steps) {
        const before = (await audits()).length;
        // Each row at its own time: the rows order by (at, id), and two uuidv7 ids made in one
        // millisecond of the real clock under a frozen test clock compare by their random bits.
        await e.advance(1);
        await e.putQueue('q', options);
        const after = await audits();
        expect(after.length - before, JSON.stringify(options)).toBe(change === null ? 0 : 1);
        if (change !== null) expect(after[after.length - 1], JSON.stringify(options)).toEqual(change);
      }
      expect((await audits()).length - start).toBe(steps.filter(([, c]) => c !== null).length);
    }
  });
});

const DAY_MS = 86_400_000;

/** One take of queue `queue`'s own bucket (key null) or key `key`'s, at BASE + `us` µs. */
async function take(e: Engine, us: number | string, key: string | null = null, queue = 'q'): Promise<string> {
  const row = await e.one<{ r: string }>(
    `select ripresa.flow_rate_take($1, $2, timestamptz '${BASE}' + $3::bigint * interval '1 microsecond') as r`,
    [queue, key, String(us)],
  );
  return row.r;
}

/** The bucket's available tokens and its next token time, in µs after BASE (null: a token now). */
async function state(e: Engine, us: number | string, key: string | null = null, queue = 'q'): Promise<{ tokens: number; next: string | null }> {
  const row = await e.one<{ tokens: number; next: string | null }>(
    `select s.tokens, (ripresa.flow_rate_us(s.next_token_at) - ripresa.flow_rate_us(timestamptz '${BASE}'))::text as next
     from ripresa.queues as q,
          ripresa.flow_rate_state(q.name, coalesce($2, ''),
            case when $2::text is null then q.rate_limit else q.rate_limit_per_key end,
            case when $2::text is null then q.rate_interval_ms else q.rate_interval_ms_per_key end,
            case when $2::text is null then q.rate_burst else q.rate_burst_per_key end,
            timestamptz '${BASE}' + $3::bigint * interval '1 microsecond') as s
     where q.name = $1`,
    [queue, key, String(us)],
  );
  return { tokens: row.tokens, next: row.next === null ? null : row.next.replace(/\.0+$/, '') };
}

/** The shards' tat, in µs after BASE, by shard. */
async function tats(e: Engine, key = '', queue = 'q'): Promise<string[]> {
  const rows = await e.query<{ tat: string }>(
    `select (r.tat - ripresa.flow_rate_us(timestamptz '${BASE}'))::text as tat from ripresa.flow_rates as r
     where r.queue = $1 and r.key = $2 order by r.shard`,
    [queue, key],
  );
  return rows.map((r) => r.tat.replace(/\.0+$/, ''));
}

test.describe('rate limits: the bucket', () => {
  test('T is the integer ceiling of I·10¹²/L at scale 12, never below the exact interval and less than 10⁻¹² µs a start above it', async ({ db }) => {
    const e = await Engine.open(db);
    const cases: [number, number, string | null][] = [
      [13, DAY_MS, '6646153846.153846153847'],
      [430, DAY_MS, '200930232.558139534884'],
      [7, 3_600_000, null],
      [3, 1000, '333333.333333333334'],
      [1, DAY_MS, '86400000000.000000000000'],
      [1, 1, '1000.000000000000'],
      [1_000_000, DAY_MS, '86400.000000000000'],
      [1_000_000, 1, '0.001000000000'],
    ];
    for (const [l, ms, exact] of cases) {
      // The bound is compared multiplied out, in numeric: L·T ≥ I and L·T − I < L·10⁻¹².
      const r = await e.one<{ t: string; scale: number; covers: boolean; tight: boolean }>(
        `select t::text, scale(t) as scale, $1::numeric * t >= $2::numeric * 1000 as covers,
                $1::numeric * t - $2::numeric * 1000 < $1::numeric * 0.000000000001 as tight
         from ripresa.flow_rate_t($1, $2) as t`,
        [l, ms],
      );
      expect(r, `${l} per ${ms} ms`).toMatchObject({ scale: 12, covers: true, tight: true });
      if (exact !== null) expect(r.t, `${l} per ${ms} ms`).toBe(exact);
    }
  });

  test('430 a day, burst 2: two takes at creation, then each take allowed at ceil(k·T) µs and refused 1 µs before', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { rate_limit: 430, rate_interval_ms: DAY_MS, rate_burst: 2 });
    expect(await take(e, 0)).toBe('taken');
    expect(await take(e, 0)).toBe('taken');
    expect(await take(e, 0)).toBe('held');
    for (let k = 1; k <= 3; k++) {
      const at = (await e.one<{ at: string }>('select ceil($1 * ripresa.flow_rate_t(430, $2))::text as at', [k, DAY_MS])).at;
      expect(await take(e, (BigInt(at) - 1n).toString()), `k = ${k}, 1 µs early`).toBe('held');
      expect(await state(e, (BigInt(at) - 1n).toString()), `k = ${k}`).toEqual({ tokens: 0, next: at });
      expect(await take(e, at), `k = ${k}`).toBe('taken');
    }
  });

  test("Astra's long trace in closed form: the k = 204,762,130th fence and the window bound, multiplied out", async ({ db }) => {
    const e = await Engine.open(db);
    // 430 a day, burst 2, created at 0: two starts at 0, then the k-th at ceil(k·T). In the window
    // [0, w] ending at the k-th fence, k + 2 starts, bounded by L·w/I + burst, compared as
    // (k + 2)·I ≤ L·w + burst·I. Round 2's T, the ceiling divided by 10¹², is 1 µs short.
    const r = await e.one<{ fence: string; holds: boolean; old_fence: string; old_holds: boolean }>(
      `with c as (select 204762130::numeric as k, 430::numeric as l, 86400000000::numeric as i, 2 as burst,
                         ripresa.flow_rate_t(430, 86400000) as t),
            o as (select (div(i * 1000000000000, l) + (mod(i * 1000000000000, l) > 0)::int) / 1000000000000 as t_old from c)
       select ceil(k * t)::text as fence, (k + 2) * i <= l * ceil(k * t) + burst * i as holds,
              ceil(k * t_old)::text as old_fence, (k + 2) * i <= l * ceil(k * t_old) + burst * i as old_holds
       from c, o`,
    );
    // 476,191 days is 41,142,902,400,000,000 µs: round 2's fence falls 1 µs short of it.
    expect(r).toEqual({ fence: '41142902400000001', holds: true, old_fence: '41142902399999999', old_holds: false });
  });

  test('3 a second for 300,000 takes on a clock advanced 1 s per 3 takes: each allowed only at or after its exact time, tat within 10⁻⁶ µs', async ({ db }) => {
    const e = await Engine.open(db);
    // GCRA with the build's own helpers, burst 3, created at 0. Take k is scheduled at floor(k / 3)
    // seconds and made then, or at the first microsecond the bucket allows it. Its exact time is
    // (k − 2)/3 s: it must never come before it, and never more than 1 µs after the later of it and
    // its schedule (T is rounded up by less than 10⁻¹² µs).
    const r = await e.one<{ n: string; early: string; late: string; refused_before: string; drift: string }>(
      `with recursive c as (select ripresa.flow_rate_t(3, 1000) as t),
       run (k, at, tat, early, late, refused_before) as (
         select -1::bigint, 0::numeric, 0::numeric, 0::bigint, 0::bigint, 0::bigint
         union all
         select x.k, x.at, greatest(r.tat, x.at) + c.t,
                r.early + (x.at * 3 < (x.k - 2) * 1000000)::int,
                r.late + (x.at > greatest(x.sched, ceil((x.k - 2) * 1000000 / 3.0)) + 1)::int,
                r.refused_before + (x.at > x.sched and ripresa.flow_rate_allows(r.tat, x.at - 1, c.t, 3))::int
         from run as r, c,
              lateral (select r.k + 1 as k, (r.k + 1) / 3 * 1000000 as sched) as s,
              lateral (select s.k, s.sched,
                              case when ripresa.flow_rate_allows(r.tat, s.sched, c.t, 3) then s.sched::numeric
                                   else ceil(r.tat - 2 * c.t) end as at) as x
         where r.k < 299999)
       select count(*)::text as n, max(early)::text as early, max(late)::text as late,
              max(refused_before)::text as refused_before,
              (select (tat - 100000000000)::text from run where k = 299999) as drift
       from run where k >= 0`,
    );
    expect(r).toMatchObject({ n: '300000', early: '0', late: '0', refused_before: '0' });
    expect(Number(r.drift)).toBeGreaterThanOrEqual(0);
    expect(Number(r.drift)).toBeLessThan(1e-6);
  });

  test('the extreme settings compute tokens and next token times without error', async ({ db }) => {
    const e = await Engine.open(db);
    const settings: [number, number, number][] = [
      [1, 1, 1], [1, DAY_MS, 1], [1_000_000, 1, 1_000_000], [1_000_000, DAY_MS, 1_000_000], [1, DAY_MS, 1_000_000], [1_000_000, 1, 1],
    ];
    for (const [l, ms, burst] of settings) {
      const name = `x${l}_${ms}_${burst}`;
      await e.putQueue(name, { rate_limit: l, rate_interval_ms: ms, rate_burst: burst });
      expect(await state(e, 0, null, name), name).toEqual({ tokens: burst, next: null });
      expect(await take(e, 0, null, name), name).toBe('taken');
      const s = await state(e, 0, null, name);
      expect(s.tokens, name).toBe(burst - 1);
      // A full burst spent by hand on every shard: no token, the next one no earlier than now.
      await e.query(
        `update ripresa.flow_rates as r
         set tat = r.tat + ripresa.flow_rate_t($2::int, $3::int) * $5::int * ripresa.flow_rate_share($4::int, $5::int, r.shard)
         where r.queue = $1`,
        [name, l, ms, burst, (await e.one<{ s: number }>('select ripresa.flow_rate_shards($1, $2, $3) as s', [l, ms, burst])).s],
      );
      const spent = await state(e, 0, null, name);
      expect(spent.tokens, name).toBe(0);
      expect(Number(spent.next ?? '0'), name).toBeGreaterThan(0);
    }
  });

  test("a debt far above the new burst after a raise is 0 tokens, not an overflow (Astra's S2)", async ({ db }) => {
    const e = await Engine.open(db);
    // One token spent at 1 a day: debt 86,400,000,000 µs.
    await e.putQueue('q', { rate_limit: 1, rate_interval_ms: DAY_MS, rate_burst: 1 });
    expect(await take(e, 0)).toBe('taken');
    // Raised to 1,000,000 a ms with burst 1 (one shard): 0 tokens, the next a day ahead, and the
    // start allowed then.
    await e.putQueue('q', { rate_limit: 1_000_000, rate_interval_ms: 1, rate_burst: 1 });
    expect(await state(e, 0)).toEqual({ tokens: 0, next: '86400000000' });
    expect(await take(e, 86_400_000_000 - 1)).toBe('held');
    expect(await take(e, 86_400_000_000)).toBe('taken');

    // The same raise with burst 1,000,000: eight shards. Shard 0 keeps its debt, clamped to 0 of its
    // 125,000; the seven shards the raise adds start full (a change that adds shards is a new
    // burst, design section 5).
    await e.putQueue('r', { rate_limit: 1, rate_interval_ms: DAY_MS, rate_burst: 1 });
    expect(await take(e, 0, null, 'r')).toBe('taken');
    await e.putQueue('r', { rate_limit: 1_000_000, rate_interval_ms: 1, rate_burst: 1_000_000 });
    expect(await state(e, 0, null, 'r')).toEqual({ tokens: 875_000, next: null });
    expect(await tats(e, '', 'r')).toEqual(['86400000000']);

    // The reverse: 1,000,000 a ms with its whole burst spent, lowered to 1 a day, burst 1: 0 tokens
    // until the old debt clears, then 1, never more than the new burst.
    await e.putQueue('s', { rate_limit: 1_000_000, rate_interval_ms: 1, rate_burst: 1_000_000 });
    expect(await take(e, 0, null, 's')).toBe('taken');
    // Every shard's 125,000 tokens spent by hand: 1,000 µs of debt at 0.008 µs a token.
    await e.query(`update ripresa.flow_rates as r set tat = ripresa.flow_rate_us(timestamptz '${BASE}') + 1000 where r.queue = 's'`);
    await e.putQueue('s', { rate_limit: 1, rate_interval_ms: DAY_MS, rate_burst: 1 });
    expect(await state(e, 0, null, 's')).toEqual({ tokens: 0, next: '1000' });
    expect(await state(e, 999, null, 's')).toEqual({ tokens: 0, next: '1000' });
    expect(await state(e, 1000, null, 's')).toEqual({ tokens: 1, next: null });
    expect(await state(e, 86_400_000_000_000, null, 's')).toEqual({ tokens: 1, next: null });
  });

  test('a clock stepped back after a take shows 0 tokens, not -1, keeps tat, and allows the next start when it passes the old tat', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { rate_limit: 1, rate_burst: 1 });
    expect(await take(e, 1_000_000)).toBe('taken');
    expect(await tats(e)).toEqual(['2000000']);
    expect(await state(e, 0)).toEqual({ tokens: 0, next: '2000000' });
    expect(await take(e, 0)).toBe('held');
    expect(await tats(e)).toEqual(['2000000']);
    expect(await take(e, 1_999_999)).toBe('held');
    expect(await take(e, 2_000_000)).toBe('taken');
  });

  test('burst then rate: 10 a second, burst 5: five takes at once, then one each 100 ms', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { rate_limit: 10, rate_burst: 5 });
    const at0 = [];
    for (let i = 0; i < 6; i++) at0.push(await take(e, 0));
    expect(at0).toEqual(['taken', 'taken', 'taken', 'taken', 'taken', 'held']);
    expect(await state(e, 0)).toEqual({ tokens: 0, next: '100000' });
    for (let k = 1; k <= 5; k++) {
      expect(await take(e, k * 100_000 - 1), `k = ${k}`).toBe('held');
      expect(await take(e, k * 100_000), `k = ${k}`).toBe('taken');
      expect(await take(e, k * 100_000), `k = ${k}`).toBe('held');
    }
    // An idle spell refills to the burst, never past it.
    expect(await state(e, 60_000_000)).toEqual({ tokens: 5, next: null });
  });

  test('a fast bucket is sharded, each shard a share of the burst, and its next token time is the earliest shard\'s', async ({ db }) => {
    const e = await Engine.open(db);
    // 1,000 a second: S = clamp(ceil(1000 / 100), 1, least(8, 1000)) = 8, 125 tokens each, T·S = 8 ms.
    await e.putQueue('q', { rate_limit: 1000 });
    const counts = await e.one<{ taken: number; held: number }>(
      `select count(*) filter (where r = 'taken')::int as taken, count(*) filter (where r = 'held')::int as held
       from (select ripresa.flow_rate_take('q', null, timestamptz '${BASE}') as r from generate_series(1, 1001)) as g`,
    );
    expect(counts).toEqual({ taken: 1000, held: 1 });
    expect(await tats(e)).toEqual(Array(8).fill('1000000'));
    // Each shard's next token: tat − (125 − 1)·8,000 µs = 8,000 µs.
    expect(await state(e, 0)).toEqual({ tokens: 0, next: '8000' });
    // Distinct debts: the earliest shard's time, never one arbitrary shard's.
    await e.query("update ripresa.flow_rates as r set tat = r.tat + (8 - r.shard) * 1000 where r.queue = 'q'");
    // Shard 7 is 1,000 µs behind the others: 1,001,000 − 992,000.
    expect(await state(e, 0)).toEqual({ tokens: 0, next: '9000' });
    // A lowered rate reads fewer shards: those past S are ignored, their debt kept. 100 a second:
    // one shard, T = 10,000 µs; shard 0's tat 1,008,000 − 99·10,000.
    await e.putQueue('q', { rate_limit: 100, rate_burst: 100 });
    expect((await tats(e)).length).toBe(8);
    expect(await state(e, 0)).toEqual({ tokens: 0, next: '18000' });
  });

  test('isolation: a take whose REPEATABLE READ snapshot predates another take raises 40001; READ COMMITTED decides from the new tat; a locked bucket leaves the head', async ({ db }) => {
    const a = await Engine.open(db);
    const b = await Engine.open(db);
    await a.putQueue('q', { rate_limit: 1, rate_burst: 2 });
    expect(await take(a, 0)).toBe('taken');
    for (const level of ['repeatable read', 'serializable']) {
      await a.query(`delete from ripresa.flow_rates`);
      expect(await take(a, 0)).toBe('taken');
      await a.query(`begin isolation level ${level}`);
      await a.query('select 1 from ripresa.queues limit 1');
      expect(await take(b, 0)).toBe('taken');
      const err = await sqlError(take(a, 0));
      expect(err?.code, level).toBe('40001');
      await a.query('rollback');
    }
    await a.query(`delete from ripresa.flow_rates`);
    expect(await take(a, 0)).toBe('taken');
    await a.query('begin isolation level read committed');
    await a.query('select 1 from ripresa.queues limit 1');
    expect(await take(b, 0)).toBe('taken');
    // Not 'taken' from the stale one-token tat: the lock returns the latest version.
    expect(await take(a, 0)).toBe('held');
    await a.query('rollback');

    // A bucket another transaction holds is busy: the claim leaves the task ready, not held.
    await b.query('begin');
    expect(await take(b, 10_000_000)).toBe('taken');
    expect(await take(a, 10_000_000)).toBe('busy');
    await b.query('rollback');
    // A rolled-back take spent nothing.
    expect(await take(a, 10_000_000)).toBe('taken');
    expect(await take(a, 10_000_000)).toBe('taken');

    // put_queue changing a rate at REPEATABLE READ succeeds (it touches no bucket), and the next
    // take uses it.
    await a.query('begin isolation level repeatable read');
    await a.putQueue('q', { rate_limit: 1000, rate_burst: 1 });
    await a.query('commit');
    // T = 1,000 µs now, burst 1; the old takes left tat at 12 s.
    expect(await take(b, 11_999_999)).toBe('held');
    expect(await take(b, 12_000_000)).toBe('taken');
  });

  test("put_queue's rate options: defaults returned, 22023 for an interval or burst without a rate or out of range, removal clears them", async ({ db }) => {
    const e = await Engine.open(db);
    expect(await e.putQueue('q', { rate_limit: 5 })).toMatchObject({ rate_limit: 5, rate_interval_ms: 1000, rate_burst: 5 });
    expect(await e.putQueue('q', { rate_limit_per_key: 2, rate_interval_ms_per_key: 60_000 }))
      .toMatchObject({ rate_limit: 5, rate_limit_per_key: 2, rate_interval_ms_per_key: 60_000, rate_burst_per_key: 2 });
    // The defaults stay defaults: a raised rate raises the burst it defaults to.
    expect(await e.putQueue('q', { rate_limit: 7 })).toMatchObject({ rate_limit: 7, rate_burst: 7 });
    const bad: Record<string, unknown>[] = [
      { rate_limit: 0 }, { rate_limit: 1_000_001 }, { rate_limit: 1.5 }, { rate_limit: '3' },
      { rate_interval_ms: 0 }, { rate_interval_ms: 86_400_001 }, { rate_burst: 0 }, { rate_burst: 1_000_001 },
      { rate_limit_per_key: 0 }, { rate_interval_ms_per_key: 86_400_001 }, { rate_burst_per_key: 1_000_001 },
      // Without their rate: removed in the same call, or never set.
      { rate_limit: null, rate_burst: 3 }, { rate_limit: null, rate_interval_ms: 10 },
      { rate_limit_per_key: null, rate_burst_per_key: 1 },
    ];
    for (const options of bad) {
      expect((await sqlError(e.putQueue('q', options)))?.code, JSON.stringify(options)).toBe('22023');
    }
    for (const options of [{ rate_burst: 3 }, { rate_interval_ms: 10 }, { rate_burst_per_key: 3 }, { rate_interval_ms_per_key: 10 }]) {
      expect((await sqlError(e.putQueue('fresh', options)))?.code, JSON.stringify(options)).toBe('22023');
    }
    expect(await e.one('select count(*)::int as n from ripresa.queues where name = $1', ['fresh'])).toEqual({ n: 0 });
    // Nothing changed by the refusals.
    expect(await e.putQueue('q', {})).toMatchObject({ rate_limit: 7, rate_interval_ms: 1000, rate_burst: 7, rate_limit_per_key: 2 });
    // Removal clears the interval and burst with the rate.
    await e.putQueue('q', { rate_burst: 3, rate_interval_ms: 500 });
    expect(await e.putQueue('q', { rate_limit: null, rate_limit_per_key: null })).toMatchObject({
      rate_limit: null, rate_interval_ms: null, rate_burst: null,
      rate_limit_per_key: null, rate_interval_ms_per_key: null, rate_burst_per_key: null,
    });
    expect(await e.one('select rate_interval_ms, rate_burst from ripresa.queues where name = $1', ['q'])).toEqual({ rate_interval_ms: null, rate_burst: null });
  });
});
