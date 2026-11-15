// schedules: list, show, pause, resume and preview (E10's functions; pausing and resuming are an
// administrator's and audited).

import type { CommandSpec, FlagSpec } from '../args.ts';
import type { Ctx } from '../context.ts';
import { CliError, EXIT, usage } from '../errors.ts';
import { encodeCursor, excerpt, int, table, text, time } from '../output.ts';

/**
 * A schedule as list_schedules shows it, without values (CLI review 2, N1): its spec has no payload
 * or headers, its error only a type. `schedules show` reads the whole of one through schedule(name).
 */
interface ScheduleItem {
  readonly name: string;
  readonly owner: string | null;
  readonly state: string;
  readonly spec: Record<string, unknown>;
  readonly payload_bytes: number;
  readonly next_fire_at: string | null;
  readonly last_fire_at: string | null;
  readonly last_task_id: string | null;
  readonly fired: number;
  readonly overlapped: number;
  readonly dropped: number;
  readonly error_type: string | null;
}

const ADMIN_FLAGS: readonly FlagSpec[] = [
  { name: 'reason', type: 'string', value: '<text>', help: 'why, for the audit log (1 to 1,000 bytes)' },
  { name: 'on-behalf-of', type: 'string', value: '<who>', help: 'who asked, for the audit log (default: RIPRESA_ON_BEHALF_OF, else the OS user)' },
];

function when(spec: Record<string, unknown>): string {
  const zone = typeof spec.time_zone === 'string' ? ` ${spec.time_zone}` : '';
  if (typeof spec.cron === 'string') return `cron ${spec.cron}${zone}`;
  if (typeof spec.every_ms === 'number') return `every ${int(spec.every_ms)} ms${zone}`;
  return excerpt(spec, 60);
}

const listFlags: readonly FlagSpec[] = [
  { name: 'limit', type: 'int', value: '<n>', help: 'schedules per page, 1 to 1000 (default 50)' },
  { name: 'after', type: 'string', value: '<cursor>', help: 'the next page, from the cursor the previous page printed' },
];

async function list(ctx: Ctx): Promise<void> {
  const db = await ctx.db();
  const after = ctx.cursor('schedules');
  if (after !== null && typeof after !== 'string') throw usage('--after is not a cursor from `ripresa schedules`', 'pass the cursor the previous page printed, unchanged');
  const page = (await db.one<{ page: { schedules: ScheduleItem[]; next: string | null } }>(
    'select ripresa_v1.list_schedules($1, $2) as page', [after, ctx.int('limit', 1, 1000, 50)])).page;
  const next = page.next === null ? null : encodeCursor(page.next);
  if (ctx.json) return ctx.emit({ schedules: page.schedules, next });
  if (page.schedules.length === 0) return ctx.out(after === null ? 'no schedules' : 'no more schedules');
  ctx.out(table(page.schedules, [
    { header: 'NAME', value: (s) => s.name },
    { header: 'STATE', value: (s) => s.state },
    { header: 'WHEN', value: (s) => when(s.spec) },
    { header: 'TASK', value: (s) => `${text(s.spec.queue)}/${text(s.spec.task)}` },
    { header: 'NEXT FIRE', value: (s) => time(s.next_fire_at) },
    { header: 'LAST FIRE', value: (s) => time(s.last_fire_at) },
    { header: 'FIRED', value: (s) => int(s.fired), right: true },
    { header: 'OWNER', value: (s) => text(s.owner) },
  ]));
  if (next !== null) ctx.out(`more: ripresa schedules --after ${next}`);
}

export const schedulesList: CommandSpec<Ctx> = {
  path: ['schedules'],
  summary: 'a page of schedules by name (also `schedules list`)',
  flags: listFlags,
  run: list,
};

export const schedulesListAlias: CommandSpec<Ctx> = {
  path: ['schedules', 'list'],
  summary: 'a page of schedules by name',
  flags: listFlags,
  run: list,
};

interface FireTime {
  readonly fire_at: string;
  readonly local_time: string;
}

function fireTimes(rows: readonly FireTime[]): Array<{ fire_at: string; local_time: string }> {
  return rows.map((r) => ({ fire_at: r.fire_at, local_time: r.local_time }));
}

export const schedulesShow: CommandSpec<Ctx> = {
  path: ['schedules', 'show'],
  summary: 'one schedule: its definition, state, counters and next fire times',
  args: [{ name: 'name', help: 'the schedule\'s name' }],
  async run(ctx) {
    const name = ctx.arg(0);
    const db = await ctx.db();
    const rows = await db.query<Record<string, unknown>>(SHOW, [name]);
    const s = rows[0];
    if (s === undefined) throw new CliError('not_found', `no schedule ${JSON.stringify(name)}`, '`ripresa schedules` lists them');
    const next = fireTimes(await db.query<FireTime>(`select ${FIRE} from ripresa_v1.next_fire_times($1, 5)`, [name]));
    if (ctx.json) return ctx.emit({ schedule: s, next_fire_times: next });
    const spec = s.spec as Record<string, unknown>;
    const at = (v: unknown) => (typeof v === 'string' ? time(v) : text(v));
    ctx.out([
      `schedule:  ${String(s.name)}${s.owner ? ` (owner ${String(s.owner)})` : ''}`,
      `state:     ${String(s.state)}`,
      `when:      ${when(spec)}`,
      `enqueues:  ${text(spec.task)} in queue ${text(spec.queue)}`,
      `policies:  missed ${text(spec.missed)}, overlap ${text(spec.overlap)}`,
      `fired:     ${int(Number(s.fired))} (overlapped ${int(Number(s.overlapped))}, dropped ${int(Number(s.dropped))}), last ${at(s.last_fire_at)}${s.last_task_id ? ` as task ${String(s.last_task_id)}` : ''}`,
      ...(s.error ? [`error:     ${excerpt(s.error)}`] : []),
      `next:      ${next.length ? next.map((n) => `${time(n.fire_at)} (${n.local_time})`).join('\n           ') : 'none'}`,
    ].join('\n'));
  },
};

const PAUSE: Record<string, { readonly message: string; readonly exit: number }> = {
  paused: { message: 'paused: nothing fires until it is resumed', exit: EXIT.ok },
  already_paused: { message: 'already paused', exit: EXIT.ok },
};
const RESUME: Record<string, { readonly message: string; readonly exit: number }> = {
  resumed: { message: 'resumed', exit: EXIT.ok },
  already_active: { message: 'already active', exit: EXIT.ok },
};

function adminCommand(verb: 'pause' | 'resume', outcomes: typeof PAUSE): CommandSpec<Ctx> {
  return {
    path: ['schedules', verb],
    summary: verb === 'pause' ? 'pause a schedule: nothing fires until it is resumed (audited)' : 'resume a paused or quarantined schedule (audited)',
    args: [{ name: 'name', help: 'the schedule\'s name' }],
    flags: ADMIN_FLAGS,
    details: 'Needs the administrator role. Exit 0 done (or already so), 6 no such schedule.',
    async run(ctx) {
      const name = ctx.arg(0);
      const db = await ctx.db();
      const { status } = await db.one<{ status: string }>(`select ripresa_v1.${verb}_schedule($1, $2::jsonb) as status`, [name, JSON.stringify(ctx.adminOptions())]);
      if (status === 'not_found') throw new CliError('not_found', `no schedule ${JSON.stringify(name)}`, '`ripresa schedules` lists them');
      const outcome = outcomes[status] ?? { message: status, exit: EXIT.internal };
      if (ctx.json) ctx.emit({ schedule: name, status });
      else ctx.out(`schedule ${name}: ${outcome.message}`);
      return outcome.exit;
    },
  };
}

export const schedulesPause = adminCommand('pause', PAUSE);
/** A timestamptz column as the engine's JSON reads write times (ripresa.iso: UTC, microseconds). */
const iso = (c: string, from = 's.'): string => `to_char(${from}${c} at time zone 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') as ${c}`;

/** A fire time's columns, its time as iso writes it. */
const FIRE = `${iso('fire_at', '')}, local_time`;

/**
 * One schedule, its columns as `schedules list --json` has them (S10, F4): times as the engine's
 * ISO text, counters as numbers. Read as schedule(name) returns them, times came out as JavaScript
 * dates (milliseconds) and the bigint counters as strings.
 */
const SHOW = `select s.name, s.owner, s.state, s.spec, ${iso('next_fire_at')}, ${iso('pending_fire_at')}, ${iso('last_fire_at')},
  s.last_task_id, s.fired::float8 as fired, s.overlapped::float8 as overlapped, s.dropped::float8 as dropped,
  ${iso('missed_through')}, ${iso('handled_through')}, s.error, ${iso('created_at')}, ${iso('updated_at')}
  from ripresa_v1.schedule($1) as s`;

export const schedulesResume = adminCommand('resume', RESUME);

export const schedulesPreview: CommandSpec<Ctx> = {
  path: ['schedules', 'preview'],
  summary: 'the next fire times of a schedule, or of a definition given with --spec, storing nothing',
  args: [{ name: 'name', help: 'a stored schedule (or give --spec instead)', optional: true }],
  flags: [
    { name: 'spec', type: 'string', value: '<json>', help: 'a definition, as put_schedule takes it: {"cron": "0 9 * * 1-5", "time_zone": "Europe/Rome"}' },
    { name: 'count', type: 'int', value: '<n>', help: 'how many fire times, 1 to 1000 (default 10)' },
  ],
  async run(ctx) {
    const name = ctx.args[0];
    const spec = ctx.str('spec');
    if ((name === undefined) === (spec === undefined)) throw usage('give a schedule name or --spec, not both and not neither', 'ripresa schedules preview <name>, or ripresa schedules preview --spec \'{"cron": "*/5 * * * *"}\'');
    const count = ctx.int('count', 1, 1000, 10);
    let parsed: unknown;
    if (spec !== undefined) {
      try {
        parsed = JSON.parse(spec);
      } catch {
        throw usage('--spec is not JSON', 'quote it for the shell: --spec \'{"every_ms": 60000}\'');
      }
    }
    const db = await ctx.db();
    const rows = name !== undefined
      ? await db.query<FireTime>(`select ${FIRE} from ripresa_v1.next_fire_times($1, $2)`, [name, count])
      : await db.query<FireTime>(`select ${FIRE} from ripresa_v1.preview_schedule($1::jsonb, $2)`, [JSON.stringify(parsed), count]);
    if (name !== undefined && rows.length === 0) {
      const exists = await db.query('select 1 from ripresa_v1.schedule($1)', [name]);
      if (exists.length === 0) throw new CliError('not_found', `no schedule ${JSON.stringify(name)}`, '`ripresa schedules` lists them');
    }
    const times = fireTimes(rows);
    if (ctx.json) return ctx.emit({ fire_times: times });
    if (times.length === 0) return ctx.out('no fire times left in the value profile\'s range');
    ctx.out(table(times, [
      { header: 'FIRE AT (UTC)', value: (t) => time(t.fire_at) },
      { header: 'LOCAL TIME', value: (t) => t.local_time },
    ]));
  },
};
