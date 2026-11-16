// queues pause, resume and set: a queue's settings, changed through put_queue as an administrator.
// Each change is audited (950_admin.sql's trigger), attributed to --on-behalf-of through the
// transaction's ripresa.on_behalf_of (contract, "Roles, privileges and audit"), and the command
// shows what it changed.

import type { CommandSpec, FlagSpec } from '../args.ts';
import type { Ctx } from '../context.ts';
import { defaultOnBehalfOf } from '../db.ts';
import { CliError, usage } from '../errors.ts';
import { duration, int } from '../output.ts';

/**
 * What `queues set` changes, and the values each takes: flow control's limits, retention, E06's
 * per-task bounds (unconsumed messages and children that aren't final) and E22's bound on a log's
 * entries, none of which can be removed.
 */
const SETTINGS: Readonly<Record<string, 'limit' | 'bool' | 'ms' | 'count'>> = {
  max_running: 'limit',
  max_running_per_key: 'limit',
  keep_slots: 'bool',
  keep_slots_per_key: 'bool',
  max_outstanding: 'limit',
  retention_ms: 'ms',
  max_task_messages: 'count',
  max_task_children: 'count',
  max_log_entries: 'count',
};

/** The settings put_queue accepts that the CLI shows, in its order: what a change is looked for in. */
const ALL = ['paused', 'retention_ms', 'default_max_attempts', 'default_retry', 'default_lease_ms',
  'max_running', 'max_running_per_key', 'keep_slots', 'keep_slots_per_key', 'max_outstanding',
  'max_task_messages', 'max_task_children', 'max_log_entries'] as const;

const SET_FIX = `give <setting>=<value>, each setting once: ${Object.keys(SETTINGS).join(', ')}; a limit takes a whole number, or none to remove it, keep_slots and keep_slots_per_key true or false, retention_ms milliseconds, max_task_messages, max_task_children and max_log_entries a whole number`;

const FLAGS: readonly FlagSpec[] = [
  { name: 'on-behalf-of', type: 'string', value: '<who>', help: 'who asked, for the audit log (default: RIPRESA_ON_BEHALF_OF, else the OS user)' },
];

const DETAILS = [
  'Needs the administrator role. Exit 0 done (or nothing to change), 2 a setting or value refused, 6 no such queue:',
  'put_queue would create the queue it is given, so an unknown name is refused instead.',
  'Audited: put_queue records each setting it changed, from and to, with --on-behalf-of (put_queue takes no reason).',
].join('\n');

type Settings = Record<(typeof ALL)[number], unknown>;
type Changes = Record<string, { from: unknown; to: unknown }>;

/** `queues set`'s words as put_queue's options; usage errors for anything else. */
export function parseSettings(words: readonly string[]): Record<string, unknown> {
  const options: Record<string, unknown> = {};
  for (const word of words) {
    const eq = word.indexOf('=');
    const key = eq < 0 ? word : word.slice(0, eq);
    const value = word.slice(eq + 1);
    if (eq <= 0) throw usage(`${JSON.stringify(word)} isn't <setting>=<value>`, SET_FIX);
    const kind = Object.hasOwn(SETTINGS, key) ? SETTINGS[key] : undefined;
    if (kind === undefined) {
      const why = key === 'paused' ? '`ripresa queues pause` and `queues resume` pause and resume a queue' : `\`queues set\` changes ${Object.keys(SETTINGS).join(', ')}`;
      throw usage(`unknown setting ${JSON.stringify(key)}: ${why}`, SET_FIX);
    }
    if (Object.hasOwn(options, key)) throw usage(`${key} given twice`, SET_FIX);
    if (kind === 'bool') {
      if (value !== 'true' && value !== 'false') throw usage(`${key} takes true or false, not ${JSON.stringify(value)}`, SET_FIX);
      options[key] = value === 'true';
    } else if (kind === 'limit' && value === 'none') {
      options[key] = null;
    } else if (/^\d{1,15}$/.test(value)) {
      options[key] = Number(value);
    } else {
      const takes = kind === 'limit' ? 'a whole number, or none to remove the limit' : kind === 'count' ? 'a whole number' : 'a whole number of milliseconds';
      throw usage(`${key} takes ${takes}, not ${JSON.stringify(value)}`, SET_FIX);
    }
  }
  return options;
}

/** Who the audit names: --on-behalf-of, else the default; checked as the engine checks it. */
function onBehalfOf(ctx: Ctx): string | undefined {
  const given = ctx.str('on-behalf-of');
  if (given !== undefined && (given === '' || Buffer.byteLength(given) > 255)) throw usage('--on-behalf-of must be 1 to 255 bytes');
  return given ?? defaultOnBehalfOf();
}

/**
 * put_queue in one transaction, attributed to who asked: the queue's settings before and after,
 * and what changed. The first put_queue changes nothing and isn't audited: it reads the settings
 * as committed and locks the queue's row until COMMIT, so what changed is this command's alone.
 */
async function change(ctx: Ctx, name: string, options: Record<string, unknown>): Promise<{ after: Settings; changes: Changes }> {
  const who = onBehalfOf(ctx);
  const db = await ctx.db();
  return db.transaction(async (q) => {
    if (who !== undefined) await q("select set_config('ripresa.on_behalf_of', $1, true)", [who]);
    // Nothing deletes a queue, so one this finds is still there at the put_queue below.
    if ((await q('select 1 from ripresa_v1.queue($1)', [name])).length === 0) {
      throw new CliError('not_found', `no queue ${JSON.stringify(name)}`, '`ripresa queues` lists them; a queue is created by its first enqueue (or by put_queue, as an administrator)');
    }
    const read = async (opts: Record<string, unknown>): Promise<Settings> =>
      ((await q<{ q: Settings }>('select to_jsonb(q) as q from ripresa_v1.put_queue($1, $2::jsonb) as q', [name, JSON.stringify(opts)]))[0] as { q: Settings }).q;
    const before = await read({});
    const after = await read(options);
    const changes: Changes = {};
    for (const s of ALL) if (JSON.stringify(before[s]) !== JSON.stringify(after[s])) changes[s] = { from: before[s], to: after[s] };
    return { after, changes };
  });
}

function shown(setting: string, value: unknown): string {
  if (value === null) return 'none';
  if (typeof value === 'number') return setting === 'retention_ms' ? `${int(value)} (${duration(value)})` : int(value);
  return typeof value === 'string' ? value : JSON.stringify(value);
}

/** The JSON document, or the text: the changes, or `unchanged`. */
function report(ctx: Ctx, name: string, result: { after: Settings; changes: Changes }, done: string, unchanged: string): void {
  if (ctx.json) {
    const settings = Object.fromEntries(ALL.map((s) => [s, result.after[s]]));
    return ctx.emit({ queue: name, changes: result.changes, settings });
  }
  const entries = Object.entries(result.changes);
  if (entries.length === 0) return ctx.out(`queue ${name}: ${unchanged}`);
  ctx.out(`queue ${name}: ${done}`);
  for (const [s, c] of entries) ctx.out(`  ${s}: ${shown(s, c.from)} -> ${shown(s, c.to)}`);
}

function pauseCommand(verb: 'pause' | 'resume'): CommandSpec<Ctx> {
  return {
    path: ['queues', verb],
    summary: verb === 'pause' ? 'pause a queue: nothing in it is claimed until it is resumed (audited)' : 'resume a paused queue: its tasks are claimed again (audited)',
    args: [{ name: 'queue', help: 'the queue\'s name' }],
    flags: FLAGS,
    details: DETAILS,
    async run(ctx) {
      const name = ctx.arg(0);
      const result = await change(ctx, name, { paused: verb === 'pause' });
      if (verb === 'pause') report(ctx, name, result, `paused: nothing in it is claimed until \`ripresa queues resume ${name}\``, 'already paused, nothing changed');
      else report(ctx, name, result, 'resumed: its tasks are claimed again', 'not paused, nothing changed');
    },
  };
}

export const queuesPause = pauseCommand('pause');
export const queuesResume = pauseCommand('resume');

export const queuesSet: CommandSpec<Ctx> = {
  path: ['queues', 'set'],
  summary: 'change a queue\'s limits and retention: max_running, max_running_per_key, keep_slots, keep_slots_per_key, max_outstanding, retention_ms, max_task_messages, max_task_children, max_log_entries (audited)',
  args: [
    { name: 'queue', help: 'the queue\'s name' },
    { name: 'setting>=<value', help: `one or more, each setting once: ${Object.keys(SETTINGS).join(', ')}. A limit takes a whole number, or none to remove it; keep_slots and keep_slots_per_key true or false; retention_ms milliseconds; max_task_messages and max_task_children a whole number (1 to 1,000,000), max_log_entries one from 1 to 10,000,000. The engine checks the ranges (contract: put_queue)`, repeats: true },
  ],
  flags: FLAGS,
  details: DETAILS,
  async run(ctx) {
    const name = ctx.arg(0);
    const options = parseSettings(ctx.args.slice(1));
    const result = await change(ctx, name, options);
    report(ctx, name, result, 'changed', 'nothing changed: each setting was already so');
  },
};
