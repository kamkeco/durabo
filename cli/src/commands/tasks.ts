// tasks list, show, cancel and resume. Cancel and resume go through the engine's administrative
// functions, which audit who acted: the connecting role, and --on-behalf-of.

import type { CommandSpec, FlagSpec } from '../args.ts';
import type { Ctx } from '../context.ts';
import type { Db } from '../db.ts';
import { warn } from '../warnings.ts';
import { drainOf } from './versions.ts';

/** A reservation of the key tasks find looks for, with its task (null once retention deleted it). */
interface Found {
  readonly queue: string;
  readonly task_id: string;
  readonly reserved_until: string | null;
  readonly task: TaskItem | null;
}

const KEY_FIX = 'check the key and the queue (idempotency keys are scoped to a queue); retention deletes a finished task, and its key\'s reservation once that expires';

/**
 * tasks find --key (CLI slice 5, item 10): the task an idempotency key names, through
 * find_tasks_by_key's lookups of each queue's reservation. The key goes to the engine as a bound
 * parameter and is never printed back, in the output, a cursor or an error.
 */
export const tasksFind: CommandSpec<Ctx> = {
  path: ['tasks', 'find'],
  summary: 'the task an idempotency key names, in each queue that has it (the key is never shown back)',
  flags: [
    { name: 'key', type: 'string', value: '<key>', help: 'the idempotency key, as the producer gave it (1 to 512 bytes)' },
    { name: 'queue', type: 'string', value: '<queue>', help: 'only this queue: one lookup, as keys are scoped to a queue' },
    { name: 'after', type: 'string', value: '<cursor>', help: 'go on probing the queues after the cursor the previous run printed' },
  ],
  details: [
    'Without --queue, each queue\'s reservation is looked up in turn, up to 5,000 queues a call (3,333 when each has the',
    'key: its task is looked up too, within the same budget), which then prints a cursor to go on from. A task retention',
    'deleted shows as such while its key stays reserved. Exit 6 when no task holds the key (in every queue probed).',
    'Needs a login with the producer role: a key is the application\'s, and confirming a guessed one is a producer\'s read,',
    'as enqueueing with it already is, not an operator\'s (docs/cli.md).',
  ].join('\n'),
  async run(ctx) {
    const key = ctx.str('key');
    if (key === undefined) throw usage('`ripresa tasks find` needs --key <key>', 'ripresa tasks find --key <idempotency key> [--queue <queue>]');
    if (key === '' || Buffer.byteLength(key) > 512) throw usage('--key must be 1 to 512 bytes, as idempotency keys are');
    const queue = ctx.str('queue');
    const after = ctx.cursor('tasks find');
    if (after !== null && typeof after !== 'string') throw usage('--after is not a cursor from `ripresa tasks find`', 'pass the cursor the previous run printed, unchanged');
    if (after !== null && queue !== undefined) throw usage('--after goes on probing queues, and --queue names one: give one of them');
    const db = await ctx.db();
    let page: { tasks: Found[]; probed: number; next: string | null };
    try {
      page = (await db.one<{ page: typeof page }>('select ripresa_v1.find_tasks_by_key($1, $2, $3) as page', [key, queue ?? null, after])).page;
    } catch (err) {
      // 42501, the same for any key (CLI Astra review 3, B5): the lookup is the producer's alone.
      if (err instanceof CliError && err.kind === 'permission') {
        throw new CliError('permission', `tasks find needs a login with the producer role, which ${db.target.role} doesn't have: ${err.message}`,
          `log in as a role mapped to the producer role (as the engine's owner: select * from ripresa_v1.configure_grants('{"producer": ["${db.target.role}"]}')): ` +
          'a key is the application\'s, and confirming a guessed one names its task, which only an enqueue already allows; operators look tasks up by id (tasks show) or list them (tasks list)');
      }
      throw err;
    }
    const next = page.next === null ? null : encodeCursor(page.next);
    const where = queue !== undefined ? ` in queue ${queue}` : ` in the ${int(page.probed)} queue(s) probed`;
    if (page.tasks.length === 0 && next === null) throw new CliError('not_found', `no task holds that key${where}`, KEY_FIX);
    if (ctx.json) return ctx.emit({ tasks: page.tasks, probed: page.probed, next });
    if (page.tasks.length > 0) {
      ctx.out(table(page.tasks, [
        { header: 'TASK ID', value: (f) => f.task_id },
        { header: 'QUEUE', value: (f) => f.queue },
        { header: 'TASK', value: (f) => (f.task === null ? '-' : `${f.task.task}@${f.task.version}`) },
        { header: 'STATE', value: (f) => (f.task === null ? 'deleted by retention' : f.task.state) },
        { header: 'RESERVED UNTIL', value: (f) => (f.reserved_until === null ? 'while the task exists' : time(f.reserved_until)) },
      ]));
    } else {
      ctx.out(`no task holds that key${where} yet`);
    }
    if (next !== null) ctx.out(`more queues to probe: run it again with the same --key and --after ${next}`);
  },
};

import { CliError, EXIT, usage } from '../errors.ts';
import { duration, encodeCursor, excerpt, int, table, text, time } from '../output.ts';

const STATES = ['scheduled', 'ready', 'held', 'running', 'waiting', 'quarantined', 'succeeded', 'failed', 'cancelled'];

interface TaskItem {
  readonly task_id: string;
  readonly queue: string;
  readonly task: string;
  readonly state: string;
  readonly version: number;
  readonly priority: number;
  readonly run_at: string;
  readonly enqueued_at: string;
  readonly finished_at: string | null;
  readonly failures: number;
  readonly max_attempts: number;
  readonly cancel_requested: boolean;
  readonly error_type: string | null;
}

interface TaskPage {
  readonly tasks: TaskItem[];
  readonly next: unknown;
  readonly scanned: number;
  readonly capped: boolean;
}

const ADMIN_FLAGS: readonly FlagSpec[] = [
  { name: 'reason', type: 'string', value: '<text>', help: 'why, for the audit log (1 to 1,000 bytes)' },
  { name: 'on-behalf-of', type: 'string', value: '<who>', help: 'who asked, for the audit log (default: RIPRESA_ON_BEHALF_OF, else the OS user)' },
];

/** The filters of list_tasks' p_filters (CLI slice 6, item 11), shared with the bulk actions. */
export const FILTER_FLAGS: readonly FlagSpec[] = [
  { name: 'parent', type: 'string', value: '<task-id>', help: 'only the tasks this task spawned (its children), newest first' },
  { name: 'worker', type: 'string', value: '<worker-id>', help: 'only the running tasks this worker holds (running tasks only)' },
  { name: 'error-type', type: 'string', value: '<type>', help: 'only tasks whose error has this type (failed and quarantined ones carry one)' },
  { name: 'version', type: 'int', value: '<n>', help: 'only this handler version' },
  { name: 'enqueued-after', type: 'string', value: '<time>', help: 'only tasks enqueued at or after this time (ISO 8601 with Z or an offset; to the millisecond)' },
  { name: 'enqueued-before', type: 'string', value: '<time>', help: 'only tasks enqueued before this time (ISO 8601 with Z or an offset)' },
];

const ISO_TIME = /^\d{4}-\d{2}-\d{2}[Tt ]\d{2}:\d{2}(:\d{2}(\.\d{1,9})?)?([Zz]|[+-]\d{2}(:?\d{2})?)$/;
const UUID_TEXT = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/** list_tasks' p_filters from the filter flags, each checked as the engine checks it, by its flag's name. */
export function listFilters(ctx: Ctx, state: string | undefined): Record<string, string | number> {
  const filters: Record<string, string | number> = {};
  for (const [flag, member] of [['parent', 'parent'], ['worker', 'worker']] as const) {
    const v = ctx.str(flag);
    if (v === undefined) continue;
    if (!UUID_TEXT.test(v)) throw usage(`--${flag} ${JSON.stringify(v)} is not ${flag === 'parent' ? 'a task' : 'a worker'} id (a UUID)`);
    filters[member] = v.toLowerCase();
  }
  if (filters.worker !== undefined && state !== undefined && state !== 'running') {
    throw usage(`--worker lists running tasks only, and --state is ${state}`, 'drop --state, or give --state running');
  }
  const error = ctx.str('error-type');
  if (error !== undefined) {
    if (error === '' || Buffer.byteLength(error) > 255) throw usage('--error-type must be 1 to 255 bytes');
    filters.error_type = error;
  }
  if (ctx.invocation.flags.has('version')) filters.version = ctx.int('version', 1, 2147483647, 1);
  for (const [flag, member] of [['enqueued-after', 'enqueued_after'], ['enqueued-before', 'enqueued_before']] as const) {
    const v = ctx.str(flag);
    if (v === undefined) continue;
    if (!ISO_TIME.test(v) || Number.isNaN(Date.parse(v.replace(' ', 'T')))) throw usage(`--${flag} ${JSON.stringify(v)} is not an ISO 8601 time with Z or an offset`, 'for example 2026-11-01T09:00:00Z');
    filters[member] = v;
  }
  return filters;
}

/** The flags of `names` this invocation gave, as they would be typed again (a next page's command line). */
export function givenFlags(ctx: Ctx, names: readonly string[]): string[] {
  const word = (v: string): string => (/^[\w@%+=:,./-]+$/.test(v) ? v : `'${v.replaceAll("'", "'\\''")}'`);
  return names.flatMap((f) => (ctx.invocation.flags.has(f) ? [`--${f} ${word(String(ctx.invocation.flags.get(f)))}`] : []));
}

const ORDER = [
  'Order: without --state, newest first (ids are UUIDv7); ready tasks in claim order; running ones by id;',
  'succeeded ones by queue descending, most recently finished first; any other state by queue descending, newest first.',
  'A page reads at most 10,000 index entries: a filter the index can\'t apply (a --task without a --queue,',
  'a --queue without a --state...) can end a page early with a cursor to go on from.',
  'With --parent, a task\'s children newest first; with --worker, the running set by id. --version is an index',
  'condition on ready tasks with --queue and --task, the enqueue-time range one on every listing by id (ids are',
  'UUIDv7), and --error-type is checked row by row. The cursor carries the filters: go on with the same ones.',
].join('\n');

export const tasksList: CommandSpec<Ctx> = {
  path: ['tasks', 'list'],
  summary: 'a page of tasks, filtered by queue, state, task name, parent, worker, error type, version and enqueue time',
  flags: [
    { name: 'queue', type: 'string', value: '<queue>', help: 'only this queue' },
    { name: 'state', type: 'string', value: '<state>', help: `only this state: ${STATES.join(', ')}` },
    { name: 'task', type: 'string', value: '<name>', help: 'only tasks of this name' },
    ...FILTER_FLAGS,
    { name: 'limit', type: 'int', value: '<n>', help: 'tasks per page, 1 to 1000 (default 50)' },
    { name: 'after', type: 'string', value: '<cursor>', help: 'the next page, from the cursor the previous page printed' },
  ],
  details: ORDER,
  async run(ctx) {
    const state = ctx.str('state');
    if (state !== undefined && !STATES.includes(state)) throw usage(`--state ${JSON.stringify(state)} is not a task state`, `states: ${STATES.join(', ')}`);
    const filters = listFilters(ctx, state);
    const db = await ctx.db();
    const page = (await db.one<{ page: TaskPage }>('select ripresa_v1.list_tasks($1, $2, $3, $4::jsonb, $5, $6::jsonb) as page', [
      ctx.str('queue') ?? null, state ?? null, ctx.str('task') ?? null, ctx.cursorJson('tasks list'), ctx.int('limit', 1, 1000, 50), JSON.stringify(filters),
    ])).page;
    const next = page.next === null ? null : encodeCursor(page.next);
    if (ctx.json) return ctx.emit({ tasks: page.tasks, next, scanned: page.scanned, capped: page.capped });
    if (page.tasks.length > 0) {
      ctx.out(table(page.tasks, [
        { header: 'TASK ID', value: (t) => t.task_id },
        { header: 'QUEUE', value: (t) => t.queue },
        { header: 'TASK', value: (t) => `${t.task}@${t.version}` },
        { header: 'STATE', value: (t) => (t.cancel_requested && t.state === 'running' ? 'running (cancelling)' : t.state) },
        { header: 'FAILURES', value: (t) => `${t.failures}/${t.max_attempts}`, right: true },
        { header: 'ENQUEUED', value: (t) => time(t.enqueued_at) },
        { header: 'RUN AT / FINISHED', value: (t) => time(t.finished_at ?? t.run_at) },
        { header: 'ERROR', value: (t) => text(t.error_type) },
      ]));
    } else {
      ctx.out(next === null ? 'no tasks match' : 'no matching tasks in the entries this page read');
    }
    if (next !== null) {
      if (page.capped) ctx.out(`(this page read ${int(page.scanned)} index entries, its bound, and stopped early)`);
      ctx.out(`more: ripresa tasks list ${[...givenFlags(ctx, ['queue', 'state', 'task', ...FILTER_FLAGS.map((f) => f.name), 'limit']), `--after ${next}`].join(' ')}`);
    }
  },
};

interface Attempt {
  readonly epoch: number;
  readonly worker_id: string;
  readonly started_at: string;
  readonly ended_at: string | null;
  readonly outcome: string;
  readonly error_type: string | null;
  readonly error_message: string | null;
}

/** The concurrency limit a held task waits for (task_detail's flow), its counts read to 1,000. */
interface Flow {
  readonly limit: 'queue' | 'key';
  readonly queue: string;
  readonly key: string | null;
  readonly max_running: number;
  readonly keep_slots: boolean;
  readonly in_use: { count: number; capped: boolean };
  readonly owed: { count: number; capped: boolean };
  readonly held: { count: number; capped: boolean };
}

/** What holds a held task and what an operator can do: the lines of `tasks show`'s "held by". */
export function holdingLimit(id: string, state: string, flow: Flow | null): string[] {
  if (state !== 'held') return [];
  if (flow === null) return ['a concurrency limit since removed: tick\'s flow job admits it at its next run (`ripresa doctor` checks that tick runs)'];
  const which = flow.limit === 'key' ? `the limit of concurrency key ${JSON.stringify(flow.key)} in queue ${flow.queue}` : `queue ${flow.queue}'s own limit`;
  const setting = flow.limit === 'key' ? 'max_running_per_key' : 'max_running';
  const n = (c: { count: number; capped: boolean }) => `${int(c.count)}${c.capped ? '+' : ''}`;
  return [
    `${which}: at most ${int(flow.max_running)} running, ${n(flow.in_use)} in use, ${n(flow.owed)} owed, ${n(flow.held)} held for it`,
    ...(flow.owed.count > 0 ? [`the limit was lowered: tasks that finish pay back the ${n(flow.owed)} owed slot(s) before any held task starts`] : []),
    ...(flow.keep_slots ? ['suspended tasks keep their slots in it (keep_slots): a sleeping or waiting holder still counts'] : []),
    `it starts once a slot frees: when a task holding one finishes (\`ripresa tasks list --state running --queue ${flow.queue}\`), or once an administrator raises the limit (\`ripresa queues set ${flow.queue} ${setting}=${flow.max_running + 1}\`); or cancel it: \`ripresa tasks cancel ${id}\``,
  ];
}

interface TaskDetail extends TaskItem {
  readonly idempotency_key: string | null;
  readonly concurrency_key: string | null;
  /** A held task's: the concurrency limit it waits for (E09); null otherwise, or for a limit since removed. */
  readonly flow: Flow | null;
  readonly started_at: string | null;
  readonly epoch: number;
  readonly worker_id: string | null;
  readonly lease_expires_at: string | null;
  /** On the database clock; null without a lease. */
  readonly lease_expired: boolean | null;
  readonly queue_paused: boolean | null;
  /** Retention has begun deleting the task (ws/tick-jobs round 4, B4-R3): resume and rerun treat it as gone. */
  readonly deleting: boolean;
  /** A scheduled task's sleep: its last checkpoint. */
  readonly sleep: { name: string; seq: number; wake_at: string } | null;
  readonly cancel_requested_at: string | null;
  readonly start_deadline_at: string | null;
  readonly total_deadline_at: string | null;
  readonly parent_id: string | null;
  readonly root_id: string | null;
  /** Absent for a caller that can't read results through `task`: an administrator alone. */
  readonly result?: unknown;
  readonly result_bytes: number | null;
  readonly error: unknown;
  readonly payload_bytes: number;
  readonly wait: { kind: string; name: string; topic: string | null; children: number | null; child_ids: string[] | null; mode: string | null; deadline_at: string | null; since: string } | null;
  readonly attempts: Attempt[];
  readonly checkpoints: { count: number; capped: boolean };
  readonly audit: Array<{ at: string; actor: string; on_behalf_of: string | null; action: string; details: unknown }>;
}

/** A nondeterminism quarantine's reason (contract, "Changing workflow code (E11)"), when the error is one. */
interface Divergence {
  readonly type: 'nondeterminism';
  readonly message: string;
  readonly seq: number;
  readonly replayed: { kind: string; name?: string };
  readonly recorded: { kind: string; name?: string };
}

function divergence(error: unknown): Divergence | null {
  const e = error as Partial<Divergence> | null;
  if (e === null || typeof e !== 'object' || e.type !== 'nondeterminism' || typeof e.seq !== 'number') return null;
  if (typeof e.replayed !== 'object' || e.replayed === null || typeof e.recorded !== 'object' || e.recorded === null) return null;
  return e as Divergence;
}

const op = (o: { kind: string; name?: string }): string => `${o.kind} ${JSON.stringify(o.name ?? '')}`.replace(/"/g, '\'');

/** `tasks show`'s lines for a nondeterminism quarantine: where the code and the history parted, and what to do. */
export function diverged(id: string, d: Divergence): string[] {
  const same = d.replayed.kind === d.recorded.kind && d.replayed.name === d.recorded.name;
  const what = d.replayed.kind === 'return'
    ? `at seq ${d.seq} the handler returned; the history has ${op(d.recorded)}`
    : same
      ? `at seq ${d.seq} the code's ${op(d.replayed)} doesn't match its record: ${d.message.replace(/^replay diverged at seq \d+ \([^)]*\): /, '')}`
      : `at seq ${d.seq} the code ran ${op(d.replayed)}; the history has ${op(d.recorded)}`;
  return [
    what,
    'The deployed code doesn\'t replay this task\'s history. Deploy code that does',
    '(ctx.patched around the change, or the old version\'s handler), then',
    `\`ripresa tasks resume ${id}\`, or cancel it with \`ripresa tasks cancel ${id}\`.`,
  ];
}

/** The run's patches (E11), through replay_outline: null for a role that can't read it (an administrator alone). */
async function patchesOf(db: Db, id: string): Promise<{ names: string[]; count: number } | null> {
  try {
    const rows = await db.query<{ patches: string[] }>('select patches from ripresa_v1.replay_outline($1)', [id]);
    const all = rows[0]?.patches ?? [];
    return { names: all.slice(0, 20), count: all.length };
  } catch (err) {
    if (err instanceof CliError && err.kind === 'permission') return null;
    throw err;
  }
}

export const tasksShow: CommandSpec<Ctx> = {
  path: ['tasks', 'show'],
  summary: 'one task in detail: state, timing, lease, wait, the limit holding it, attempts, result or error, audit',
  args: [{ name: 'task-id', help: 'the task\'s id' }],
  details: [
    'The payload isn\'t shown, only its size. The result is shown to a role mapped to observer or producer, the roles',
    'that read it through `task`; an administrator alone sees its size. Errors and audit entries are shown to both.',
    'Exit 6 when the task doesn\'t exist (or retention deleted it).',
  ].join('\n'),
  async run(ctx) {
    const id = ctx.uuid(0);
    const db = await ctx.db();
    const { task } = await db.one<{ task: TaskDetail | null }>('select ripresa_v1.task_detail($1) as task', [id]);
    if (task === null) throw new CliError('not_found', `no task ${id}`, 'check the id; retention deletes finished tasks after their queue\'s retention period');
    if (task.audit.length > 1) task.audit.sort((a, b) => a.at.localeCompare(b.at));
    const patches = await patchesOf(db, id);
    if (ctx.json) return ctx.emit({ task: patches === null ? task : { ...task, patches } });
      const reason = task.state === 'quarantined' ? divergence(task.error) : null;
      const errorType = (task.error as { type?: unknown } | null)?.type;
      const quarantine = task.state === 'quarantined' && typeof errorType === 'string' ? `: ${errorType}` : '';
      const lines: Array<[string, string]> = [
      ['task', `${task.task_id}  ${task.task}@${task.version} in queue ${task.queue}`],
      ['state', `${task.state}${quarantine}${task.cancel_requested ? ` (cancellation requested ${time(task.cancel_requested_at)})` : ''}`],
      ...(reason === null ? [] : diverged(task.task_id, reason).map((line, i): [string, string] => [i === 0 ? 'diverged' : '', line])),
      ...(task.deleting ? [['deleting', 'being deleted by retention; resume and rerun treat it as gone, and its attempts and checkpoints may be partial'] as [string, string]] : []),
      ['attempts', `${task.failures} failed of ${task.max_attempts}, epoch ${task.epoch}`],
      ['enqueued', time(task.enqueued_at)],
      ['run at', time(task.run_at)],
      ['started', time(task.started_at)],
      ['finished', time(task.finished_at)],
      ['priority', String(task.priority)],
    ];
    if (task.idempotency_key !== null) lines.push(['key', task.idempotency_key]);
    if (task.concurrency_key !== null) lines.push(['concurrency key', task.concurrency_key]);
    holdingLimit(task.task_id, task.state, task.flow).forEach((line, i) => lines.push([i === 0 ? 'held by' : '', line]));
    if (task.worker_id !== null) {
      lines.push(['worker', `${task.worker_id}, lease until ${time(task.lease_expires_at)}${task.lease_expired ? ' (expired: its worker stopped renewing it; tick takes the task back, and `ripresa doctor` says whether tick runs)' : ''}`]);
    }
    if (task.queue_paused && !['succeeded', 'failed', 'cancelled'].includes(task.state)) {
      lines.push(['queue', `${task.queue} is paused: nothing in it is claimed until an administrator resumes it (\`ripresa queues resume ${task.queue}\`), or \`ripresa tasks cancel ${task.task_id}\``]);
    }
    if (task.sleep !== null) lines.push(['sleeping', `until ${time(task.sleep.wake_at)} (${task.sleep.name}): it runs again then, or \`ripresa tasks cancel ${task.task_id}\` ends it`]);
    if (task.start_deadline_at !== null || task.total_deadline_at !== null) lines.push(['deadlines', `start ${time(task.start_deadline_at)}, total ${time(task.total_deadline_at)}`]);
    if (task.wait !== null) {
      const w = task.wait;
      const what = w.kind === 'receive' ? `a message on ${w.topic ?? '?'}` : `${w.mode === 'first' ? 'the first' : 'all'} of ${w.children ?? '?'} children`;
      lines.push(['waiting', `for ${what} (${w.name}) since ${time(w.since)}${w.deadline_at ? `, until ${time(w.deadline_at)}` : ''}`]);
      if (w.child_ids !== null && w.child_ids.length > 0) {
        lines.push(['children', `${w.child_ids.join(', ')}${(w.children ?? 0) > w.child_ids.length ? `, and ${int((w.children ?? 0) - w.child_ids.length)} more` : ''} (\`ripresa tasks show <id>\`; a child cancelled or finished counts as done)`]);
      }
    }
    if (task.parent_id !== null) lines.push(['parent', `${task.parent_id} (root ${task.root_id ?? '-'})`]);
    lines.push(['payload', `${int(task.payload_bytes)} bytes (not shown)`], ['checkpoints', `${int(task.checkpoints.count)}${task.checkpoints.capped ? '+' : ''}`]);
    if (patches !== null && patches.count > 0) {
      lines.push(['patches', `${patches.names.join(', ')}${patches.count > patches.names.length ? `, and ${int(patches.count - patches.names.length)} more` : ''} (taken by this run: ctx.patched answers true for them)`]);
    }
    if (!('result' in task)) {
      if (task.result_bytes !== null) lines.push(['result', `${int(task.result_bytes)} bytes (not shown: the observer or producer role shows results)`]);
    } else if (task.result !== null) {
      lines.push(['result', excerpt(task.result)]);
    }
    if (task.error !== null) lines.push(['error', excerpt(task.error)]);
    const width = Math.max(...lines.map(([k]) => k.length)) + 2;
    ctx.out(lines.map(([k, v]) => `${(k === '' ? '' : `${k}:`).padEnd(width)}${v}`).join('\n'));
    if (task.attempts.length > 0) {
      ctx.out('\nattempts (newest first, at most 20):');
      ctx.out(table(task.attempts, [
        { header: 'EPOCH', value: (a) => String(a.epoch), right: true },
        { header: 'OUTCOME', value: (a) => a.outcome },
        { header: 'STARTED', value: (a) => time(a.started_at) },
        { header: 'TOOK', value: (a) => (a.ended_at ? duration(Date.parse(a.ended_at) - Date.parse(a.started_at)) : '-'), right: true },
        { header: 'WORKER', value: (a) => a.worker_id },
        { header: 'ERROR', value: (a) => (a.error_type ? `${a.error_type}: ${a.error_message ?? ''}` : '-') },
      ]));
    }
    if (task.audit.length > 0) {
      ctx.out('\naudit:');
      for (const a of task.audit) ctx.out(`  ${time(a.at)}  ${a.action} by ${a.actor}${a.on_behalf_of ? ` for ${a.on_behalf_of}` : ''}  ${JSON.stringify(a.details)}`);
    }
  },
};

/** Bulk actions by filter (CLI slice 6, item 12): a run's bounds. */
export const BULK_TASKS = 1_000;
const BULK_PAGES = 20;
const SELECT = ['queue', 'state', 'task', ...FILTER_FLAGS.map((f) => f.name)];

const BULK_FLAGS: readonly FlagSpec[] = [
  { name: 'queue', type: 'string', value: '<queue>', help: 'without a task id: the tasks of this queue' },
  { name: 'state', type: 'string', value: '<state>', help: `without a task id: the tasks in this state (${STATES.join(', ')})` },
  { name: 'task', type: 'string', value: '<name>', help: 'without a task id: the tasks of this name' },
  ...FILTER_FLAGS,
  { name: 'after', type: 'string', value: '<cursor>', help: 'without a task id: go on from the cursor the previous run printed' },
  { name: 'dry-run', type: 'bool', help: 'without a task id: list the tasks it would act on, and act on none' },
  { name: 'yes', type: 'bool', help: 'without a task id: act on every task selected, when more than one' },
];

const BULK_DETAILS = [
  `Without a task id, the filters of \`ripresa tasks list\` select the tasks: it lists them as tasks list does, up to ${int(BULK_TASKS)} tasks`,
  `(and ${BULK_PAGES} pages) a run, then calls the engine once per task, each call audited with --on-behalf-of and --reason, and`,
  'prints the cursor to go on from. --dry-run lists them and acts on none; more than one task needs --yes (exit 2 otherwise,',
  'before anything is done). Exit 0 once each was called (each task\'s outcome is shown), 6 when none matches.',
].join('\n');

/** A task id names the task alone: the filters select tasks only without one. */
function noFilters(ctx: Ctx, action: string): void {
  const given = [...SELECT, 'after', 'dry-run', 'yes'].filter((f) => ctx.invocation.flags.has(f));
  if (given.length > 0) throw usage(`\`ripresa tasks ${action} <task-id>\` acts on that task alone, so --${given[0]} has nothing to select`, `drop the task id to act on the tasks the filters select: ripresa tasks ${action} --state ... --yes`);
}

/**
 * tasks cancel|resume by filter (CLI slice 6, item 12): pages through list_tasks with the filters
 * of tasks list, up to BULK_TASKS tasks and BULK_PAGES pages a run, then, unless --dry-run, calls
 * cancel or resume once per task, each audited. More than one task needs --yes, refused before
 * any call. The cursor printed goes on after the last task listed.
 */
async function bulk(ctx: Ctx, action: 'cancel' | 'resume'): Promise<number> {
  if (!SELECT.some((f) => ctx.invocation.flags.has(f))) {
    throw usage(`\`ripresa tasks ${action}\` needs a task id, or filters to select tasks (--queue, --state, --task, --parent, ...)`, `ripresa tasks ${action} <task-id>, or ripresa tasks ${action} --state <state> [filters] --dry-run`);
  }
  const state = ctx.str('state');
  if (state !== undefined && !STATES.includes(state)) throw usage(`--state ${JSON.stringify(state)} is not a task state`, `states: ${STATES.join(', ')}`);
  const filters = JSON.stringify(listFilters(ctx, state));
  const db = await ctx.db();
  const tasks: TaskItem[] = [];
  let after: string | null = ctx.cursorJson(`tasks ${action}`);
  let next: unknown = null;
  for (let page = 0; page < BULK_PAGES && tasks.length < BULK_TASKS; page++) {
    const p = (await db.one<{ page: TaskPage }>('select ripresa_v1.list_tasks($1, $2, $3, $4::jsonb, $5, $6::jsonb) as page', [
      ctx.str('queue') ?? null, state ?? null, ctx.str('task') ?? null, after, BULK_TASKS - tasks.length, filters,
    ])).page;
    tasks.push(...p.tasks);
    next = p.next;
    if (next === null) break;
    after = JSON.stringify(next);
  }
  const cursor = next === null ? null : encodeCursor(next);
  const more = cursor === null ? null : `ripresa tasks ${action} ${[...givenFlags(ctx, [...SELECT, 'reason', 'on-behalf-of']), ...(ctx.bool('dry-run') ? ['--dry-run'] : []), ...(ctx.bool('yes') ? ['--yes'] : []), `--after ${cursor}`].join(' ')}`;
  if (tasks.length === 0 && cursor === null) throw new CliError('not_found', 'no tasks match', 'check the filters with `ripresa tasks list`, which takes the same ones');
  const dryRun = ctx.bool('dry-run');
  if (!dryRun && !ctx.bool('yes') && (tasks.length > 1 || (tasks.length === 1 && cursor !== null))) {
    throw usage(`${int(tasks.length)}${cursor === null ? '' : '+'} tasks match, and \`ripresa tasks ${action}\` acts on more than one only with --yes: nothing was done`,
      `list them with --dry-run, then run it again with --yes (each call is audited${ctx.str('reason') === undefined ? '; --reason says why' : ''})`);
  }
  const outcomes: Array<{ task_id: string; state: string; status: string }> = [];
  if (!dryRun) {
    const options = JSON.stringify(ctx.adminOptions());
    for (const t of tasks) {
      const { status } = await db.one<{ status: string }>(`select ripresa_v1.${action}($1, $2::jsonb) as status`, [t.task_id, options]);
      outcomes.push({ task_id: t.task_id, state: t.state, status });
    }
  }
  const counts: Record<string, number> = {};
  for (const o of outcomes) counts[o.status] = (counts[o.status] ?? 0) + 1;
  if (ctx.json) {
    ctx.emit({ action, dry_run: dryRun, tasks: dryRun ? tasks.map((t) => ({ task_id: t.task_id, state: t.state })) : outcomes, counts, next: cursor });
    return EXIT.ok;
  }
  if (dryRun) {
    ctx.out(`would ${action} ${int(tasks.length)} task(s)${cursor === null ? '' : ' (more match beyond this run)'}:`);
    for (const t of tasks) ctx.out(`  ${t.task_id}  ${t.queue}  ${t.task}@${t.version}  ${t.state}`);
  } else {
    for (const o of outcomes) ctx.out(`task ${o.task_id}: ${o.status} (was ${o.state})`);
    ctx.out(`${action}: ${Object.entries(counts).map(([s, n]) => `${int(n)} ${s}`).join(', ') || 'none'}`);
  }
  if (more !== null) ctx.out(`more: ${more}`);
  return EXIT.ok;
}

const CANCEL: Record<string, { readonly message: string; readonly exit: number }> = {
  cancelled: { message: 'cancelled', exit: EXIT.ok },
  cancel_requested: { message: 'running: cancellation requested; its worker stops it at its next renewal, or tick cancels it a lease from now', exit: EXIT.ok },
  already_finished: { message: 'already finished: nothing to cancel', exit: EXIT.refused },
};

export const tasksCancel: CommandSpec<Ctx> = {
  path: ['tasks', 'cancel'],
  summary: 'cancel a task, or the tasks a filter selects: at once, or for a running one at its next renewal (audited)',
  args: [{ name: 'task-id', help: 'the task\'s id; without it, the filters select the tasks', optional: true }],
  flags: [...ADMIN_FLAGS, ...BULK_FLAGS],
  details: [
    'Needs the administrator role. Exit 0 cancelled or requested, 7 already finished, 6 no such task.',
    BULK_DETAILS,
  ].join('\n'),
  async run(ctx) {
    if (ctx.args.length === 0) return bulk(ctx, 'cancel');
    noFilters(ctx, 'cancel');
    const id = ctx.uuid(0);
    const db = await ctx.db();
    const { status } = await db.one<{ status: string }>('select ripresa_v1.cancel($1, $2::jsonb) as status', [id, JSON.stringify(ctx.adminOptions())]);
    return report(ctx, id, status, CANCEL);
  },
};

const RESUME: Record<string, { readonly message: string; readonly exit: number }> = {
  resumed: { message: 'resumed: ready now, with its checkpoints and a fresh attempt budget', exit: EXIT.ok },
  not_resumable: { message: 'not resumable: only quarantined, failed and cancelled tasks resume', exit: EXIT.refused },
};

export const tasksResume: CommandSpec<Ctx> = {
  path: ['tasks', 'resume'],
  summary: 'resume a quarantined, failed or cancelled task, or the tasks a filter selects, keeping their checkpoints (audited)',
  args: [{ name: 'task-id', help: 'the task\'s id; without it, the filters select the tasks', optional: true }],
  flags: [...ADMIN_FLAGS, ...BULK_FLAGS],
  details: [
    'Needs the administrator role. Exit 0 resumed, 7 not resumable (its state is shown), 6 no such task.',
    BULK_DETAILS,
  ].join('\n'),
  async run(ctx) {
    if (ctx.args.length === 0) return bulk(ctx, 'resume');
    noFilters(ctx, 'resume');
    const id = ctx.uuid(0);
    const db = await ctx.db();
    const { status } = await db.one<{ status: string }>('select ripresa_v1.resume($1, $2::jsonb) as status', [id, JSON.stringify(ctx.adminOptions())]);
    if (status === 'resumed') {
      // E11: resuming a task of a drained version is allowed (it creates no task), but only a worker of
      // that version can run it, and its drain reports draining again until it is gone.
      const key = await db.one<{ queue: string | null; task: string | null; version: number | null }>(
        "select d ->> 'queue' as queue, d ->> 'task' as task, (d ->> 'version')::int as version from ripresa_v1.task_detail($1) as d", [id]);
      if (key.queue !== null && key.task !== null && key.version !== null) {
        const drain = await drainOf(db, key.queue, key.task, key.version);
        if (drain !== null) {
          warn(`task ${id} is of version ${key.version} of ${key.task} in queue ${key.queue}, which is ${drain.state} (since ${drain.since}): it runs only on a worker that still registers that version, and the drain reports draining until it is gone (\`ripresa versions status ${key.queue} ${key.task} ${key.version}\`)`);
        }
      }
    }
    if (status !== 'not_resumable') return report(ctx, id, status, RESUME);
    const { state } = await db.one<{ state: string | null }>("select ripresa_v1.task_detail($1) ->> 'state' as state", [id]);
    return report(ctx, id, status, { not_resumable: { message: `not resumable: it is ${state ?? 'gone'}; only quarantined, failed and cancelled tasks resume`, exit: EXIT.refused } }, { state });
  },
};

/**
 * tasks rerun (CLI slice 6, item 10): a finished task run again as a new task, through the engine's
 * audited rerun, which copies what the task was asked to do and admits it as any enqueue.
 */
export const tasksRerun: CommandSpec<Ctx> = {
  path: ['tasks', 'rerun'],
  summary: 'run a finished task again as a new task, with its payload and settings, and print the new id (audited)',
  args: [{ name: 'task-id', help: 'the id of a succeeded, failed or cancelled task' }],
  flags: ADMIN_FLAGS,
  details: [
    'Needs the administrator role. The new task has the original\'s queue, task, version, payload, headers, priority,',
    'attempt and retry settings and concurrency key, and is ready now, without the original\'s idempotency key: its',
    'handler runs again in full, so it must be safe to repeat (a charge, an email). The original stays as it was.',
    'Exit 0 rerun, 7 not finished (its state is shown) or the queue\'s max_outstanding refused it, 6 no such task.',
  ].join('\n'),
  async run(ctx) {
    const id = ctx.uuid(0);
    const db = await ctx.db();
    const row = await db.one<{ status: string; task_id: string | null }>('select status, task_id from ripresa_v1.rerun($1, $2::jsonb)', [id, JSON.stringify(ctx.adminOptions())]);
    if (row.status === 'rerun') {
      if (ctx.json) ctx.emit({ task_id: id, status: row.status, new_task_id: row.task_id });
      else ctx.out(`task ${id}: rerun as task ${row.task_id} (ripresa tasks show ${row.task_id})`);
      return EXIT.ok;
    }
    if (row.status !== 'not_finished') return report(ctx, id, row.status, {});
    const { state } = await db.one<{ state: string | null }>("select ripresa_v1.task_detail($1) ->> 'state' as state", [id]);
    const resume = state === 'quarantined' ? ' (`ripresa tasks resume` resumes a quarantined one)' : '';
    return report(ctx, id, row.status, { not_finished: { message: `not finished: it is ${state ?? 'gone'}; only succeeded, failed and cancelled tasks rerun${resume}`, exit: EXIT.refused } }, { state });
  },
};

function report(ctx: Ctx, id: string, status: string, outcomes: Record<string, { readonly message: string; readonly exit: number }>, extra: Record<string, unknown> = {}): number {
  if (status === 'not_found') throw new CliError('not_found', `no task ${id}`, 'check the id; retention deletes finished tasks after their queue\'s retention period');
  const outcome = outcomes[status] ?? { message: status, exit: EXIT.internal };
  if (ctx.json) ctx.emit({ task_id: id, status, ...extra });
  else ctx.out(`task ${id}: ${outcome.message}`);
  return outcome.exit;
}
