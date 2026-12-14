// ripresa export (CLI slice 9; E11; contract "Changing workflow code (E11)", export_page; design
// .ael/versioning.k, interface.history_export): tasks' recorded histories as export format 1, which
// `python -m ripresa replay` replays against new code.
//
// The transaction protocol: pages are read in REPEATABLE READ READ ONLY transactions, which never
// hold an xid (nothing here writes or locks a row). A transaction is committed whenever a page ends at
// a task boundary, so a snapshot lives for the pages of at most one task that runs across calls; such
// a task goes on in the transaction that read its first page, with the engine's token. Each task's
// lines are held until its end line and written then (in memory up to 64 MiB, then in a temporary
// file). When a continuation fails (25000, 40001 from a standby's recovery conflict, a lost
// connection), the CLI rolls back, drops the task's held lines and exports it again from its first
// line in a new transaction, at most three times; then it leaves the task out, names it on stderr,
// counts it as incomplete and exits 7. --snapshot whole keeps one transaction for the whole export:
// one point in time, every task once; a failure stops it, and the tasks not written are left out.

import { closeSync, mkdtempSync, openSync, readFileSync, readSync, rmSync, writeSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import type { CommandSpec } from '../args.ts';
import type { Ctx } from '../context.ts';
import type { Db } from '../db.ts';
import { CliError, EXIT, toCliError, usage } from '../errors.ts';
import { int } from '../output.ts';
import { warn as warning } from '../warnings.ts';

const MEMORY = 64 * 1024 * 1024;
const RESTARTS = 3;
const PAGE_TASKS = 100;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/** A task's lines, held until its end line: in memory, then in a temporary file past 64 MiB. */
class Held {
  #lines: string[] = [];
  #bytes = 0;
  #file: { dir: string; fd: number } | undefined;
  count = 0;

  add(line: string): void {
    this.count++;
    if (this.#file !== undefined) {
      writeSync(this.#file.fd, `${line}\n`);
      return;
    }
    this.#lines.push(line);
    this.#bytes += Buffer.byteLength(line) + 1;
    if (this.#bytes > MEMORY) {
      const dir = mkdtempSync(join(tmpdir(), 'ripresa-export-'));
      const fd = openSync(join(dir, 'task.jsonl'), 'w+');
      writeSync(fd, `${this.#lines.join('\n')}\n`);
      this.#lines = [];
      this.#file = { dir, fd };
    }
  }

  /** Writes the held lines to `out`; returns their bytes. */
  flush(out: number): number {
    let bytes = 0;
    if (this.#file !== undefined) {
      const buffer = Buffer.alloc(1024 * 1024);
      let position = 0;
      for (;;) {
        const n = readSync(this.#file.fd, buffer, 0, buffer.length, position);
        if (n === 0) break;
        writeSync(out, buffer, 0, n);
        position += n;
        bytes += n;
      }
    } else if (this.#lines.length > 0) {
      const text = `${this.#lines.join('\n')}\n`;
      writeSync(out, text);
      bytes += Buffer.byteLength(text);
    }
    this.drop();
    return bytes;
  }

  drop(): void {
    if (this.#file !== undefined) {
      closeSync(this.#file.fd);
      rmSync(this.#file.dir, { recursive: true, force: true });
      this.#file = undefined;
    }
    this.#lines = [];
    this.#bytes = 0;
    this.count = 0;
  }
}

interface Cursor {
  readonly filter: unknown;
  readonly path: string;
  readonly key: unknown;
  readonly task: { id: string } | null;
  readonly txn: string | null;
}

/** Whether a page call's failure is one the protocol restarts the task for. */
function restartable(err: unknown): boolean {
  const code = (err as { code?: unknown }).code;
  if (typeof code !== 'string') return true; // no SQLSTATE: the connection went
  return code === '25000' || code === '40001' || code === '57P01' || code === '57P03' || code.startsWith('08') || /^E[A-Z]+$/.test(code);
}

function filterOf(ctx: Ctx): Record<string, unknown> {
  const which = ['live', 'finished', 'all'].filter((w) => ctx.bool(w));
  if (which.length > 1) throw usage(`--${which[0]} and --${which[1]} both given`, 'give one of --live (the default), --finished and --all');
  const filter: Record<string, unknown> = { which: which[0] ?? 'live' };
  const queue = ctx.str('queue');
  const task = ctx.str('task');
  if (queue !== undefined) filter.queue = queue;
  if (task !== undefined) filter.task = task;
  if (ctx.invocation.flags.has('version')) filter.version = ctx.int('version', 1, 2_147_483_647, 1);
  const ids = ctx.str('ids');
  if (ids !== undefined) {
    let textIds: string;
    try {
      textIds = readFileSync(ids, 'utf8');
    } catch (err) {
      throw usage(`--ids ${JSON.stringify(ids)}: can't read it (${(err as NodeJS.ErrnoException).code ?? 'error'})`, 'give a file of task ids, one a line');
    }
    const list = textIds.split(/\s+/).filter((w) => w !== '');
    const bad = list.find((w) => !UUID.test(w));
    if (bad !== undefined) throw usage(`--ids: ${JSON.stringify(bad)} isn't a task id`, 'give a file of task ids, one a line');
    if (list.length === 0 || list.length > 1000) throw usage(`--ids: ${int(list.length)} task ids; 1 to 1,000 a run`, 'split the list');
    filter.task_ids = list.map((w) => w.toLowerCase());
  }
  if (ctx.bool('no-results')) filter.no_results = true;
  return filter;
}

export const exportCommand: CommandSpec<Ctx> = {
  path: ['export'],
  summary: 'write tasks\' recorded histories (export format 1) for `python -m ripresa replay`',
  flags: [
    { name: 'queue', type: 'string', value: '<queue>', help: 'only this queue' },
    { name: 'task', type: 'string', value: '<name>', help: 'only tasks of this name (with --queue, live tasks come through the version inventory\'s index)' },
    { name: 'version', type: 'int', value: '<n>', help: 'only this handler version' },
    { name: 'live', type: 'bool', help: 'live tasks: every state but succeeded, failed and cancelled (the default)' },
    { name: 'finished', type: 'bool', help: 'finished tasks only' },
    { name: 'all', type: 'bool', help: 'live and finished tasks' },
    { name: 'ids', type: 'string', value: '<file>', help: 'only these task ids, one a line (1 to 1,000)' },
    { name: 'limit', type: 'int', value: '<n>', help: 'at most this many tasks, 1 to 10000000 (default 10000)' },
    { name: 'no-results', type: 'bool', help: 'leave each task\'s own result out (a replay doesn\'t need it)' },
    { name: 'snapshot', type: 'string', value: 'task|whole', help: 'task: each task under its own snapshot (default); whole: one snapshot for the whole export' },
    { name: 'out', type: 'string', value: '<file>', help: 'write the file here (default: stdout)' },
  ],
  details: [
    'Needs the observer role: the file holds production data (payloads, step values, messages and, without --no-results,',
    'results). Each task\'s lines come under one snapshot; with --snapshot task (the default) the export as a whole isn\'t one',
    'point in time, and --snapshot whole holds one snapshot (and vacuum\'s horizon) for its whole run. A task whose history',
    'changed while it was read across calls is exported again from its first line, at most three times, then left out.',
    'The summary goes to stderr (--json: to stdout as one document, which needs --out). Exit 0 every task written, 7 a task',
    'was left out (named on stderr), 2 usage.',
  ].join('\n'),
  async run(ctx) {
    const filter = filterOf(ctx);
    const limit = ctx.int('limit', 1, 10_000_000, 10_000);
    const snapshot = ctx.str('snapshot') ?? 'task';
    if (snapshot !== 'task' && snapshot !== 'whole') throw usage(`--snapshot ${JSON.stringify(snapshot)}: task or whole`);
    const outPath = ctx.str('out');
    if (ctx.json && outPath === undefined) throw usage('--json prints the summary on stdout, where the histories go without --out', 'give --out <file>');
    let db: Db = await ctx.db();
    const hello = await db.hello();
    const out = outPath === undefined ? 1 : openSync(outPath, 'w');
    // On stderr once the command ends, as every warning of the CLI (main.ts): lines, or with --json the one object.
    const warn = (line: string): void => {
      warning(line);
    };
    warn(`export: the file holds production data: payloads, step values, messages${filter.no_results === true ? '' : ' and results'}; keep it as you keep the database`);
    if (snapshot === 'whole') warn('export: --snapshot whole holds one snapshot for the whole run: vacuum waits for it on a primary, and on a hot standby a recovery conflict can cancel it, which stops the export');
    const header = { type: 'export', format: 1, protocol: 1, exported_at: new Date().toISOString().replace(/(\.\d{3})Z$/, '$1000Z'), source_hash: hello.source_hash ?? null, snapshot, filter };
    let bytes = 0;
    let lines = 1;
    const headerText = `${JSON.stringify(header)}\n`;
    writeSync(out, headerText);
    bytes += Buffer.byteLength(headerText);

    let tasks = 0;
    let pageCapped = false;
    const leftOut: string[] = [];
    const restarts = new Map<string, number>();
    const held = new Held();
    let cursor: Cursor | null = null;
    let inTxn = false;
    let stopped: string | undefined;
    const q = async (text: string, params: unknown[] = []): Promise<Array<Record<string, unknown>>> => (await db.client.query(text, params)).rows as Array<Record<string, unknown>>;
    const begin = async (): Promise<void> => {
      await q('begin isolation level repeatable read read only');
      inTxn = true;
    };
    const end = async (how: 'commit' | 'rollback'): Promise<void> => {
      if (!inTxn) return;
      inTxn = false;
      await q(how).catch(() => undefined);
    };

    try {
      let boundary: Cursor | null = null; // the cursor before the task in progress: where it starts again
      let inside: Cursor | null = null; // the last cursor inside the task in progress
      let current: string | undefined; // the task in progress (its lines held)
      while (tasks < limit) {
        if (!inTxn) {
          await begin();
          boundary = cursor;
          inside = null;
        }
        let rows: Array<Record<string, unknown>>;
        const want = Math.min(PAGE_TASKS, limit - tasks);
        try {
          rows = await q('select line::text as line from ripresa_v1.export_page($1::jsonb, $2::jsonb, $3) as line', [
            JSON.stringify(filter), cursor === null ? null : JSON.stringify(cursor), want,
          ]);
        } catch (err) {
          if (!restartable(err)) throw err;
          await end('rollback');
          try {
            await q('select 1');
          } catch {
            // The connection went (a terminated backend): a new one, hello first, for the rest.
            db = await ctx.open();
            await db.hello();
          }
          const failed = current;
          held.drop();
          current = undefined;
          if (snapshot === 'whole') {
            stopped = `the export's transaction failed (${toCliError(err).message}): it stops; the tasks written are whole and of its one snapshot`;
            break;
          }
          const id = failed ?? '(the next task)';
          const n = (restarts.get(id) ?? 0) + 1;
          restarts.set(id, n);
          if (n <= RESTARTS) {
            warn(`export: task ${id}: its export failed (${toCliError(err).message}); exporting it again from its first line (${n} of ${RESTARTS})`);
            cursor = boundary;
            continue;
          }
          if (failed === undefined || inside === null) throw err;
          leftOut.push(failed);
          warn(`export: task ${failed}: left out after ${RESTARTS} restarts (${toCliError(err).message})`);
          cursor = { ...inside, task: null, txn: null }; // after the task left out
          continue;
        }
        let next: Cursor | null = null;
        let returned = 0;
        for (const row of rows) {
          const text = row.line as string;
          const line = JSON.parse(text) as { type: string; task_id?: string; next?: Cursor | null };
          if (line.type === 'page') {
            next = line.next ?? null;
            continue;
          }
          if (line.type === 'task') {
            held.drop();
            current = line.task_id;
          }
          held.add(text);
          if (line.type === 'end') {
            lines += held.count;
            bytes += held.flush(out);
            current = undefined;
            tasks++;
            returned++;
          }
        }
        if (next === null) {
          await end('commit');
          break;
        }
        if (next.task !== null) {
          inside = next; // inside a task: it goes on in this transaction
          cursor = next;
          continue;
        }
        if (returned < want) pageCapped = true;
        cursor = next;
        if (snapshot === 'task') await end('commit');
      }
      if (inTxn) await end('commit');
      held.drop();
    } finally {
      held.drop();
      if (inTxn) await end('rollback');
      if (out !== 1) closeSync(out);
    }

    const more = cursor !== null && tasks >= limit;
    const summary = {
      file: outPath ?? null, tasks, lines, bytes, left_out: leftOut, incomplete: leftOut.length, page_capped: pageCapped,
      limit_reached: more, snapshot, point_in_time: snapshot === 'whole', ...(stopped === undefined ? {} : { stopped }),
    };
    if (ctx.json) ctx.emit(summary);
    warn(`export: ${int(tasks)} task(s), ${int(lines)} lines, ${int(bytes)} bytes${outPath === undefined ? '' : ` to ${outPath}`}; ${int(leftOut.length)} left out${pageCapped ? '; a page was capped by the read budget' : ''}${more ? `; stopped at --limit ${int(limit)}` : ''}`);
    if (snapshot === 'task') warn('export: each task was read under its own snapshot, so the file isn\'t one point in time (--snapshot whole is)');
    if (stopped !== undefined) {
      warn(`export: ${stopped}`);
      return EXIT.refused;
    }
    if (leftOut.length > 0) {
      throw new CliError('refused', `${int(leftOut.length)} task(s) left out of the export: ${leftOut.slice(0, 10).join(', ')}${leftOut.length > 10 ? ', ...' : ''}`,
        'their history changed while they were read across calls three times; export them again later (--ids)');
    }
    return EXIT.ok;
  },
};
