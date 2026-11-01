// The entry point, and the top-level handler: every error, expected or not, becomes a message, a
// fix and a documented exit code (errors.ts), as text or as JSON on stderr. No stack trace is ever
// printed, from a command, a rejected promise or an uncaught exception. Warnings, the CLI's and
// those of Node and node-postgres, are printed once at the end (warnings.ts): with --json, stderr
// is empty or one JSON object.

import { type CommandSpec, checkArgs, commandDoc, commandHelp, helpDoc, overviewHelp, resolve } from './args.ts';
import { doctor } from './commands/doctor.ts';
import { migrateCommand } from './commands/migrate.ts';
import { queues, status, version, workers } from './commands/overview.ts';
import { schedulesList, schedulesListAlias, schedulesPause, schedulesPreview, schedulesResume, schedulesShow } from './commands/schedules.ts';
import { tasksCancel, tasksList, tasksResume, tasksShow } from './commands/tasks.ts';
import { Ctx } from './context.ts';
import { redact } from './db.ts';
import { CliError, EXIT, toCliError, usage } from './errors.ts';
import { captureProcessWarnings, takeWarnings } from './warnings.ts';

captureProcessWarnings();

const help: CommandSpec<Ctx> = {
  path: ['help'],
  summary: 'this help; `ripresa help <command>` for one command',
  args: [{ name: 'command', help: 'a command', optional: true }],
  async run() {
    return undefined;
  },
};

export const COMMANDS: ReadonlyArray<CommandSpec<Ctx>> = [
  doctor, status, queues, workers, tasksList, tasksShow, tasksCancel, tasksResume,
  schedulesList, schedulesListAlias, schedulesShow, schedulesPause, schedulesResume, schedulesPreview,
  migrateCommand, version, help,
];

const EXITS = [
  'exit status: 0 ok · 1 doctor found a problem · 2 usage · 3 connection · 4 no or incompatible engine ·',
  '             5 permission denied · 6 not found (migrate: the migration lock is held) ·',
  '             7 refused in the current state (migrate: a step failed) · 70 internal error ·',
  '             130 SIGINT · 143 SIGTERM (the command\'s sessions closed first)',
].join('\n');

let json = process.argv.includes('--json');
/** The command running, whose sessions a signal closes. */
let running: Ctx | undefined;
/** A signal came: the handler below reports and exits, nothing else does. */
let stopping = false;

/** The warnings not yet printed: a `ripresa: warning:` line each, or the "warnings" of stderr's JSON object. */
function pendingWarnings(): { lines: string; list: string[] } {
  const list = takeWarnings().map(redact);
  return { lines: list.map((w) => `ripresa: warning: ${w}\n`).join(''), list };
}

/** Writes the error and the warnings; `done` runs once stderr has taken them (a pipe on macOS writes asynchronously). */
function report(err: CliError, done?: () => void): void {
  const message = redact(err.message);
  const fix = err.fix === undefined ? undefined : redact(err.fix);
  const warnings = pendingWarnings();
  const text = json
    ? `${JSON.stringify({ error: { kind: err.kind, message, fix: fix ?? null, exit: err.exit }, ...(warnings.list.length > 0 ? { warnings: warnings.list } : {}) })}\n`
    : `${warnings.lines}ripresa: ${message}\n${fix === undefined ? '' : `  fix: ${fix}\n`}`;
  process.stderr.write(text, () => done?.());
}

/** After a command that succeeded: its warnings, if any. */
function reportWarnings(): void {
  const warnings = pendingWarnings();
  if (warnings.list.length > 0) process.stderr.write(json ? `${JSON.stringify({ warnings: warnings.list })}\n` : warnings.lines);
}

/** Help for some commands, or one: text, or with --json one JSON document. */
function showHelp(commands: ReadonlyArray<CommandSpec<Ctx>>): number {
  process.stdout.write(json ? `${JSON.stringify(helpDoc(commands), null, 2)}\n` : `${overviewHelp(commands, EXITS)}\n`);
  return EXIT.ok;
}

function showCommand(command: CommandSpec<Ctx>): number {
  process.stdout.write(json ? `${JSON.stringify({ command: commandDoc(command) }, null, 2)}\n` : `${commandHelp(command)}\n`);
  return EXIT.ok;
}

async function main(argv: readonly string[]): Promise<number> {
  const { command, args, invocation } = resolve(argv, COMMANDS);
  json = invocation.json;
  if (command === undefined || command === help) {
    const topic = command === help ? args.join(' ') : '';
    if (topic) {
      const target = COMMANDS.find((c) => c.path.join(' ') === topic);
      if (target === undefined) throw usage(`no command \`${topic}\``);
      return showCommand(target);
    }
    if (command === undefined && invocation.words.length > 0) {
      const members = COMMANDS.filter((c) => c.path[0] === invocation.words[0] && c.path.length > 1);
      if (invocation.help && members.length > 0) return showHelp(members);
      const group = members.map((c) => c.path.join(' '));
      throw usage(group.length > 0 ? `\`ripresa ${invocation.words[0]}\` needs a subcommand: ${group.join(', ')}` : `unknown command \`${invocation.words[0]}\``);
    }
    // No command: the list of them, and exit 2; with --json, a usage error like any other.
    if (command === undefined && !invocation.help && json) throw usage('no command given', 'run `ripresa help` for the commands (`ripresa help --json` lists them as JSON)');
    showHelp(COMMANDS.filter((c) => c !== schedulesListAlias));
    return invocation.help || command === help ? EXIT.ok : EXIT.usage;
  }
  if (invocation.help) return showCommand(command);
  checkArgs(command, args);
  const ctx = new Ctx(invocation, args);
  running = ctx;
  try {
    return (await command.run(ctx)) ?? EXIT.ok;
  } finally {
    await ctx.close();
  }
}

function fail(err: unknown, done?: () => void): void {
  if (stopping) return;
  const e = toCliError(err);
  process.exitCode = e.exit;
  report(e, done);
}

// Exits once the message is written, or after a second if stderr is stuck.
const failNow = (err: unknown): void => {
  setTimeout(() => process.exit(), 1000).unref();
  fail(err, () => process.exit());
};
process.on('uncaughtException', failNow);
process.on('unhandledRejection', failNow);
/**
 * SIGINT and SIGTERM: every session the command opened is closed first, then the CLI says so and
 * exits 130 or 143. Closing a migration's session ends its statement, rolls back what it had open
 * and releases the migration lock, so the next run resumes (contract, "The loop", "Every exit
 * cleans up"). The close is bounded at 3 s; a second signal exits at once.
 */
function interrupt(signal: 'SIGINT' | 'SIGTERM'): void {
  const exit = signal === 'SIGINT' ? EXIT.interrupted : EXIT.terminated;
  if (stopping) process.exit(exit);
  stopping = true;
  process.exitCode = exit;
  setTimeout(() => process.exit(exit), 3000).unref();
  const closed = running === undefined ? Promise.resolve() : running.close();
  void closed.then(() => {
    report(new CliError(signal === 'SIGINT' ? 'interrupted' : 'terminated',
      `${signal === 'SIGINT' ? 'interrupted' : 'stopped'} by ${signal}: the command's database sessions were closed first (a migration's statement ends with its session, what it had open rolls back, and the migration lock is released)`,
      'run the command again: a stopped `ripresa migrate` resumes where it stopped'), () => process.exit(exit));
  });
}
process.on('SIGINT', () => interrupt('SIGINT'));
process.on('SIGTERM', () => interrupt('SIGTERM'));
// `ripresa tasks list | head` closes stdout early: stop quietly.
process.stdout.on('error', (err: NodeJS.ErrnoException) => {
  if (err.code === 'EPIPE') process.exit(process.exitCode ?? 0);
  fail(err);
});

main(process.argv.slice(2)).then(
  (code) => {
    if (stopping) return;
    reportWarnings();
    process.exitCode = code;
    // Every connection is closed by now; this only bounds a stuck socket's teardown.
    setTimeout(() => process.exit(), 5000).unref();
  },
  (err: unknown) => {
    fail(err);
    setTimeout(() => process.exit(), 5000).unref();
  },
);
