// The entry point, and the top-level handler: every error, expected or not, becomes a message, a
// fix and a documented exit code (errors.ts), as text or as JSON on stderr. No stack trace is ever
// printed, from a command, a rejected promise or an uncaught exception.

import { type CommandSpec, checkArgs, commandHelp, overviewHelp, resolve } from './args.ts';
import { doctor } from './commands/doctor.ts';
import { migrateCommand } from './commands/migrate.ts';
import { queues, status, version, workers } from './commands/overview.ts';
import { schedulesList, schedulesListAlias, schedulesPause, schedulesPreview, schedulesResume, schedulesShow } from './commands/schedules.ts';
import { tasksCancel, tasksList, tasksResume, tasksShow } from './commands/tasks.ts';
import { Ctx } from './context.ts';
import { redact } from './db.ts';
import { type CliError, EXIT, toCliError, usage } from './errors.ts';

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
  '             5 permission denied · 6 not found · 7 refused in the current state · 70 internal error',
].join('\n');

let json = process.argv.includes('--json');

/** Writes the error; `done` runs once stderr has taken it (a pipe on macOS writes asynchronously). */
function report(err: CliError, done?: () => void): void {
  const message = redact(err.message);
  const fix = err.fix === undefined ? undefined : redact(err.fix);
  const text = json
    ? `${JSON.stringify({ error: { kind: err.kind, message, fix: fix ?? null, exit: err.exit } })}\n`
    : `ripresa: ${message}\n${fix === undefined ? '' : `  fix: ${fix}\n`}`;
  process.stderr.write(text, () => done?.());
}

async function main(argv: readonly string[]): Promise<number> {
  const { command, args, invocation } = resolve(argv, COMMANDS);
  json = invocation.json;
  if (command === undefined || command === help) {
    const topic = command === help ? args.join(' ') : '';
    if (topic) {
      const target = COMMANDS.find((c) => c.path.join(' ') === topic);
      if (target === undefined) throw usage(`no command \`${topic}\``);
      process.stdout.write(`${commandHelp(target)}\n`);
      return EXIT.ok;
    }
    if (command === undefined && invocation.words.length > 0) {
      const members = COMMANDS.filter((c) => c.path[0] === invocation.words[0] && c.path.length > 1);
      if (invocation.help && members.length > 0) {
        process.stdout.write(`${overviewHelp(members, EXITS)}\n`);
        return EXIT.ok;
      }
      const group = members.map((c) => c.path.join(' '));
      throw usage(group.length > 0 ? `\`ripresa ${invocation.words[0]}\` needs a subcommand: ${group.join(', ')}` : `unknown command \`${invocation.words[0]}\``);
    }
    process.stdout.write(`${overviewHelp(COMMANDS.filter((c) => c !== schedulesListAlias), EXITS)}\n`);
    return invocation.help || command === help ? EXIT.ok : EXIT.usage;
  }
  if (invocation.help) {
    process.stdout.write(`${commandHelp(command)}\n`);
    return EXIT.ok;
  }
  checkArgs(command, args);
  const ctx = new Ctx(invocation, args);
  try {
    return (await command.run(ctx)) ?? EXIT.ok;
  } finally {
    await ctx.close();
  }
}

function fail(err: unknown, done?: () => void): void {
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
process.on('SIGINT', () => {
  process.exitCode = EXIT.interrupted;
  process.exit();
});
// `ripresa tasks list | head` closes stdout early: stop quietly.
process.stdout.on('error', (err: NodeJS.ErrnoException) => {
  if (err.code === 'EPIPE') process.exit(process.exitCode ?? 0);
  fail(err);
});

main(process.argv.slice(2)).then(
  (code) => {
    process.exitCode = code;
    // Every connection is closed by now; this only bounds a stuck socket's teardown.
    setTimeout(() => process.exit(), 5000).unref();
  },
  (err: unknown) => {
    fail(err);
    setTimeout(() => process.exit(), 5000).unref();
  },
);
