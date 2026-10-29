// A generic long-running program for the process-control harness tests.
//
//   node ticker.ts [--interval <ms>] [--children <n>] [--ignore-term] [--no-ready] [--die-early]
//                  [--exit-after <ms> --code <n>] [--start-after <ms>]
//
// With --start-after it prints nothing at all for that long first, as a process slow to start (on
// a loaded host) would.
// Prints "pid <pid>", "child <pid>" for each child it starts in its own process group, "ready",
// then "tick <n> <pid>" every interval, and "warn <n> <pid>" on stderr every third tick. Children
// tick the same way into the same output. On SIGTERM it prints "terminating <pid>" and exits 0,
// unless --ignore-term. TICKER_GREETING, when set, is printed first.

import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const args = process.argv.slice(2);
const flag = (name: string): boolean => args.includes(name);
const value = (name: string, fallback: number): number => {
  const at = args.indexOf(name);
  return at >= 0 ? Number(args[at + 1]) : fallback;
};

const interval = value('--interval', 50);
const say = (text: string): void => {
  process.stdout.write(`${text}\n`);
};

if (args.includes('--start-after')) await new Promise((resolve) => setTimeout(resolve, value('--start-after', 0)));

if (process.env.TICKER_GREETING !== undefined) say(`greeting ${process.env.TICKER_GREETING}`);

if (flag('--die-early')) {
  process.stderr.write('boom\n');
  process.exit(3);
}

process.on('SIGTERM', () => {
  if (flag('--ignore-term')) {
    say(`ignoring SIGTERM ${process.pid}`);
    return;
  }
  say(`terminating ${process.pid}`);
  process.exit(0);
});

if (!flag('--child')) {
  say(`pid ${process.pid}`);
  const passOn = ['--child', '--interval', String(interval), ...(flag('--ignore-term') ? ['--ignore-term'] : [])];
  for (let i = 0; i < value('--children', 0); i += 1) {
    // Not detached: the child stays in our process group, as a worker's subprocess would.
    const child = spawn(process.execPath, [fileURLToPath(import.meta.url), ...passOn], { stdio: 'inherit' });
    say(`child ${child.pid}`);
  }
  if (!flag('--no-ready')) say('ready');
}

let n = 0;
setInterval(() => {
  n += 1;
  say(`tick ${n} ${process.pid}`);
  if (n % 3 === 0) process.stderr.write(`warn ${n} ${process.pid}\n`);
}, interval);

if (args.includes('--exit-after')) {
  setTimeout(() => process.exit(value('--code', 0)), value('--exit-after', 0));
}
