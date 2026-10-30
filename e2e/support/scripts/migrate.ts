// The reference migration client (e2e/support/migrate.ts) as a process, so a test can kill it as
// a crash would: node migrate.ts <bundle file> [--dry-run] [--takeover] [--lock-wait-ms <n>]
// [--role <owner>], as DATABASE_URL's user (the owner, or a member of it with --role). Logs
// "[migrate] ..." lines on stderr, prints the result as one JSON line on stdout, and exits 0; on a
// failure prints "error <SQLSTATE> <message>" and exits 1.

import { readFileSync } from 'node:fs';

import { MigrationError, migrate } from '../migrate.ts';

const args = process.argv.slice(2);
const file = args.find((arg, i) => !arg.startsWith('--') && args[i - 1] !== '--lock-wait-ms' && args[i - 1] !== '--role');
const lockWait = args.indexOf('--lock-wait-ms');
const role = args.indexOf('--role');
if (file === undefined || process.env.DATABASE_URL === undefined) {
  console.error('usage: DATABASE_URL=<owner url> node migrate.ts <bundle file> [--dry-run] [--takeover] [--lock-wait-ms <n>]');
  process.exit(2);
}
try {
  const result = await migrate({
    url: process.env.DATABASE_URL,
    bundle: readFileSync(file, 'utf8'),
    dryRun: args.includes('--dry-run'),
    takeover: args.includes('--takeover'),
    ...(lockWait >= 0 ? { lockWaitMs: Number(args[lockWait + 1]) } : {}),
    ...(role >= 0 && args[role + 1] !== undefined ? { role: args[role + 1] } : {}),
    log: (line) => console.error(`[migrate] ${line}`),
  });
  console.log(JSON.stringify(result));
} catch (error) {
  const code = error instanceof MigrationError ? error.code : (error as { code?: string }).code;
  console.log(`error ${code ?? '-'} ${String((error as Error).message).split('\n')[0]}`);
  process.exit(1);
}
