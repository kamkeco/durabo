// The password file, read as libpq reads it, so that its problems reach the CLI's own output
// rather than node-postgres's pgpass module writing them to stderr (CLI review 1, F3). It's read
// only when the server asks for a password and the connection has none of its own (in the URL, or
// PGPASSWORD): PGPASSFILE, else ~/.pgpass (%APPDATA%\postgresql\pgpass.conf on Windows). A file
// that isn't a plain file, or has group or world access, is ignored, as libpq ignores it; one that
// can't be read gives no password. Each such problem is a warning, and part of the fix when
// authentication then fails. The first line whose host, port, database and user match gives the
// password, matched as libpq's fe-connect.c matches them (CLI review 2, N7): a field that is
// exactly `*` matches anything, and any other, its backslash escapes undone, must equal the value
// (so `\*` is a literal star); a `localhost` line matches no host or a socket in a default socket
// directory; the password ends at the first unescaped colon; an empty PGPASSWORD counts as unset.

import { readFileSync, statSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';

import { warn } from './warnings.ts';

export interface PassFileTrouble {
  /** What's wrong, naming the file. */
  readonly problem: string;
  /** What to do about it. */
  readonly fix: string;
}

let trouble: PassFileTrouble | undefined;

/** The password file's problem, when a connection needed the file and couldn't use it. */
export function passFileTrouble(): PassFileTrouble | undefined {
  return trouble;
}

function note(found: PassFileTrouble): undefined {
  trouble = found;
  warn(found.problem);
  return undefined;
}

/** The connection a password is wanted for, as node-postgres passes it. */
export interface PassFileQuery {
  readonly host?: string | null;
  readonly port?: number | string | null;
  readonly database?: string | null;
  readonly user?: string | null;
}

/**
 * The socket directories a `localhost` line stands for, besides no host at all: libpq's compiled-in
 * DEFAULT_PGSOCKET_DIR, which is /tmp upstream and /var/run/postgresql in Debian's and Red Hat's
 * builds. A socket in any other directory matches only a line naming that directory.
 */
const DEFAULT_SOCKET_DIRS: readonly string[] = ['/tmp', '/var/run/postgresql'];

/**
 * libpq's pwdfMatchesString: whether the field of `line` that starts at `from` matches `value`,
 * returning where the next field starts, or -1. A field that is exactly `*` matches anything; any
 * other matches when, with each backslash escape undone, it equals the value, so `\*` is a literal
 * star and `\:` a colon. A field ends at an unescaped colon; one the line ends in matches nothing.
 */
function matchField(line: string, from: number, value: string): number {
  if (line[from] === '*' && line[from + 1] === ':') return from + 2;
  let i = from;
  let at = 0;
  while (i < line.length) {
    let escaped = false;
    if (line[i] === '\\') {
      i += 1;
      escaped = true;
    }
    if (!escaped && line[i] === ':' && at === value.length) return i + 1;
    if (at === value.length || line[i] !== value[at]) return -1;
    i += 1;
    at += 1;
  }
  return -1;
}

/** The password that starts at `from`: up to the first unescaped colon or the line's end, escapes undone, as libpq reads it. */
function passwordAt(line: string, from: number): string {
  let out = '';
  for (let i = from; i < line.length && line[i] !== ':'; i++) {
    if (line[i] === '\\' && i + 1 < line.length) i += 1;
    out += line[i];
  }
  return out;
}

/** The password file's password for the connection, or undefined. An empty PGPASSWORD counts as unset, as in libpq. */
export function passwordFromFile(q: PassFileQuery, env: NodeJS.ProcessEnv = process.env): string | undefined {
  if (env.PGPASSWORD) return undefined;
  if (!q.database || !q.user) return undefined;
  const windows = process.platform === 'win32';
  const file = env.PGPASSFILE || (windows ? join(env.APPDATA || '.', 'postgresql', 'pgpass.conf') : join(env.HOME || homedir(), '.pgpass'));
  let text: string;
  try {
    const stat = statSync(file);
    if (!stat.isFile()) return note({ problem: `password file ${file} is not a plain file, so its passwords aren't used`, fix: `make ${file} a plain file, or point PGPASSFILE at one` });
    if (!windows && (stat.mode & 0o077) !== 0) {
      const mode = (stat.mode & 0o777).toString(8).padStart(4, '0');
      return note({ problem: `password file ${file} has group or world access (mode ${mode}), so its passwords aren't used`, fix: `chmod 0600 ${file}` });
    }
    text = readFileSync(file, 'utf8');
  } catch (err) {
    const code = (err as NodeJS.ErrnoException).code;
    if (code === 'ENOENT' || code === 'ENOTDIR') return undefined;
    return note({
      problem: `password file ${file} can't be read (${code ?? (err instanceof Error ? err.message : String(err))}), so its passwords aren't used`,
      fix: `let the user the CLI runs as read it: make that user its owner, and chmod 0600 ${file}`,
    });
  }
  // As libpq: no host, or a socket in the default directory, is `localhost`; the port is compared as text.
  const host = q.host && !DEFAULT_SOCKET_DIRS.includes(q.host) ? q.host : 'localhost';
  const port = String(q.port || 5432);
  for (const raw of text.split('\n')) {
    if (raw.startsWith('#')) continue;
    const line = raw.replace(/[\r\n]+$/, '');
    if (line === '') continue;
    let at = matchField(line, 0, host);
    if (at >= 0) at = matchField(line, at, port);
    if (at >= 0) at = matchField(line, at, q.database);
    if (at >= 0) at = matchField(line, at, q.user);
    if (at >= 0) return passwordAt(line, at);
  }
  return undefined;
}
