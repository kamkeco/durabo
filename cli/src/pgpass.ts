// The password file, read as libpq reads it, so that its problems reach the CLI's own output
// rather than node-postgres's pgpass module writing them to stderr (CLI review 1, F3). It's read
// only when the server asks for a password and the connection has none of its own (in the URL, or
// PGPASSWORD): PGPASSFILE, else ~/.pgpass (%APPDATA%\postgresql\pgpass.conf on Windows). A file
// that isn't a plain file, or has group or world access, is ignored, as libpq ignores it; one that
// can't be read gives no password. Each such problem is a warning, and part of the fix when
// authentication then fails. The first line whose host, port, database and user match (each may be
// `*`) gives the password; a backslash escapes a colon or a backslash.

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

/** A line's five fields: the first four end at an unescaped colon, the password takes the rest. */
function fields(line: string): string[] | undefined {
  const out: string[] = [];
  let field = '';
  for (let i = 0; i < line.length; i++) {
    const ch = line[i] as string;
    if (ch === '\\' && i + 1 < line.length) {
      i += 1;
      field += line[i];
    } else if (ch === ':' && out.length < 4) {
      out.push(field);
      field = '';
    } else {
      field += ch;
    }
  }
  out.push(field);
  return out.length === 5 ? out : undefined;
}

/** The password file's password for the connection, or undefined. */
export function passwordFromFile(q: PassFileQuery, env: NodeJS.ProcessEnv = process.env): string | undefined {
  if (env.PGPASSWORD !== undefined) return undefined;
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
  const host = q.host || 'localhost';
  const port = Number(q.port || 5432);
  for (const line of text.split(/\r?\n/)) {
    if (line === '' || line.startsWith('#')) continue;
    const f = fields(line);
    if (f === undefined) continue;
    const [h, p, d, u, password] = f as [string, string, string, string, string];
    const hostMatches = h === '*' || h === host || (host.startsWith('/') && h === 'localhost');
    if (hostMatches && (p === '*' || Number(p) === port) && (d === '*' || d === q.database) && (u === '*' || u === q.user)) return password;
  }
  return undefined;
}
