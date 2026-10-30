// The engine's SQL files that `migrate` installs: RIPRESA_SQL_DIR when set (as the SDKs read it),
// else the files build.mjs embedded in the bundle, else, running from source, the repository's
// sql/ripresa. The SDK's migrate reads a directory, so embedded files are written to a temporary
// one for the length of the install.

import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { engineFiles, sourceHash, sqlDir } from 'ripresa/admin';

import { usage } from './errors.ts';

declare const __RIPRESA_ENGINE_SQL__: ReadonlyArray<{ name: string; text: string }> | undefined;

export interface EngineSql {
  readonly files: ReadonlyArray<{ readonly name: string; readonly text: string }>;
  /** The digest the installer records (ripresa.installation.source_hash). */
  readonly hash: string;
  /** Where they come from, for messages. */
  readonly origin: string;
  /** Their directory, unless they are embedded. */
  readonly dir: string | undefined;
}

let cached: EngineSql | undefined;

export function engineSql(): EngineSql {
  if (cached !== undefined) return cached;
  const env = process.env.RIPRESA_SQL_DIR;
  let files: ReadonlyArray<{ name: string; text: string }>;
  let origin: string;
  let dir: string | undefined;
  if (env) {
    try {
      files = engineFiles(env);
    } catch (err) {
      throw usage(`RIPRESA_SQL_DIR (${env}) has no engine files: ${err instanceof Error ? err.message : String(err)}`,
        'point RIPRESA_SQL_DIR at the engine\'s sql/ripresa, or unset it to use the files this CLI carries');
    }
    origin = `RIPRESA_SQL_DIR (${env})`;
    dir = env;
  } else if (typeof __RIPRESA_ENGINE_SQL__ !== 'undefined') {
    files = __RIPRESA_ENGINE_SQL__;
    origin = 'this CLI';
  } else {
    dir = sqlDir();
    files = engineFiles(dir);
    origin = dir;
  }
  cached = { files, hash: sourceHash(files), origin, dir };
  return cached;
}

/** Runs `fn` with a directory holding the engine's files. */
export async function withSqlDir<T>(fn: (dir: string) => Promise<T>): Promise<T> {
  const sql = engineSql();
  if (sql.dir !== undefined) return fn(sql.dir);
  const dir = mkdtempSync(join(tmpdir(), 'ripresa-sql-'));
  try {
    for (const file of sql.files) writeFileSync(join(dir, file.name), file.text);
    return await fn(dir);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}
