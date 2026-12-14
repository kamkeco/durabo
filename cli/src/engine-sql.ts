// What `migrate` carries: the engine's SQL files, which install it into an empty database, and the
// migration bundle (sql/migrations/bundle.json), whose text E17's loop hands the engine as is. The
// files: DURABO_SQL_DIR when set (as the SDKs read it), else those build.mjs embedded in the
// executable, else, running from source, the repository's sql/durabo. The bundle: DURABO_BUNDLE
// (a file) when set, else the embedded text, else the repository's.

import { readFileSync } from 'node:fs';
import { join } from 'node:path';

import { engineFiles, sourceHash, sqlDir } from 'durabo/admin';

import { usage } from './errors.ts';

declare const __DURABO_ENGINE_SQL__: ReadonlyArray<{ name: string; text: string }> | undefined;
declare const __DURABO_BUNDLE__: string | undefined;

export interface EngineSql {
  readonly files: ReadonlyArray<{ readonly name: string; readonly text: string }>;
  /** The digest the installer records (durabo.installation.source_hash). */
  readonly hash: string;
  /** Where they come from, for messages. */
  readonly origin: string;
  /** Their directory, unless they are embedded. */
  readonly dir: string | undefined;
}

let cached: EngineSql | undefined;

export function engineSql(): EngineSql {
  if (cached !== undefined) return cached;
  const env = process.env.DURABO_SQL_DIR;
  let files: ReadonlyArray<{ name: string; text: string }>;
  let origin: string;
  let dir: string | undefined;
  if (env) {
    try {
      files = engineFiles(env);
    } catch (err) {
      throw usage(`DURABO_SQL_DIR (${env}) has no engine files: ${err instanceof Error ? err.message : String(err)}`,
        'point DURABO_SQL_DIR at the engine\'s sql/durabo, or unset it to use the files this CLI carries');
    }
    origin = `DURABO_SQL_DIR (${env})`;
    dir = env;
  } else if (typeof __DURABO_ENGINE_SQL__ !== 'undefined') {
    files = __DURABO_ENGINE_SQL__;
    origin = 'this CLI';
  } else {
    dir = sqlDir();
    files = engineFiles(dir);
    origin = dir;
  }
  cached = { files, hash: sourceHash(files), origin, dir };
  return cached;
}

export interface EngineBundle {
  /** The bundle file's text, byte for byte: the engine checks it, the CLI never parses it. */
  readonly text: string;
  /** Where it comes from, for messages. */
  readonly origin: string;
}

export function engineBundle(): EngineBundle {
  const env = process.env.DURABO_BUNDLE;
  if (env) {
    try {
      return { text: readFileSync(env, 'utf8'), origin: `DURABO_BUNDLE (${env})` };
    } catch (err) {
      throw usage(`DURABO_BUNDLE (${env}) can't be read: ${err instanceof Error ? err.message : String(err)}`,
        'point DURABO_BUNDLE at a migration bundle file, or unset it to use the bundle this CLI carries');
    }
  }
  if (typeof __DURABO_BUNDLE__ === 'string') return { text: __DURABO_BUNDLE__, origin: 'this CLI' };
  const file = join(engineSql().dir ?? sqlDir(), '..', 'migrations', 'bundle.json');
  return { text: readFileSync(file, 'utf8'), origin: file };
}
