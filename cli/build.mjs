// Bundles the CLI into one CommonJS file, dist/ripresa.cjs: the CLI, the parts of the TypeScript
// SDK it uses (ripresa/admin, through tsconfig.json's paths), node-postgres, the engine's SQL
// files and the migration bundle, so `migrate` needs nothing from the repository. scripts/build-cli.sh turns the file into a
// single executable (Node's single executable applications want one CommonJS script).
//
//   node build.mjs        (npm run build runs tsc first)

import { chmodSync, mkdirSync, readdirSync, readFileSync, renameSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

import { build } from 'esbuild';

const here = dirname(fileURLToPath(import.meta.url));
const sqlDir = join(here, '..', 'sql', 'ripresa');
const files = readdirSync(sqlDir)
  .filter((name) => name.endsWith('.sql'))
  .sort()
  .map((name) => ({ name, text: readFileSync(join(sqlDir, name), 'utf8') }));
if (files.length === 0) throw new Error(`no .sql files in ${sqlDir}`);
// The migration bundle, byte for byte: migrate hands its text to the engine as is.
const bundle = readFileSync(join(here, '..', 'sql', 'migrations', 'bundle.json'), 'utf8');
const { version } = JSON.parse(readFileSync(join(here, 'package.json'), 'utf8'));

mkdirSync(join(here, 'dist'), { recursive: true });
const outfile = join(here, 'dist', 'ripresa.cjs');
// Written beside it and renamed over it, so a process starting the CLI never reads half a file.
const partial = `${outfile}.${process.pid}.tmp`;
await build({
  absWorkingDir: here,
  entryPoints: ['src/main.ts'],
  bundle: true,
  platform: 'node',
  target: 'node22',
  format: 'cjs',
  outfile: partial,
  banner: { js: '#!/usr/bin/env node' },
  // node-postgres's optional native binding and its Cloudflare socket: never used here.
  external: ['pg-native', 'pg-cloudflare'],
  define: {
    __RIPRESA_ENGINE_SQL__: JSON.stringify(files),
    __RIPRESA_BUNDLE__: JSON.stringify(bundle),
    __RIPRESA_CLI_VERSION__: JSON.stringify(version),
  },
  // The SDK's sqlDir() reads import.meta.url only when no directory is given; the CLI always
  // gives one.
  logOverride: { 'empty-import-meta': 'silent' },
  legalComments: 'eof',
  logLevel: 'warning',
});
chmodSync(partial, 0o755);
renameSync(partial, outfile);
console.log(`built ${outfile} (${files.length} engine files)`);
