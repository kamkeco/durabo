// What the Concepts pages' tests share (site/docs/concepts/, a test file per page, since a docs
// test file claims every sample id it names on every page it names). Each page's Python sample runs
// as the page has it, on the SDK's own virtualenv, against the test database; the DSN is the only
// text a test replaces. A sample is a script the page runs as its reader does: `python <file> worker`
// in one terminal and `python <file>` in another, which enqueues and prints the result. Each test
// checks what the page says the two print. The guarantees a page states are proven by the tests it
// links to (failure-model.e2e.ts checks every such link).

import { mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { REPO_ROOT } from '../../fixtures/db.ts';
import { expect } from '../../fixtures/index.ts';
import type { ManagedProcess, Processes } from '../../fixtures/index.ts';
import { type Sample, withDatabaseUrl } from './support.ts';

export interface Script {
  readonly dir: string;
  readonly file: string;
}

/** A page's sample as a script in a scratch directory, under its title, with the test database's URL in place of the page's. */
export function script(sample: Sample, url: string): Script {
  const code = withDatabaseUrl(sample.code, url);
  expect(code, 'the page has a DSN the test replaces').not.toBe(sample.code);
  const dir = mkdtempSync(join(tmpdir(), 'ripresa-concepts-'));
  const file = join(dir, sample.attrs.title as string);
  writeFileSync(file, code);
  return { dir, file };
}

/** `python <file> [args]` as a reader runs it: on the SDK's virtualenv, with nothing of the harness's Python or database settings. */
export function python(procs: Processes, name: string, at: Script, args: string[] = []): Promise<ManagedProcess> {
  return procs.spawn(name, ['uv', 'run', '--project', join(REPO_ROOT, 'sdk', 'python'), '--frozen', '--quiet', 'python', at.file, ...args], {
    cwd: at.dir,
    env: { RIPRESA_DSN: undefined, PGOPTIONS: undefined, VIRTUAL_ENV: undefined, UV_PROJECT_ENVIRONMENT: undefined, PYTHONPATH: undefined, PYTHONDONTWRITEBYTECODE: '1' },
  });
}

/** The lines of a process's stdout that start with `prefix`. */
export function lines(proc: ManagedProcess, prefix: string): string[] {
  return proc.output('out').split('\n').filter((l) => l.startsWith(prefix));
}

/** Runs the sample's main to its end beside a worker; returns both, the worker still running, and what main printed. */
export async function runBeside(procs: Processes, at: Script, timeoutMs = 120_000): Promise<{ worker: ManagedProcess; main: ManagedProcess; printed: string[] }> {
  const worker = await python(procs, 'concepts-worker', at, ['worker']);
  const main = await python(procs, 'concepts-main', at);
  const exit = await main.waitForExit({ timeoutMs });
  expect(exit.code, `${main.output()}\n--- worker\n${worker.output()}`).toBe(0);
  return { worker, main, printed: main.output('out').trim().split('\n') };
}
