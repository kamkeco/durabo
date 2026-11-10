// What a callback may leave in its scratch directory (E11 engine round 1j, round 1i's B6): a nested
// directory without write permission, which rmSync alone can't remove; and how a test cleans up
// after it.

import { chmodSync, existsSync, lstatSync, mkdirSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

/**
 * Makes `locked/inner/file` in `dir`, `inner` and `locked` then made 0500; with `outside`, a symlink
 * to it in `inner` too (the removal must unlink it, and leave its target as it is).
 */
export function lock(dir: string, outside?: string): void {
  const inner = join(dir, 'locked', 'inner');
  mkdirSync(inner, { recursive: true });
  writeFileSync(join(inner, 'file'), 'owned\n');
  if (outside !== undefined) symlinkSync(outside, join(inner, 'outside'));
  chmodSync(inner, 0o500);
  chmodSync(join(dir, 'locked'), 0o500);
}

/** Removes `dir` after lock(dir), whatever's left of it: the locked directories opened up first. */
export function unlock(dir: string): void {
  for (const path of [join(dir, 'locked'), join(dir, 'locked', 'inner')]) {
    if (existsSync(path) && !lstatSync(path).isSymbolicLink()) chmodSync(path, 0o700);
  }
  rmSync(dir, { recursive: true, force: true });
}
