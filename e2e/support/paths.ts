// Paths the fixtures and helper processes share.

import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

/** The e2e project root (e2e/), where the framework runs. */
export const E2E_DIR = join(dirname(fileURLToPath(import.meta.url)), '..');
export const REPO_ROOT = join(E2E_DIR, '..');
export const SUPPORT_DIR = join(E2E_DIR, 'support');
/** Small generic programs the harness tests launch. */
export const SCRIPTS_DIR = join(SUPPORT_DIR, 'scripts');
/** Where a failing test's full process logs are written (gitignored with the rest of .e2e/). */
export const LOG_DIR = join(E2E_DIR, '.e2e', 'logs');
