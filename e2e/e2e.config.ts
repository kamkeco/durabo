import type { E2EConfig } from 'e2e';

// Ripresa is a library, not an app, so the suite runs on a target with no engine: no browser, no
// device, no model calls. Tests drive PostgreSQL and the SDKs through the fixtures in ./fixtures.
// Web targets for the UI (epic E19) get added here when it exists.
export default {
  projectId: 'ripresa',
  targets: [{ name: 'postgres', platform: 'postgres' }],
  tests: 'tests/**/*.e2e.ts',
  timeout: 300_000,
  // Never retry: in a correctness project a flaky pass is a bug report, not a pass.
  retries: 0,
  reporters: ['list'],
  cache: 'off',
} satisfies E2EConfig;
