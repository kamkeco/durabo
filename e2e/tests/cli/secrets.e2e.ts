// No output of the CLI shows a connection option's value (final review, slice B, B3): a refusal
// names the parameter and where it came from, never what it was set to, and nothing prints a secret
// libpq knows (password, sslpassword, oauth_client_secret, the SCRAM keys, the URL's user
// information). On 39c776ac a refused option was echoed as keyword=value, so a SCRAM key or an OAuth
// client secret given in the URL reached stderr, in text and in --json.

import type { TestDb } from '../../fixtures/index.ts';
import { expect, test } from '../../fixtures/index.ts';
import { cli } from './helpers.ts';

const MARKER = 'RV_PRIVATE_AUTH_MATERIAL_73';

/** The URL with `parameter=MARKER` added to its query. */
const withParam = (db: TestDb, parameter: string): string => `${db.directUrl}${db.directUrl.includes('?') ? '&' : '?'}${parameter}=${MARKER}`;

/** The URL with MARKER as the password of its user information. */
const withPassword = (db: TestDb): string => {
  const url = new URL(db.directUrl);
  url.password = MARKER;
  return url.toString();
};

interface Case {
  readonly url: (db: TestDb) => string;
  readonly env?: Record<string, string>;
  /** A refusal: status exits 2 and its message names this, the parameter and its source. */
  readonly names?: string;
}

const REFUSED = ['scram_client_key', 'scram_server_key', 'oauth_client_secret', 'oauth_client_id', 'oauth_issuer', 'oauth_scope', 'sslcrldir', 'require_auth', 'sslmode', 'channel_binding', 'connect_timeout', 'hostaddr', 'not_a_libpq_parameter'];

const CASES: Record<string, Case> = {
  ...Object.fromEntries(REFUSED.map((p) => [p, { url: (db: TestDb) => withParam(db, p), names: `${p} in --url: ` }])),
  'PGSSLMODE': { url: (db) => db.directUrl, env: { PGSSLMODE: MARKER }, names: 'PGSSLMODE: ' },
  'PGCONNECT_TIMEOUT': { url: (db) => db.directUrl, env: { PGCONNECT_TIMEOUT: MARKER }, names: 'PGCONNECT_TIMEOUT: ' },
  // Accepted secrets: whatever the command then does, the value stays out of its output.
  'password': { url: (db) => withParam(db, 'password') },
  'sslpassword': { url: (db) => withParam(db, 'sslpassword') },
  'the user information': { url: withPassword },
};

const SECRETS = new Set(['scram_client_key', 'scram_server_key', 'oauth_client_secret', 'password', 'sslpassword', 'the user information']);

test.describe('cli: a connection option\'s value is never printed', () => {
  for (const [name, c] of Object.entries(CASES)) {
    test(`${name}: status, text and --json${SECRETS.has(name) ? ', doctor and migrate --dry-run too' : ''}`, { timeout: 120_000 }, async ({ db, procs }) => {
      const url = c.url(db);
      const commands = SECRETS.has(name) ? [['status'], ['doctor'], ['migrate', '--dry-run']] : [['status']];
      for (const command of commands) {
        for (const format of ['text', 'json'] as const) {
          const args = [...command, ...(format === 'json' ? ['--json'] : [])];
          const run = await cli(procs, null, args, { url, env: c.env ?? {} });
          const output = `${run.stdout}${run.stderr}`;
          expect(output, `${args.join(' ')} (exit ${run.code}):\n${output}`).not.toContain(MARKER);
          if (c.names !== undefined) {
            expect({ args, code: run.code }).toEqual({ args, code: 2 });
            const message = format === 'json' ? (JSON.parse(run.stderr) as { error: { kind: string; message: string } }).error : { kind: 'usage', message: run.stderr };
            expect(message, output).toMatchObject({ kind: 'usage', message: expect.stringContaining(c.names) });
          }
        }
      }
    });
  }
});
