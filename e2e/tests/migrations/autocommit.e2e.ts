// The loop's calls run in autocommit (E17, the brief's item 6 after Astra's traces): migrate_adopt,
// migrate_load and migrate_next, run in a transaction whose REPEATABLE READ or SERIALIZABLE snapshot
// is older than another session's run, fail with 40001 instead of reading the migrations as they
// were; adopt fails so too on an installation changed since its snapshot. In autocommit, and in the
// dry run's transaction, they work at every level. Contract: "Upgrades and history (E17)", "The loop".

import { engineSql } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import { migrate } from '../../support/migrate.ts';
import type { MigrateOptions } from '../../support/migrate.ts';
import { sqlError, withScratch } from '../security/helpers.ts';
import { FINISH, bundleWith, releaseBundle, steps } from './helpers.ts';

const stale = (call: string): string =>
  `migrations: ${call}: this transaction's snapshot is older than another session's migration call, so it would read the migrations as they were: ` +
  "the loop's calls run in autocommit, each its transaction's first statement";

for (const isolation of ['repeatable read', 'serializable'] as const) {
  test(`at ${isolation}, a load or a next whose snapshot is older than another session's run fails with 40001, instead of missing the migration that session registered`, async ({ db }) => {
    const release = JSON.stringify(releaseBundle());
    const newer = JSON.stringify(await bundleWith(db, [{ name: 'registered by a newer client', steps: [FINISH] }]));
    for (const call of ['migrate_load', 'migrate_next'] as const) {
      // A's snapshot first; then B, a newer client, registers migration 2 (or finds it in progress) and
      // stops before its step.
      const a = await db.session();
      await a.query(`begin isolation level ${isolation}`);
      await a.query('select count(*) from ripresa.migrations');
      const stopped = await sqlError(
        migrate({
          url: db.directUrl,
          bundle: newer,
          hook: (point) => {
            if (point === 'statement') throw new Error('stopped');
          },
        }),
      );
      expect(stopped?.message).toBe('stopped');
      expect((await steps(db, 2)).map((s) => s.done)).toEqual([false]);
      // A takes the lock, which B released, in its old transaction.
      expect((await a.query('select status from ripresa.migrate_lock()')).rows).toEqual([{ status: 'acquired' }]);
      const error = await sqlError(
        call === 'migrate_load' ? a.query('select * from ripresa.migrate_load($1::jsonb)', [release]) : a.query('select * from ripresa.migrate_next()'),
      );
      expect([call, error?.code, error?.message]).toEqual([call, '40001', stale(call)]);
      await a.query('rollback');
      await a.query('select ripresa.migrate_unlock()');
    }
    // In autocommit, at the same level, the newer client finishes.
    const run = await migrate({
      url: db.directUrl,
      bundle: newer,
      hook: async (point, client) => {
        if (point === 'lock') await client.query(`set default_transaction_isolation = '${isolation}'`);
      },
    });
    expect(run.schemaVersion).toBe(2);
  });
}

test('an adoption whose snapshot is older than a change of the installation fails with 40001, instead of recording the protocol as it was; a dry run at REPEATABLE READ still works', async ({ db }) => {
  await withScratch(async (scratch) => {
    const a = await scratch.session(true);
    const files = engineSql().files;
    await a.query('begin');
    for (const file of files.filter((f) => !/^97\d_/.test(f.name))) await a.query(file.text);
    await a.query('commit');
    await a.query('begin');
    for (const file of files.filter((f) => /^97\d_/.test(f.name))) await a.query(file.text);
    await a.query('commit');
    const release = JSON.stringify(releaseBundle());
    // A takes the lock as its transaction's first statement, which takes the snapshot; then B changes the installation.
    await a.query('begin isolation level repeatable read');
    expect((await a.query('select status from ripresa.migrate_lock()')).rows).toEqual([{ status: 'acquired' }]);
    const b = await scratch.session(true);
    await b.query('update ripresa.installation set protocol = 2');
    const error = await sqlError(a.query('select ripresa.migrate_adopt($1::jsonb)', [release]));
    expect([error?.code, error?.message]).toEqual(['40001', 'could not serialize access due to concurrent update']);
    await a.query('rollback');
    await a.query('select ripresa.migrate_unlock()');
    expect((await a.query('select count(*)::int as n from ripresa.migrations')).rows).toEqual([{ n: 0 }]);
    await b.query('update ripresa.installation set protocol = 1');
    // The dry run's transaction (BEGIN, adopt, load, plan, ROLLBACK) works at REPEATABLE READ, and writes nothing.
    const client = { url: scratch.directUrl, role: scratch.owner, bundle: release };
    const repeatable: MigrateOptions['hook'] = async (point, c) => {
      if (point === 'lock') await c.query("set default_transaction_isolation = 'repeatable read'");
    };
    const dry = await migrate({ ...client, dryRun: true, hook: repeatable });
    expect([dry.adopt, dry.loaded.map((m) => m.status)]).toEqual(['adopted', ['adopted']]);
    expect((await a.query('select count(*)::int as n from ripresa.migrations')).rows).toEqual([{ n: 0 }]);
    const run = await migrate({ ...client, hook: repeatable });
    expect([run.adopt, run.schemaVersion]).toEqual(['adopted', 1]);
  });
});
