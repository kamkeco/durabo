// An install from before E17 (review F11): the client installs no machinery of its own; it stops
// and says how to adopt the install. Once 970 to 974 have run on their own, as the owner, the next
// run adopts the install as the bundle's base, after migrate_adopt has checked that it is the
// install the base describes: its protocol, and every condition of adopt.requires. Contract:
// "Upgrades and history (E17)", "Adopting an install from before E17".

import { engineSql } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import { migrate } from '../../support/migrate.ts';
import { sqlError, withScratch } from '../security/helpers.ts';
import type { Scratch } from '../security/helpers.ts';
import { releaseBundle } from './helpers.ts';

/** Runs these install files as the scratch database's owner, in one transaction. */
async function install(scratch: Scratch, files: readonly { name: string; text: string }[]): Promise<void> {
  const s = await scratch.session(true);
  await s.query('begin');
  try {
    for (const file of files) await s.query(file.text);
    await s.query('commit');
  } catch (error) {
    await s.query('rollback').catch(() => {});
    throw error;
  }
}

test('an install from before E17 is adopted as the base once 970 to 974 have run on it, and only if it is the install the base describes (review F11)', async () => {
  await withScratch(async (scratch) => {
    const files = engineSql().files;
    // 970 to 974 are the migration machinery; 975 (E17's maintainer) is part of the install itself.
    await install(scratch, files.filter((f) => !/^97[0-4]_/.test(f.name)));
    const bundle = JSON.stringify(releaseBundle());
    const client = { url: scratch.directUrl, role: scratch.owner, bundle };

    const before = await sqlError(migrate(client));
    expect([before?.code, before?.message]).toEqual([
      '42883',
      'this install predates migrations (E17): run sql/ripresa/970 to 974 on it once, as the owner, in one transaction; the next run adopts it',
    ]);

    // 970 to 974 on their own: they record nothing, and lock down what they created.
    await install(scratch, files.filter((f) => /^97[0-4]_/.test(f.name)));
    const s = await scratch.session(true);
    expect((await s.query('select * from ripresa.migrations')).rows).toEqual([]);
    expect(
      (await s.query(`select count(*)::int as open from pg_proc where pronamespace = 'ripresa'::regnamespace and has_function_privilege('public', oid, 'execute')`)).rows,
    ).toEqual([{ open: 0 }]);

    // Not the install the base describes: another protocol, or a condition that doesn't hold.
    await s.query('update ripresa.installation set protocol = 2');
    const protocol = await sqlError(migrate(client));
    expect([protocol?.code, protocol?.message]).toEqual([
      '55000',
      'migrate_adopt failed: 55000: migrate_adopt: migration 1 adopts an install of protocol 1; this one was installed with protocol 2 and speaks up to 1',
    ]);
    await s.query('update ripresa.installation set protocol = 1');
    const strict = releaseBundle();
    const base = strict.migrations[0] as { adopt: { requires: unknown[] }; checksum?: string };
    base.adopt.requires.push({ relation: 'ripresa.e17_not_there' });
    delete base.checksum;
    base.checksum = (await s.query<{ sum: string }>('select ripresa.migration_checksum($1::jsonb) as sum', [JSON.stringify(base)])).rows[0]!.sum;
    const requires = await sqlError(migrate({ ...client, bundle: JSON.stringify(strict) }));
    expect([requires?.code, requires?.message]).toEqual([
      '55000',
      'migrate_adopt failed: 55000: migrate_adopt: this install isn\'t the one migration 1 describes: {"relation": "ripresa.e17_not_there"} doesn\'t hold',
    ]);
    expect((await s.query('select * from ripresa.migrations')).rows).toEqual([]);
    // A development install from before retention was fixed at finish has no tasks.expire_at: the
    // release's base requires it, so such an install isn't adopted as protocol 1.
    await s.query('alter table ripresa.tasks rename column expire_at to e17_expire_at');
    const old = await sqlError(migrate(client));
    expect([old?.code, old?.message]).toEqual([
      '55000',
      'migrate_adopt failed: 55000: migrate_adopt: this install isn\'t the one migration 1 describes: {"column": ["ripresa.tasks", "expire_at"]} doesn\'t hold',
    ]);
    expect((await s.query('select * from ripresa.migrations')).rows).toEqual([]);
    await s.query('alter table ripresa.tasks rename column e17_expire_at to expire_at');

    // The install it describes: adopted, once.
    const run = await migrate(client);
    expect([run.adopt, run.loaded, run.events, run.schemaVersion]).toEqual(['adopted', [{ version: 1, name: releaseBundle().migrations[0]?.name, status: 'adopted' }], [], 1]);
    expect((await s.query('select version, recorded_by, steps from ripresa.migrations')).rows).toEqual([{ version: 1, recorded_by: 'adopt', steps: 0 }]);
    expect((await migrate(client)).adopt).toBe('not needed');
  });
});
