import { engineSql } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';

test('each test gets its own fresh database with the engine installed', async ({ db }) => {
  const { current } = await db.one<{ current: string }>('select current_database() as current');
  expect(current).toBe(db.name);

  const files = engineSql().files.length;
  if (files > 0) {
    const schemas = await db.query<{ nspname: string }>(
      "select nspname from pg_namespace where nspname in ('ripresa', 'ripresa_v1') order by 1",
    );
    expect(schemas.map((row) => row.nspname)).toEqual(['ripresa', 'ripresa_v1']);
  }
});

test('a dedicated session sees the same database', async ({ db }) => {
  const session = await db.session();
  const { rows } = await session.query<{ current: string }>('select current_database() as current');
  expect(rows[0]?.current).toBe(db.name);
});
