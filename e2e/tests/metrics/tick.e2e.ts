// The metrics job's place in tick (E18 round 1e, contract section 8 "Adding a job"): it opens no
// exception scope, so it runs on its own line in ripresa_v1.tick without a name in
// ripresa.tick_jobs(). Listed, it took a minimum share (tick_min_share(), 4) from every job before
// it, and the cascade, 4 scopes short, stopped at 398 of 400 abandoned children about one run in
// three (waits/jobs.e2e.ts).
import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';

test.describe("the metrics job in tick's order", () => {
  test('a job that opens no scope takes no share from the jobs before it, and still reports', async ({ db }) => {
    const e = await Engine.open(db);
    const { jobs, max, min } = await e.one<{ jobs: string[]; max: number; min: number }>(
      'select ripresa.tick_jobs() as jobs, ripresa.tick_max_subxacts() as max, ripresa.tick_min_share() as min',
    );
    expect(jobs).not.toContain('metrics');
    // The share each listed job may open when the jobs before it opened none: the whole budget less
    // a minimum share for each listed job after it, and none for the metrics job.
    const shares = await e.one<{ shares: Record<string, number> }>(
      `select jsonb_object_agg(j.name, ripresa.tick_subxacts_left(
                coalesce((select jsonb_object_agg(p.name, '{"subxacts": 0}'::jsonb)
                            from unnest(ripresa.tick_jobs()) with ordinality as p(name, n) where p.n < j.n), '{}')
                || '{"skipped": []}')) as shares
         from unnest(ripresa.tick_jobs()) with ordinality as j(name, n)`,
    );
    expect(shares.shares).toEqual(Object.fromEntries(jobs.map((name, i) => [name, max - min * (jobs.length - 1 - i)])));
    // The last listed job, E17's bucket job, gets the whole budget: nothing after it reserves a
    // share. The cascade leaves one to each of flow, history, retention and buckets.
    expect(jobs[jobs.length - 1]).toBe('buckets');
    expect(shares.shares.buckets).toBe(max);
    expect(shares.shares.cascade).toBe(max - 4 * min);
    expect(shares.shares.running).toBe(max - min * (jobs.length - 1));
    // The job still runs on its own line, after the listed jobs, and keeps its report key.
    const t = await e.tick(60_000);
    expect(t.report.metrics).toMatchObject({ subxacts: 0 });
  });
});
