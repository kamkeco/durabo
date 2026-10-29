// E05, rule d: when the budget runs out in the middle of halving a batch, the next tick goes on
// with the halving where it stopped (ripresa.tick_bisections): the rows left of the slice that
// raised come alone in the job's first batch, which starts in halves. So a bad row costs about one
// halving's scopes whatever the job's share, split over a few ticks. Before, the next tick ran those
// rows whole again, with the rows left beside them, and halved them from the top: at a share of
// 12 that cost up to a scope more, at 8 up to 11 more, and for some places of the bad row the
// halving never finished.
//
// promote is called directly with the share, each call in its own transaction, until it reports
// more = false, over 2,000 due tasks whose claim order is their id order, one of which raises. The
// same rows at a share that holds the whole halving give the reference. The bad row is placed where
// the old runner cost a scope more at 12 and 5 more at 8 (246), 11 more at 8 (950), or never
// finished at 8 (1,900).

import { expect, test } from '../../fixtures/index.ts';
import { backlogId, growBacklog, lit, rolledBack, T0 } from '../claims/helpers.ts';

const N = 2000;
const PLACES = [246, 950, 1900];

interface Report {
  subxacts: number;
  promoted: number;
  quarantined: number;
  errors: number;
  split: number;
  more: boolean;
}

const promote = (share: number) =>
  `select ripresa.tick_promote(ripresa.now(), clock_timestamp() + interval '1 minute', ${share}) as r`;

for (const share of [12, 8]) {
  for (const place of PLACES) {
    test(`at a share of ${share}, ticks quarantine the bad row ${place} of ${N.toLocaleString('en')} due tasks for no more scopes than one uncut halving`, { timeout: 120_000 }, async ({
      db,
    }) => {
      const s = await db.session();
      const bad = backlogId(1, place);
      await s.query(`set ripresa.fake_now = ${lit(T0)}`);
      await s.query("select ripresa_v1.put_queue('q', '{}')");
      await growBacklog(s, { queue: 'q', series: 1, state: 'scheduled', version: 1, runAt: `${lit(T0)}::timestamptz - interval '1 minute'` }, 0, N);
      await s.query(`
        create function public.inject_fault() returns trigger language plpgsql as $$
        begin
          if new.id = ${lit(bad)} and new.state <> 'quarantined' then
            raise exception 'injected fault';
          end if;
          return new;
        end $$`);
      await s.query('create trigger inject_fault before update on ripresa.tasks for each row execute function public.inject_fault()');

      // The reference: one call with scopes enough for the whole halving.
      const [uncut] = await rolledBack<{ r: Report }>(s, promote(48));
      expect({ quarantined: uncut?.r.quarantined, more: uncut?.r.more }).toEqual({ quarantined: 1, more: false });

      const sums = { ticks: 0, subxacts: 0, promoted: 0, quarantined: 0, errors: 0, split: 0 };
      let more = true;
      while (more && sums.ticks < 20) {
        await s.query('begin');
        const { rows } = await s.query<{ r: Report }>(promote(share));
        await s.query('commit');
        const r = rows[0]?.r as Report;
        sums.ticks += 1;
        for (const key of ['subxacts', 'promoted', 'quarantined', 'errors', 'split'] as const) sums[key] += r[key];
        more = r.more;
        expect({ tick: sums.ticks, within: r.subxacts <= share }).toEqual({ tick: sums.ticks, within: true });
        // A tick that halved the bad row's batch quarantined it, or left it for the next to go on.
        if (r.split > 0) {
          const { rows: held } = await s.query<{ held: string }>(
            `select coalesce((select t.state from ripresa.tasks as t where t.id = $1 and t.state = 'quarantined'),
                             (select d.reason from ripresa.tick_deferrals as d where d.job = 1 and d.task_id = $1), 'due') as held`,
            [bad],
          );
          expect({ tick: sums.ticks, held: held[0]?.held }).toEqual({ tick: sums.ticks, held: expect.stringMatching(/^(quarantined|suspect)$/) });
        }
      }
      console.log(`share ${share}, bad row ${place}: uncut ${uncut?.r.subxacts} scopes; cut ${JSON.stringify(sums)}`);
      expect({
        done: !more,
        promoted: sums.promoted,
        quarantined: sums.quarantined,
        errors: sums.errors,
        withinOneHalving: sums.subxacts <= (uncut?.r.subxacts ?? 0),
      }).toEqual({ done: true, promoted: N - 1, quarantined: 1, errors: 0, withinOneHalving: true });
    });
  }
}
