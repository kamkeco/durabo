// The worker's arm delay (S5b, E07's Done-when 4; STATUS, Decisions, 9dea47a9): after its last task
// an idle worker keeps claiming, about every 10 ms, for arm_delay (0.25 s by default) before it arms.
// Workers that outpace their producers used to arm between tasks, so about half the commits at 400
// tasks a second notified (docs/performance/envelope-draft.md, "in the arming regime"). Here a task
// comes every 50 ms, well inside the delay: the worker, woken by the first, finds every later one at
// one of its claims and never arms until the tasks stop. Workers poll every 30 s (IDLE), so a task
// that starts within a second was found by a claim of the delay, or woken.

import { expect, test } from '../../fixtures/index.ts';
import { sleep } from '../../support/wait.ts';
import { enqueue } from './support.ts';
import { holds, IDLE, listenerPid, onShards, wokenIn } from './wake-support.ts';

test.describe('python sdk: the arm delay', () => {
  test('a worker whose next task comes within its arm delay never arms between tasks: the producers notify only the first, and each later task starts at one of its claims', { timeout: 60_000 }, async ({ db, fx, python }) => {
    const [q] = await onShards(db, 1);
    const worker = await python.worker(['--queues', q!.queue, ...IDLE]);
    const pid = await listenerPid(worker);
    await holds(db, pid, `arm ${q!.shard}`, 'the worker');
    const mark = worker.cursor;
    // The first task wakes the armed worker; then one every 50 ms, without waiting for the starts.
    const ids: string[] = [];
    for (let i = 0; i < 8; i++) {
      if (i > 0) await sleep(50);
      ids.push(await enqueue(db, q!.queue, 'wake_job', {}));
    }
    const waits: number[] = [];
    for (const id of ids) waits.push(await wokenIn(db, fx, id));
    const woken = await worker.waitForLine(new RegExp(`notification on ${q!.channel} \\(work\\)`), { after: mark });
    const last = await worker.waitForLine(new RegExp(`task ${ids.at(-1)} \\(wake_job\\) succeeded`), { after: mark, timeoutMs: 20_000 });
    const between = worker.lines.filter((l) => l.seq > woken.seq && l.seq < last.seq);
    // S5's worker armed after each task, and each next enqueue notified it.
    expect(between.filter((l) => /wake_arm:/.test(l.text)).map((l) => l.text)).toEqual([]);
    expect(worker.lines.filter((l) => l.seq >= mark && /notification on \S+ \(work\)/.test(l.text)).map((l) => l.text)).toHaveLength(1);
    for (const ms of waits) expect(ms).toBeLessThan(1_000);
    // Once the tasks stop and the delay is over, it arms again, and the next enqueue wakes it.
    await holds(db, pid, `arm ${q!.shard}`, 'the worker, after its arm delay');
    const again = worker.cursor;
    const next = await enqueue(db, q!.queue, 'wake_job', {});
    expect(await wokenIn(db, fx, next)).toBeLessThan(2_000);
    await worker.waitForLine(new RegExp(`notification on ${q!.channel} \\(work\\)`), { after: again });
  });
});
