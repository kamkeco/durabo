# Time

Clocks fail quietly. Two machines disagree by seconds; a laptop wakes from sleep an hour behind; a
virtual machine pauses and resumes. A workflow scheduler that trusts each worker's clock runs work
early on one host and late on another, and expires leases it shouldn't. Ripresa uses one clock:
the database server's.

## One clock

Every time Ripresa uses is the database's: when a task may run, when a sleep wakes, when a lease
expires, a wait's deadline. Workers' clocks don't matter. A call that changes a task under its row
lock (a claim, a renewal, a checkpoint, a sleep or a wait, the outcome) checks each expiry and
computes each due time from the database's time sampled after it took the lock, so a call that
waited for the lock is judged by when it got it
([a call that waited for the row computes and records its times from when it got the lock](../../../e2e/tests/engine/fence-clock.e2e.ts)).
An enqueue's `run_at` (now, or now plus its delay) counts from when the enqueue's statement started,
the database's time too (the core contract's [section 1](../reference/core-contract.md#1-layout-and-conventions)).

What Ripresa assumes is that the database server's clock moves forward at roughly real rate. A
forward jump expires leases early, so a live worker can lose its task to another; a backward jump
delays everything due. Fencing and the records written once hold through any jump. Run NTP in slew
mode ([the specification's failure model, Clock jumps](../reference/spec/failure-model.md#clock-jumps)).

## Nothing runs before its time

No task runs before its `run_at`, and no code after a durable sleep runs before the sleep's wake
time, even when the task is resumed early
([a delayed task becomes claimable only after tick promotes it](../../../e2e/tests/engine/lifecycle.e2e.ts),
[a sleeping task resumed early sleeps again until its original wake time](../../../e2e/tests/sdk-python/sleep.e2e.ts)).
A task due later is *scheduled*; maintenance makes it ready once its time has come. A sleep ends
the attempt: no worker holds the task while it sleeps, and a sleep costs no attempt.

```python {data-test="remind" title="remind.py"}
import asyncio
import sys
from datetime import timedelta

import ripresa

app = ripresa.App("postgresql://ripresa:ripresa@localhost:5432/ripresa")


def notify(who: str) -> None:
    print(f"reminded {who}", flush=True)


@app.task("remind", queue="reminders")
async def remind(ctx: ripresa.Context, who: str) -> str:
    await ctx.step("ack", lambda: print(f"reminder for {who} set", flush=True))
    await ctx.sleep(timedelta(days=1))  # on the database's clock, on any worker
    await ctx.step("notify", lambda: notify(who))
    return f"reminded {who}"


async def main() -> None:
    await app.migrate()
    ref = await remind.enqueue("ada", delay=timedelta(hours=1))  # runs in an hour
    print(await ref.result(timeout=26 * 3600))


if __name__ == "__main__":
    if sys.argv[1:] == ["worker"]:
        asyncio.run(app.worker().run())
    else:
        asyncio.run(main())
```

`python remind.py`, with `python remind.py worker` running, prints `reminded ada` 25 hours later:
the task runs an hour after the enqueue, sets the reminder, and sleeps a day by the database's
clock, through any number of worker restarts.

- `enqueue(..., run_at=)` takes an aware datetime, `delay=` a duration. Durations are seconds (an
  int, a float or a timedelta), made whole milliseconds by rounding a fraction up.
- `ctx.sleep(duration)` and `ctx.sleep_until(aware_datetime)` are durable: the database's clock
  decides when the task wakes
  ([sleep_until wakes at the absolute time on the database clock](../../../e2e/tests/sdk-python/flow.e2e.ts)).
  A sleep waits for the durable calls started before it to settle and be recorded first.
- `deadlines=Deadlines(start=, run=, total=, progress=)` bounds a task's time on the same clock:
  `start` and `total` fail the task for good, `run` and `progress` fail an attempt, which its retry
  policy may run again.
- Leases expire on the same clock ([leases and fencing](leases.md)), and so do wait timeouts
  ([waits](waits.md)).

## Where this is specified

- Two clocks, one for choosing work and one for deciding: the state machine's
  [section 5](../reference/spec/state-machine.md#5-fencing).
- Guarantee G4 of [the failure model](../failure-model.md), and the specification's
  [assumptions](../reference/spec/failure-model.md#assumptions).
- [a late claim mints a lease that runs from when it took the task](../../../e2e/tests/claims/late.e2e.ts)
