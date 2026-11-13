# Moving from Absurd

[Absurd](https://github.com/earendil-works/absurd) is Durabo's closest relative: durable tasks on
plain PostgreSQL, made of steps whose results are checkpoints, with sleeps and events, and nothing to
run beside the database but your workers. Most of a task moves line for line. What changes is what
the engine guarantees around it: a worker that lost its lease can't write anymore, a replay must
make the same calls in the same order, and a message goes to a task rather than to a name.

This page maps Absurd's concepts to Durabo's, says what's stricter, and then moves one real Absurd
application, the Python quickstart from Absurd's repository, to Durabo. The moved application is
tested end to end, its worker killed in the middle of the task (below). Durabo's Python package,
environment variables, CLI and SQL schemas still carry its former name, `ripresa`.

## Move new work, not live tasks

Don't convert tasks in flight. Durabo can't read Absurd's checkpoints, and a half-run task is
safest finished by the code that started it. Instead:

1. Install Durabo's engine beside Absurd's, in the same database or another one: it lives in its
   own schemas (`ripresa`, `ripresa_v1`), so the two don't meet.
2. Port one task type, and deploy Durabo workers for it.
3. Point the producers of that task type at Durabo: from then on, new tasks start there.
4. Keep Absurd's workers running until that task type's last Absurd task is final, then stop them.

One task type at a time, the two systems run side by side for as long as the longest task lasts.

## What maps to what

| Absurd | Durabo | Notes |
|---|---|---|
| `Absurd(queue_name=...)`, `ABSURD_DATABASE_URL` | `ripresa.App()`, `RIPRESA_DSN` | A task names its queue when it's defined (`@app.task(..., queue=...)`) |
| `@app.register_task("name")`, `handler(params, ctx)` | `@app.task("name")`, `handler(ctx, payload)` | The context comes first; the payload is decoded into the handler's type |
| `ctx.step(name, fn)`, `@ctx.run_step` | `ctx.step(name, fn)` | Same: the result is checkpointed, and a replay returns it without running `fn` |
| `ctx.begin_step` and `ctx.complete_step` | `ctx.step`, or `ctx.failures` to know a retry | There is no half-made step to look at: a step either has its checkpoint or runs |
| `ctx.sleep_for(name, seconds)`, `ctx.sleep_until` | `ctx.sleep(seconds)`, `ctx.sleep_until(when)` | No name: a sleep is numbered like every durable call |
| `ctx.await_event(name, timeout=)`, `app.emit_event(name, payload)` | `ctx.receive(topic, timeout=)`, `app.send(target, topic, payload)` | A message goes to one task's mailbox, not to every waiter of a name (below) |
| `TimeoutError` from `await_event` | `ripresa.TimedOut`, returned | Decide in code what a timeout means, recorded once |
| `app.spawn(task, params, idempotency_key=)` | `task.enqueue(payload, idempotency_key=)` | The same key returns the same task (`created` is false) |
| `app.spawn` in a task, then `ctx.await_task_result` | `ctx.spawn`, then `ctx.wait_all` or `ctx.wait_first` | The spawn is a durable call (a replay returns the same child), and a waiting parent suspends, holding no worker, where Absurd's polls in a step |
| `app.fetch_task_result`, `app.await_task_result` | `app.info(task_id)`, `ref.result(timeout=)` | |
| `max_attempts`, `retry_strategy` | `max_attempts=`, `retry=` | Queue defaults from `put_queue` |
| `claim_timeout`, `ctx.heartbeat()` | the worker's `lease=` | The worker renews its leases itself, on its own thread: there's nothing to call |
| `app.start_worker()` | `app.worker(queues=[...]).run()` | Async, with sync handlers in a thread pool |
| `absurdctl init`, `absurdctl migrate` | `python -m ripresa migrate`, `app.migrate()` | Installs the engine, or migrates it to the SDK's bundle |
| `absurdctl create-queue` | nothing, or `ripresa_v1.put_queue` for settings | A queue exists from its first task |
| `absurd.cleanup_all_queues()` and its `cleanup_ttl` | `tick`'s retention job and the queue's `retention_ms` | Workers run `tick`; no `pg_cron` job to add |
| `absurdctl` | the [`ripresa` CLI](../reference/cli.md) | `tasks list`, `tasks show`, `queues`, `workers`, and the operator's writes |

## What's stricter

**Fencing.** Every write an attempt makes (a checkpoint, a transition, its end) is checked under the
task's row lock against the attempt's epoch and its lease. An attempt whose lease ran out, because
its worker paused or lost its network, writes nothing more once another worker could have taken the
task, and learns so (`LeaseLost`). Absurd's claim timeout ends the claim, but, at the commit this
guide read, its checkpoint writes didn't check that the run still held it. A step's effect outside
the database can still happen twice (the worker can die after the effect, before its checkpoint):
give it `ctx.idempotency_key(name)`, the key to pass to an API that deduplicates, or
`ctx.fencing_token` for one that keeps the highest epoch it has seen.

**Replay determinism.** Absurd looks a checkpoint up by its step's name (a repeated name gets a
counter), so a replay may call steps in another order. Durabo numbers every durable call in program
order: a step, a sleep, a receive, a spawn. A replay that meets another call at a number, or that
returns while the history holds calls it didn't make, has diverged, and the task is quarantined for
an operator instead of running on with the wrong checkpoints. Code outside steps runs on every
replay, as in Absurd, and must make the same calls each time: read the clock, random numbers and the
outside world inside steps.

**Messages, not events.** An Absurd event is a latch on its queue: the first emit of a name wins,
and every task that awaits that name, now or later, gets its payload. A Durabo message is sent to
one task, by its id or by the idempotency key it was enqueued with, and taken by one `receive`:
messages queue in the task's mailbox, and each is taken once, in order. A message sent before the
task receives waits for it, as an event emitted early does. To tell several tasks, send to each.

**Timeouts are recorded.** A receive's timeout passes on the database's clock and is recorded as the
receive's outcome, `TimedOut`, so a replay takes the same branch, whatever arrives later.

**Retention.** A finished task is deleted once its queue's `retention_ms` (7 days by default) has
passed since it finished, by the `retention` job of `tick`, which every worker calls: there is no
cleanup to schedule. The history of a finished task, its checkpoints included, goes with it.

## Running it

- **The engine** is SQL in the database, like Absurd's. `python -m ripresa migrate` installs it in a
  database that doesn't have it, or migrates it to the bundle the SDK ships; run it as the owner of
  Durabo's schemas, before the workers start. Running it again does nothing.
- **The tick.** Promoting due tasks, reaping lost leases, waking timed-out waits, retention: one
  call, `ripresa_v1.tick()`, which idle workers make on their own. Nothing else needs to run.
- **Workers** claim in batches, are woken by the enqueue that gives them work (PostgreSQL's
  notifications, with a poll as the safety net), renew their leases on a thread of their own, and end
  their process if a handler runs past its lease
  ([the Python SDK's workers](../reference/python-sdk.md#workers)).
- **The CLI** reads tasks, queues and workers, and makes the operator's changes (cancel, resume,
  pause a queue), audited ([the CLI's reference](../reference/cli.md)).

## Moving Absurd's quickstart

Absurd's Python quickstart, `sdks/python/examples/quickstart/` in [its repository at
`3cfc64f`](https://github.com/earendil-works/absurd/tree/3cfc64f10b0bef7ff159ec4e01a4ae76424c8d05/sdks/python/examples/quickstart)
(Apache-2.0), provisions a user: it creates the user's record, fails once on purpose so you see a
retry, sends an activation email, and waits up to an hour for the user to activate. Its handler, as
Absurd has it:

```{.python data-illustrative="other-library: Absurd's worker.py, the handler's first half, shown for comparison"}
from absurd_sdk import Absurd

app = Absurd(queue_name="default")


@app.register_task("provision-user", default_max_attempts=5)
def provision_user(params, ctx):
    def create_user_record():
        ...

    user = ctx.step("create-user-record", create_user_record)

    # Demo only: fail once after the first checkpoint so the retry behavior is visible.
    outage = ctx.begin_step("demo-transient-outage")
    if not outage.done:
        print(f"[{ctx.task_id}] simulating a temporary email provider outage")
        ctx.complete_step(outage, {"simulated": True})
        raise RuntimeError("temporary email provider outage")
```

Moved to Durabo, as `worker.py`:

```{.python title="worker.py" data-test="worker"}
"""Absurd's quickstart worker (sdks/python/examples/quickstart/worker.py), moved to Durabo."""

import asyncio
from datetime import datetime, timezone

import ripresa

app = ripresa.App()  # connects to RIPRESA_DSN


@app.task("provision-user", queue="default", max_attempts=5)
def provision_user(ctx: ripresa.SyncContext, params: dict) -> dict:
    def create_user_record():
        print(f"[{ctx.task_id}] creating user record for {params['user_id']}", flush=True)
        return {
            "user_id": params["user_id"],
            "email": params["email"],
            "created_at": datetime.now(timezone.utc).isoformat(),
        }

    user = ctx.step("create-user-record", create_user_record)

    # Demo only: fail once after the first checkpoint so the retry behavior is visible.
    def simulate_outage():
        print(f"[{ctx.task_id}] simulating a temporary email provider outage", flush=True)
        return {"simulated": True}

    ctx.step("demo-transient-outage", simulate_outage)
    if ctx.failures == 0:
        raise RuntimeError("temporary email provider outage")

    def send_activation_email():
        print(f"[{ctx.task_id}] sending activation email to {user['email']}", flush=True)
        return {
            "sent": True,
            "provider": "demo-mail",
            "to": user["email"],
        }

    delivery = ctx.step("send-activation-email", send_activation_email)

    print(f"[{ctx.task_id}] waiting for user-activated", flush=True)
    activation = ctx.receive("user-activated", timeout=3600)
    if isinstance(activation, ripresa.TimedOut):
        raise ripresa.NonRetryable("the user didn't activate within an hour")

    return {
        "user_id": user["user_id"],
        "email": user["email"],
        "delivery": delivery,
        "status": "active",
        "activated_at": activation.value["activated_at"],
    }


if __name__ == "__main__":
    ripresa.enable_logging()  # the worker's log, on stderr
    print("worker listening on queue default", flush=True)
    asyncio.run(app.worker(queues=["default"]).run())
```

What changed:

- The context comes first, and the queue is the task's own.
- `begin_step` and `complete_step` become a step and `ctx.failures`, the failed attempts so far: the
  first attempt records the outage step and fails; the retry replays the step and goes on.
- `await_event(f"user-activated:{user_id}")` becomes `receive("user-activated")`: the message comes
  to this task's mailbox, so its topic needn't name the user. Its timeout is a value to decide on,
  here a failure no retry would change, since a retry would replay the same timeout.
- The worker starts under `if __name__ == "__main__"`, so the other two programs can import the task.

The client enqueues the task with an idempotency key, the address the activation is sent to. Run
twice for one user, it finds the task the first run made instead of making another. Save it as
`client.py`:

```{.python title="client.py" data-test="client"}
"""Absurd's quickstart client (sdks/python/examples/quickstart/client.py), moved to Durabo."""

import sys

from worker import app, provision_user

should_await = "--await" in sys.argv
args = [arg for arg in sys.argv[1:] if arg != "--await"]
user_id = args[0] if len(args) > 0 else "alice"
email = args[1] if len(args) > 1 else f"{user_id}@example.com"

with app.sync:
    spawned = provision_user.sync.enqueue(
        {"user_id": user_id, "email": email},
        idempotency_key=f"provision-user:{user_id}",
    )
    print("spawned:", spawned.task_id, flush=True)
    print("current snapshot:", spawned.info().state, flush=True)

    if should_await:
        print(f"waiting for completion; run activate.py {user_id}", flush=True)
        print("final snapshot:", spawned.result(timeout=300), flush=True)
```

Absurd wakes the task from the command line:

```{.sh data-illustrative="other-library: Absurd's CLI, shown for comparison"}
absurdctl emit-event --queue default user-activated:alice \
  -P activated_at=2026-04-02T12:00:00Z
```

Durabo sends the message to the task that holds the user's key. Save this as `activate.py`:

```{.python title="activate.py" data-test="activate"}
"""Wakes the provisioning task: absurdctl emit-event's job, moved to Durabo."""

import sys
from datetime import datetime, timezone

from worker import app

user_id = sys.argv[1] if len(sys.argv) > 1 else "alice"
with app.sync:
    sent = app.sync.send(
        {"queue": "default", "idempotency_key": f"provision-user:{user_id}"},
        "user-activated",
        {"activated_at": datetime.now(timezone.utc).isoformat()},
    )
print(f"user-activated for {user_id}: {sent.delivery}", flush=True)
```

Run it as Absurd's quickstart runs: install the engine (`python -m ripresa migrate`), start the
worker (`python worker.py`), and in a second terminal, `python client.py alice alice@example.com
--await`. The worker creates the record, fails once, retries a second later from the record's
checkpoint, sends the email and waits. Then `python activate.py alice`, and the client prints the
final result.

## What the test shows

The test, [Absurd's quickstart, moved: retried once, its worker SIGKILLed while it waits, activated with no worker, finished by another worker with each step once](../../../e2e/tests/docs/migrate-absurd.e2e.ts),
takes the three files from this page as they are and runs them on a real database:

- the first attempt creates the record and fails; the retry replays the record and sends the email;
- while the task waits for the activation, the worker is killed with `SIGKILL`;
- the activation is sent with no worker running, and waits in the task's mailbox;
- a second worker takes the task over: it replays every step from its checkpoint, takes the message
  and finishes, and the client, which waited throughout, prints the result;
- each step's work happened exactly once: one record, one outage, one email.
