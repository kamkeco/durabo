"""Changing workflow code (E11; docs/design/versioning.md, sections 2.1, 2.3 and 2.6; versioning.e2e.ts).

versioning.py worker DEPLOY   a worker of queue ``versioning`` running deploy DEPLOY's code: ``old``,
                              ``mid``, ``new``, ``retired``, or ``late`` (``new``'s code on an SDK that
                              records a taken patch only after the next durable call, as a broken SDK
                              would: the engine answers ``conflict``). A test swaps workers between a
                              task's attempts, as a deploy does. ``diverge`` renames checkout's
                              charge step in place, without a patch (for the replay's CI job).
versioning.py drained         a producer's calls against a drained version; prints JSON.
versioning.py roundtrip       enqueues ``echo`` with a payload whose top level has a ``$codec`` member,
                              lets it go on, and prints its id and result (section 2.7).

The patch tasks wait for a message on topic ``go`` where the deploy happens, so the test decides
which deploy replays them. Step bodies record their effects in the e2e ledger (``tasks.fx``), so a
test counts executions.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
from typing import Any

import ripresa
from ripresa import Context, NonRetryable, VersionDrained
from ripresa._errors import stored_type

from tasks import fx

Q = "versioning"
# The deploy: the worker's argument, or RIPRESA_E2E_DEPLOY where python -m ripresa replay imports this
# module as the application (--app versioning:app).
DEPLOY = sys.argv[2] if len(sys.argv) > 2 and sys.argv[1] == "worker" else os.environ.get("RIPRESA_E2E_DEPLOY", "new")
NEW = DEPLOY in ("new", "late")
app = ripresa.App()


async def step(ctx: Context, name: str) -> str:
    """A step that records its effect and returns its own name, so a result says which branch ran."""
    return await ctx.step(name, lambda: (fx(ctx, name), name)[1])


# -- patches (section 2.1): one task per case, its code as each deploy has it ------------------------


@app.task("checkout", queue=Q)
async def checkout(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """``charge`` becomes ``charge-cents`` behind patch ``cents`` (new), which ``retired`` keeps alone."""
    await step(ctx, "reserve")
    if DEPLOY in ("old", "mid"):
        charge = await step(ctx, "charge")
    elif DEPLOY == "diverge":  # renamed in place without a patch: old histories diverge (E11's CI job)
        charge = await step(ctx, "charge-v2")
    elif DEPLOY == "retired" or ctx.patched("cents"):  # retired: the patch call and the old branch deleted
        charge = await step(ctx, "charge-cents")
    else:
        charge = await step(ctx, "charge")
    await ctx.receive("go")
    await step(ctx, "ship")
    return {"charge": charge}


@app.task("late", queue=Q)
async def late(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """The change comes after the wait: a task waiting there before the deploy hadn't reached it."""
    await step(ctx, "reserve")
    await ctx.receive("go")
    if NEW and ctx.patched("cents"):
        charge = await step(ctx, "charge-cents")
    else:
        charge = await step(ctx, "charge")
    return {"charge": charge}


@app.task("audit", queue=Q)
async def audit(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """An operation removed behind a patch: ``if not ctx.patched("drop-audit")``."""
    await step(ctx, "reserve")
    audited = False
    if DEPLOY in ("old", "mid") or not ctx.patched("drop-audit"):
        await step(ctx, "audit")
        audited = True
    await ctx.receive("go")
    await step(ctx, "done")
    return {"audited": audited}


@app.task("two", queue=Q)
async def two(ctx: Context, p: dict[str, Any]) -> list[str]:
    """Two patches: ``p1`` from deploy mid on, ``p2`` from new on, each around a step of its own."""
    first = await step(ctx, "a1") if DEPLOY != "old" and ctx.patched("p1") else await step(ctx, "a")
    second = await step(ctx, "b2") if DEPLOY not in ("old", "mid") and ctx.patched("p2") else await step(ctx, "b")
    await ctx.receive("go")
    await step(ctx, "c")
    return [first, second]


@app.task("twice", queue=Q)
async def twice(ctx: Context, p: dict[str, Any]) -> list[bool]:
    """One id asked three times, before and after a step and after the wait: one record, one answer."""
    answers = [ctx.patched("m")]
    await step(ctx, "s")
    answers.append(ctx.patched("m"))
    await ctx.receive("go")
    answers.append(ctx.patched("m"))
    return answers


async def steps(ctx: Context, old: list[str], new: list[str]) -> list[str]:
    """Steps ``old`` before the deploy and ``new`` after it (the old and mid deploys run ``old``), then
    the wait for the deploy and a last step."""
    done = [await step(ctx, name) for name in (old if DEPLOY in ("old", "mid") else new)]
    await ctx.receive("go")
    done.append(await step(ctx, "d"))
    return done


@app.task("reorder", queue=Q)
async def reorder(ctx: Context, p: dict[str, Any]) -> list[str]:
    """``a; b; c`` becomes ``b; a; c``: caught at seq 0 (a sequence per name would accept it)."""
    return await steps(ctx, ["a", "b", "c"], ["b", "a", "c"])


@app.task("rename", queue=Q)
async def rename(ctx: Context, p: dict[str, Any]) -> list[str]:
    """``a; b; c`` becomes ``a; bb; c``: caught at seq 1."""
    return await steps(ctx, ["a", "b", "c"], ["a", "bb", "c"])


@app.task("remove", queue=Q)
async def remove(ctx: Context, p: dict[str, Any]) -> list[str]:
    """``a; b; c`` becomes ``a; c``: caught at seq 1, where the history has ``b``."""
    return await steps(ctx, ["a", "b", "c"], ["a", "c"])


@app.task("boom", queue=Q)
async def boom(ctx: Context, p: dict[str, Any]) -> list[str]:
    """``a; b`` becomes ``a``, then a raise: the handler raises with history left (the replay's ``raised``)."""
    done = [await step(ctx, "a")]
    if DEPLOY not in ("old", "mid"):
        raise ValueError("the new code raises here")
    done.append(await step(ctx, "b"))
    await ctx.receive("go")
    return done


@app.task("bad_patch", queue=Q)
async def bad_patch(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """A patch id the name rule refuses, and the SDK's prefix: the value profile's error, before anything."""
    out: dict[str, Any] = {}
    for given in ["", "has space", "ripresa:mine", "x" * 129]:
        try:
            ctx.patched(given)
        except ripresa.ValueProfileError as exc:
            out[given[:10]] = str(exc)
    inside: list[str] = []

    def body() -> int:
        try:
            ctx.patched("inside")
        except ripresa.RipresaError as exc:
            inside.append(type(exc).__name__)
        return 1

    await ctx.step("body", body)
    out["inside_step"] = inside
    return out


@app.task("intruder", queue=Q)
async def intruder(ctx: Context, p: dict[str, Any]) -> int:
    """A step whose seq the test fills behind the worker's back while its function runs: the engine
    answers ``conflict``, which names nothing, and the reason names the checkpoint found there."""

    async def slow() -> int:
        fx(ctx, "slow", "start")
        await asyncio.sleep(float(p["secs"]))
        return 1

    return await ctx.step("slow", slow)


@app.task("echo", queue=Q)
async def echo(ctx: Context, p: Any) -> Any:
    """Codec envelopes (section 2.7): a step value and a result whose top level has a ``$codec``
    member, which look like envelopes and are stored escaped; the step replays after the wait."""
    value = await ctx.step("value", lambda: {"$codec": "plain/1", "data": 1})
    await ctx.receive("go")
    return {"$codec": "zz/9", "data": [p, value]}


async def roundtrip() -> dict[str, Any]:
    ref = await app.enqueue(echo, {"$codec": "anything"})
    while (info := await ref.info()) is not None and info.state != "waiting":
        await asyncio.sleep(0.05)
    await app.send(ref, "go", {})
    result = await ref.result(timeout=30)
    await app.close()
    return {"task_id": str(ref.task_id), "result": result}


# -- versions and drains (sections 2.6, 1.1's gap) --------------------------------------------------


@app.task("job", queue=Q, version=1)
async def job_v1(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    return {"version": 1}


@app.task("job", queue=Q, version=2)
async def job_v2(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    return {"version": 2}


@app.task("cont", queue=Q, version=1)
async def cont_v1(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """Continues as new keeping its version (drained: refused), then into version 2."""
    try:
        await ctx.continue_as_new({"n": 1})
    except VersionDrained as exc:
        fx(ctx, "refused", detail={"type": type(exc).__name__, "retryable": not isinstance(exc, NonRetryable)})
    await ctx.continue_as_new({"n": 1}, handler_version=2)


@app.task("cont", queue=Q, version=2)
async def cont_v2(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    return {"version": 2, "run": ctx.run}


@app.task("parent", queue=Q)
async def parent(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """Spawns ``job`` version 1 (drained): caught, and the attempt is spent (no durable call follows)."""
    out: dict[str, Any] = {}
    try:
        await ctx.spawn(job_v1, {})
    except VersionDrained as exc:
        out["spawn"] = type(exc).__name__
    try:
        await step(ctx, "after")
    except ripresa.RipresaError as exc:
        out["after"] = "refused" if "no durable call" in str(exc) else str(exc)
    return out


@app.task("parent_uncaught", queue=Q)
async def parent_uncaught(ctx: Context, p: dict[str, Any]) -> None:
    """Spawns ``job`` version 1 (drained) without catching it: the task fails, not retried."""
    await ctx.spawn(job_v1, {})


async def drained() -> dict[str, Any]:
    """The producer against a drained ``job`` version 1: enqueue, the batch, the sync facade, and a
    repeated idempotency key; then version 2."""
    out: dict[str, Any] = {"highest": app.tasks["job"].version, "registered": sorted(map(list, app.task_versions))}
    try:
        await job_v1.enqueue({})
    except VersionDrained as exc:
        out["enqueue"] = {
            "type": type(exc).__name__, "stored": stored_type(type(exc)), "message": str(exc),
            "retryable": not isinstance(exc, NonRetryable),
        }  # fmt: skip
    try:
        await app.enqueue_many([job_v2.item({}), job_v1.item({})])
    except VersionDrained:
        out["batch"] = "refused"
    try:
        await asyncio.to_thread(job_v1.sync.enqueue, {})
    except VersionDrained:
        out["sync"] = "refused"
    repeat = await job_v1.enqueue({}, idempotency_key="k1")
    out["repeat"] = {"task_id": str(repeat.task_id), "created": repeat.created}
    out["v2"] = str((await job_v2.enqueue({})).task_id)
    await app.close()
    return out


def main() -> None:
    if sys.argv[1] == "drained":
        print(json.dumps(asyncio.run(drained())), flush=True)
        return
    if sys.argv[1] == "roundtrip":
        print(json.dumps(asyncio.run(roundtrip())), flush=True)
        return
    ripresa.enable_logging()
    if DEPLOY == "late":
        _record_late()
    worker = app.worker(queues=[Q], concurrency=8, lease=10, poll_interval=0.1)
    worker.run_sync()


def _record_late() -> None:
    """A broken SDK: a taken patch is held back from the first flush after it, so the next durable
    call's checkpoint is recorded first and the patch only at a later flush: the engine answers
    ``conflict``, which is nondeterminism."""
    from ripresa import _run

    flush = _run.Run.flush

    async def late(self: Any, propagated: BaseException | None = None) -> None:
        if self._taken and not getattr(self, "e2e_held", False):
            self.e2e_held = True
            held = list(self._taken)
            self._taken.clear()
            await flush(self, propagated)
            self._taken.extend(held)
            return
        await flush(self, propagated)

    _run.Run.flush = late  # type: ignore[method-assign]


if __name__ == "__main__":
    main()
