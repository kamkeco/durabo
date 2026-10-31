"""Replay tasks for the re-review's regressions: the order durable calls take their sequence numbers
in, ``ctx.race``, exact failures and stored values. They register on the app of ``tasks.py`` and
record effects the same way; ``worker.py`` imports this module.
"""

from __future__ import annotations

import asyncio
import functools
import importlib
from datetime import datetime, timedelta, timezone
from typing import Any

import ripresa
from ripresa import Context, SyncContext

from tasks import app, fx


def _named(ctx: Context, name: str) -> str:
    fx(ctx, name, "done")
    return name


def _fails() -> str:
    raise ValueError("caught")


@app.task("completed_any_order", queue="flow")
async def completed_any_order(ctx: Context, p: dict[str, Any]) -> list[str]:
    """Steps awaited through asyncio.as_completed, which schedules their coroutines in any order,
    after a caught failure and before a sleep. Each step takes its number when ``ctx.step`` is
    called, so the replay after the sleep agrees with the first run whatever runs first."""
    try:
        await ctx.step("fails", _fails)
    except ValueError:
        pass
    calls = [ctx.step(name, functools.partial(_named, ctx, name)) for name in "abcdefgh"]
    got = [await call for call in asyncio.as_completed(calls)]
    await ctx.sleep(float(p.get("secs", 0.2)))
    return sorted(got)


def _refused(call: Any) -> str:
    """What a durable call refused at the call raises, or "took a number" if it wasn't refused."""
    try:
        made = call()
    except ripresa.ValueProfileError as exc:
        return f"ValueProfileError({exc.field})"
    except ripresa.RipresaError as exc:
        return f"{type(exc).__name__}: {exc}"
    if asyncio.iscoroutine(made):
        made.close()
    return "took a number"


@app.task("nested_durable", queue="flow")
async def nested_durable(ctx: Context, p: dict[str, Any]) -> dict[str, str]:
    """Durable calls inside a step's function, sync or async, and a step named ``ripresa:...``:
    refused at the call, before they take a number, so the next step takes the number after."""

    async def nested_async() -> str:
        await asyncio.sleep(0)
        return _refused(lambda: ctx.step("inner", lambda: 1))

    def nested_sync() -> str:
        return _refused(lambda: ctx.sleep(1))

    out = {"async": await ctx.step("outer_async", nested_async)}
    out["sync"] = await ctx.step("outer_sync", nested_sync, timeout=5)
    out["reserved"] = _refused(lambda: ctx.step("ripresa:race", lambda: 1))
    out["next"] = await ctx.step("next", lambda: "ran")
    return out


_BAD_TIMEOUTS: list[Any] = [-1, 0, float("nan"), float("inf"), True, "1"]


@app.task("bad_timeouts", queue="flow")
async def bad_timeouts(ctx: Context, p: dict[str, Any]) -> list[str]:
    """A step's and a transaction's timeout that isn't a positive finite number of seconds is refused
    at the call, before it takes a number, so the step after takes seq 0 (Astra's audit, PYA-S2)."""
    out = [_refused(functools.partial(ctx.step, "x", lambda: 1, timeout=t)) for t in _BAD_TIMEOUTS]
    out += [_refused(functools.partial(ctx.transaction, "t", lambda c: 1, timeout=t)) for t in _BAD_TIMEOUTS]
    await ctx.step("after", lambda: "after")
    return out


@app.task("bad_timeouts_sync", queue="flow")
def bad_timeouts_sync(ctx: SyncContext, p: dict[str, Any]) -> list[str]:
    out: list[str] = []
    for kind in ("step", "transaction"):
        for t in _BAD_TIMEOUTS:
            try:
                if kind == "step":
                    ctx.step("x", lambda: 1, timeout=t)
                else:
                    ctx.transaction("t", lambda c: 1, timeout=t)
                out.append("took a number")
            except ripresa.ValueProfileError as exc:
                out.append(f"ValueProfileError({exc.field})")
    ctx.step("after", lambda: "after")
    return out


@app.task("nested_durable_sync", queue="flow")
def nested_durable_sync(ctx: SyncContext, p: dict[str, Any]) -> dict[str, str]:
    out = {"sync": ctx.step("outer_sync", lambda: _refused(lambda: ctx.step("inner", lambda: 1)))}
    out["reserved"] = _refused(lambda: ctx.step("ripresa:mine", lambda: 1))
    out["next"] = ctx.step("next", lambda: "ran")
    return out


async def _after(ctx: Context, name: str, secs: float) -> str:
    await asyncio.sleep(secs)
    fx(ctx, name, "done")
    return name


async def _boom(ctx: Context) -> str:
    fx(ctx, "boom", "done")
    raise ValueError("boom")


@app.task("race", queue="flow")
async def race(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """ctx.race over a slow step (a task, awaited after the race) and a fast one; then a race whose
    winner fails; then a sleep. The replay replays every step at once, so the first call in the list
    would settle first there: the race waits for the recorded winner instead."""
    slow = asyncio.create_task(ctx.step("slow", functools.partial(_after, ctx, "slow", 0.5)))
    winner = await ctx.race(slow, ctx.step("fast", functools.partial(_after, ctx, "fast", 0)))
    loser = await slow
    late = asyncio.create_task(ctx.step("late", functools.partial(_after, ctx, "late", 0.3)))
    try:
        failed = await ctx.race(ctx.step("boom", functools.partial(_boom, ctx)), late)
    except ValueError as exc:
        failed = f"caught {exc}"
    await late
    foreign = asyncio.sleep(0)
    refused = {
        "empty": _refused(lambda: ctx.race()),
        "foreign": _refused(lambda: ctx.race(foreign)),
    }
    foreign.close()
    await ctx.sleep(float(p.get("secs", 0.2)))
    return {"winner": winner, "loser": loser, "failed": failed, "refused": refused}


@app.task("race_shrinks", queue="flow")
async def race_shrinks(ctx: Context, p: dict[str, Any]) -> str:
    """A race its second call won, replayed by code that passes it one call: nondeterminism."""
    first = asyncio.create_task(ctx.step("a", functools.partial(_after, ctx, "a", 0.3)))
    second = ctx.step("b", functools.partial(_after, ctx, "b", 0))
    calls: list[Any] = [first, second] if ctx.epoch == 1 else [first]
    if ctx.epoch > 1:
        second.close()
    winner = await ctx.race(*calls)
    await first
    await ctx.sleep(0.2)
    return winner


def _race_refusal(ctx: Context, *calls: Any) -> str:
    try:
        made = ctx.race(*calls)
    except ripresa.ValueProfileError as exc:
        return str(exc)
    made.close()
    return "took a number"


@app.task("race_sleeps", queue="flow")
async def race_sleeps(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """Calls that suspend the run can't race (two sleeps would wait for each other forever): the race
    refuses them, as coroutines or tasks, before it takes a number; the steps after take the next."""
    one, two = ctx.sleep(0.1, name="one"), ctx.sleep(0.2, name="two")
    out = {"sleeps": _race_refusal(ctx, one, two)}
    one.close()
    two.close()
    quick = ctx.step("quick", lambda: "ran")
    until = asyncio.ensure_future(ctx.sleep_until(datetime.now(timezone.utc) + timedelta(seconds=0.1), name="until"))
    out["mixed"] = _race_refusal(ctx, quick, until)
    until.cancel()
    out["quick"] = await quick
    out["next"] = await ctx.step("next", lambda: "ran")
    return out


@app.task("stored_form", queue="flow")
async def stored_form(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """A step's value on the first run is the form the engine stored, as on the replay after the
    sleep: jsonb's key order (shorter keys first) and its numbers (no negative zero)."""
    value = await ctx.step(
        "value", lambda: {"bb": 1, "a": [2, -0.0], "neg": -0.0, "e": 1.5e-7, "ccc": {"zz": 1, "y": 2}}
    )
    seen = {"keys": list(value), "inner": list(value["ccc"]), "repr": repr(value)}
    first = await ctx.step("seen", lambda: seen)
    await ctx.sleep(float(p.get("secs", 0.2)))
    return {"first": first, "replay": seen}


class BrokenArgs(Exception):
    """Reading its args raises."""

    def __getattribute__(self, name: str) -> Any:
        if name == "args":
            raise RuntimeError("hostile args getter")
        return super().__getattribute__(name)


class BrokenStr(Exception):
    """Its str() raises a BaseException."""

    def __str__(self) -> str:
        raise SystemExit("hostile __str__")


class BrokenRebuild(Exception):
    """Built once by the step; building it again, as a rebuild does, raises a BaseException."""

    built = 0

    def __init__(self, *args: object) -> None:
        BrokenRebuild.built += 1
        if BrokenRebuild.built > 1:
            raise KeyboardInterrupt("hostile constructor")
        super().__init__(*args)


def _chained() -> None:
    try:
        {}["missing"]  # raises KeyError
    except KeyError as exc:
        raise ValueError("outer") from exc


def _implicit() -> None:
    try:
        raise KeyError("inner")
    except KeyError:
        raise ValueError("outer")  # with KeyError as its implicit context: the point


def _open_missing() -> None:
    with open("/nonexistent/ripresa-e2e", encoding="utf-8"):
        pass


def _raises(exc: BaseException) -> None:
    raise exc


_FAILING: dict[str, Any] = {
    "tuple_args": lambda: _raises(ValueError(("x", "y"))),
    "neg_zero": lambda: _raises(ValueError(-0.0)),
    "open_missing": _open_missing,
    "chained": _chained,
    "hostile_args": lambda: _raises(BrokenArgs("b")),
    "hostile_str": lambda: _raises(BrokenStr("s")),
    "hostile_rebuild": lambda: _raises(BrokenRebuild("r")),
    "implicit_context": _implicit,
}


def _counted_failure(ctx: Context, name: str) -> None:
    fx(ctx, name, "done")
    _FAILING.get(name, _implicit)()


def _named_class(cls: type) -> object:
    """The class importable under ``cls``'s module and qualified name: ``cls`` itself, unless it is a
    look-alike made to copy them."""
    found: object = importlib.import_module(cls.__module__)
    for part in cls.__qualname__.split("."):
        found = getattr(found, part, None)
    return found


def _observed(exc: Exception) -> dict[str, Any]:
    """What the handler sees of an exception: its class itself too, and its implicit context."""
    cls = type(exc)
    cause, context = exc.__cause__, exc.__context__
    return {
        "type": f"{cls.__module__}.{cls.__qualname__}",
        "exact": _named_class(cls) is cls,
        "str": str(exc),
        "args": repr(exc.args),
        "vars": repr(vars(exc)),
        "filename": repr(getattr(exc, "filename", None)),
        "cause": None if cause is None else f"{type(cause).__qualname__}: {cause}",
        "context": None if context is None else f"{type(context).__qualname__}: {context}",
        "context_is_cause": context is not None and context is cause,
        "suppress_context": exc.__suppress_context__,
        "step_error": isinstance(exc, ripresa.StepError),
    }


@app.task("exact_failures", queue="flow")
async def exact_failures(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """Step failures the handler survives, then a sleep: what the handler sees of each is the same on
    the first run and on the replay. Exceptions a replay can't rebuild exactly (tuple args, a negative
    zero) or can't even read (hostile getters) are StepErrors on both runs, and each is recorded."""
    seen: dict[str, Any] = {}
    for name in _FAILING:
        try:
            await ctx.step(name, functools.partial(_counted_failure, ctx, name))
        except Exception as exc:  # noqa: BLE001 - observed
            seen[name] = _observed(exc)
    try:
        raise LookupError("handling")
    except LookupError:
        # Raised while the handler handles another exception: the failure keeps its own context.
        try:
            await ctx.step("context_in_handler", functools.partial(_counted_failure, ctx, "context_in_handler"))
        except Exception as exc:  # noqa: BLE001 - observed
            seen["context_in_handler"] = _observed(exc)
    first = await ctx.step("seen", lambda: seen)
    await ctx.sleep(float(p.get("secs", 0.2)))
    return {"first": first, "replay": seen}


@app.task("sleep_corrupt", queue="flow")
async def sleep_corrupt(ctx: Context, p: dict[str, Any]) -> str:
    """Holds until the test has written a corrupt checkpoint at its sleep's seq: the engine
    quarantines the task and answers the sleep 'quarantined'. Catching Exception around the sleep
    can't run the next step, whose effect isn't fenced."""
    fx(ctx, "started", "done")
    await asyncio.sleep(float(p.get("hold", 1.0)))
    try:
        await ctx.sleep(0.1)
    except Exception as exc:  # noqa: BLE001 - what the test checks can't happen
        await ctx.step("after", lambda: fx(ctx, "after", "done", fenced=False))
        return f"caught {type(exc).__name__}"
    return "slept"


@app.task("checkpoint_corrupt", queue="flow")
async def checkpoint_corrupt(ctx: Context, p: dict[str, Any]) -> str:
    """Its step's function holds until the test has written a corrupt checkpoint at the step's seq:
    the engine quarantines the task and answers put_checkpoint 'quarantined'. Catching Exception
    around the step can't run the effect after it."""

    async def slow() -> str:
        fx(ctx, "started", "done")
        await asyncio.sleep(float(p.get("hold", 1.5)))
        return "value"

    try:
        return await ctx.step("slow", slow)
    except Exception as exc:  # noqa: BLE001 - what the test checks can't happen
        fx(ctx, "after", "done", fenced=False)
        return f"caught {type(exc).__name__}"


@app.task("stored_child_task", queue="flow")
async def stored_child_task(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """Its result type takes any number, so only the profile's check can refuse a corrupt one."""
    return {"n": 1}


@app.task("stored_corrupt", queue="flow")
async def stored_corrupt(ctx: Context, p: dict[str, Any]) -> str:
    """A durable call of the kind the test corrupts (``p["kind"]``: step, sleep, receive or child),
    its effect, then a receive of "go" that holds the run while the test corrupts what the call
    stored (its checkpoint, or the child's row its wait recorded) and sends "go". The replay must
    quarantine the task (undecodable_checkpoint) before the handler sees the value: no effect after
    the call in that attempt (Astra's audit, PYA-B2)."""
    kind = p["kind"]
    if kind == "step":
        await ctx.step("saved", lambda: 1, returns=Any)
    elif kind == "sleep":
        await ctx.sleep(0.05, name="saved")
    elif kind == "receive":
        await ctx.receive("first", returns=Any)
    else:
        await ctx.wait_all([await ctx.spawn(stored_child_task, {})])
    fx(ctx, "saw", "done", fenced=False)
    await ctx.receive("go")
    fx(ctx, "after", "done", fenced=False)
    return "done"


@app.task("sleep_elapsed", queue="flow")
async def sleep_elapsed(ctx: Context, p: dict[str, Any]) -> int:
    """Sleeps. Claimed again before its wake time (the test makes it due early), it holds past that
    time before replaying the sleep: the engine answers elapsed, and the attempt goes on."""
    fx(ctx, "started", "done", fenced=False)
    if ctx.epoch > 1:
        await asyncio.sleep(float(p["hold"]))
    await ctx.sleep(float(p["secs"]))
    return ctx.epoch


@app.task("local_nonretryable", queue="flow")
async def local_nonretryable(ctx: Context, p: dict[str, Any]) -> str:
    """A step raises a NonRetryable whose class is defined in the handler, so it becomes a
    StepError: uncaught, it still fails the task without a retry."""

    class Stop(ripresa.NonRetryable):
        pass

    def stop() -> str:
        fx(ctx, "stop", "done")
        raise Stop("never retry")

    return await ctx.step("bad", stop)


def _out_of_profile() -> dict[str, int]:
    return {"n": 2**60}  # beyond 2**53 - 1: the value profile refuses the step's value


@app.task("sdk_errors", queue="flow")
async def sdk_errors(ctx: Context, p: dict[str, Any]) -> dict[str, str]:
    """Survives a step timeout and a step whose value the profile refuses, then sleeps: the replay
    raises both again from their records, which carry the SDK's shared types. With ``fail``, a step
    timeout after the sleep ends the handler, so the task's error is the SDK's too."""

    async def hangs() -> None:
        await asyncio.sleep(5)

    seen: dict[str, str] = {}
    for name, call in (
        ("timeout", lambda: ctx.step("hangs", hangs, timeout=0.1)),
        ("profile", lambda: ctx.step("big", _out_of_profile)),
    ):
        try:
            await call()
        except (ripresa.StepTimeout, ripresa.ValueProfileError) as exc:
            seen[name] = type(exc).__name__
    await ctx.sleep(float(p.get("secs", 0.2)))
    if p.get("fail"):
        await ctx.step("hangs_again", hangs, timeout=0.1)
    return seen
