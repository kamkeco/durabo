"""The faulthandler backstop against C code holding the GIL, under a forced interleaving (review 4,
R4-1): the watchdog's arming is held at the keeper's arm lock, from a tick that began with no user
code running, while user code starts; that code then holds the GIL in one C call. The gate only
orders threads: no SDK function, clock or faulthandler call is replaced. Before the fix the watchdog
computed the backstop's time before taking the lock, so the held arming applied its "nothing runs"
and cancelled the timer armed for the user code, which then ran on past its lease.

backstop.py race           a bare keeper, no database: a 1 s lease, a 3 s C call
backstop.py worker LEASE   a worker of queue work whose first handler (gil_takeover) starts that way
backstop.py first-start    review 5, F1: two threads start pieces of one attempt while none runs; the
                           first starter is held at the arm lock until the second start has returned
backstop.py late           review 5, F2: a callback of an attempt that suspended starts a piece after
                           the suspension grace
"""

from __future__ import annotations

import asyncio
import ctypes
import logging
import os
import sys
import threading
import time
import uuid
from typing import Any

import ripresa
from ripresa._lease import Keeper, Lease, _backstop

import tasks  # first: it puts e2e/support, with the ledger, on the path
import tasks_work


class Gate:
    """A keeper's arm lock. Once ``armed`` is set, the watchdog's next acquisition waits for ``go``
    before it takes the lock; ``applied`` is set when that acquisition is released, and the watchdog
    then sleeps a moment, so the user code waiting for it takes the GIL first."""

    def __init__(self, lock: Any) -> None:
        self._lock = lock
        self.armed = threading.Event()
        self.held = threading.Event()
        self.go = threading.Event()
        self.applied = threading.Event()
        self._owner: int | None = None
        self._depth = 0

    def acquire(self, blocking: bool = True, timeout: float = -1) -> bool:
        me = threading.current_thread()
        gated = me.name == "ripresa-watchdog" and self.armed.is_set() and not self.held.is_set()
        if gated:
            self.held.set()
            if not self.go.wait(10):
                print("GATE: the user code never started", flush=True)
        got = bool(self._lock.acquire(blocking, timeout))
        if got and self._owner == me.ident:
            self._depth += 1
        elif got and gated:
            self._owner, self._depth = me.ident, 1
        return got

    def release(self) -> None:
        self._lock.release()
        if self._owner == threading.get_ident():
            self._depth -= 1
            if self._depth == 0:
                self._owner = None
                self.applied.set()
                time.sleep(0.2)

    def __enter__(self) -> None:
        self.acquire()

    def __exit__(self, *exc: object) -> None:
        self.release()


def gate(keeper: Keeper) -> Gate:
    """Puts a gate around ``keeper``'s arm lock (whatever lock the keeper arms the backstop under)."""
    found = Gate(keeper._arm_lock)
    keeper._arm_lock = found
    return found


def race() -> int:
    keeper = Keeper("", {}, uuid.uuid4(), 1000, lambda lease: None)
    held = gate(keeper)
    lease = Lease(uuid.uuid4(), 1, uuid.uuid4(), 1.0, time.monotonic())
    keeper.add(lease)
    held.armed.set()
    keeper._watchdog.start()
    if not held.held.wait(5):
        print("INVALID: the watchdog never took the arm lock", flush=True)
        return 3
    lease.start(None)
    print("user code started while the watchdog's arming, from a tick that began with none running, is held")
    sys.stdout.flush()
    held.go.set()
    if not held.applied.wait(5):
        print("INVALID: the watchdog's held arming never completed", flush=True)
        return 3
    left = lease.expires - time.monotonic()
    print(f"holding the GIL in one C call for 3 s; the local deadline is in {left:.2f} s", flush=True)
    ctypes.PyDLL(None).sleep(3)
    print(f"C CALL RETURNED {time.monotonic() - lease.expires:.2f} s AFTER THE LOCAL DEADLINE", flush=True)
    return 0


class StarterGate:
    """A keeper's arm lock. Once ``armed`` is set, every acquisition by a thread other than the main
    one (the first starter's, the watchdog's) waits for ``go``; ``held`` is set when the thread named
    ``starter`` gets there."""

    def __init__(self, lock: Any) -> None:
        self._lock = lock
        self.armed = threading.Event()
        self.held = threading.Event()
        self.go = threading.Event()

    def acquire(self, blocking: bool = True, timeout: float = -1) -> bool:
        me = threading.current_thread()
        if self.armed.is_set() and not self.go.is_set() and me is not threading.main_thread():
            if me.name == "starter":
                self.held.set()
            self.go.wait(10)
        return bool(self._lock.acquire(blocking, timeout))

    def release(self) -> None:
        self._lock.release()

    def __enter__(self) -> None:
        self.acquire()

    def __exit__(self, *exc: object) -> None:
        self.release()


def first_start() -> int:
    """Thread ``starter`` makes the attempt's first start and is held at the arm lock (before the
    fix: after adding its piece, before re-arming); the main thread then starts a piece, which the
    old code didn't count as the first, and holds the GIL in one C call. The second start must not
    return before the backstop covers it."""
    keeper = Keeper("", {}, uuid.uuid4(), 1000, lambda lease: None)
    held = StarterGate(keeper._arm_lock)
    keeper._arm_lock = held
    lease = Lease(uuid.uuid4(), 1, uuid.uuid4(), 1.0, time.monotonic())
    keeper.add(lease)
    keeper._logger.start()
    keeper._watchdog.start()
    time.sleep(0.1)  # idle ticks: nothing runs, nothing is armed
    held.armed.set()
    starter = threading.Thread(target=lease.start, args=(None,), name="starter", daemon=True)
    starter.start()
    if not held.held.wait(5):
        print("INVALID: the first starter never reached the arm lock", flush=True)
        return 3
    lease.start(None)
    print(f"the second start returned; backstop armed: {_backstop.at is not None}", flush=True)
    left = lease.expires - time.monotonic()
    print(f"holding the GIL in one C call for 3 s; the local deadline is in {left:.2f} s", flush=True)
    sys.setswitchinterval(5.0)  # the woken threads don't get the GIL before the C call
    held.go.set()
    ctypes.PyDLL(None).sleep(3)
    print(f"C CALL RETURNED {time.monotonic() - lease.expires:.2f} s AFTER THE LOCAL DEADLINE", flush=True)
    os._exit(0)


def late() -> int:
    """An attempt suspended (1 s of grace), its handler ended in time and its outcome was reported;
    1.5 s later a callback of it starts a piece, then holds the GIL in a C call, so that only what
    the start itself did can end the process with the watchdog's status: before the fix it armed
    faulthandler for a moment already past (1 ms), which ended it with status 1."""
    ripresa.enable_logging(logging.INFO)
    keeper = Keeper("", {}, uuid.uuid4(), 30_000, lambda lease: None)
    lease = Lease(uuid.uuid4(), 1, uuid.uuid4(), 30.0, time.monotonic())
    keeper.add(lease)
    keeper._logger.start()
    keeper._watchdog.start()
    handler = lease.start(None)
    lease.let_go()
    lease.end(handler)
    keeper.finish(lease)  # not final: the task resumes later, elsewhere
    watched = lease in keeper.snapshot()
    print(f"handler ended; watched: {watched}; backstop armed: {_backstop.at is not None}", flush=True)
    time.sleep(1.5)
    lease.start(None)
    ctypes.PyDLL(None).sleep(1)
    print("STILL ALIVE after the late start", flush=True)
    return 0


async def serve(lease: float) -> None:
    """A worker whose handler task, when it is created, waits until the watchdog's next arming is
    held; gil_takeover then lets it go."""
    ripresa.enable_logging(logging.INFO)
    worker = tasks.app.worker(queues=["work"], concurrency=1, lease=lease, poll_interval=0.1, shutdown_grace=0.1)

    def factory(loop: asyncio.AbstractEventLoop, coro: Any, **kwargs: Any) -> asyncio.Task[Any]:
        keeper = worker._keeper
        if keeper is not None and tasks_work.BACKSTOP_GATE is None:
            tasks_work.BACKSTOP_GATE = gate(keeper)
        held = tasks_work.BACKSTOP_GATE
        if held is not None and not held.armed.is_set() and getattr(coro, "__qualname__", "") == "_enter_async":
            held.armed.set()  # the handler hasn't started: no user code of the attempt runs
            if not held.held.wait(5):
                print("INVALID: the watchdog never took the arm lock", flush=True)
        return asyncio.Task(coro, loop=loop, **kwargs)

    asyncio.get_running_loop().set_task_factory(factory)
    await worker.run()


def main() -> int:
    if sys.argv[1] == "race":
        return race()
    if sys.argv[1] == "first-start":
        return first_start()
    if sys.argv[1] == "late":
        return late()
    asyncio.run(serve(float(sys.argv[2])))
    return 0


if __name__ == "__main__":
    sys.exit(main())
