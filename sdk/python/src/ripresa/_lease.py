"""Leases: local state, background renewal and the local deadline (core contract, section 6).

Two daemon threads per worker, so neither a handler that blocks the event loop nor a renewal that
hangs on the network can stop a lease from being renewed or a handler from being aborted:

* the **renewer** owns one dedicated synchronous connection and renews every held lease in one
  ``renew`` call every ``lease / 3``;
* the **watchdog** does no I/O. Every 50 ms it aborts handlers whose lease hasn't been renewed for
  ``2 × lease / 3`` (measured from when the last successful renew or claim was *sent*, so it errs
  early), and it shuts down the renewal socket when a call has been in flight longer than its
  timeout, which unblocks the renewer whatever the kernel's TCP timeouts are.
"""

from __future__ import annotations

import json
import os
import socket
import threading
import time
import uuid
from collections.abc import Callable
from typing import Any, Literal

import psycopg
from psycopg.rows import dict_row

from ._conn import log
from ._sql import RENEW

Reason = Literal["lost", "deadline", "cancel_requested", "stopping"]

wlog = log.getChild("worker")


class Lease:
    """What this process knows about one lease. Shared between the event loop and the threads."""

    def __init__(self, task_id: uuid.UUID, epoch: int, token: Any, lease_s: float, sent_at: float) -> None:
        self.task_id = task_id
        self.epoch = epoch
        self.token = token
        self.lease_s = lease_s
        self.renewed_at = sent_at
        self.reason: Reason | None = None
        self._abort_sent = False
        self._lock = threading.Lock()

    @property
    def deadline(self) -> float:
        """Monotonic time after which the handler must not run: 2/3 of the lease after renewal."""
        return self.renewed_at + self.lease_s * 2 / 3

    def state(self) -> Reason | None:
        """None while the lease is good; otherwise why it isn't. Checks the deadline itself, so it
        is right even when the watchdog hasn't run yet (after SIGCONT, for example)."""
        if self.reason is None and time.monotonic() > self.deadline:
            self.mark("deadline")
        return self.reason

    def mark(self, reason: Reason) -> bool:
        """Records why the lease is no longer usable; the first reason wins. True if it changed."""
        with self._lock:
            if self.reason is not None and not (self.reason == "cancel_requested" and reason != "cancel_requested"):
                return False
            self.reason = reason
            return True

    def take_abort(self) -> bool:
        """True exactly once after the lease became unusable: whoever gets it aborts the handler."""
        with self._lock:
            if self.reason is None or self._abort_sent:
                return False
            self._abort_sent = True
            return True

    def renewed(self, sent_at: float) -> None:
        with self._lock:
            if self.reason in (None, "cancel_requested"):
                self.renewed_at = max(self.renewed_at, sent_at)

    @property
    def renewable(self) -> bool:
        return self.reason in (None, "cancel_requested", "stopping")


class Keeper:
    """Renews the worker's leases and enforces the local deadline. Thread-safe."""

    def __init__(
        self,
        conninfo: str,
        connect_kwargs: dict[str, Any],
        worker_id: uuid.UUID,
        lease_ms: int,
        on_abort: Callable[[Lease], None],
    ) -> None:
        self._conninfo = conninfo
        self._kwargs = connect_kwargs
        self._worker_id = worker_id
        self._lease_ms = lease_ms
        self._interval = lease_ms / 3000
        self._call_timeout = self._interval * 0.9
        self._on_abort = on_abort
        self._leases: dict[uuid.UUID, Lease] = {}
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._conn: psycopg.Connection[Any] | None = None
        self._dropped = False
        self._in_flight_since: float | None = None
        self._threads = [
            threading.Thread(target=self._renew_loop, name="ripresa-renewer", daemon=True),
            threading.Thread(target=self._watch_loop, name="ripresa-watchdog", daemon=True),
        ]

    def start(self) -> None:
        for thread in self._threads:
            thread.start()

    def stop(self, timeout: float = 2.0) -> None:
        self._stop.set()
        for thread in self._threads:
            thread.join(timeout)
        conn, self._conn = self._conn, None
        if conn is not None:
            conn.close()

    def add(self, lease: Lease) -> None:
        with self._lock:
            self._leases[lease.task_id] = lease

    def remove(self, task_id: uuid.UUID) -> None:
        with self._lock:
            self._leases.pop(task_id, None)

    def snapshot(self) -> list[Lease]:
        with self._lock:
            return list(self._leases.values())

    # -- the renewer ---------------------------------------------------------------------------

    def _renew_loop(self) -> None:
        next_at = time.monotonic()
        failures = 0
        while not self._stop.wait(max(0.0, next_at - time.monotonic())):
            leases = [lease for lease in self.snapshot() if lease.renewable]
            if not leases:
                next_at = time.monotonic() + min(self._interval, 0.2)
                continue
            try:
                rows, sent = self._renew(leases)
            except Exception as exc:  # noqa: BLE001 - every failure is logged and retried
                failures += 1
                wlog.warning("lease renewal failed (attempt %d): %s; reconnecting", failures, exc or type(exc).__name__)
                self._drop()
                next_at = time.monotonic() + min(0.1 * failures, self._interval / 3)
                continue
            if failures:
                wlog.warning("lease renewal recovered after %d failed attempts", failures)
                failures = 0
            self._apply(leases, rows, sent)
            next_at = sent + self._interval

    def _renew(self, leases: list[Lease]) -> tuple[list[dict[str, Any]], float]:
        """One renew call; also returns when it was sent, after any reconnection."""
        conn = self._connection()
        payload = json.dumps(
            [{"task_id": str(x.task_id), "epoch": x.epoch, "lease_token": _token(x.token)} for x in leases]
        )
        cur = conn.cursor(row_factory=dict_row)
        sent = time.monotonic()
        self._in_flight_since = sent
        try:
            cur.execute(RENEW, (self._worker_id, payload, self._lease_ms))
            return cur.fetchall(), sent
        finally:
            self._in_flight_since = None

    def _apply(self, leases: list[Lease], rows: list[dict[str, Any]], sent: float) -> None:
        by_id = {lease.task_id: lease for lease in leases}
        for row in rows:
            task_id = _uuid(row["task_id"])
            lease = by_id.get(task_id) if task_id is not None else None
            if lease is None:
                continue
            status = row["status"]
            if status == "ok":
                lease.renewed(sent)
            elif status == "cancel_requested":
                lease.renewed(sent)
                if lease.mark("cancel_requested") and lease.take_abort():
                    wlog.info("cancellation requested for task %s; aborting its handler", lease.task_id)
                    self._on_abort(lease)
            elif (lease.mark("lost") or lease.reason == "lost") and lease.take_abort():
                wlog.warning("lost the lease of task %s (epoch %d); aborting its handler", lease.task_id, lease.epoch)
                self._on_abort(lease)

    def _connection(self) -> psycopg.Connection[Any]:
        if self._conn is None or self._conn.closed:
            self._conn = psycopg.connect(self._conninfo, autocommit=True, **self._kwargs)
            if self._dropped:
                self._dropped = False
                wlog.warning("renewal connection re-established")
        return self._conn

    def _drop(self) -> None:
        conn, self._conn = self._conn, None
        self._dropped = True
        if conn is not None:
            try:
                conn.close()
            except Exception as exc:  # noqa: BLE001 - the connection is already broken
                wlog.debug("closing the broken renewal connection: %s", exc)

    # -- the watchdog --------------------------------------------------------------------------

    def _watch_loop(self) -> None:
        cut_for: float | None = None
        while not self._stop.wait(0.05):
            for lease in self.snapshot():
                if lease.state() == "deadline" and lease.take_abort():
                    wlog.error(
                        "task %s: lease not renewed for %.1f s (2/3 of the lease); aborting its handler",
                        lease.task_id,
                        time.monotonic() - lease.renewed_at,
                    )
                    self._on_abort(lease)
            since = self._in_flight_since
            if since is not None and since != cut_for and time.monotonic() - since > self._call_timeout:
                cut_for = since
                wlog.warning("lease renewal hung for %.1f s; closing its connection", time.monotonic() - since)
                self._cut()

    def _cut(self) -> None:
        """Shuts the renewal socket down from this thread, which wakes the blocked renewer."""
        conn = self._conn
        if conn is None:
            return
        try:
            fd = os.dup(conn.pgconn.socket)
        except Exception:  # noqa: BLE001 - nothing to cut
            return
        sock = socket.socket(fileno=fd)
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        finally:
            sock.close()


def _token(token: Any) -> Any:
    return str(token) if isinstance(token, uuid.UUID) else token


def _uuid(value: Any) -> uuid.UUID | None:
    try:
        return uuid.UUID(str(value))
    except ValueError:
        return None
