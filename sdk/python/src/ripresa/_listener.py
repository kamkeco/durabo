"""The worker's listener for wake-ups (E07): .ael/wake.k, flow.idle_listener;
core contract, "Notifications (E07)".

One listener session per worker, of its own: autocommit, opened with
``default_transaction_isolation=read committed`` in its startup options (which win over a role's or
a database's default: S1), TCP keepalives and a user timeout, and a client-side timeout of 5 s on
every call (S3). Nothing runs on it but the read of its own backend, ``LISTEN``, the ``wake_*``
calls and the safety poll's round trip; claims, ``tick``, ``ping_listener`` and the checks of step 8
run on the worker's pool, and so do the owed handovers in poll-only mode, and a stopping worker's
when it has no session.
A task reads its notifications whenever no call runs on it, so a busy worker's backend never holds
the server's notification queue back; a call pauses it, and psycopg keeps what arrives meanwhile
for the next read.

Per shard (a wake channel ``queue_channels`` gives for the worker's queues; the SDK never hashes a
queue name), the listener keeps the key it holds (none, ``arm`` or ``cover``), a back-off (none,
``retry`` or ``locked``, with its current delay), the *work* and *handover* flags, and *owed*, a
handover it still owes the shard's covered workers. The worker's claim loop drives the steps
(``Worker._wake_loop``); this class makes the calls and keeps the state.

The step numbers in both files refer to the listener loop. Steps 0–3 resolve shards, connect,
arm and release keys before dispatch. Steps 4–6 wait, handle the wake-up and pay owed handovers.
Steps 7–9 cover shutdown, error recovery and health checks.
"""

from __future__ import annotations

import asyncio
import random
import re
import time
import uuid
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from typing import Any

import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from . import _faults
from ._clock import REAL, Clock, sync_fake_now
from ._conn import PROTOCOL, READ_COMMITTED, log
from ._dberrors import no_answer_code
from ._errors import NotATestInstall
from ._failure import describe
from ._hello import CLIENT, HELLO, mismatch
from ._sql import (
    BACKEND_SEEN,
    END_BACKEND,
    OWN_BACKEND,
    PING_LISTENER,
    QUEUE_CHANNELS,
    WAKE_ARM,
    WAKE_CHECK,
    WAKE_HANDOVER,
    WAKE_RELEASE,
)  # fmt: skip
from ._work import untracked

llog = log.getChild("listener")

CALL_TIMEOUT = 5.0  # every call on the listener session, LISTEN and the safety poll's included (S3)
PING_INTERVAL = 10.0  # the listener's health ping, from the pool (core contract, "Listener health")
PING_TIMEOUT = 10.0  # a ping not heard by then: the listener is lost (step 8)
DEAD_STARTS = 3  # fresh listeners in a row whose first ping never came: wake-ups don't reach this worker
QUEUE_USAGE_LIMIT = 0.5  # ripresa.notify_queue_limit(): above it producers stop notifying (step 9)
USAGE_WARN_EVERY = 60.0  # the queue_usage warning, at most once a minute, across sessions (step 9)
STOP_WAIT = 1.0  # step 7: how long the owed handovers wait for their old backends to end
OLD_WAIT = 120.0  # step 8: the longest an owed handover waits for its old backend (the server's keepalive bound)
_WAKE_CHANNEL = re.compile(r"^ripresa_wake_([0-9]|[1-5][0-9]|6[0-3])$")

Fetch = Callable[..., Awaitable[list[dict[str, Any]]]]


class ListenerTimeout(Exception):
    """A call on the listener session had no answer within ``CALL_TIMEOUT``: a lost connection."""


class ListenerSilent(Exception):
    """The listener's health ping never came back: a silent connection, or one behind a pooler."""


class _Halted(Exception):
    """The worker is stopping: ``connect`` starts no further call."""


def listener_kwargs(dsn: str) -> dict[str, Any]:
    """The listener session's connection settings, merged over
    what ``dsn`` says: READ COMMITTED and no statement timeout whatever the role's, the database's or
    the DSN's own options say (its calls have the client's deadline instead; wake arming's review 5,
    item 4), keepalives and a TCP user timeout, autocommit. The startup options win over a role's or
    a database's default, and these come after the DSN's, so they win over those too."""
    given = conninfo_to_dict(dsn)
    setting = f"{READ_COMMITTED} -c statement_timeout=0"
    options = f"{given['options']} {setting}" if given.get("options") else setting
    kwargs: dict[str, Any] = {
        "autocommit": True,
        "connect_timeout": int(CALL_TIMEOUT),
        "keepalives": 1,
        "keepalives_idle": 10,
        "keepalives_interval": 5,
        "keepalives_count": 3,
        "tcp_user_timeout": 30_000,
        "options": options,
    }
    if not given.get("application_name"):
        kwargs["application_name"] = "ripresa-listener"
    return kwargs


@dataclass
class Shard:
    """What the listener knows of one wake channel."""

    channel: str
    queues: list[str]
    key: str | None = None  # "arm" or "cover"
    backoff: str | None = None  # the kind of the current back-off run, "retry" or "locked", for doubling
    delay: float = 0.0
    due: float | None = None  # when the back-off waiting now ends (monotonic): None while none waits
    work: bool = False
    handover: bool = False
    owed: bool = False

    def counts(self) -> bool:
        """Whether its flags end a wait: *work*, or *handover* while its key isn't the arm."""
        return self.work or (self.handover and self.key != "arm")


@dataclass
class OldBackend:
    """A lost listener session's backend, which may still hold its arms: owed handovers wait for it
    to end (step 8). Named by its PID and its start time, which the session read itself: an integer,
    microseconds since the Unix epoch, kept exactly (step 1)."""

    pid: int
    started: int
    since: float  # when it was lost (monotonic)
    hidden: bool = False  # the pool's role can't see its start time: logged once


class Listener:
    """The listener of one worker process; see the module's docstring. ``fetch`` runs a statement
    on the worker's pool."""

    def __init__(
        self, dsn: str, work: list[dict[str, Any]], fetch: Fetch, worker_id: uuid.UUID, clock: Clock = REAL
    ) -> None:
        self.clock = clock  # the app's: its session's engine calls see its time (``_clock.py``)
        self.dsn = dsn
        self.kwargs = listener_kwargs(dsn)
        self.work = work  # the claimable set, exactly what the claims pass (p_work)
        self.fetch = fetch
        self.ping_channel = f"ripresa_ping_{worker_id.hex}"
        self.shards: dict[str, Shard] = {}
        self.of_queue: dict[str, str] = {}
        self.conn: psycopg.AsyncConnection[Any] | None = None
        self.pid: int | None = None
        self.started: int | None = None  # the backend's start time, in microseconds since the Unix epoch
        self.lost: BaseException | None = None  # what the reader found: the claim loop acts on it (step 8)
        self.event = asyncio.Event()  # a flag that counts, or the connection lost
        self.disabled = False  # wake-ups don't reach this worker: it only polls
        self._reader: asyncio.Task[None] | None = None
        self._ended: list[OldBackend] = []  # old backends to end before the owed handovers
        self._seen_checked = False  # whether the pool's view of the listener's session was checked
        self._owed_delay = 0.0
        self._owed_due = 0.0
        self._reconnect_delay = 0.0
        self.reconnect_at = 0.0
        self._ping_sent: float | None = None
        self._ping_last = 0.0
        self._fresh = False  # the session's first ping hasn't come back yet
        self._dead_starts = 0
        self.ping_rtt: float | None = None
        self._usage_warned: float | None = None  # the last queue_usage warning: kept across sessions
        self._stopping = False  # step 7 has begun: a loss schedules no reconnect
        self.halt: Callable[[], bool] = lambda: False  # the worker is stopping: connect starts no call (S8)

    # -- shards ------------------------------------------------------------------------------------

    async def resolve(self, queues: list[str]) -> bool:
        """The worker's shards, from the engine (``queue_channels``): never hashed here, since the
        engine assigns them. False when the call fails: the worker polls, and asks again after the
        reconnect back-off (0.1 s, doubling to 5 s), which a failure moves, as a failed connect's."""
        try:
            rows = await self.fetch(QUEUE_CHANNELS, (queues,), retries=0)
        except Exception as exc:  # noqa: BLE001 - logged; polling covers it
            self._retry_connect(f"queue_channels failed ({describe(exc)})")
            return False
        shards: dict[str, Shard] = {}
        for row in rows:
            channel = str(row["channel"])
            if not _WAKE_CHANNEL.match(channel):
                raise ValueError(f"queue_channels gave {channel!r} for queue {row['queue']!r}: not a wake channel")
            shards.setdefault(channel, Shard(channel, [])).queues.append(str(row["queue"]))
            self.of_queue[str(row["queue"])] = channel
            if row.get("enabled") is False:
                llog.info("wake-ups are off for queue %r: its tasks wait for the poll", row["queue"])
        self.shards = shards
        return True

    def shard_of(self, queue: str) -> str | None:
        return self.of_queue.get(queue)

    @property
    def connected(self) -> bool:
        return self.conn is not None

    def _refused(self, exc: psycopg.Error) -> bool:
        """Whether a call's error is a refusal, an answer (step 8): an SQLSTATE outside classes 58
        (system error) and XX (internal error), which count as no answer whatever their severity
        (STATUS, "Session-ending errors by class"), on a session that goes on (not broken)."""
        return not no_answer_code(exc.sqlstate) and self.conn is not None and not self.conn.broken

    def holding(self) -> list[str]:
        return [c for c, s in self.shards.items() if s.key is not None]

    def idle(self, exclude: Iterable[str] = ()) -> list[str]:
        """The shards that hold neither a key nor a back-off: what step 2 arms."""
        skip = set(exclude)
        return [c for c, s in self.shards.items() if s.key is None and s.due is None and c not in skip]

    # -- the session -------------------------------------------------------------------------------

    async def connect(self) -> bool:
        """Step 1: opens the listener, notes its backend's PID and start time, LISTENs on every
        channel and on its ping channel, and clears every key, flag and back-off. The owed handovers
        stay. Then the worker claims everything. A ``hello`` the database refuses (``RP002``) raises
        ``ProtocolMismatch``, the session dropped, and the worker stops: no reconnecting, no polling
        on (PY11-B2). Once the worker is stopping (``halt``), it starts no further call: the session
        is dropped, nothing having been armed on it, and it returns False (S8)."""
        if self.halt():
            return False
        try:
            # Each host of the DSN gets its connect timeout (5 s); this bounds them all.
            conn = await asyncio.wait_for(psycopg.AsyncConnection.connect(self.dsn, **self.kwargs), CALL_TIMEOUT * 4)
        except Exception as exc:  # noqa: BLE001 - logged; the worker polls and connects again later
            self._retry_connect(f"the listener couldn't connect ({describe(exc)})")
            return False
        self.conn, self.lost, self.pid, self.started = conn, None, None, None
        for shard in self.shards.values():
            shard.key, shard.backoff, shard.delay, shard.due = None, None, 0.0, None
            shard.work = shard.handover = False
        try:
            self._halted()
            await self._call(HELLO, (PROTOCOL, Jsonb(CLIENT)))  # hello first on every session (PYA-B1)
            self._halted()
            # Its PID and start time first, on its own session: a session always sees its own row
            # in pg_stat_activity, whatever its role and the pool's. The PID is pg_backend_pid(), the
            # server's: the notifications' filter and step 8 need it, and behind a session pooler the
            # driver's (conn.info.backend_pid) is the pooler's (round 10). With the start time, an
            # integer compared only in SQL, it names this backend to the pool once it is old (step 8).
            own = (await self._call(OWN_BACKEND, None))[0]
            started = int(own["started"])
            self.pid, self.started = int(own["pid"]), started
            for channel in [*self.shards, self.ping_channel]:
                self._halted()
                await self._call(sql.SQL("LISTEN {}").format(sql.Identifier(channel)), None, rows=False)
        except Exception as exc:
            await self._drop()
            if isinstance(exc, _Halted):
                return False
            if isinstance(exc, NotATestInstall):
                raise  # a virtual clock on a database that isn't a test install: the worker stops (PY16-B2)
            refused = mismatch(exc)
            if refused is not None:
                raise refused from None
            self._retry_connect(f"the listener couldn't start ({describe(exc)})")
            return False
        self._resume()
        # A fresh session: its first ping goes at once (step 9). A ping the previous session left
        # unheard is forgotten, or its timeout would be taken for this session's.
        self._fresh = True
        self._ping_last, self._ping_sent = 0.0, None
        llog.info(
            "listening for wake-ups on %s, backend pid %d (started %d)",
            ",".join(sorted(self.shards, key=_shard_number)), self.pid, started,
        )  # fmt: skip
        if not self._seen_checked and not self.halt():
            await self._check_seen()
        return True

    def _halted(self) -> None:
        if self.halt():
            raise _Halted

    async def _check_seen(self) -> None:
        """Once, at the first session: whether the pool sees this session's start time. A pool whose
        role can't (``listener_dsn`` connects as a role the pool's role can't see, without
        ``pg_read_all_stats``) can't tell an old listener backend from a new session that reused its
        PID, and may be unable to end it, so owed handovers then wait for the old PID to go."""
        try:
            rows = await self.fetch(BACKEND_SEEN, (self.started, self.pid), retries=0)
        except Exception as exc:  # noqa: BLE001 - the pool's trouble: checked again at the next session
            llog.debug("checking the pool's view of the listener: %s", describe(exc))
            return
        self._seen_checked = True
        if not rows or rows[0]["same"] is not True:  # no row, a null or false: it can't see the session
            llog.warning(
                "the worker's pool can't see the listener's session (its start time), so it can't tell an old"
                " listener backend from a new session that reused its PID, nor end it: owed handovers wait for"
                " the old PID to go, up to %g s. listener_dsn's role should be the pool's role, or one the pool's"
                " role can see and signal", OLD_WAIT,
            )  # fmt: skip

    def _retry_connect(self, why: str) -> None:
        self._reconnect_delay = min(max(0.1, self._reconnect_delay * 2), 5.0)
        self.reconnect_at = time.monotonic() + self._reconnect_delay
        llog.warning("%s; polling meanwhile, connecting again in %.1f s", why, self._reconnect_delay)

    async def _call(self, query: Any, params: tuple[Any, ...] | None, *, rows: bool = True) -> list[dict[str, Any]]:
        """One call on the listener session, with the reader paused and a 5 s deadline. Past the
        deadline the connection is dropped first, so the call can't hang on in psycopg's own
        cancellation, and ``ListenerTimeout`` is raised (step 8 handles both)."""
        conn = self.conn
        if conn is None:
            raise ListenerTimeout("the listener isn't connected")
        await self._pause()
        with untracked():
            call = asyncio.ensure_future(_execute(conn, query, params, rows, self.clock))
        call.add_done_callback(_retrieved)
        try:
            done, _ = await asyncio.wait({call}, timeout=CALL_TIMEOUT)
        except BaseException:
            await self._drop()
            call.cancel()
            raise
        if call not in done:
            await self._drop()  # closes the socket first: psycopg's cancellation would wait on it
            call.cancel()
            await asyncio.wait({call})
            raise ListenerTimeout(f"no answer within {CALL_TIMEOUT:g} s")
        self._resume()
        return call.result()

    async def _pause(self) -> None:
        reader, self._reader = self._reader, None
        if reader is not None and not reader.done():
            reader.cancel()
            await asyncio.wait({reader})

    def _resume(self) -> None:
        conn = self.conn
        if conn is not None and self._reader is None:
            with untracked():
                self._reader = asyncio.ensure_future(self._read(conn))

    async def _read(self, conn: psycopg.AsyncConnection[Any]) -> None:
        """Reads notifications whenever no call runs on the session; psycopg keeps those that
        arrive during a call, and this yields them first."""
        try:
            async for note in conn.notifies():
                self._heard(note)
            raise psycopg.OperationalError("the listener's notifications ended")
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - the connection failed: step 8, in the claim loop
            if self.conn is conn and self.lost is None:
                self.lost = exc
                self.event.set()

    def _heard(self, note: psycopg.Notify) -> None:
        """A notification sets a flag only if another backend sent it (the PID filter: a handover
        reaches its sender too), and a handover only while the shard's key isn't the arm."""
        if note.channel == self.ping_channel:
            if self._ping_sent is not None:
                self.ping_rtt = time.monotonic() - self._ping_sent
                self._ping_sent = None
                self._fresh = False
                self._dead_starts = 0
                self._reconnect_delay = 0.0  # a session that works: the next loss reconnects at once
            return
        if note.pid == self.pid:
            llog.debug("own notification on %s (%s) dropped", note.channel, note.payload or "work")
            return
        shard = self.shards.get(note.channel)
        if shard is None:
            return
        if note.payload == "handover":
            if shard.key == "arm":
                llog.debug("handover on %s from backend %d dropped: this worker holds the arm", note.channel, note.pid)
                return
            shard.handover = True
        else:
            shard.work = True
        llog.debug("notification on %s (%s) from backend %d", note.channel, note.payload or "work", note.pid)
        self.event.set()

    async def _drop(self) -> None:
        """Closes the session (drops the socket) without asking anything of it."""
        conn, self.conn = self.conn, None
        await self._pause()
        if conn is not None:
            try:
                await conn.close()
            except Exception as exc:  # noqa: BLE001 - it is gone either way
                llog.debug("closing the listener: %s", describe(exc))

    # -- the steps' calls --------------------------------------------------------------------------

    async def arm(self, channels: list[str]) -> dict[str, str]:
        """Step 2: ``wake_arm`` on ``channels``; records each key (taking the arm clears the shard's
        handover) and returns each channel's state."""
        try:
            rows = await self._call(WAKE_ARM, (channels, Jsonb(self.work)))
        except Exception as exc:  # noqa: BLE001 - step 8: the session is lost either way
            # Unanswered, it may have armed any of them: each is owed. Refused, it gave back every key
            # it took, so it adds no debt of its own; the arms the session already held stay owed
            # once it's closed (S4, C2).
            refused = isinstance(exc, psycopg.Error) and self._refused(exc)
            await self.lose(exc, "wake_arm", unanswered=() if refused else channels)
            return {}
        states: dict[str, str] = {}
        for row in rows:
            shard = self.shards[row["channel"]]
            shard.key = row["key"]
            if shard.key == "arm":
                shard.handover = False
            states[shard.channel] = str(row["state"])
        llog.debug("wake_arm: %s", ", ".join(f"{c} {self.shards[c].key or '-'} {s}" for c, s in states.items()))
        return states

    async def check(self, channels: list[str]) -> dict[str, str]:
        """``wake_check`` on shards that hold a key: each one's ``work``, ``locked`` or ``empty``."""
        try:
            rows = await self._call(WAKE_CHECK, (channels, Jsonb(self.work)))
        except Exception as exc:  # noqa: BLE001 - step 8
            await self.lose(exc, "wake_check")
            return {}
        return {str(row["channel"]): str(row["state"]) for row in rows}

    async def release(self, channels: Iterable[str]) -> None:
        """Steps 3 and 5: ``wake_release`` of the keys ``channels`` hold (a sentinel's handover
        happens inside), recorded as none. Its back-offs and flags stay. Any failure, a refusal
        included, loses the session (decided after wake arming's review 5, item 5): a refusal raised
        before the body runs (42501 after a revoke, 42883) unlocks nothing, so the keys may still be
        held on a live session. Closing it frees them, and each armed shard is owed a handover, sent
        once the old backend has ended (steps 6 and 8)."""
        armed = [c for c in channels if self.shards[c].key == "arm"]
        covered = [c for c in channels if self.shards[c].key == "cover"]
        if not armed and not covered:
            return
        for channel in (*armed, *covered):
            self.shards[channel].key = None
        try:
            rows = await self._call(WAKE_RELEASE, (armed, covered))
        except Exception as exc:  # noqa: BLE001 - step 8: the keys it was passed may still be held
            await self.lose(exc, "wake_release", unanswered=armed)
            return
        handed = [str(r["handed_over"]) for r in rows if r.get("handed_over")]
        llog.debug("wake_release: armed %s, covered %s; handed over %s", armed, covered, handed)

    async def pay(self) -> None:
        """Step 6: while shards are owed a handover, ``wake_handover`` them, once the old backends
        they were armed on have ended (step 8), again after each back-off, until a call succeeds.
        ``wake_handover`` takes no key, so a refusal (an SQLSTATE outside classes 58 and XX, on a
        session that goes on) leaves a known state: they stay owed, and are tried again on the same
        session after the ``retry`` back-off (5 to 20 ms, doubling to 1 s). Only no answer (no
        SQLSTATE, one of class 58 or XX, a broken connection, the deadline) loses the listener (step
        8). In poll-only mode no session will come, so they're
        paid from the pool, with the same back-off until a call answers (round 10): ``wake_handover``
        takes no key, and its NOTIFY is the same from any session."""
        owed = [c for c, s in self.shards.items() if s.owed]
        pooled = self.conn is None and self.disabled
        if not owed or (self.conn is None and not pooled) or time.monotonic() < self._owed_due:
            return
        if self._ended and not await self._old_ended():
            self._owed_back_off()
            return
        if pooled:
            await self._pay_from_pool(owed)
            return
        try:
            rows = await self._call(WAKE_HANDOVER, (owed,))
        except psycopg.Error as exc:
            if not self._refused(exc):
                await self.lose(exc, "wake_handover")
                return
            self._owed_back_off()
            llog.warning(
                "wake_handover failed (%s): the handovers of %s stay owed; trying again in %.3f s",
                describe(exc), ",".join(owed), self._owed_delay,
            )  # fmt: skip
            return
        except Exception as exc:  # noqa: BLE001 - a timeout: step 8; they stay owed
            await self.lose(exc, "wake_handover")
            return
        for channel in owed:
            self.shards[channel].owed = False
        self._owed_delay = 0.0
        handed = [str(r["handed_over"]) for r in rows if r.get("handed_over")]
        llog.info("owed handovers sent on %s (to covered workers on %s)", ",".join(owed), ",".join(handed) or "none")

    async def _pay_from_pool(self, owed: list[str]) -> None:
        """Poll-only mode's debts (step 6): ``wake_handover`` from the pool. A call that fails leaves
        them owed, tried again after the back-off: there is no session to lose."""
        try:
            rows = await self.fetch(WAKE_HANDOVER, (owed,), retries=0)
        except Exception as exc:  # noqa: BLE001 - the pool's trouble: tried again after the back-off
            self._owed_back_off()
            llog.warning(
                "wake_handover from the pool failed (%s): the handovers of %s stay owed; trying again in %.3f s",
                describe(exc), ",".join(owed), self._owed_delay,
            )  # fmt: skip
            return
        for channel in owed:
            self.shards[channel].owed = False
        self._owed_delay = 0.0
        handed = [str(r["handed_over"]) for r in rows if r.get("handed_over")]
        llog.info(
            "owed handovers sent on %s (to covered workers on %s), from the pool: wake-ups are off",
            ",".join(owed), ",".join(handed) or "none",
        )  # fmt: skip

    def owed_due(self) -> float | None:
        """When the owed handovers are next tried: None while nothing is owed, or while no session can
        pay them (the next session does, once connected), as ``ping_due``; in poll-only mode the pool
        pays them. A due in the claim loop's wait is one ``pay`` acts on."""
        if not any(s.owed for s in self.shards.values()) or (self.conn is None and not self.disabled):
            return None
        return self._owed_due

    def debt_due(self) -> float | None:
        """When the owed handovers can next be acted on while every slot is busy: their next try on
        the session, or from the pool once wake-ups are off, or, with neither, the reconnect that
        brings a session."""
        if not any(s.owed for s in self.shards.values()):
            return None
        if self.conn is not None or self.disabled:
            return self._owed_due
        return self.reconnect_at

    def _owed_back_off(self) -> None:
        self._owed_delay = random.uniform(0.005, 0.02) if not self._owed_delay else min(1.0, self._owed_delay * 2)
        self._owed_due = time.monotonic() + self._owed_delay

    async def _old_ended(self) -> bool:
        """Whether every old listener backend that owes handovers has ended, as the pool sees
        ``pg_stat_activity``: gone once no row has its PID, or the row's start time is another
        (a new session reused the PID). While the row has its PID and its start time, it is ended
        (``pg_terminate_backend``: a role may end its own backends). It is never ended by its PID
        alone: while the pool's role can't see the row's start time, the worker waits for the PID to
        go. Every wait ends ``OLD_WAIT`` after the loss (the server's keepalives end a backend whose
        client vanished within it, by the listener settings), and the handovers are sent then."""
        left: list[OldBackend] = []
        now = time.monotonic()
        for old in self._ended:
            try:
                rows = await self.fetch(END_BACKEND, (old.started, old.pid), retries=0)
            except Exception as exc:  # noqa: BLE001 - not allowed, say: the server ends it in time
                llog.debug("ending old listener backend %d: %s", old.pid, describe(exc))
                rows = None
            row = rows[0] if rows else None
            if rows is not None and (row is None or (row["hidden"] is False and row["ended"] is None)):
                # No row, or another start time (a new session reused the PID): it has ended.
                llog.info("old listener backend %d has ended", old.pid)
            elif now - old.since >= OLD_WAIT:
                llog.warning(
                    "old listener backend %d still shows %g s after it was lost: its owed handovers are sent"
                    " all the same", old.pid, OLD_WAIT,
                )  # fmt: skip
            elif row is not None and row["hidden"] is True:
                if not old.hidden:
                    old.hidden = True
                    llog.info(
                        "old listener backend %d: the pool can't see its start time, so it isn't ended; its owed"
                        " handovers wait for its PID to go (at most %g s)", old.pid, OLD_WAIT,
                    )  # fmt: skip
                left.append(old)
            else:
                # Signalled just now (ended true), gone between the read and the signal (false), or the
                # lookup failed: look again at the next try.
                if row is not None and row["ended"] is True:
                    llog.info("old listener backend %d still runs: ended it, before its owed handovers", old.pid)
                left.append(old)
        self._ended = left
        return not left

    async def round_trip(self) -> None:
        """The safety poll's round trip when no shard holds a key (step 5), under the same timeout."""
        try:
            await self._call("select 1", None, rows=False)
        except Exception as exc:  # noqa: BLE001 - step 8
            await self.lose(exc, "the safety poll's round trip")

    async def lose(self, exc: BaseException, what: str, unanswered: Iterable[str] = ()) -> None:
        """Step 8: the server's state is unknown. The session is closed; a handover is owed on every
        shard it may have been the sentinel of (those holding the arm, and ``unanswered``, passed
        to a ``wake_arm`` or ``wake_release`` that didn't answer), sent once its backend has ended.
        The worker polls meanwhile, and connects again."""
        maybe = set(unanswered)
        owes = False
        for channel, shard in self.shards.items():
            if shard.key == "arm" or channel in maybe:
                shard.owed = owes = True
            shard.key = None
        if owes and self.pid is not None and self.started is not None:
            self._ended.append(OldBackend(self.pid, self.started, time.monotonic()))
        await self._drop()
        self.lost = None
        if self._stopping:
            # Step 7 made its one try: the reconnect never comes, and the handovers left owed fall to
            # the covered workers' poll.
            owed = ",".join(c for c, s in self.shards.items() if s.owed)
            left = f": the handovers of {owed} aren't sent, and the covered workers find their work at their poll"
            llog.warning("the listener is lost while stopping (%s: %s)%s", what, describe(exc), left if owed else "")
            return
        if self._fresh and isinstance(exc, ListenerSilent):
            self._dead_starts += 1
            if self._dead_starts >= DEAD_STARTS:
                self.disabled = True
                llog.warning(
                    "the listener's first ping never arrived %d times in a row (behind a transaction pooler?): wake-ups"
                    " are off, and the worker only polls (set listener_dsn to a direct connection)",
                    DEAD_STARTS,
                )  # fmt: skip
                return
        self._retry_connect(f"the listener is lost ({what}: {describe(exc)})")

    async def stop(self) -> None:
        """Step 7: the owed handovers first, then ``wake_release`` of every shard that holds a key,
        then the session closes. A call that fails meanwhile goes through step 8, but for the
        reconnect."""
        self._stopping = True
        if any(s.owed for s in self.shards.values()):
            await self._pay_at_stop()
        if self.conn is not None and self.holding():
            await self.release(self.holding())
        await self._drop()

    async def _pay_at_stop(self) -> None:
        """Step 7's owed handovers: sent once the old backends they wait for have ended, which is
        waited for ``STOP_WAIT`` at most, their lookups included, so the shutdown isn't held up (past
        it they aren't sent, and the covered workers find their work at their poll). On the session
        if there is one; without one (lost, or wake-ups off), from the pool: ``wake_handover`` takes
        no key, and the handover is the same NOTIFY from any session. One try: a stopping worker
        doesn't retry."""
        owed = [c for c, s in self.shards.items() if s.owed]
        give_up = time.monotonic() + STOP_WAIT
        while self._ended:
            left = give_up - time.monotonic()
            try:
                # Each lookup gets what is left of the bound (wake arming's review 5, item 3).
                ended = left > 0 and await asyncio.wait_for(self._old_ended(), left)
            except TimeoutError:
                ended = False
            if ended:
                break
            if time.monotonic() >= give_up:
                llog.warning(
                    "the owed handovers of %s aren't sent: old listener backend %s still runs after %g s, and the"
                    " worker is stopping", ",".join(owed), ",".join(str(old.pid) for old in self._ended), STOP_WAIT,
                )  # fmt: skip
                return
            await asyncio.sleep(min(0.05, max(0.0, give_up - time.monotonic())))
        on = "the listener" if self.conn is not None else "the pool"
        try:
            if self.conn is not None:
                rows = await self._call(WAKE_HANDOVER, (owed,))
            else:
                rows = await self.fetch(WAKE_HANDOVER, (owed,), retries=0)
        except Exception as exc:  # noqa: BLE001 - stopping: logged, and the covered workers poll
            llog.warning("the owed handovers of %s weren't sent while stopping (%s)", ",".join(owed), describe(exc))
            return
        for channel in owed:
            self.shards[channel].owed = False
        handed = [str(r["handed_over"]) for r in rows if r.get("handed_over")]
        llog.info(
            "owed handovers sent on %s (to covered workers on %s), while stopping, from %s",
            ",".join(owed), ",".join(handed) or "none", on,
        )  # fmt: skip

    # -- health ------------------------------------------------------------------------------------

    async def health(self) -> None:
        """The listener's health ping (core contract, "Listener health"): ``ping_listener`` on its
        own channel, from the pool, every ``PING_INTERVAL``, and at once on a fresh session; one not
        heard within ``PING_TIMEOUT`` loses the listener (step 8)."""
        if self.conn is None:
            return
        now = time.monotonic()
        if self._ping_sent is not None:
            if now - self._ping_sent >= PING_TIMEOUT:
                self._ping_sent = None
                await self.lose(ListenerSilent(f"its ping wasn't heard within {PING_TIMEOUT:g} s"), "health ping")
            return
        if now - self._ping_last < PING_INTERVAL:
            return
        self._ping_last = now
        # Noted before the call: its notification can reach the reader before the call returns.
        self._ping_sent = now
        try:
            rows = await self.fetch(PING_LISTENER, (self.ping_channel,), retries=0)
        except Exception as exc:  # noqa: BLE001 - the pool's trouble, not the listener's: next interval
            self._ping_sent = None  # sent all the same: the next is due PING_INTERVAL after this one
            llog.debug("ping_listener failed: %s", describe(exc))
            return
        usage = rows[0].get("queue_usage") if rows else None
        # At most once a minute, and the minute runs across reconnects (step 9; review 5's S7).
        quiet = self._usage_warned is not None and time.monotonic() - self._usage_warned < USAGE_WARN_EVERY
        if usage is not None and float(usage) > QUEUE_USAGE_LIMIT and not quiet:
            self._usage_warned = time.monotonic()
            llog.warning(
                "PostgreSQL's notification queue, which every database on the server shares, is %.0f%% full:"
                " above %.0f%%, producers stop notifying, and workers find new tasks at their poll. A session"
                " that LISTENs without reading its notifications (left idle in a transaction, say) holds it"
                " back", float(usage) * 100, QUEUE_USAGE_LIMIT * 100,
            )  # fmt: skip

    def ping_due(self) -> float | None:
        if self.conn is None:
            return None
        return self._ping_sent + PING_TIMEOUT if self._ping_sent is not None else self._ping_last + PING_INTERVAL

    # -- flags and back-offs -----------------------------------------------------------------------

    def take_flags(self) -> list[str]:
        """The shards whose flags count, their flags cleared (step 5)."""
        found = [c for c, s in self.shards.items() if s.counts()]
        for channel in found:
            shard = self.shards[channel]
            shard.work = shard.handover = False
        self.event.clear()
        if any(s.counts() for s in self.shards.values()):
            self.event.set()
        return found

    def back_off(self, channel: str, kind: str) -> None:
        """``locked``: 10 ms, doubling to 1 s while it stays locked; ``retry``: 5 to 20 ms with
        jitter, doubling to 1 s. The shard keeps its key."""
        shard = self.shards[channel]
        if shard.backoff == kind and shard.delay:
            shard.delay = min(1.0, shard.delay * 2)
        else:
            shard.delay = 0.01 if kind == "locked" else random.uniform(0.005, 0.02)
        shard.backoff = kind
        shard.due = time.monotonic() + shard.delay

    def sleep(self, channel: str) -> None:
        """The shard sleeps on its key: its back-off ends."""
        shard = self.shards[channel]
        shard.backoff, shard.delay, shard.due = None, 0.0, None

    def ended_back_offs(self, now: float) -> list[str]:
        """The shards whose back-off has ended: each is claimed again (step 5)."""
        found = [c for c, s in self.shards.items() if s.due is not None and s.due <= now]
        for channel in found:
            self.shards[channel].due = None
        return found

    def next_due(self) -> float | None:
        dues = [s.due for s in self.shards.values() if s.due is not None]
        return min(dues) if dues else None


async def _execute(
    conn: psycopg.AsyncConnection[Any], query: Any, params: tuple[Any, ...] | None, rows: bool, clock: Clock = REAL
) -> list[dict[str, Any]]:
    await sync_fake_now(clock, conn)  # nothing with the real clock
    if _faults.ARMED is not None:
        await _faults.fire("listener.dropped")  # the session's call fails as on a lost connection
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(query, params)
        return await cur.fetchall() if rows else []


def _retrieved(call: asyncio.Future[Any]) -> None:
    """A call given up on (dropped, or its caller cancelled) ends with an error nobody awaits."""
    if not call.cancelled():
        call.exception()


def _shard_number(channel: str) -> int:
    return int(channel.rsplit("_", 1)[1])
