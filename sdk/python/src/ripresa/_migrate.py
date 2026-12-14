"""``migrate()``: the migration client of the core contract's "Upgrades and history (E17)".

The engine plans and records every step of every migration; this client executes the statements it
hands out, as the owner of Ripresa's schemas (or as a member of the owner that sets ``role`` to it),
and decides nothing. It makes the section's calls 1 to 7 in order, each a statement of its own in
autocommit except inside a step's transaction, and every call, statement, cleanup and takeover runs
on the one session that holds the migration lock: a takeover ends that session, and with it
whatever it was running, so no statement outlives its lock.

* The bundle is a file's text, passed to the engine as a ``jsonb`` parameter, never parsed or
  re-encoded: by default the package's ``sql/migrations/bundle.json``, which the wheel ships with
  the install files (``sql/ripresa``) byte for byte (``sdk/python/scripts/build.sh``); in a source
  checkout, the repository's.
* A database without Ripresa (call 1 answers ``3F000``) gets the install first (section 1: every
  file of ``sql/ripresa``, in lexical order, in one transaction), which records the bundle's base;
  the loop then runs the bundle's later migrations. An install from before E17, or a partial one,
  is refused, saying what to do.
* A dry run makes calls 1 and 2, then 3, 4 and ``migrate_plan()`` in a transaction it marks as a
  dry run's (``ripresa.migrate_dry_run``, so the engine audits nothing there) and rolls back, and
  releases the lock: it writes nothing.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import hashlib
import math
import os
import random
import re
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final, NoReturn

import psycopg
from psycopg import sql
from psycopg.pq import TransactionStatus
from psycopg.rows import dict_row

from ._conn import PROTOCOL, Limits, connect_kwargs, log
from ._dberrors import TRANSIENT_RETRIES, call_sync, db_message, transient
from ._errors import MigrationError, MigrationLockHeld, NotInstalled, ProtocolMismatch, RipresaError, ValueProfileError
from ._profile import check_seconds
from ._sql import PROTOCOL_RANGE

mlog = log.getChild("migrate")

LOCK_WAIT: Final = 60.0
"""Seconds call 2 waits, calling again about once a second, for a lock another session holds."""
STEP_RETRYABLE: Final = frozenset({"55P03", "40001", "40P01"})
_MIN_CALL_MS: Final = 50  # the least statement_timeout an acquisition call gets (_Loop.bounded)
# Who holds the migration or the maintenance key, if another session does (_Loop.gave_up).
_HOLDER: Final = (
    "select l.pid, a.usename from pg_locks as l left join pg_stat_activity as a on a.pid = l.pid"
    " where l.locktype = 'advisory' and l.granted and l.objsubid = 2 and l.pid <> pg_backend_pid()"
    " and l.database = (select d.oid from pg_database as d where d.datname = current_database())"
    " and l.classid = ripresa.lock_space()::oid"
    " and l.objid in (ripresa.migration_lock_key()::oid, ripresa.maintenance_lock_key()::oid)"
    " order by l.objid limit 1"
)


class _DeadlineReached(Exception):
    """The acquisition deadline passed (either before dispatch or by canceling a call in flight)."""

    def __init__(self, *, canceled: bool = True) -> None:
        super().__init__()
        self.canceled = canceled


"""A step's errors after which the loop backs off and goes back to call 5 (call 6)."""
STEP_RETRIES: Final = 20
"""Such errors in a row before the run gives up; a step reported resets the count."""
CLOSE_BOUND: Final = 5.0
"""Seconds a cancelled run has to close its session (its statement in flight cancelled, and no
other statement sent) before the session is terminated from a connection of its own; also how long
the cancellation then waits for the session's backend to be gone."""
_CANCELLED: Final = "the run was cancelled: its session is closed, and the next run resumes"

_LOCK: Final = "select pg_advisory_xact_lock(hashtext('ripresa.migrate'))"
_STATE: Final = (
    "select exists (select 1 from pg_namespace where nspname in ('ripresa', 'ripresa_v1')) as has_schema,"
    " to_regclass('ripresa.installation') is not null as has_record,"
    " exists (select 1 from pg_proc p join pg_namespace n on n.oid = p.pronamespace"
    "  where n.nspname = 'ripresa_v1' and p.proname = 'protocol_range') as has_protocol"
)
_INSTALLATION: Final = "select protocol from ripresa.installation"
_PARTIAL: Final = (
    "the database holds a partial or damaged Ripresa install ({what}), which migrate() won't build on:"
    " drop the schemas ripresa and ripresa_v1 (with everything in them) to install afresh, or restore"
    " the database from a backup"
)
_BEFORE_E17: Final = (
    "this install predates migrations (E17): run the release's sql/ripresa/970 to 974 on it once, as the"
    " owner, in one transaction (psql -1 -f ...); the next migrate() adopts it"
)


@dataclass(frozen=True)
class MigrationState:
    """A row of ``migrate_load``: a migration of the bundle and what the database has of it
    (``installed``, ``adopted``, ``applied``, ``in progress``, ``replaced`` or ``registered``), or
    one the database has beyond the bundle (``newer``)."""

    version: int
    name: str
    status: str


@dataclass(frozen=True)
class StepRun:
    """A step this run executed (``phase`` ``run`` or ``cleanup``) and the engine's answer to its
    report: ``done``, ``applied`` (its migration's last step), ``again`` (a batch's run changed
    rows: it runs again) or ``undone`` (a cleanup: the statement runs again)."""

    version: int
    step: int
    kind: str
    phase: str
    answer: str


@dataclass(frozen=True)
class PlannedStep:
    """A row of ``migrate_plan()``, a dry run's: a step not done, and what ``migrate_next`` would do
    with it now (``next``: ``run``, ``cleanup`` or ``done``). ``statement`` is its first 200
    characters; ``lock_budget_ms`` is None when its lock lets writes through."""

    version: int
    step: int
    kind: str
    next: str
    locks: str
    lock_budget_ms: int | None
    lock_timeout_ms: int
    statement_timeout_ms: int
    estimate_ms: int | None
    attempts: int
    cleanups: int
    last_error: str | None
    statement: str


@dataclass(frozen=True)
class MigrateResult:
    """What ``migrate()`` did. ``installed``: it installed the engine into a database without one.
    ``migrations``: ``migrate_load``'s rows. ``ran``: the steps it executed, in order.
    ``schema_version``: the highest migration applied (None for a dry run). A dry run has ``plan``
    (``migrate_plan()``'s rows), and ``needs_install`` when the database has no Ripresa yet."""

    installed: bool
    adopted: bool
    migrations: tuple[MigrationState, ...]
    ran: tuple[StepRun, ...]
    schema_version: int | None
    dry_run: bool = False
    plan: tuple[PlannedStep, ...] | None = None
    needs_install: bool = False


def installed(state: Mapping[str, Any], records: Sequence[Mapping[str, Any]] | None) -> bool:
    """True when the engine is installed (its installation record and ``protocol_range()`` are
    there), False when the database has none of it; raises on anything in between."""
    if not state["has_schema"]:
        return False
    if records is None:
        raise RipresaError(_PARTIAL.format(what="no ripresa.installation table"))
    if not records:
        raise RipresaError(_PARTIAL.format(what="no installation record: the install never finished"))
    if not state["has_protocol"]:
        raise RipresaError(_PARTIAL.format(what="no ripresa_v1.protocol_range()"))
    return True


def engine_root() -> Path:
    """The engine's files, ``migrations/bundle.json`` and ``ripresa/*.sql``: the package's own
    ``sql`` directory in a wheel, or the repository's ``sql`` in a source checkout."""
    for parent in Path(__file__).resolve().parents:
        candidate = parent / "sql"
        if (candidate / "migrations" / "bundle.json").is_file() and (candidate / "ripresa").is_dir():
            return candidate
    raise NotInstalled("this package has no engine files (sql/migrations/bundle.json and sql/ripresa)")


def sql_dir(explicit: str | os.PathLike[str] | None = None) -> Path:
    """Where the install files are: the argument, ``RIPRESA_SQL_DIR``, or the package's."""
    if explicit is not None:
        return Path(explicit)
    env = os.environ.get("RIPRESA_SQL_DIR")
    return Path(env) if env else engine_root() / "ripresa"


def bundle_text(explicit: str | os.PathLike[str] | None = None) -> str:
    """The bundle's text, byte for byte: the argument's file, or the package's bundle."""
    path = Path(explicit) if explicit is not None else engine_root() / "migrations" / "bundle.json"
    return path.read_bytes().decode("utf-8")  # not read_text: no newline translation


def engine_files(directory: Path) -> list[tuple[str, str]]:
    files = sorted(p for p in directory.iterdir() if p.suffix == ".sql")
    if not files:
        raise NotInstalled(f"no .sql files in {directory}")
    return [(p.name, p.read_text(encoding="utf-8")) for p in files]


def source_hash(files: list[tuple[str, str]]) -> str:
    """The same digest the e2e harness uses to key its templates."""
    digest = hashlib.sha256()
    for name, text in files:
        digest.update(f"{name}\0{text}\0".encode())
    return digest.hexdigest()[:16]


def check_protocol(row: Mapping[str, Any] | None) -> None:
    if row is None:
        raise ProtocolMismatch("protocol_range() returned nothing")
    values = list(row.values())
    low, high = int(values[0]), int(values[1])
    if not low <= PROTOCOL <= high:
        raise ProtocolMismatch(f"the database speaks protocols {low}..{high}; this SDK speaks {PROTOCOL}")


def in_file(name: str, exc: psycopg.Error) -> BaseException:
    """What an error in one of the engine's files raises: a serialization failure or a deadlock
    unchanged, marked with the file, so the caller runs the whole install again; anything else a
    ``RipresaError`` naming the file, with the SQLSTATE and the primary message only."""
    if transient(exc):
        exc.ripresa_file = name  # type: ignore[attr-defined]  # pyright: ignore[reportAttributeAccessIssue]
        return exc
    return RipresaError(f"sql/ripresa/{name}: {db_message(exc)}")


def migration_failed(exc: psycopg.Error) -> BaseException:
    """A transient error that outlasted the retries: named like any error in a file, if it came
    from one; otherwise unchanged."""
    name = getattr(exc, "ripresa_file", None)
    if not isinstance(name, str):
        return exc
    return RipresaError(f"sql/ripresa/{name}: {db_message(exc)}; retried {TRANSIENT_RETRIES} times")


def install(conn: psycopg.Connection[Any], directory: Path, check: Callable[[], None] = lambda: None) -> bool:
    """The install (core contract, section 1), on the migration's session, in one transaction under
    a transaction-level advisory lock that a concurrent install waits for. True when it installed;
    False when another client installed the engine first. Raises on a partial install. ``check``
    runs before every statement, each file's included: a cancelled run raises there."""
    files = engine_files(directory)
    check()
    with conn.transaction():
        cur = conn.cursor(row_factory=dict_row)
        cur.execute(_LOCK)
        check()
        cur.execute("set local statement_timeout = 0")
        cur.execute(_STATE)
        state = cur.fetchone()
        assert state is not None
        records: list[dict[str, Any]] | None = None
        if state["has_record"]:
            cur.execute(_INSTALLATION)
            records = cur.fetchall()
        if installed(state, records):
            return False
        check()
        cur.execute("select set_config('ripresa.install_source_hash', %s, true)", (source_hash(files),))
        for name, text in files:
            check()
            try:
                cur.execute(text.encode())
            except psycopg.Error as exc:
                raise in_file(name, exc) from None
    log.info("installed the Ripresa engine (%d files)", len(files))
    return True


def _primary(exc: psycopg.Error) -> str:
    try:
        primary = exc.diag.message_primary
    except BaseException:  # noqa: BLE001 - a broken error object still gets a description
        primary = None
    return primary if isinstance(primary, str) and primary else type(exc).__name__


# The engine's refusals of the loop, each with its own fix after the engine's message (core contract,
# "Upgrades and history (E17)"; E17's machinery rounds 6 and 7; Python round 14, Part 2 item 2).
_FIX_OWNED: Final = (
    "give those objects to the owner of Ripresa's schemas (ALTER ... OWNER TO) or drop them, and correct the"
    " migration so that no step gives an object away or creates one as another role; the step isn't recorded"
    " (a tx, batch or check step's work is rolled back with its report), and the next migrate() runs it again"
)
_FIX_MEMBERS: Final = (
    "role memberships, like the cluster's roles, role settings, tablespaces, parameter privileges and databases,"
    " belong to the operator, and a release never changes them: take the GRANT or REVOKE of a role (or the other"
    " cluster-wide change) out of the migration, which reaches roles only through the role map that"
    " configure_grants applies; nothing of the step committed, and the next migrate() runs it again"
)
_FIX_TRACK_COUNTS: Final = (
    "turn track_counts on for the migration's session (it is on by default: look for track_counts = off in"
    " postgresql.conf, ALTER SYSTEM, ALTER DATABASE ... SET and ALTER ROLE ... SET), since the engine checks what"
    " each step's transaction wrote from its counts of rows written; then run migrate() again"
)
_FIX_TRACK_COUNTS_STEP: Final = (
    "take the change of track_counts out of the migration's statement: a step must leave it on, since its report"
    " checks what the step wrote from the transaction's counts of rows written; nothing of the step committed,"
    " and the next migrate() runs it again"
)
_FIX_REINDEX: Final = (
    "a nontx step's REINDEX ... CONCURRENTLY would be recorded as done without running, since the indexes it"
    " rebuilds meet its postcondition already: a bundle rebuilds an index as a new one (CREATE INDEX"
    " CONCURRENTLY, then DROP INDEX CONCURRENTLY of the old one), or keeps the REINDEX as a nontx step's cleanup;"
    " migrate with the bundle this SDK ships, or correct this one: no step ran"
)
_FIX_READ_COMMITTED: Final = (
    "Ripresa's migration loop must run at READ COMMITTED: migrate() opens its session at READ COMMITTED, so a"
    " step changed the session's isolation level (SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL,"
    " or default_transaction_isolation without LOCAL); take that out of the migration, then run migrate() again"
)
# Only a schema-qualified frame is the engine's: every engine function runs with its own
# ``search_path = pg_catalog, pg_temp``, so PostgreSQL names it ``ripresa.migrate_...(`` in the error's
# context, while an application's function on the step's search path (``public.migrate_x()``) shows
# unqualified and gets no engine advice (PY14-S1).
_ENGINE_FUNCTION: Final = re.compile(r"PL/pgSQL function ripresa\.(\w+)\(")


def _engine_call(exc: psycopg.Error) -> str | None:
    """The engine's function an error inside a step came out of, as the error's context names it
    (the outermost schema-qualified ``ripresa.`` frame): ``migrate_begin`` or a report (``migrate_done``,
    ``migrate_cleaned``, ``migrate_started``); None for an error of the step's statement itself,
    an application's own functions included, whatever their names."""
    try:
        context = exc.diag.context
    except BaseException:  # noqa: BLE001 - a broken error object names no function
        return None
    found = _ENGINE_FUNCTION.findall(context) if isinstance(context, str) else []
    return str(found[-1]) if found else None


def _fix(code: str | None, primary: str, call: str | None) -> str | None:
    """What to do about one of the engine's refusals, or None for another error. ``call`` is the
    engine's function that refused: the loop's call outside a step, ``_engine_call`` inside one. Call
    1's 42501 ("only the owner migrates") is ``machinery``'s; no other refusal gets that text."""
    loop_call = call is not None and call.startswith("migrate_")
    if code == "42501" and "belong to another role than their owner" in primary:
        return _FIX_OWNED  # owner_check, at a report: an object another role owns
    if code == "42501" and loop_call and ("role memberships" in primary or "cluster's roles" in primary):
        return _FIX_MEMBERS  # a report: the step wrote pg_auth_members (round 7: any cluster-wide catalog)
    if code == "55000" and loop_call and "track_counts" in primary:
        return _FIX_TRACK_COUNTS_STEP if "turned off in the step" in primary else _FIX_TRACK_COUNTS
    if code == "22023" and "a REINDEX ... CONCURRENTLY rebuilds" in primary:
        return _FIX_REINDEX  # migrate_load: a nontx step's statement (as its cleanup, it's allowed)
    if code == "25000" and loop_call:
        return _FIX_READ_COMMITTED  # E17's round 7: every migrate_* call at REPEATABLE READ or SERIALIZABLE
    return None


def _refused(where: str, exc: psycopg.Error, call: str | None) -> str:
    """``where: SQLSTATE: the engine's message``, then the fix when the error is one of the engine's
    refusals (``_fix``)."""
    primary = _primary(exc)
    fix = _fix(exc.sqlstate, primary, call)
    return f"{where}: {exc.sqlstate}: {primary}" + (f"; {fix}" if fix else "")


def _pause(errors: int) -> float:
    """Call 6's back-off before going back to call 5: 200 ms doubling up to 5 s, jittered between
    half and one and a half times."""
    return min(5.0, 0.2 * 2.0 ** (errors - 1)) * random.uniform(0.5, 1.5)


class _Loop:
    """Calls 2 to 7 on the session that holds the migration lock."""

    def __init__(
        self,
        conn: psycopg.Connection[Any],
        bundle: str,
        *,
        takeover: bool,
        lock_wait: float,
        stop: threading.Event | None = None,
    ) -> None:
        self.conn = conn
        self.bundle = bundle
        self.takeover = takeover
        self.lock_wait = lock_wait
        self.stop = stop  # set when the caller gave up on the run (an async caller cancelled)
        self.timeouts_set = False  # SET for the session by a nontx step or a cleanup, not yet RESET
        self.errors = 0  # STEP_RETRYABLE errors in a row
        self.ran: list[StepRun] = []

    # -- calls outside a step: a failure stops the run, naming the call ------------------------

    def ended(self, exc: psycopg.Error) -> MigrationError:
        return MigrationError(
            f"the migration's session ended ({db_message(exc)}), so nothing more could be reported: the"
            " next run resumes where this one stopped",
            sqlstate=exc.sqlstate,
        )

    def outside(self, call: str, exc: psycopg.Error) -> MigrationError:
        if self.conn.closed or self.conn.broken:
            return self.ended(exc)
        return MigrationError(_refused(call, exc, call), sqlstate=exc.sqlstate, call=call)

    def stopped(self) -> None:
        """Raises once the caller gave up on the run: checked before every statement (``execute``,
        ``rows``), so a cancelled run sends none after it, not even a batch's next run."""
        if self.stop is not None and self.stop.is_set():
            raise MigrationError(_CANCELLED)

    def execute(self, query: Any, params: Sequence[Any] | None = None) -> psycopg.Cursor[Any]:
        self.stopped()
        return self.conn.execute(query, params)

    def sleep(self, seconds: float) -> None:
        if self.stop is not None:
            self.stop.wait(seconds)
            self.stopped()
        else:
            time.sleep(seconds)

    def rows(self, call: str, query: Any, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
        self.stopped()
        try:
            cur = self.conn.cursor(row_factory=dict_row)
            cur.execute(query, params)
            return cur.fetchall() if cur.description is not None else []
        except psycopg.Error as exc:
            raise self.outside(call, exc) from None

    def scalar(self, call: str, query: Any, params: Sequence[Any] = ()) -> Any:
        found = self.rows(call, query, params)
        return next(iter(found[0].values())) if found else None

    # -- call 2 --------------------------------------------------------------------------------

    def lock(self) -> None:
        if self.takeover:
            # SET ROLE can hide our own start. LOCAL lasts just this implicit transaction.
            try:
                self.execute(
                    "set local role none;"
                    " select pg_catalog.set_config('ripresa.migrate_caller_start', backend_start::text, false)"
                    " from pg_catalog.pg_stat_activity where pid = pg_catalog.pg_backend_pid()"
                )
            except psycopg.Error as exc:
                raise self.outside("migrate_lock", exc) from None
        deadline = time.monotonic() + self.lock_wait
        session_timeout = str(self.scalar("statement_timeout", "select current_setting('statement_timeout')"))
        said = ""
        last_advice = ""
        last_pid: int | None = None
        ended: int | None = None
        audited: dict[int, str] = {}  # each holder's takeover answer: when the engine audited it
        again: int | None = None
        first = True
        while True:
            try:
                found = self.bounded(
                    "migrate_lock",
                    "select *, statement_timestamp()::text as asked from ripresa.migrate_lock(%s)",
                    (self.takeover,),
                    deadline,
                    session_timeout,
                    allow_past=first,
                )
            except _DeadlineReached as exc:
                if not exc.canceled and last_advice:
                    raise MigrationLockHeld(
                        f"the migration lock is held: {last_advice}", advice=last_advice, pid=last_pid
                    ) from None
                self.gave_up(session_timeout)
            first = False
            row = found[0]
            status = str(row["status"])
            if status == "takeover":
                # The engine audited the takeover (migrate_takeover) in that call, committed with it,
                # without signalling this holder. Ask again at once to end only a holder so audited
                # (re-review D2b-1). The same answer twice in a row waits 50 ms rather than spin.
                pid = int(row["pid"])
                last_advice = str(row["advice"] or "")
                last_pid = pid
                if pid == again:
                    self.sleep(max(0.0, min(0.05, deadline - time.monotonic())))
                elif pid not in audited:
                    mlog.warning(
                        "taking the migration lock over from session %d: audited (migrate_takeover) before it is ended",
                        pid,
                    )
                audited.setdefault(pid, str(row["asked"]))
                if time.monotonic() >= deadline:
                    raise MigrationLockHeld(f"the migration lock is held: {last_advice}", advice=last_advice, pid=pid)
                again = pid
                continue
            again = None
            if status == "held by your login role":
                pid = int(row["pid"])
                last_advice = str(row["advice"] or "")
                last_pid = pid
                mlog.warning(
                    "ending session %d of this client's login role, which holds the migration lock with its role set"
                    " to the owner",
                    pid,
                )
                if self.end_own_session(pid, audited.get(pid, str(row["asked"])), deadline, session_timeout):
                    ended = pid
                continue
            if status in ("acquired", "taken over"):
                taken = int(row["pid"]) if status == "taken over" else ended
                if taken is not None:
                    mlog.warning("took the migration lock over from session %d", taken)
                return
            if status != "held":
                raise MigrationError(f"migrate_lock: an answer this client doesn't know: {status}", call="migrate_lock")
            advice = str(row["advice"] or "")
            raw_pid = row["pid"]
            last_advice = advice
            last_pid = None if raw_pid is None else int(raw_pid)
            if advice != said:
                said = advice
                mlog.warning("waiting for the migration lock: %s", advice)
            left = deadline - time.monotonic()
            if left <= 0:
                raise MigrationLockHeld(f"the migration lock is held: {advice}", advice=advice, pid=last_pid)
            self.sleep(min(1.0, left))

    def bounded(
        self,
        call: str,
        query: Any,
        params: Sequence[Any],
        deadline: float,
        session_timeout: str,
        *,
        allow_past: bool = False,
    ) -> list[dict[str, Any]]:
        """An acquisition call under the one deadline (STATUS: every acquisition call runs under
        ``statement_timeout`` set to the time left): the time left is set first, as a statement of
        its own, and the session's own value is set back once the call answered, so a takeover that
        ends the holder inside the engine (``migrate_lock`` waits about 1 s for it, then answers
        ``held`` while it is still there, and ``lock`` asks again) can't run past the deadline. A call
        always gets ``_MIN_CALL_MS``, so a try that doesn't wait answers even at the deadline. Canceled by that timeout, the call has reached the deadline: ``_DeadlineReached``."""
        if not allow_past and time.monotonic() >= deadline:
            raise _DeadlineReached(canceled=False)
        left_ms = max(_MIN_CALL_MS, math.ceil((deadline - time.monotonic()) * 1000))
        self.rows("set statement_timeout", sql.SQL("set statement_timeout = {}").format(sql.Literal(left_ms)))
        self.stopped()
        if not allow_past and time.monotonic() >= deadline:
            self.rows(
                "set statement_timeout", sql.SQL("set statement_timeout = {}").format(sql.Literal(session_timeout))
            )
            raise _DeadlineReached(canceled=False)
        try:
            cur = self.conn.cursor(row_factory=dict_row)
            cur.execute(query, params)
            found = cur.fetchall() if cur.description is not None else []
        except psycopg.errors.QueryCanceled as exc:
            self.stopped()  # the caller gave up on the run: that, not the deadline
            if "statement timeout" in (exc.diag.message_primary or ""):
                raise _DeadlineReached from None
            raise self.outside(call, exc) from None
        except psycopg.Error as exc:
            raise self.outside(call, exc) from None
        self.rows("set statement_timeout", sql.SQL("set statement_timeout = {}").format(sql.Literal(session_timeout)))
        return found

    def gave_up(self, session_timeout: str) -> NoReturn:
        """An acquisition call ran to the deadline and was canceled: as when the wait runs out, the run
        stops with 55P03 (``MigrationLockHeld``) naming the session that holds the lock. First what the
        call took is released (``migrate_unlock``: the migration key may be held while the
        maintenance key wasn't got), then the session is closed (decided after the CLI's slice 4
        review)."""
        holder: dict[str, Any] = {}
        try:
            self.rows(
                "set statement_timeout", sql.SQL("set statement_timeout = {}").format(sql.Literal(session_timeout))
            )
            self.scalar("migrate_unlock", "select ripresa.migrate_unlock()")
            found = self.rows("pg_locks", _HOLDER)
            holder = found[0] if found else {}
        finally:
            self.conn.close()
        pid = holder.get("pid")
        who = f"session {pid} of {holder.get('usename')}" if pid is not None else "another session"
        advice = (
            f"{who} holds Ripresa's migration lock: taking it ran to the deadline, the call was canceled, and"
            " what it took was released. Wait for that session to end, or end it, then migrate again"
        )
        raise MigrationLockHeld(
            f"the migration lock is held: {advice}", advice=advice, pid=None if pid is None else int(pid)
        )

    def end_own_session(self, pid: int, before: str, deadline: float, session_timeout: str) -> bool:
        """Ends a session of this client's login role that holds the lock with its role set to the
        owner, as the login role (only a role with its privileges may), while that pid is still a
        session of it; then sets the role back. ``pg_terminate_backend`` gets no timeout, so it
        answers once the signal is sent, and ``pg_stat_activity`` is polled every 50 ms until the
        session is gone: a backend slow to end is given up at the deadline, never up to 5 s past it
        (decided, Python round 12, item 10)."""

        def ask(query: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
            if time.monotonic() >= deadline:
                raise _DeadlineReached
            return self.bounded("takeover", query, params, deadline, session_timeout)

        try:
            # migrate_lock takes 70 then 71. Retry the missing key after the role switch.
            owner = ask(
                "select current_user as role, ripresa.lock_space() as space,"
                " case when ripresa.migration_locks_mine() = 0 then ripresa.migration_lock_key()"
                " else ripresa.maintenance_lock_key() end as key"
            )[0]
            space, key = owner["space"], owner["key"]
            ask("set role none")
            try:
                check = ask(
                    "select pg_try_advisory_lock(%s, %s) as acquired,"
                    " (select backend_start::text from pg_catalog.pg_stat_activity"
                    " where pid = %s and usename = session_user and backend_start < %s::timestamptz) as started",
                    (space, key, pid, before),
                )[0]
                if check["acquired"] or check["started"] is None:
                    return False
                sent = ask(
                    "select pg_terminate_backend(a.pid) from pg_catalog.pg_stat_activity a"
                    " join pg_catalog.pg_locks l on l.pid = a.pid"
                    " where a.pid = %s and a.usename = session_user and a.backend_start = %s::timestamptz"
                    " and l.locktype = 'advisory' and l.granted and l.objsubid = 2"
                    " and l.database = (select oid from pg_catalog.pg_database where datname = current_database())"
                    " and l.classid = %s::oid and l.objid = %s::oid limit 1",
                    (pid, check["started"], space, key),
                )
                if not sent:
                    return False
                while ask("select 1 from pg_stat_activity where pid = %s", (pid,)):
                    self.sleep(max(0.0, min(0.05, deadline - time.monotonic())))
                return True
            finally:
                self.rows("set role", "select set_config('role', %s, false)", (owner["role"],))
        except _DeadlineReached:
            raise MigrationLockHeld(
                f"session {pid}, which holds the migration lock, didn't end before the deadline",
                advice="",
                pid=pid,
            ) from None

    # -- calls 3, 4 and 7, and the dry run -----------------------------------------------------

    def adopt(self) -> bool:
        answer = self.scalar("migrate_adopt", "select ripresa.migrate_adopt(%s::jsonb)", (self.bundle,))
        if answer == "adopted":
            mlog.info("adopted the install as the bundle's base migration")
        return bool(answer == "adopted")

    def load(self) -> tuple[MigrationState, ...]:
        found = self.rows("migrate_load", "select * from ripresa.migrate_load(%s::jsonb)", (self.bundle,))
        states = tuple(MigrationState(int(r["version"]), str(r["name"]), str(r["status"])) for r in found)
        for s in states:
            if s.status in ("replaced", "registered", "in progress", "newer"):
                mlog.info("migration %d (%s): %s", s.version, s.name, s.status)
        return states

    def plan(self) -> tuple[PlannedStep, ...]:
        found = self.rows("migrate_plan", "select * from ripresa.migrate_plan()")
        return tuple(
            PlannedStep(
                version=int(r["version"]),
                step=int(r["step"]),
                kind=str(r["kind"]),
                next=str(r["next"]),
                locks=str(r["locks"]),
                lock_budget_ms=None if r["lock_budget_ms"] is None else int(r["lock_budget_ms"]),
                lock_timeout_ms=int(r["lock_timeout_ms"]),
                statement_timeout_ms=int(r["statement_timeout_ms"]),
                estimate_ms=None if r["estimate_ms"] is None else int(r["estimate_ms"]),
                attempts=int(r["attempts"]),
                cleanups=int(r["cleanups"]),
                last_error=None if r["last_error"] is None else str(r["last_error"]),
                statement=str(r["statement"]),
            )
            for r in found
        )

    def finish(self) -> int:
        version = self.scalar("schema_version", "select ripresa.schema_version()")
        self.scalar("migrate_unlock", "select ripresa.migrate_unlock()")
        return int(version)

    # -- call 5, with call 6 for a step's failure ------------------------------------------------

    def steps(self) -> None:
        while True:
            found = self.rows("migrate_next", "select * from ripresa.migrate_next()")
            if not found:
                return
            r = found[0]
            version, step, kind, phase = int(r["version"]), int(r["step"]), str(r["kind"]), str(r["phase"])
            try:
                self.step(
                    version,
                    step,
                    kind,
                    phase,
                    str(r["statement"]),
                    int(r["lock_timeout_ms"]),
                    int(r["statement_timeout_ms"]),
                )
                continue
            except psycopg.Error as exc:
                failure = exc
            where = f"migration {version} step {step} ({kind}, {phase})"
            self.failed(where, version, step, failure)
            code = failure.sqlstate or ""
            if code in STEP_RETRYABLE:
                self.errors += 1
                if self.errors >= STEP_RETRIES:
                    raise MigrationError(
                        f"{where}: {code}: {_primary(failure)}; gave up after {STEP_RETRIES} such errors in a row",
                        sqlstate=code,
                        version=version,
                        step=step,
                        kind=kind,
                        phase=phase,
                    )
                pause = _pause(self.errors)
                mlog.warning("%s: %s: %s; again in %.1f s", where, code, _primary(failure), pause)
                self.sleep(pause)
                continue
            raise MigrationError(
                _refused(where, failure, _engine_call(failure)),
                sqlstate=code,
                version=version,
                step=step,
                kind=kind,
                phase=phase,
            )

    def reported(self, run: StepRun) -> None:
        if run.answer not in ("done", "applied", "again", "undone"):
            raise MigrationError(
                f"migration {run.version} step {run.step} ({run.kind}, {run.phase}): an answer this client doesn't"
                f" know: {run.answer}", version=run.version, step=run.step, kind=run.kind, phase=run.phase,
            )  # fmt: skip
        self.errors = 0  # every report resets the count, a batch's again included (decided after E17's review)
        self.ran.append(run)
        mlog.info("migration %d step %d (%s, %s): %s", run.version, run.step, run.kind, run.phase, run.answer)

    def step(
        self, version: int, step: int, kind: str, phase: str, statement: str, lock_ms: int, statement_ms: int
    ) -> None:
        """Runs a row of ``migrate_next``; a database error goes to ``failed``, unreported. Each run
        of a batch begins with a statement, which checks the stop first."""
        if phase == "run" and kind in ("tx", "batch", "check"):
            while True:
                answer = self.transactional(version, step, statement, lock_ms, statement_ms)
                self.reported(StepRun(version, step, kind, phase, answer))
                if answer != "again":
                    return
        if phase == "run" and kind == "nontx":
            self.execute("select ripresa.migrate_started(%s, %s)", (version, step))
            report = "select ripresa.migrate_done(%s, %s)"
        elif phase == "cleanup":
            report = "select ripresa.migrate_cleaned(%s, %s)"
        else:
            raise MigrationError(f"migrate_next handed out a step this client doesn't know: {kind}, {phase}")
        self.timeouts_set = True
        self.execute(sql.SQL("set lock_timeout = {}").format(sql.Literal(lock_ms)))
        self.execute(sql.SQL("set statement_timeout = {}").format(sql.Literal(statement_ms)))
        self.execute(statement.encode())  # outside any transaction
        self.reset_timeouts()
        row = self.execute(report, (version, step)).fetchone()
        self.reported(StepRun(version, step, kind, phase, str(row[0] if row else None)))

    def reset_timeouts(self) -> None:
        self.execute("reset lock_timeout")
        self.execute("reset statement_timeout")
        self.timeouts_set = False

    def transactional(self, version: int, step: int, statement: str, lock_ms: int, statement_ms: int) -> str:
        """A tx, batch or check step's run: ``migrate_begin`` first in its transaction, and its report
        in it. A step whose lock blocks writes (``lock_ms`` above 0) sends its statement, its report
        and ``COMMIT`` as one simple query, so it holds the lock across no round trip."""
        self.execute("begin")
        self.execute("select ripresa.migrate_begin(%s, %s)", (version, step))
        self.execute(sql.SQL("set local lock_timeout = {}").format(sql.Literal(lock_ms)))
        self.execute(sql.SQL("set local statement_timeout = {}").format(sql.Literal(statement_ms)))
        cur = self.conn.cursor()
        self.stopped()
        if lock_ms > 0:
            cur.execute(f"{statement}\n;\nselect ripresa.migrate_done({int(version)}, {int(step)});\ncommit".encode())
            results: list[list[tuple[Any, ...]] | None] = []
            while True:
                results.append(cur.fetchall() if cur.description is not None else None)
                if not cur.nextset():
                    break
            done = results[-2] if len(results) >= 2 else None
            return str(done[0][0]) if done else "?"
        cur.execute(statement.encode())
        count = cur.rowcount
        while cur.nextset():  # the row count is the last statement's, from its command tag
            count = cur.rowcount
        row = self.execute("select ripresa.migrate_done(%s, %s, %s)", (version, step, max(count, 0))).fetchone()
        self.execute("commit")
        return str(row[0] if row else None)

    def failed(self, where: str, version: int, step: int, exc: psycopg.Error) -> None:
        """Call 6: ``ROLLBACK`` if a transaction is open, ``RESET`` both timeouts if they were set for
        the session, and the error recorded with ``migrate_failed``; nothing when the session ended
        or the run was cancelled (a cancellation is no step's error: ``execute`` raises first). When
        this cleanup fails, the run stops naming the step's error, the cleanup's added to it."""
        if self.conn.closed or self.conn.broken or exc.sqlstate is None:
            raise self.ended(exc)
        call = "rollback"
        try:
            if self.conn.info.transaction_status != TransactionStatus.IDLE:
                self.execute("rollback")
            call = "reset"
            if self.timeouts_set:
                self.reset_timeouts()
            call = "migrate_failed"
            self.execute(
                "select ripresa.migrate_failed(%s, %s, %s)", (version, step, f"{exc.sqlstate}: {_primary(exc)}")
            ).fetchone()
        except psycopg.Error as cleanup:
            gone = " (the session ended)" if self.conn.closed or self.conn.broken else ""
            fix = _fix(exc.sqlstate, _primary(exc), _engine_call(exc))
            fix = fix or _fix(cleanup.sqlstate, _primary(cleanup), call)  # migrate_failed's own refusal
            raise MigrationError(
                f"{where}: {exc.sqlstate}: {_primary(exc)}; then {call} failed{gone}: {cleanup.sqlstate}:"
                f" {_primary(cleanup)}" + (f"; {fix}" if fix else ""),
                sqlstate=exc.sqlstate, call=call, version=version, step=step,
            ) from None  # fmt: skip


def machinery(conn: psycopg.Connection[Any], check: Callable[[], None] = lambda: None) -> int | None:
    """Call 1: the machinery's version, or None when nothing is installed (``3F000``). ``check`` runs
    before each of its statements."""
    check()
    try:
        row = conn.execute("select ripresa.machinery_version()").fetchone()
    except psycopg.Error as exc:
        if exc.sqlstate == "3F000":
            return None
        if exc.sqlstate == "42883":
            check()
            cur = conn.cursor(row_factory=dict_row)
            state = cur.execute(_STATE).fetchone()
            assert state is not None
            records = cur.execute(_INSTALLATION).fetchall() if state["has_record"] else None
            installed(state, records)  # a partial install says so
            raise MigrationError(_BEFORE_E17, sqlstate="42883", call="machinery_version") from None
        if exc.sqlstate == "42501":
            raise MigrationError(
                "only the owner of Ripresa's schemas migrates: connect as the owner, or as a member of it with"
                f" role=<the owner> (machinery_version: 42501: {_primary(exc)})",
                sqlstate="42501",
                call="machinery_version",
            ) from None
        raise MigrationError(
            f"machinery_version: {exc.sqlstate}: {_primary(exc)}", sqlstate=exc.sqlstate, call="machinery_version"
        ) from None
    return int(row[0]) if row is not None else None


def run(
    conn: psycopg.Connection[Any],
    *,
    bundle: str,
    install_dir: Path | None,
    takeover: bool = False,
    lock_wait: float = LOCK_WAIT,
    role: str | None = None,
    dry_run: bool = False,
    stop: threading.Event | None = None,
) -> MigrateResult:
    """The loop on ``conn``, an autocommit connection of its own, idle, which the caller closes on
    every exit: that ends the session and releases whatever it holds, both advisory keys included.
    ``install_dir`` is where the install files are (None: the package's), read only for a database
    without Ripresa. Once ``stop`` is set (an async caller cancelled), the next statement raises
    instead of starting (``_Loop.stopped``): the setup's, the install's files and every run of a
    batch alike."""
    loop = _Loop(conn, bundle, takeover=takeover, lock_wait=lock_wait, stop=stop)
    loop.execute("set client_connection_check_interval = '1s'")  # a statement whose client is gone ends
    if role is not None:
        try:
            loop.execute("select set_config('role', %s, false)", (role,))
        except psycopg.Error as exc:
            raise MigrationError(
                f"set role: {exc.sqlstate}: {_primary(exc)}", sqlstate=exc.sqlstate, call="set role"
            ) from None
    fresh = False
    if machinery(conn, loop.stopped) is None:
        if dry_run:
            return MigrateResult(False, False, (), (), None, dry_run=True, plan=(), needs_install=True)
        directory = install_dir or sql_dir()
        try:
            fresh = call_sync(lambda: install(conn, directory, loop.stopped))
        except psycopg.Error as exc:
            raise migration_failed(exc) from None
        if machinery(conn, loop.stopped) is None:
            raise MigrationError("machinery_version: the install left no schema ripresa", call="machinery_version")
    loop.lock()
    if dry_run:
        loop.rows("begin", "begin")
        # A dry run's transaction, which the engine audits nothing in (contract, "The loop").
        loop.rows("begin", "select set_config('ripresa.migrate_dry_run', 'on', true)")
        adopted = loop.adopt()
        states = loop.load()
        plan = loop.plan()
        loop.rows("rollback", "rollback")
        loop.scalar("migrate_unlock", "select ripresa.migrate_unlock()")  # a ROLLBACK keeps session locks
        return MigrateResult(fresh, adopted, states, (), None, dry_run=True, plan=plan)
    adopted = loop.adopt()
    states = loop.load()
    loop.steps()
    version = loop.finish()
    loop.stopped()
    check_protocol(conn.cursor(row_factory=dict_row).execute(PROTOCOL_RANGE).fetchone())
    return MigrateResult(fresh, adopted, states, tuple(loop.ran), version)


def check_takeover(*, dry_run: bool, takeover: bool) -> None:
    """A takeover ends a session, which the engine audits; a dry run changes nothing and ends no
    session, so the two together are refused before connecting (re-review D2b-1), as ``lock_wait``
    out of range is."""
    if dry_run and takeover:
        raise ValueProfileError("takeover", "a dry run changes nothing and ends no session: drop takeover or dry_run")


def migrate_dsn(
    dsn: str,
    *,
    install_dir: Path | None = None,
    bundle: str | os.PathLike[str] | None = None,
    takeover: bool = False,
    lock_wait: float = LOCK_WAIT,
    role: str | None = None,
    dry_run: bool = False,
    stop: threading.Event | None = None,
    opened: Callable[[psycopg.Connection[Any]], None] | None = None,
) -> MigrateResult:
    """``migrate()``: the loop on a connection of its own, opened for the run in autocommit and closed
    on every exit (a stop, an error, a deadline, a cancellation, ``KeyboardInterrupt``), which ends the
    session and so releases the migration's advisory keys, however far it got (decided after E17's
    review, S2). ``opened`` hears of the connection, for a caller that may cancel the run: a run
    whose ``stop`` is set before it connects never does, and one set later sends no other statement.
    On an error the connection is closed at once, with no ``ROLLBACK`` first: the session's end
    rolls back whatever it began."""
    lock_wait = check_seconds("lock_wait", lock_wait)  # before any conversion (PY12-S2)
    check_takeover(dry_run=dry_run, takeover=takeover)
    text = bundle_text(bundle)
    kwargs = connect_kwargs(dsn, Limits.for_producer(), "ripresa-migrate")
    if stop is not None and stop.is_set():
        raise MigrationError(_CANCELLED)
    with psycopg.connect(dsn, autocommit=True, prepare_threshold=None, **kwargs) as conn:
        if opened is not None:
            opened(conn)
        try:
            return run(
                conn,
                bundle=text,
                install_dir=install_dir,
                takeover=takeover,
                lock_wait=lock_wait,
                role=role,
                dry_run=dry_run,
                stop=stop,
            )
        except BaseException:
            conn.close()
            raise


async def migrate_dsn_async(dsn: str, **options: Any) -> MigrateResult:
    """``migrate_dsn`` in a thread of the loop's executor. Cancelled, a deadline's cancellation
    included, it stops the run and returns only once nothing of it is left (``_settle``): its thread
    joined, its session closed (or terminated) and the session's backend gone, so no statement and
    no advisory key outlives the cancellation. A cancellation repeated meanwhile skips none of it."""
    stop = threading.Event()
    held: list[tuple[psycopg.Connection[Any], int]] = []

    def opened(conn: psycopg.Connection[Any]) -> None:
        held.append((conn, conn.info.backend_pid))

    if "lock_wait" in options:
        check_seconds("lock_wait", options["lock_wait"])  # refused here, before a thread starts
    check_takeover(dry_run=bool(options.get("dry_run")), takeover=bool(options.get("takeover")))
    call = functools.partial(migrate_dsn, dsn, stop=stop, opened=opened, **options)
    future = asyncio.get_running_loop().run_in_executor(None, call)
    try:
        return await asyncio.shield(future)
    except asyncio.CancelledError:
        stop.set()
        settling = asyncio.ensure_future(_settle(future, held, dsn))
        while not settling.done():
            try:
                await asyncio.shield(settling)
            except asyncio.CancelledError:
                continue  # cancelled again: the cleanup still runs to its end
            except Exception as exc:  # noqa: BLE001 - the caller gets its cancellation; the log says the rest
                mlog.warning("cleaning up after a cancelled migration failed: %s", type(exc).__name__)
        raise


async def _settle(
    future: asyncio.Future[MigrateResult], held: list[tuple[psycopg.Connection[Any], int]], dsn: str
) -> None:
    """After a cancellation: the statement in flight is cancelled, and the run's thread, which sends
    no other statement (``_Loop.stopped``), closes its session. A thread that hasn't within
    ``CLOSE_BOUND`` (its statement still running: a cancel request lost, say) has its session
    terminated from a connection of its own, which ends that statement. Then the thread is joined,
    and the session's backend waited for until it's gone, which releases the advisory keys."""
    for conn, _ in list(held):
        with contextlib.suppress(Exception):
            await asyncio.to_thread(conn.cancel_safe, timeout=CLOSE_BOUND)
    await asyncio.wait({future}, timeout=CLOSE_BOUND)
    if not future.done():
        for _, pid in list(held):
            await _gone(dsn, pid, terminate=True)
    await asyncio.wait({future})
    if not future.cancelled():
        future.exception()  # retrieved: the run's stop, or whatever else it ended with, gives way to the cancellation
    for _, pid in list(held):
        await _gone(dsn, pid, terminate=False)


async def _gone(dsn: str, pid: int, *, terminate: bool) -> None:
    """Waits, on a connection of its own, for at most ``CLOSE_BOUND``, until backend ``pid`` (a
    session of this login) is gone, terminating it first with ``terminate``; logs when it can't."""
    kwargs: dict[str, Any] = {
        **connect_kwargs(dsn, Limits.for_producer(), "ripresa-migrate"),
        "application_name": "ripresa-migrate-cleanup",  # not the session's, whatever the DSN names
    }
    deadline = time.monotonic() + CLOSE_BOUND
    try:
        async with await psycopg.AsyncConnection.connect(dsn, autocommit=True, **kwargs) as conn:
            if terminate:
                mlog.warning(
                    "the cancelled migration's session %d didn't close within %.0f s: terminating it", pid, CLOSE_BOUND
                )
                await conn.execute(
                    "select pg_terminate_backend(pid) from pg_stat_activity where pid = %s and usename = session_user",
                    (pid,),
                )
            while await (await conn.execute("select 1 from pg_stat_activity where pid = %s", (pid,))).fetchone():
                if time.monotonic() >= deadline:
                    mlog.warning("the cancelled migration's session %d is still there after %.0f s", pid, CLOSE_BOUND)
                    return
                await asyncio.sleep(0.05)
    except psycopg.Error as exc:
        mlog.warning("could not make sure the cancelled migration's session %d ended: %s", pid, db_message(exc))
