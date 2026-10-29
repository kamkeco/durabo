"""``migrate()``: install the engine when it's absent, and refuse an incompatible protocol.

Before 0.1 the engine has no upgrades (core contract, section 1): ``migrate`` installs every file
of ``sql/ripresa`` in lexical order, in one transaction, when the database has no Ripresa, and
otherwise only checks that ``protocol_range()`` includes this SDK's protocol. The SQL files are
read from the repository for now (or from ``RIPRESA_SQL_DIR``); packaging them comes later.
"""

from __future__ import annotations

import hashlib
import os
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, Final

import psycopg
from psycopg.rows import dict_row

from ._conn import PROTOCOL, log
from ._dberrors import TRANSIENT_RETRIES, db_message, transient
from ._errors import NotInstalled, ProtocolMismatch, RipresaError
from ._sql import PROTOCOL_RANGE

_LOCK: Final = "select pg_advisory_xact_lock(hashtext('ripresa.migrate'))"
_STATE: Final = (
    "select exists (select 1 from pg_namespace where nspname in ('ripresa', 'ripresa_v1')) as has_schema,"
    " to_regclass('ripresa.installation') is not null as has_record,"
    " exists (select 1 from pg_proc p join pg_namespace n on n.oid = p.pronamespace"
    "  where n.nspname = 'ripresa_v1' and p.proname = 'protocol_range') as has_protocol"
)
_INSTALLATION: Final = "select protocol from ripresa.installation"
_HAS_INSTALLATION_ROW: Final = "select count(*) as n from ripresa.installation"
_PARTIAL: Final = (
    "the database holds a partial or damaged Ripresa install ({what}), which migrate() won't build on:"
    " drop the schemas ripresa and ripresa_v1 (with everything in them) to install afresh, or restore"
    " the database from a backup"
)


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


_RECORD: Final = (
    "insert into ripresa.installation (protocol, source_hash, installed_at) values (%s, %s, statement_timestamp())"
)


def sql_dir(explicit: str | os.PathLike[str] | None = None) -> Path:
    """Where the engine's SQL files are: the argument, ``RIPRESA_SQL_DIR``, or the repository."""
    if explicit is not None:
        return Path(explicit)
    env = os.environ.get("RIPRESA_SQL_DIR")
    if env:
        return Path(env)
    for parent in Path(__file__).resolve().parents:
        candidate = parent / "sql" / "ripresa"
        if candidate.is_dir():
            return candidate
    raise NotInstalled("can't find the engine's SQL files (sql/ripresa); set RIPRESA_SQL_DIR")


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
    unchanged, marked with the file, so the caller runs the whole migration again; anything else
    a ``RipresaError`` naming the file, with the SQLSTATE and the primary message only."""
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


async def migrate_async(conn: psycopg.AsyncConnection[Any], directory: Path | None = None) -> bool:
    """Installs the engine if absent; returns True when it installed. ``conn`` must be idle."""
    async with conn.transaction():
        cur = conn.cursor(row_factory=dict_row)
        await cur.execute(_LOCK)
        await cur.execute(_STATE)
        state = await cur.fetchone()
        assert state is not None
        records: list[dict[str, Any]] | None = None
        if state["has_record"]:
            await cur.execute(_INSTALLATION)
            records = await cur.fetchall()
        if installed(state, records):
            await cur.execute(PROTOCOL_RANGE)
            check_protocol(await cur.fetchone())
            return False
        files = engine_files(directory or sql_dir())
        for name, text in files:
            try:
                await cur.execute(text.encode())
            except psycopg.Error as exc:
                raise in_file(name, exc) from None
        await cur.execute(PROTOCOL_RANGE)
        check_protocol(await cur.fetchone())
        await _record(cur, files)
    log.info("installed the Ripresa engine (%d files)", len(files))
    return True


async def _record(cur: psycopg.AsyncCursor[dict[str, Any]], files: list[tuple[str, str]]) -> None:
    await cur.execute(_HAS_INSTALLATION_ROW)
    row = await cur.fetchone()
    if row is not None and row["n"] == 0:
        await cur.execute(_RECORD, (PROTOCOL, source_hash(files)))


def migrate_sync(conn: psycopg.Connection[Any], directory: Path | None = None) -> bool:
    """The synchronous twin of ``migrate_async``."""
    with conn.transaction():
        cur = conn.cursor(row_factory=dict_row)
        cur.execute(_LOCK)
        cur.execute(_STATE)
        state = cur.fetchone()
        assert state is not None
        records: list[dict[str, Any]] | None = None
        if state["has_record"]:
            cur.execute(_INSTALLATION)
            records = cur.fetchall()
        if installed(state, records):
            cur.execute(PROTOCOL_RANGE)
            check_protocol(cur.fetchone())
            return False
        files = engine_files(directory or sql_dir())
        for name, text in files:
            try:
                cur.execute(text.encode())
            except psycopg.Error as exc:
                raise in_file(name, exc) from None
        cur.execute(PROTOCOL_RANGE)
        check_protocol(cur.fetchone())
        cur.execute(_HAS_INSTALLATION_ROW)
        row = cur.fetchone()
        if row is not None and row["n"] == 0:
            cur.execute(_RECORD, (PROTOCOL, source_hash(files)))
    log.info("installed the Ripresa engine (%d files)", len(files))
    return True
