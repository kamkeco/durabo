"""``migrate()``: install the engine when it's absent, and refuse an incompatible protocol.

Before 0.1 the engine has no upgrades (core contract, section 1): ``migrate`` installs every file
of ``sql/ripresa`` in lexical order, in one transaction, when the database has no Ripresa, and
otherwise only checks that ``protocol_range()`` includes this SDK's protocol. The SQL files are
read from the repository for now (or from ``RIPRESA_SQL_DIR``); packaging them comes later.
"""

from __future__ import annotations

import hashlib
import os
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Final

import psycopg
from psycopg.rows import dict_row

from ._conn import PROTOCOL, log
from ._errors import NotInstalled, ProtocolMismatch, RipresaError
from ._sql import PROTOCOL_RANGE

_LOCK: Final = "select pg_advisory_xact_lock(hashtext('ripresa.migrate'))"
_STATE: Final = (
    "select exists (select 1 from pg_proc p join pg_namespace n on n.oid = p.pronamespace"
    "  where n.nspname = 'ripresa_v1' and p.proname = 'protocol_range') as installed,"
    " exists (select 1 from pg_namespace where nspname in ('ripresa', 'ripresa_v1')) as has_schema"
)
_HAS_INSTALLATION_ROW: Final = "select count(*) as n from ripresa.installation"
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


async def migrate_async(conn: psycopg.AsyncConnection[Any], directory: Path | None = None) -> bool:
    """Installs the engine if absent; returns True when it installed. ``conn`` must be idle."""
    async with conn.transaction():
        cur = conn.cursor(row_factory=dict_row)
        await cur.execute(_LOCK)
        await cur.execute(_STATE)
        state = await cur.fetchone()
        assert state is not None
        if state["installed"]:
            await cur.execute(PROTOCOL_RANGE)
            check_protocol(await cur.fetchone())
            return False
        if state["has_schema"]:
            raise RipresaError("the database has a ripresa schema without protocol_range(): a broken install")
        files = engine_files(directory or sql_dir())
        for name, text in files:
            try:
                await cur.execute(text.encode())
            except psycopg.Error as exc:
                raise RipresaError(f"sql/ripresa/{name}: {exc}") from exc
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
        if state["installed"]:
            cur.execute(PROTOCOL_RANGE)
            check_protocol(cur.fetchone())
            return False
        if state["has_schema"]:
            raise RipresaError("the database has a ripresa schema without protocol_range(): a broken install")
        files = engine_files(directory or sql_dir())
        for name, text in files:
            try:
                cur.execute(text.encode())
            except psycopg.Error as exc:
                raise RipresaError(f"sql/ripresa/{name}: {exc}") from exc
        cur.execute(PROTOCOL_RANGE)
        check_protocol(cur.fetchone())
        cur.execute(_HAS_INSTALLATION_ROW)
        row = cur.fetchone()
        if row is not None and row["n"] == 0:
            cur.execute(_RECORD, (PROTOCOL, source_hash(files)))
    log.info("installed the Ripresa engine (%d files)", len(files))
    return True
