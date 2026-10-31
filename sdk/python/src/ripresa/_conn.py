"""Connection settings, connection helpers and logging.

Every connection Ripresa opens carries a connect timeout, TCP keepalives, a TCP user timeout and a
statement timeout, so a partitioned process notices quickly instead of waiting for the kernel's
TCP retransmission timeout (15 minutes on Linux). For workers they derive from the lease: all of
them are shorter than ``lease / 3``, where libpq allows it (its connect timeout can't go below 2 s
and keepalive settings are whole seconds; the renewal connection is also bounded client-side).

Every connection the SDK opens for its own engine calls also runs at READ COMMITTED, whatever the
role's, the database's or the DSN's own default (core contract, section 6, item 21): the producers'
pools, the worker's pool, the transaction pools (whose steps state their own level in ``BEGIN``),
the renewal connection and the migration client's session here, the listener in ``_listener``. A
connection the application lends (``conn=``, a transactional step's ``connection``) keeps its own.
"""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass
from typing import Any

from psycopg.conninfo import conninfo_to_dict

log = logging.getLogger("ripresa")

SDK_NAME = "ripresa-python"
SDK_VERSION = "0.0.1"
PROTOCOL = 1


@dataclass(frozen=True)
class Limits:
    """Timeouts for one class of connections, in seconds unless the name says otherwise."""

    connect: float
    statement_ms: int
    keepalive_idle: int
    keepalive_interval: int
    keepalive_count: int
    tcp_user_timeout_ms: int

    @classmethod
    def for_lease(cls, lease_ms: int) -> Limits:
        """Worker limits: everything below lease/3, the renewal period."""
        third_ms = lease_ms / 3
        return cls(
            connect=max(0.5, third_ms * 0.8 / 1000),
            statement_ms=max(200, int(third_ms * 0.8)),
            keepalive_idle=max(1, int(third_ms / 2000)),
            keepalive_interval=max(1, int(third_ms / 4000)),
            keepalive_count=2,
            tcp_user_timeout_ms=max(500, int(third_ms * 0.8)),
        )

    @classmethod
    def for_producer(cls) -> Limits:
        return cls(
            connect=10.0,
            statement_ms=30_000,
            keepalive_idle=10,
            keepalive_interval=5,
            keepalive_count=3,
            tcp_user_timeout_ms=30_000,
        )


READ_COMMITTED = "-c default_transaction_isolation=read\\ committed"
"""The startup option that makes a session's transactions READ COMMITTED (section 6, item 21)."""


def connect_kwargs(dsn: str, limits: Limits, application_name: str) -> dict[str, Any]:
    """Keyword arguments for psycopg's connect, merged over what ``dsn`` already says. The startup
    options come after the DSN's own, so they win over those, and over a role's or a database's
    defaults: READ COMMITTED (engine calls are single-statement transactions, designed for it; a
    stronger level only adds 40001 retries, and share locks with their MultiXacts in flow control),
    the statement timeout and the idle-in-transaction timeout."""
    given = conninfo_to_dict(dsn)
    idle_ms = max(limits.statement_ms * 4, 10_000)
    settings = (
        f"{READ_COMMITTED} -c statement_timeout={limits.statement_ms} -c idle_in_transaction_session_timeout={idle_ms}"
    )
    options = f"{given['options']} {settings}" if given.get("options") else settings
    kwargs: dict[str, Any] = {
        "connect_timeout": max(2, math.ceil(limits.connect)),
        "keepalives": 1,
        "keepalives_idle": limits.keepalive_idle,
        "keepalives_interval": limits.keepalive_interval,
        "keepalives_count": limits.keepalive_count,
        "tcp_user_timeout": limits.tcp_user_timeout_ms,
        "options": options,
    }
    if not given.get("application_name"):
        kwargs["application_name"] = application_name
    return kwargs


_handler: logging.Handler | None = None


def enable_logging(level: int | str = logging.INFO) -> None:
    """Sends Ripresa's log records to stderr at ``level``, with timestamps.

    Without it, warnings and errors (lost leases, retries, quarantines, reconnections) still reach
    stderr through Python's last-resort handler unless the application configures logging.
    """
    global _handler
    if _handler is None:
        _handler = logging.StreamHandler()
        _handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
        log.addHandler(_handler)
    log.setLevel(level)
