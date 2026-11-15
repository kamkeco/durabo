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

The SDK's connections decode JSON exactly or not at all (``EXACT_JSON``; section 6, item 14): a
number the profile refuses is never rounded into its range on the way in, so the checks that hold
payloads, checkpoints, E06 outcomes and children's rows to the profile see it as it is stored.
"""

from __future__ import annotations

import json
import logging
import math
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

import psycopg
from psycopg.adapt import AdaptersMap
from psycopg.conninfo import conninfo_to_dict
from psycopg.types.json import set_json_loads

from ._profile import MAX_SAFE_INT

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

_BOUND = float(MAX_SAFE_INT)  # 2^53 - 1, a double exactly
_EXACT_BOUND = Decimal(MAX_SAFE_INT)


def _exact_float(text: str) -> float:
    """A JSON fraction (or exponent) as a double, never rounded into the profile's range: one written
    beyond ±(2^53 - 1) whose nearest double is the bound itself (``9007199254740991.4``) decodes to
    the first double beyond it, which the profile's checks refuse, as they refuse every number beyond
    the bound (PY-1). Within the bound a fraction is the nearest double, as JSON parsers make it:
    the contract lets a round trip change its digits (section 4).

    The test is exact whatever the application's decimal context (PY12-B2; STATUS, numbers never
    depend on it): a ``Decimal`` made from a string keeps every digit, ``copy_abs`` is exact, and so
    is comparing two decimals. ``abs()`` isn't: it rounds to the context's precision, so at the
    default 28 digits ``9007199254740991.0000000000001`` came back as the bound itself."""
    value = float(text)
    if abs(value) == _BOUND and Decimal(text).copy_abs() > _EXACT_BOUND:
        return math.copysign(_BOUND + 1, value)
    return value


_DECODER = json.JSONDecoder(parse_float=_exact_float)


def exact_loads(data: bytes | bytearray | memoryview | str) -> Any:
    """``json.loads`` with ``_exact_float``: integers decode exactly anyway (Python's ``int``)."""
    if isinstance(data, str):
        return _DECODER.decode(data)
    raw = bytes(data)
    return _DECODER.decode(raw.decode(json.detect_encoding(raw), "surrogatepass"))


EXACT_JSON = AdaptersMap(psycopg.adapters)
"""The adapters every connection of the SDK's own starts from (``connect_kwargs``): psycopg's, with
``json`` and ``jsonb`` decoded by ``exact_loads``. Connections an application lends keep theirs."""
set_json_loads(exact_loads, EXACT_JSON)


def connect_kwargs(dsn: str, limits: Limits, application_name: str) -> dict[str, Any]:
    """Keyword arguments for psycopg's connect, merged over what ``dsn`` already says. The startup
    options come after the DSN's own, so they win over those, and over a role's or a database's
    defaults: READ COMMITTED (engine calls are single-statement transactions, designed for it; a
    stronger level only adds 40001 retries, and share locks with their MultiXacts in flow control),
    the statement timeout and the idle-in-transaction timeout. JSON decodes exactly (``EXACT_JSON``)."""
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
        "context": EXACT_JSON,
    }
    if not given.get("application_name"):
        kwargs["application_name"] = application_name
    return kwargs


SESSION_SETTINGS = (
    "select current_setting('default_transaction_isolation') as isolation,"
    " (select setting::bigint from pg_settings where name = 'statement_timeout') as statement_timeout_ms,"
    " (select setting::bigint from pg_settings where name = 'idle_in_transaction_session_timeout')"
    " as idle_in_transaction_ms, session_user::text as role"
)
"""What a session actually runs with (core contract, section 6, item 2): ``check_session``'s input."""


def idle_bound_ms(statement_bound_ms: int) -> int:
    """The longest idle-in-transaction timeout the SDK accepts: what it sets itself, at most."""
    return max(statement_bound_ms * 4, 10_000)


def check_session(row: dict[str, Any] | None, limits: Limits, statement_bound_ms: int, who: str) -> None:
    """Refuses to go on unless the session runs at READ COMMITTED with a statement timeout above 0
    and at most ``statement_bound_ms`` (a worker's: a third of its lease) and an idle-in-transaction
    timeout above 0 and at most ``idle_bound_ms`` (core contract, section 6, items 2 and 21).

    The SDK asks for all three in its startup options, but a transaction pooler drops those
    (PgBouncer refuses them unless it ignores ``options``, and can't pass these on), and then the
    role or the database has to carry them. Whatever the route, this checks what is in effect, once
    per pool: role and database settings apply to every server connection a pooler opens for that
    role, so one session shows what all of them run with. ``who`` names the pool in the message."""
    from ._errors import SessionSettingsError

    found = dict(row or {})
    isolation = str(found.get("isolation") or "")
    statement = int(found.get("statement_timeout_ms") or 0)
    idle = int(found.get("idle_in_transaction_ms") or 0)
    idle_bound = idle_bound_ms(statement_bound_ms)
    wrong: list[str] = []
    if isolation != "read committed":
        wrong.append(f"default_transaction_isolation is {isolation!r}, not 'read committed'")
    if not 0 < statement <= statement_bound_ms:
        wrong.append(f"statement_timeout is {statement} ms, not 1 to {statement_bound_ms} ms")
    if not 0 < idle <= idle_bound:
        wrong.append(f"idle_in_transaction_session_timeout is {idle} ms, not 1 to {idle_bound} ms")
    if not wrong:
        return
    role = str(found.get("role") or "<role>")
    ident = '"' + role.replace('"', '""') + '"'
    want_idle = max(limits.statement_ms * 4, 10_000)
    raise SessionSettingsError(
        f"the {who}'s sessions don't run with the settings Ripresa needs: {'; '.join(wrong)}. The SDK sends"
        " them as startup options, so something dropped them on the way (a transaction pooler such as"
        " PgBouncer with ignore_startup_parameters = options), and the role or the database doesn't set"
        f" them instead. Fix it with: ALTER ROLE {ident} SET default_transaction_isolation = 'read committed';"
        f" ALTER ROLE {ident} SET statement_timeout = '{limits.statement_ms}ms';"
        f" ALTER ROLE {ident} SET idle_in_transaction_session_timeout = '{want_idle}ms'"
        " (for the shortest lease of the workers on this role; new sessions pick them up)",
        found,
    )


_handler: logging.Handler | None = None


RECORD_FIELDS = (
    "ripresa_task_id", "ripresa_epoch", "ripresa_queue", "ripresa_task", "ripresa_version", "ripresa_worker_id",
    "otelTraceID", "otelSpanID", "otelTraceSampled",
)  # fmt: skip
"""The attributes Ripresa's records carry (docs/design/observability.md, 2.7), when they have them."""


class JsonLines(logging.Formatter):
    """One JSON object a line: time, level, logger, message, Ripresa's attributes (``RECORD_FIELDS``)
    and the exception's text when the record has one."""

    def format(self, record: logging.LogRecord) -> str:
        out: dict[str, object] = {
            "time": self.formatTime(record),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        for key in RECORD_FIELDS:
            if hasattr(record, key):
                out[key] = getattr(record, key)
        if record.exc_info:
            out["exception"] = self.formatException(record.exc_info)
        return json.dumps(out, default=str)


def enable_logging(level: int | str = logging.INFO, *, json: bool = False) -> None:
    """Sends Ripresa's log records to stderr at ``level``, with timestamps; with ``json``, one JSON
    object a line, with the task's and the worker's ids and the trace's (``JsonLines``), for a
    deployment without a log library.

    Without it, warnings and errors (lost leases, retries, quarantines, reconnections) still reach
    stderr through Python's last-resort handler unless the application configures logging.
    """
    global _handler
    if _handler is None:
        _handler = logging.StreamHandler()
        log.addHandler(_handler)
    _handler.setFormatter(JsonLines() if json else logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
    log.setLevel(level)
