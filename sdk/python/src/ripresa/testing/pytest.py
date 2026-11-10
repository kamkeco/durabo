"""``ripresa.testing.pytest``: the opt-in pytest plugin (``pytest_plugins = ["ripresa.testing.pytest"]``
in a conftest, or ``pytest -p ripresa.testing.pytest``). It is never a ``pytest11`` entry point, so
installing ripresa changes no project's pytest run; it needs ``ripresa[testing]`` (pytest and
pytest-asyncio).

Settings (ini, or the environment):

- ``ripresa_app``: ``package.module:attribute`` of the ``App`` under test.
- ``ripresa_dsn`` (or ``RIPRESA_TEST_DSN``, then ``RIPRESA_DSN``): a server, and a login that may
  create databases. The plugin creates no role.

Fixtures, each per test unless said otherwise:

- ``ripresa_template`` (session): a template database installed by this SDK's own ``migrate()`` as a
  test install, so ``ripresa.fake_now`` moves the engine's clock; named by a hash of the engine this
  SDK ships, made once and kept for later sessions.
- ``ripresa_db``: a database copied from it, dropped at teardown; its DSN.
- ``ripresa_app``: the app under test on ``ripresa_db``; its pools closed at teardown.
- ``ripresa_clock``: a ``VirtualClock`` installed on ``ripresa_app``.
- ``ripresa_worker``: ``testing.worker(ripresa_app, clock=ripresa_clock)``, in the test's loop.
- ``ripresa_faults``: ``ripresa.testing`` itself, every fault disarmed at teardown.
"""

from __future__ import annotations

import hashlib
import importlib
import os
import uuid
from collections.abc import AsyncIterator, Iterator
from types import ModuleType
from typing import TYPE_CHECKING, Any

import psycopg
import pytest
import pytest_asyncio
from psycopg import sql
from psycopg.conninfo import make_conninfo

from .. import testing
from .._clock import REAL, VirtualClock
from .._migrate import bundle_text, engine_root, migrate_dsn
from .._testing_worker import InProcessWorker

if TYPE_CHECKING:
    from .._app import App

_TEMPLATE_LOCK = 2026_1107_15


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addini("ripresa_app", "package.module:attribute of the ripresa App under test")
    parser.addini("ripresa_dsn", "a server and a login that may create databases (or RIPRESA_TEST_DSN)")


def _setting(config: pytest.Config, name: str, *env: str) -> str | None:
    value = str(config.getini(name) or "")
    for variable in env:
        value = value or os.environ.get(variable, "")
    return value or None


def _on(dsn: str, dbname: str, **extra: Any) -> str:
    return make_conninfo(dsn, dbname=dbname, **extra)


def _engine_hash() -> str:
    digest = hashlib.sha256(bundle_text().encode())
    for path in sorted(engine_root().rglob("*.sql")):
        digest.update(path.name.encode())
        digest.update(path.read_bytes())
    return digest.hexdigest()[:16]


@pytest.fixture(scope="session")
def ripresa_server(pytestconfig: pytest.Config) -> str:
    dsn = _setting(pytestconfig, "ripresa_dsn", "RIPRESA_TEST_DSN", "RIPRESA_DSN")
    if dsn is None:
        pytest.fail(
            "ripresa.testing.pytest: set ripresa_dsn (ini) or RIPRESA_TEST_DSN to a server where it may create databases"
        )
    return dsn


@pytest.fixture(scope="session")
def ripresa_template(ripresa_server: str) -> str:
    name = f"ripresa_pytest_tpl_{_engine_hash()}"
    admin = _on(ripresa_server, "postgres")
    with psycopg.connect(admin, autocommit=True) as conn:
        conn.execute("select pg_advisory_lock(%s)", (_TEMPLATE_LOCK,))  # one session makes it
        try:
            if conn.execute("select 1 from pg_database where datname = %s", (name,)).fetchone() is None:
                building = f"{name}_building"
                conn.execute(sql.SQL("drop database if exists {} with (force)").format(sql.Identifier(building)))
                conn.execute(sql.SQL("create database {}").format(sql.Identifier(building)))
                migrate_dsn(_on(ripresa_server, building, options="-c ripresa.install_test=on"))
                conn.execute(
                    sql.SQL("alter database {} rename to {}").format(sql.Identifier(building), sql.Identifier(name))
                )
        finally:
            conn.execute("select pg_advisory_unlock(%s)", (_TEMPLATE_LOCK,))
    return name


@pytest.fixture
def ripresa_db(ripresa_server: str, ripresa_template: str) -> Iterator[str]:
    name = f"ripresa_pytest_{uuid.uuid4().hex[:12]}"
    admin = _on(ripresa_server, "postgres")
    with psycopg.connect(admin, autocommit=True) as conn:
        conn.execute(
            sql.SQL("create database {} template {}").format(sql.Identifier(name), sql.Identifier(ripresa_template))
        )
    try:
        yield _on(ripresa_server, name)
    finally:
        with psycopg.connect(admin, autocommit=True) as conn:
            conn.execute(sql.SQL("drop database if exists {} with (force)").format(sql.Identifier(name)))


def _load_app(spec: str) -> App:
    module_name, _, attribute = spec.partition(":")
    module: ModuleType = importlib.import_module(module_name)
    app: App = getattr(module, attribute or "app")
    return app


@pytest_asyncio.fixture
async def ripresa_app(pytestconfig: pytest.Config, ripresa_db: str) -> AsyncIterator[App]:
    spec = _setting(pytestconfig, "ripresa_app", "RIPRESA_APP")
    if spec is None:
        pytest.fail(
            "ripresa.testing.pytest: set ripresa_app = 'package.module:app' (ini), or override the ripresa_app fixture"
        )
    app = _load_app(spec)
    await app.close()
    app.sync.close()
    app.clock = REAL
    app.dsn = ripresa_db
    try:
        yield app
    finally:
        await app.close()
        app.sync.close()
        app.clock = REAL


@pytest.fixture
def ripresa_clock(ripresa_app: App) -> VirtualClock:
    return testing.install_clock(ripresa_app, VirtualClock())


@pytest_asyncio.fixture
async def ripresa_worker(ripresa_app: App, ripresa_clock: VirtualClock) -> AsyncIterator[InProcessWorker]:
    async with testing.worker(ripresa_app, clock=ripresa_clock) as w:
        yield w


@pytest.fixture
def ripresa_faults() -> Iterator[ModuleType]:
    testing.disarm()
    try:
        yield testing
    finally:
        testing.disarm()
