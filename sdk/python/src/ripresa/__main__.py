"""``python -m ripresa migrate [DSN]``: the migration loop (core contract, "Upgrades and history
(E17)") from the command line, as ``App.migrate`` runs it: installs the engine into a database
without it, then runs the bundle's migrations the database hasn't. ``--dry-run`` says what a run
would do and writes nothing. ``--json`` prints the result, or the error, as one JSON object.

``python -m ripresa replay --app module:app --histories FILE``: the application's handlers against
histories ``ripresa export`` wrote, with no database (``ripresa._replay``)."""

from __future__ import annotations

import argparse
import dataclasses
import json
import sys

from ._app import App
from ._conn import enable_logging
from ._errors import MigrationError, MigrationLockHeld, RipresaError
from ._migrate import LOCK_WAIT, MigrateResult


def describe(result: MigrateResult) -> list[str]:
    """The result in lines a person reads."""
    lines: list[str] = []
    if result.needs_install:
        return ["the database has no Ripresa: a run would install the engine, then migrate it"]
    if result.installed:
        lines.append("installed the engine")
    if result.adopted:
        lines.append("adopted the install as the bundle's base migration")
    lines += [f"migration {m.version} ({m.name}): {m.status}" for m in result.migrations]
    lines += [f"migration {r.version} step {r.step} ({r.kind}, {r.phase}): {r.answer}" for r in result.ran]
    for p in result.plan or ():
        budget = "" if p.lock_budget_ms is None else f", lock budget {p.lock_budget_ms} ms"
        estimate = "" if p.estimate_ms is None else f", about {p.estimate_ms} ms"
        lines.append(
            f"would {p.next}: migration {p.version} step {p.step} ({p.kind}, {p.locks}{budget}{estimate}): {p.statement}"
        )
    if result.dry_run and not result.plan:
        lines.append("nothing to do")
    if result.schema_version is not None:
        lines.append(f"schema version {result.schema_version}")
    return lines


def main(argv: list[str] | None = None) -> int:
    given = sys.argv[1:] if argv is None else argv
    if given[:1] == ["replay"]:
        from ._replay import main as replay

        return replay(given[1:])
    parser = argparse.ArgumentParser(prog="python -m ripresa")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("replay", help="replay exported histories against the application's handlers", add_help=False)
    migrate = commands.add_parser("migrate", help="install the engine if absent, and run the bundle's migrations")
    migrate.add_argument("dsn", nargs="?", help="as the owner of Ripresa's schemas (default: RIPRESA_DSN)")
    migrate.add_argument("--role", help="SET ROLE to this role, the owner, after connecting as a member of it")
    migrate.add_argument("--dry-run", action="store_true", help="say what a run would do; write nothing")
    migrate.add_argument(
        "--takeover", action="store_true", help="end a stuck session of the owner, or of this login, holding the lock"
    )
    migrate.add_argument(
        "--wait", type=float, default=LOCK_WAIT, help=f"seconds to wait for the lock (default {LOCK_WAIT:g})"
    )
    migrate.add_argument("--bundle", help="the bundle file (default: the package's)")
    migrate.add_argument("--sql-dir", help="the install files (default: RIPRESA_SQL_DIR or the package's)")
    migrate.add_argument("--json", action="store_true", help="print the result or the error as one JSON object")
    args = parser.parse_args(given)
    if args.command == "migrate" and args.dry_run and args.takeover:
        parser.error("--dry-run with --takeover: a dry run changes nothing and ends no session")
    enable_logging()
    try:
        result = App(args.dsn, sql_dir=args.sql_dir).sync.migrate(
            dry_run=args.dry_run, takeover=args.takeover, role=args.role, lock_wait=args.wait, bundle=args.bundle
        )
    except RipresaError as exc:
        if args.json:
            error: dict[str, object] = {"error": type(exc).__name__, "message": str(exc)}
            if isinstance(exc, MigrationError):
                error.update(sqlstate=exc.sqlstate, call=exc.call, version=exc.version, step=exc.step)
            if isinstance(exc, MigrationLockHeld):
                error.update(advice=exc.advice, pid=exc.pid)
            print(json.dumps(error))
        print(f"ripresa: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(dataclasses.asdict(result)) if args.json else "\n".join(describe(result)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
