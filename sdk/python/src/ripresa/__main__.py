"""``python -m ripresa migrate [DSN]``: install the engine when absent, until the CLI (E19) exists."""

from __future__ import annotations

import argparse
import sys

from ._app import App
from ._conn import enable_logging
from ._errors import RipresaError


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m ripresa")
    commands = parser.add_subparsers(dest="command", required=True)
    migrate = commands.add_parser("migrate", help="install the engine when the database has none")
    migrate.add_argument("dsn", nargs="?", help="connection string (default: RIPRESA_DSN)")
    migrate.add_argument("--sql-dir", help="the engine's SQL files (default: RIPRESA_SQL_DIR or the repository)")
    args = parser.parse_args(argv)
    enable_logging()
    try:
        installed = App(args.dsn, sql_dir=args.sql_dir).sync.migrate()
    except RipresaError as exc:
        print(f"ripresa: {exc}", file=sys.stderr)
        return 1
    print("installed" if installed else "already installed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
