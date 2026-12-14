"""A minimal exporter for the replay's tests: ``export_histories.py OUT FILTER``, the engine's
``ripresa_v1.export_page`` paged in one REPEATABLE READ READ ONLY transaction (``--snapshot whole``'s
protocol, .ael/versioning.k, interface.history_export), written as export format 1: the header line, then
the pages' lines without their ``page`` lines. ``ripresa export`` (the CLI) is the real one. Prints
{"lines", "pages"}.
"""

from __future__ import annotations

import json
import os
import sys
from datetime import UTC, datetime

import psycopg
from psycopg.types.json import Jsonb


def main() -> None:
    out, given = sys.argv[1], json.loads(sys.argv[2])
    header = {
        "type": "export", "format": 1, "protocol": 1,
        "exported_at": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ"), "source_hash": None,
        "snapshot": "whole", "filter": given,
    }  # fmt: skip
    lines, pages = [header], 0
    with psycopg.connect(os.environ["RIPRESA_DSN"], autocommit=True) as conn, conn.transaction():
        conn.execute("set transaction isolation level repeatable read read only")
        after = None
        while True:
            rows = conn.execute(
                "select line from ripresa_v1.export_page(%s, %s, 100) as line",
                (Jsonb(given), None if after is None else Jsonb(after)),
            ).fetchall()
            pages += 1
            after = None
            for (line,) in rows:
                if line.get("type") == "page":
                    after = line.get("next")
                else:
                    lines.append(line)
            if after is None:
                break
    with open(out, "w", encoding="utf-8") as handle:
        for line in lines:
            handle.write(json.dumps(line) + "\n")
    print(json.dumps({"lines": len(lines), "pages": pages}), flush=True)


if __name__ == "__main__":
    main()
