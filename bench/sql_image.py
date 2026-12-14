"""The engine identity shared by benchmarks, e2e/fixtures/db.ts and offline release checks."""

import hashlib
from pathlib import Path


def sql_hash(directory: Path) -> str:
    files = sorted(directory.glob("*.sql"))
    if not files:
        raise ValueError(f"no engine SQL in {directory}")
    digest = hashlib.sha256()
    for path in files:
        digest.update(path.name.encode() + b"\0" + path.read_bytes() + b"\0")
    return digest.hexdigest()[:16]
