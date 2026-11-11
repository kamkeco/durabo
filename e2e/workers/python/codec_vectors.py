"""Runs conformance/vectors/codec-envelopes.json through the Python SDK's reader and writer
(``ripresa._encryption``: ``Codec.open`` and ``Codec.seal``, what every stored value goes through).
Prints {"read": [...], "write": [...]}: each vector with what the SDK made of it, for
codec-envelopes.e2e.ts to compare. No database.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

from ripresa import CodecError
from ripresa._encryption import PLAIN

VECTORS = Path(__file__).resolve().parents[3] / "conformance" / "vectors" / "codec-envelopes.json"


def read(stored: Any) -> dict[str, Any]:
    try:
        return {"outcome": "plain", "value": PLAIN.open(stored, "payload")}
    except CodecError as exc:
        message = str(exc)
        if "malformed codec envelope" in message:
            return {"outcome": "malformed_envelope", "message": message}
        if "malformed codec id" in message:
            return {"outcome": "malformed_id", "message": message}
        return {"outcome": "unknown_codec", "message": message}


def main() -> None:
    vectors = json.loads(VECTORS.read_text(encoding="utf-8"))
    out = {
        "read": [{"stored": v["stored"], **read(v["stored"])} for v in vectors["read"]],
        "write": [{"plain": v["plain"], "stored": PLAIN.seal(v["plain"], "payload")} for v in vectors["write"]],
    }
    json.dump(out, sys.stdout)
    print(flush=True)


if __name__ == "__main__":
    main()
