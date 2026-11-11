"""Runs conformance/vectors/codec-envelopes.json through the Python SDK's reader and writer
(``ripresa._encryption``: ``Codec.open`` and ``Codec.seal``, what every stored value goes through).
Prints {"read": [...], "write": [...], "layers": {"read": [...], "write": [...]}}: each vector with
what the SDK made of it, for codec-envelopes.e2e.ts to compare. The ``layers`` vectors run under the
reader or writer they name: ``plain``, without encryption, or ``encrypting``, with the reference
cipher (``ripresa.encryption.AesGcmSiv``) holding the vectors' published key and reading encrypted
values only. No database.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

from ripresa import CodecError, ValueProfileError
from ripresa._encryption import PLAIN, Codec
from ripresa.encryption import AesGcmSiv

VECTORS = Path(__file__).resolve().parents[3] / "conformance" / "vectors" / "codec-envelopes.json"


def read(codec: Codec, stored: Any) -> dict[str, Any]:
    try:
        return {"outcome": "plain", "value": codec.open(stored, "payload")}
    except CodecError as exc:
        message = str(exc)
        if "malformed codec envelope" in message:
            return {"outcome": "malformed_envelope", "message": message}
        if "malformed codec id" in message:
            return {"outcome": "malformed_id", "message": message}
        if "which this SDK doesn't have" in message:
            return {"outcome": "unknown_codec", "message": message}
        if "not encrypted" in message:
            return {"outcome": "not_encrypted", "message": message}
        return {"outcome": "undecryptable", "message": message}


def write(codec: Codec, plain: Any, deterministic: bool) -> dict[str, Any]:
    try:
        return {"stored": codec.seal(plain, "payload", deterministic=deterministic)}
    except ValueProfileError as exc:
        return {"refused": True, "message": str(exc)}


def main() -> None:
    vectors = json.loads(VECTORS.read_text(encoding="utf-8"))
    layers = vectors["layers"]
    key = layers["key"]
    codecs = {"plain": PLAIN, "encrypting": Codec(AesGcmSiv({key["id"]: bytes.fromhex(key["hex"])}, current=key["id"]))}
    out = {
        "read": [{"stored": v["stored"], **read(PLAIN, v["stored"])} for v in vectors["read"]],
        "write": [{"plain": v["plain"], "stored": PLAIN.seal(v["plain"], "payload")} for v in vectors["write"]],
        "layers": {
            "read": [{"stored": v["stored"], **read(codecs[v["reader"]], v["stored"])} for v in layers["read"]],
            "write": [
                {"plain": v["plain"], **write(codecs[v["writer"]], v["plain"], v.get("deterministic", False))}
                for v in layers["write"]
            ],
        },
    }
    json.dump(out, sys.stdout)
    print(flush=True)


if __name__ == "__main__":
    main()
