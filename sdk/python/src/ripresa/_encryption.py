"""End-to-end encryption of the values the SDK stores (E20's scope: "SDK codecs can encrypt payloads,
results and checkpoints end to end, with key rotation").

A wrapper around the JSON codec, one per ``App`` (``App(encryption=...)``). Writing, a value is
encoded and checked against the value profile as always (``_codec.encode``); then its JSON text is
encrypted by the application's ``Encryption`` and stored as an envelope,
``{"encrypted": "ripresa/1", "key": <key id>, "data": <the ciphertext in base64>}``, itself one
JSON value of the profile, so the engine's limits apply to the ciphertext. Reading, an envelope is
decrypted with the key it names, and its plaintext is read exactly (``exact_loads``) and checked
against the profile before it is decoded. A value the keys can't decrypt is undecodable, as is a
plain value where only encrypted ones are read: a worker quarantines the task that holds it
(``undecodable_checkpoint``), like any value its code can't decode.

Encrypted: every payload (enqueued, sent as a message, spawned, continued as new, a schedule's),
every result, and every step's and transaction's value. Not encrypted, so visible to the engine,
its operators and its backups: queue, task, schedule, step and topic names, headers, idempotency
keys, error objects, the size of each value, the timing of everything, and the SDK's control
metadata, which holds no value of the application's: ``ctx.race``'s winner index
(``ripresa:race``), a reconciled step's started marker (``ripresa:started``: its name and epoch),
sleep records, wait records (an outcome's kind; a child wait's mode, count and children), spawn and
send records (the task reached; created or delivered), and a transactional step's transaction id.

The envelope, with the reference cipher's layout (``ripresa.encryption``), is the core contract's
section 6, item 22: the Python SDK's 1.0 format, which the TypeScript SDK adopts in 1.1.

Codec envelopes (core contract, "Changing workflow code (E11)", Encodings; .ael/values.k,
interface.encryption): a stored value is plain JSON or, at its top level, exactly
``{"$codec": "<name>/<version>", "data": <JSON>}``. This SDK writes plain JSON, and escapes a plain
value whose top level is an object with a ``$codec`` member as ``{"$codec": "plain/1", "data":
<value>}``, so that it is never taken for an envelope (an encryption envelope has no such member,
so it is never escaped); it reads ``plain/1`` (unwrapped once) and refuses every other id, well formed
or not, as an encoding it can't read, so that a value a later codec wrote is never handed to a handler
as a plain object. The envelope is the stored form's outermost layer: the plaintext inside an
encryption envelope is never read for one.
"""

from __future__ import annotations

import base64
import binascii
import json
import re
from typing import Protocol, cast, runtime_checkable

from ._codec import JSON, encode
from ._conn import exact_loads
from ._errors import CodecError, RipresaError, ValueProfileError
from ._profile import MAX_JSON_BYTES, check_json, json_size

FORMAT = "ripresa/1"
"""The envelope's ``encrypted`` member: this format, version 1."""
KEY_ID = re.compile(r"[A-Za-z0-9._:-]{1,64}")
"""A key id, stored in the clear in each envelope."""
_MEMBERS = frozenset({"encrypted", "key", "data"})
CODEC = "$codec"
"""The member that makes a top-level object a codec envelope (.ael/values.k)."""
CODEC_ID = re.compile(r"[a-z0-9][a-z0-9._-]{0,62}/[1-9][0-9]{0,8}")
"""A codec id, ``<name>/<version>``, at most 73 bytes, compared byte for byte."""
PLAIN_ID = "plain/1"
"""The codec every SDK reads and writes: ``data`` is the value itself, unwrapped once."""
_CODEC_MEMBERS = frozenset({CODEC, "data"})
STEP_BYTES = MAX_JSON_BYTES - 8
"""The most a step's or a transaction's value may take as JSON: its checkpoint holds it as
``{"ok": value}``, 8 bytes and a level more, and the engine checks the whole envelope against the
profile (``put_checkpoint``, ``transaction_checkpoint``)."""


@runtime_checkable
class Encryption(Protocol):
    """The encryption hook, ``App(encryption=...)``: it encrypts the JSON text of each value the SDK
    stores, and decrypts it back. ``ripresa.encryption.AesGcmSiv`` is the reference implementation.

    ``encrypt`` returns the id of the key it used (1 to 64 characters of ``A-Z a-z 0-9 . _ : -``,
    stored in the clear beside the ciphertext, so that a value is still read once another key is the
    current one) and the ciphertext. With ``deterministic``, the same plaintext under the same key
    must give the same ciphertext: the SDK asks for it for schedules' payloads only, because the
    engine compares a schedule's definition with the stored one to reconcile it. Otherwise it must
    not (a random nonce).

    ``decrypt`` gets the key id and the ciphertext back. It raises ``ripresa.CodecError`` when the
    keys it has can't decrypt them (a key it doesn't have, a failed authentication): the value is
    undecodable, and a task holding one is quarantined. Anything else it raises (a key service out
    of reach) goes to the call that read the value, like an exception of the handler's own."""

    def encrypt(self, plaintext: bytes, *, deterministic: bool = False) -> tuple[str, bytes]: ...

    def decrypt(self, key_id: str, ciphertext: bytes) -> bytes: ...


class Codec:
    """Seals each value after ``encode`` and opens it before ``decode``. Without encryption both are
    the identity, except that an envelope is never taken for a plain value: one is refused."""

    def __init__(self, encryption: Encryption | None = None, *, read_plaintext: bool = False) -> None:
        if encryption is not None and not isinstance(encryption, Encryption):  # pyright: ignore[reportUnnecessaryIsInstance]
            raise ValueProfileError("encryption", "must have encrypt and decrypt methods (ripresa.Encryption)")
        if not isinstance(read_plaintext, bool):  # pyright: ignore[reportUnnecessaryIsInstance]
            raise ValueProfileError("read_plaintext", "must be True or False")
        self.encryption = encryption
        self.read_plaintext = read_plaintext or encryption is None

    def seal(self, plain: JSON, field: str, *, deterministic: bool = False, max_bytes: int = MAX_JSON_BYTES) -> JSON:
        """``plain``, already checked by ``encode``, as the database is to store it: an envelope when
        the application encrypts. What ``encrypt`` raises goes to the caller, as ``encode``'s does."""
        if _marked(plain):
            raise ValueProfileError(field, 'an object whose "encrypted" member starts with "ripresa/" is an envelope')
        if self.encryption is None:
            return escaped(plain, field, max_bytes)
        text = json.dumps(plain, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
        key_id, data = self.encryption.encrypt(text, deterministic=deterministic)
        if not isinstance(key_id, str) or not KEY_ID.fullmatch(key_id) or not isinstance(data, bytes):  # pyright: ignore[reportUnnecessaryIsInstance]
            raise RipresaError(
                "the encryption hook's encrypt returned no key id (1 to 64 of A-Z a-z 0-9 . _ : -) and bytes"
            )
        sealed: dict[str, JSON] = {"encrypted": FORMAT, "key": key_id, "data": base64.b64encode(data).decode("ascii")}
        size = json_size(sealed)
        if size > max_bytes:
            raise ValueProfileError(
                field, f"encrypted, it takes {size} bytes as JSON, more than the {max_bytes} allowed"
            )
        return sealed

    def step(self, value: object, field: str) -> JSON:
        """A step's or a transaction's ``value``, encoded and sealed, as its checkpoint's
        ``{"ok": value}`` holds it. The engine checks that whole envelope against the profile, so the
        value, or its envelope when the application encrypts, may take at most ``STEP_BYTES`` and 63
        levels: checked here, before the round trip, naming ``field``."""
        sealed = self.seal(encode(value, field), field, max_bytes=STEP_BYTES)
        try:
            check_json(field, {"ok": sealed})
        except ValueProfileError as exc:
            raise ValueProfileError(
                field,
                f'a step\'s value is stored as {{"ok": value}}, so it may take at most {STEP_BYTES} bytes as JSON'
                f" and 63 levels: {exc.args[1]}",
            ) from None
        return sealed

    def open(self, stored: JSON, what: str) -> JSON:
        """The plain value of a stored one; ``CodecError``, quoting nothing of it, when this
        application can't read it: a codec envelope it can't read (``unwrapped``), an encryption
        envelope its keys can't open, or a plain value where it reads encrypted ones only."""
        was_escaped, stored = unwrapped(stored, what)
        if was_escaped or not _marked(stored):
            if self.read_plaintext:
                return stored
            raise CodecError(
                f"{what}: not encrypted, and this application reads encrypted values only (App(read_plaintext=True)"
                " reads both, while encryption is being turned on)"
            )
        key_id, data = _envelope(cast("dict[str, JSON]", stored), what)
        if self.encryption is None:
            raise CodecError(f"{what}: encrypted with key {key_id!r}, and this application has no encryption hook")
        try:
            text = self.encryption.decrypt(key_id, data)
        except CodecError as exc:
            raise CodecError(f"{what}: {exc}") from None
        try:
            value = exact_loads(text.decode("utf-8"))  # strict UTF-8: the profile has no lone surrogates
        except (ValueError, AttributeError):  # not JSON, not UTF-8 (both ValueErrors), not bytes
            raise CodecError(f"{what}: decrypted with key {key_id!r}, its plaintext isn't JSON text") from None
        try:
            check_json(what, value)
        except ValueProfileError as exc:
            raise CodecError(f"decrypted with key {key_id!r}: {exc}") from None
        return value


PLAIN = Codec()
"""The codec of an application without encryption."""


def escaped(plain: JSON, field: str, max_bytes: int = MAX_JSON_BYTES) -> JSON:
    """``plain`` as this SDK stores it: bare, or ``{"$codec": "plain/1", "data": plain}`` when its
    top level is an object with a ``$codec`` member, whatever that member holds. The escaped form is
    checked against the value profile (its size against ``max_bytes``, its depth), naming ``field``."""
    if not isinstance(plain, dict):
        return plain
    value = cast("dict[str, JSON]", plain)
    if CODEC not in value:
        return value
    wrapped: dict[str, JSON] = {CODEC: PLAIN_ID, "data": value}
    size = json_size(wrapped)
    if size > max_bytes:
        raise ValueProfileError(
            field, f'its top level has a "$codec" member, so it is stored escaped as {{"$codec": "plain/1", "data":'
            f" value}}, which takes {size} bytes as JSON, more than the {max_bytes} allowed"
        )  # fmt: skip
    try:
        check_json(field, wrapped)
    except ValueProfileError as exc:
        raise ValueProfileError(
            field, f'its top level has a "$codec" member, so it is stored escaped, a level deeper: {exc.args[1]}'
        ) from None
    return wrapped


def unwrapped(stored: JSON, what: str) -> tuple[bool, JSON]:
    """Reads a stored value's codec envelope (.ael/values.k): ``(False, stored)`` for a value that
    isn't a top-level object with a ``$codec`` member; ``(True, data)`` for ``plain/1``, unwrapped
    once, never read again for another envelope. ``CodecError`` otherwise, in this order: a
    malformed envelope (not exactly ``$codec`` and ``data``), a malformed codec id (named by its
    kind and length in bytes only, since it may hold anything), an unknown codec (named by its id).
    Never quotes ``data``."""
    if not isinstance(stored, dict):
        return False, stored
    envelope = cast("dict[str, JSON]", stored)
    if CODEC not in envelope:
        return False, envelope
    if envelope.keys() != _CODEC_MEMBERS:
        raise CodecError(f'{what}: a malformed codec envelope (not exactly the members "$codec" and "data")')
    codec = envelope[CODEC]
    if not isinstance(codec, str) or CODEC_ID.fullmatch(codec) is None:
        kind = "a string" if isinstance(codec, str) else f"a JSON {_json_kind(codec)}"
        size = len(codec.encode("utf-8", "surrogatepass")) if isinstance(codec, str) else json_size(codec)
        raise CodecError(f"{what}: a malformed codec id ({kind} of {size} bytes)")
    if codec == PLAIN_ID:
        return True, envelope["data"]
    raise CodecError(f"{what}: written by codec {codec!r}, which this SDK doesn't have")


def _json_kind(value: JSON) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, (int, float)):
        return "number"
    return "array" if isinstance(value, list) else "object"


def _marked(value: JSON) -> bool:
    """Whether ``value`` claims to be an envelope: an object whose ``encrypted`` member is a string
    starting with ``ripresa/``. A plain value never may."""
    if not isinstance(value, dict):
        return False
    marker = cast("dict[str, JSON]", value).get("encrypted")
    return isinstance(marker, str) and marker.startswith("ripresa/")


def _envelope(value: dict[str, JSON], what: str) -> tuple[str, bytes]:
    """The key id and the ciphertext of an envelope; ``CodecError`` unless it is exactly format 1."""
    key_id, data = value.get("key"), value.get("data")
    if value.keys() != _MEMBERS or value["encrypted"] != FORMAT:
        raise CodecError(f'{what}: not an envelope of format {FORMAT}: exactly "encrypted", "key" and "data"')
    if not isinstance(key_id, str) or not KEY_ID.fullmatch(key_id) or not isinstance(data, str):
        raise CodecError(f"{what}: an envelope's key must be a key id and its data a base64 string")
    try:
        return key_id, base64.b64decode(data, validate=True)
    except (binascii.Error, ValueError):
        raise CodecError(f"{what}: an envelope's data isn't base64") from None
