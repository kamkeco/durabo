"""The encryption hook's reference implementation (E20): AES-256-GCM-SIV with key rotation.

    import os, ripresa
    from ripresa.encryption import AesGcmSiv

    keys = {"2026-11": key_from_your_secret_store}  # 32 bytes each: os.urandom(32)
    app = ripresa.App(dsn, encryption=AesGcmSiv(keys, current="2026-11"))

Needs the ``cryptography`` package: ``pip install 'ripresa[encryption]'``. ``ripresa.Encryption``
is the interface, for keys held elsewhere (a key management service). What encryption covers and
what stays visible is in the README's "Encryption" section.
"""

from __future__ import annotations

import os
from collections.abc import Mapping

from ._encryption import FORMAT, KEY_ID, Encryption
from ._errors import CodecError, RipresaError, ValueProfileError

__all__ = ["AesGcmSiv", "Encryption"]

_NONCE = 12
_TAG = 16
_FIXED_NONCE = bytes(_NONCE)


class AesGcmSiv:
    """``ripresa.Encryption`` with AES-256-GCM-SIV (RFC 8452), from ``cryptography``.

    ``keys`` maps key ids to 32-byte keys. New values are encrypted with the key named ``current``;
    each value is decrypted with the key its envelope names, so every key in ``keys`` keeps reading
    what it encrypted. Rotating: add the new key to every process's ``keys``; once all of them have
    it, make it ``current`` (a process that hasn't got it can't read what the others write); drop
    the old key once no value it encrypted is left, in a task still to run or in a result still to
    be read.

    Each ciphertext is a 12-byte nonce, then GCM-SIV's output (as long as the plaintext, and a 16-byte
    tag), authenticated with the envelope's format and key id as associated data. Nonces are random.
    A deterministic encryption (a schedule's payload) uses a fixed one, which GCM-SIV allows: it shows
    only which of those values are equal. So would a repeated random nonce, where AES-GCM's would
    give away the key's authentication."""

    def __init__(self, keys: Mapping[str, bytes], current: str) -> None:
        try:
            from cryptography.exceptions import InvalidTag, UnsupportedAlgorithm
            from cryptography.hazmat.primitives.ciphers.aead import AESGCMSIV
        except ImportError:
            raise RipresaError("AesGcmSiv needs the cryptography package: pip install 'ripresa[encryption]'") from None
        if not isinstance(keys, Mapping) or not keys:  # pyright: ignore[reportUnnecessaryIsInstance]
            raise ValueProfileError("keys", "must map one key id or more to its key")
        ciphers: dict[str, AESGCMSIV] = {}
        for key_id, key in keys.items():
            if not isinstance(key_id, str) or not KEY_ID.fullmatch(key_id):  # pyright: ignore[reportUnnecessaryIsInstance]
                raise ValueProfileError("keys", "a key id is 1 to 64 characters of A-Z a-z 0-9 . _ : -")
            if not isinstance(key, (bytes, bytearray)) or len(key) != 32:  # pyright: ignore[reportUnnecessaryIsInstance]
                raise ValueProfileError(f"keys[{key_id!r}]", "must be 32 bytes (AES-256)")
            try:
                ciphers[key_id] = AESGCMSIV(bytes(key))
            except UnsupportedAlgorithm:
                raise RipresaError("AES-GCM-SIV needs cryptography built with OpenSSL 3.2 or later") from None
        if not isinstance(current, str) or current not in ciphers:  # pyright: ignore[reportUnnecessaryIsInstance]
            raise ValueProfileError("current", "must be one of the key ids in keys")
        self._ciphers = ciphers
        self._current = current
        self._invalid: type[Exception] = InvalidTag

    @property
    def current(self) -> str:
        """The id of the key new values are encrypted with."""
        return self._current

    def encrypt(self, plaintext: bytes, *, deterministic: bool = False) -> tuple[str, bytes]:
        nonce = _FIXED_NONCE if deterministic else os.urandom(_NONCE)
        return self._current, nonce + self._ciphers[self._current].encrypt(nonce, plaintext, _bound(self._current))

    def decrypt(self, key_id: str, ciphertext: bytes) -> bytes:
        cipher = self._ciphers.get(key_id)
        if cipher is None:
            raise CodecError(f"encrypted with key {key_id!r}, which this application's keys don't include")
        if len(ciphertext) < _NONCE + _TAG:
            raise CodecError(f"encrypted with key {key_id!r}, too short for a nonce and a tag")
        try:
            return cipher.decrypt(ciphertext[:_NONCE], ciphertext[_NONCE:], _bound(key_id))
        except self._invalid:
            raise CodecError(
                f"doesn't decrypt with key {key_id!r}: another key had that id, or the value was changed"
            ) from None

    def __repr__(self) -> str:  # the ids only, never a key
        return f"AesGcmSiv(keys={sorted(self._ciphers)!r}, current={self._current!r})"


def _bound(key_id: str) -> bytes:
    """The associated data: the envelope's format and key id, so neither can be changed unseen."""
    return f"{FORMAT}\0{key_id}".encode("ascii")
