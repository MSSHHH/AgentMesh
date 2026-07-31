"""Envelope encryption and invocation-scoped credential access."""

from __future__ import annotations

import base64
import json
import os
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

ALGORITHM = "AES-256-GCM+AES-KW-GCM"
ENVELOPE_VERSION = 1
NONCE_BYTES = 12
KEY_BYTES = 32


class InvalidEnvelopeError(ValueError):
    """Serialized encrypted value is malformed or unsupported."""


def _encode(value: bytes) -> str:
    return base64.urlsafe_b64encode(value).decode("ascii")


def _decode(value: str) -> bytes:
    return base64.urlsafe_b64decode(value.encode("ascii"))


@dataclass(frozen=True, slots=True, repr=False)
class EncryptedEnvelope:
    """Self-describing ciphertext; plaintext and master keys are never included."""

    version: int
    algorithm: str
    key_id: str
    wrapped_key_nonce: bytes
    wrapped_key: bytes
    payload_nonce: bytes
    ciphertext: bytes
    created_at: datetime

    def __repr__(self) -> str:
        return (
            f"EncryptedEnvelope(version={self.version}, key_id={self.key_id!r}, "
            "ciphertext=[ENCRYPTED])"
        )

    def to_bytes(self) -> bytes:
        """Serialize a stable storage envelope."""

        value = {
            "version": self.version,
            "algorithm": self.algorithm,
            "keyId": self.key_id,
            "wrappedKeyNonce": _encode(self.wrapped_key_nonce),
            "wrappedKey": _encode(self.wrapped_key),
            "payloadNonce": _encode(self.payload_nonce),
            "ciphertext": _encode(self.ciphertext),
            "createdAt": self.created_at.isoformat(),
        }
        return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()

    @classmethod
    def from_bytes(cls, value: bytes) -> EncryptedEnvelope:
        """Parse and structurally validate a persisted envelope."""

        try:
            parsed: dict[str, Any] = json.loads(value)
            envelope = cls(
                version=int(parsed["version"]),
                algorithm=str(parsed["algorithm"]),
                key_id=str(parsed["keyId"]),
                wrapped_key_nonce=_decode(parsed["wrappedKeyNonce"]),
                wrapped_key=_decode(parsed["wrappedKey"]),
                payload_nonce=_decode(parsed["payloadNonce"]),
                ciphertext=_decode(parsed["ciphertext"]),
                created_at=datetime.fromisoformat(parsed["createdAt"]),
            )
        except (KeyError, TypeError, ValueError, json.JSONDecodeError) as error:
            raise InvalidEnvelopeError("encrypted envelope is malformed") from error
        if envelope.version != ENVELOPE_VERSION or envelope.algorithm != ALGORITHM:
            raise InvalidEnvelopeError("encrypted envelope version or algorithm is unsupported")
        if (
            len(envelope.wrapped_key_nonce) != NONCE_BYTES
            or len(envelope.payload_nonce) != NONCE_BYTES
        ):
            raise InvalidEnvelopeError("encrypted envelope nonce length is invalid")
        return envelope


class SecretLease:
    """Mutable plaintext buffer that is zeroed when invocation scope ends."""

    __slots__ = ("_closed", "_value")

    def __init__(self, value: bytes) -> None:
        self._value = bytearray(value)
        self._closed = False

    def __repr__(self) -> str:
        return "SecretLease([REDACTED])"

    @property
    def buffer(self) -> memoryview:
        """Expose a non-copying view only while the lease is active."""

        if self._closed:
            raise RuntimeError("secret lease is closed")
        return memoryview(self._value)

    def close(self) -> None:
        """Best-effort zeroization of the owned plaintext buffer."""

        if self._closed:
            return
        for index in range(len(self._value)):
            self._value[index] = 0
        self._closed = True


class EnvelopeCipher:
    """Encrypt data keys with a versioned keyring and payloads with random keys."""

    def __init__(self, keys: Mapping[str, bytes], *, active_key_id: str) -> None:
        if active_key_id not in keys:
            raise ValueError("active encryption key is missing from keyring")
        if not keys or any(len(key) != KEY_BYTES for key in keys.values()):
            raise ValueError("every envelope encryption key must contain exactly 32 bytes")
        self._keys = dict(keys)
        self.active_key_id = active_key_id

    def encrypt(self, plaintext: bytes, *, context: str) -> EncryptedEnvelope:
        """Encrypt a secret under a random data key bound to resource context."""

        if not context:
            raise ValueError("encryption context is required")
        data_key = os.urandom(KEY_BYTES)
        payload_nonce = os.urandom(NONCE_BYTES)
        context_bytes = context.encode()
        ciphertext = AESGCM(data_key).encrypt(payload_nonce, plaintext, context_bytes)
        wrapped_key_nonce = os.urandom(NONCE_BYTES)
        wrapped_key = AESGCM(self._keys[self.active_key_id]).encrypt(
            wrapped_key_nonce,
            data_key,
            self._key_context(context),
        )
        return EncryptedEnvelope(
            version=ENVELOPE_VERSION,
            algorithm=ALGORITHM,
            key_id=self.active_key_id,
            wrapped_key_nonce=wrapped_key_nonce,
            wrapped_key=wrapped_key,
            payload_nonce=payload_nonce,
            ciphertext=ciphertext,
            created_at=datetime.now(UTC),
        )

    @contextmanager
    def decrypt(self, envelope: EncryptedEnvelope, *, context: str) -> Iterator[SecretLease]:
        """Lease plaintext only for one invocation and clear it afterward."""

        data_key = self._unwrap_key(envelope, context=context)
        plaintext = AESGCM(data_key).decrypt(
            envelope.payload_nonce,
            envelope.ciphertext,
            context.encode(),
        )
        lease = SecretLease(plaintext)
        try:
            yield lease
        finally:
            lease.close()

    def rotate(self, envelope: EncryptedEnvelope, *, context: str) -> EncryptedEnvelope:
        """Rewrap only the random data key under the active master key."""

        if envelope.key_id == self.active_key_id:
            return envelope
        data_key = self._unwrap_key(envelope, context=context)
        nonce = os.urandom(NONCE_BYTES)
        wrapped_key = AESGCM(self._keys[self.active_key_id]).encrypt(
            nonce,
            data_key,
            self._key_context(context),
        )
        return EncryptedEnvelope(
            version=envelope.version,
            algorithm=envelope.algorithm,
            key_id=self.active_key_id,
            wrapped_key_nonce=nonce,
            wrapped_key=wrapped_key,
            payload_nonce=envelope.payload_nonce,
            ciphertext=envelope.ciphertext,
            created_at=envelope.created_at,
        )

    def _unwrap_key(self, envelope: EncryptedEnvelope, *, context: str) -> bytes:
        try:
            master_key = self._keys[envelope.key_id]
        except KeyError as error:
            raise InvalidEnvelopeError(
                f"encryption key {envelope.key_id!r} is unavailable"
            ) from error
        return AESGCM(master_key).decrypt(
            envelope.wrapped_key_nonce,
            envelope.wrapped_key,
            self._key_context(context),
        )

    @staticmethod
    def _key_context(context: str) -> bytes:
        return f"shrimpcrab-envelope-key:{context}".encode()
