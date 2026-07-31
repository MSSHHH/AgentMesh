"""Envelope encryption, rotation, scope, and redaction tests."""

import json

import pytest
from cryptography.exceptions import InvalidTag

from shrimpcrab.persistence.crypto import (
    ALGORITHM,
    EncryptedEnvelope,
    EnvelopeCipher,
    InvalidEnvelopeError,
)

OLD_KEY = bytes(range(32))
NEW_KEY = bytes(reversed(range(32)))
CONTEXT = "tenant-one:provider-one:api-key"


@pytest.mark.unit
def test_round_trip_serialization_and_invocation_scope_zeroization() -> None:
    cipher = EnvelopeCipher({"old": OLD_KEY}, active_key_id="old")
    envelope = cipher.encrypt(b"fixture-secret", context=CONTEXT)
    serialized = envelope.to_bytes()
    parsed = EncryptedEnvelope.from_bytes(serialized)

    assert parsed.algorithm == ALGORITHM
    assert "fixture-secret" not in serialized.decode()
    assert "fixture-secret" not in repr(parsed)
    with cipher.decrypt(parsed, context=CONTEXT) as lease:
        buffer = lease.buffer
        assert buffer.tobytes() == b"fixture-secret"
        assert "fixture-secret" not in repr(lease)
    assert buffer.tobytes() == bytes(len(b"fixture-secret"))
    with pytest.raises(RuntimeError, match="closed"):
        _ = lease.buffer
    lease.close()


@pytest.mark.unit
def test_context_binding_and_tamper_detection() -> None:
    cipher = EnvelopeCipher({"old": OLD_KEY}, active_key_id="old")
    envelope = cipher.encrypt(b"fixture-secret", context=CONTEXT)

    with (
        pytest.raises(InvalidTag),
        cipher.decrypt(envelope, context="tenant-two:provider-one:api-key"),
    ):
        pass

    tampered = EncryptedEnvelope(
        version=envelope.version,
        algorithm=envelope.algorithm,
        key_id=envelope.key_id,
        wrapped_key_nonce=envelope.wrapped_key_nonce,
        wrapped_key=envelope.wrapped_key,
        payload_nonce=envelope.payload_nonce,
        ciphertext=envelope.ciphertext[:-1] + bytes([envelope.ciphertext[-1] ^ 1]),
        created_at=envelope.created_at,
    )
    with pytest.raises(InvalidTag), cipher.decrypt(tampered, context=CONTEXT):
        pass


@pytest.mark.unit
def test_rotation_rewraps_key_without_reencrypting_payload() -> None:
    old_cipher = EnvelopeCipher({"old": OLD_KEY}, active_key_id="old")
    envelope = old_cipher.encrypt(b"fixture-secret", context=CONTEXT)
    rotating = EnvelopeCipher({"old": OLD_KEY, "new": NEW_KEY}, active_key_id="new")

    rotated = rotating.rotate(envelope, context=CONTEXT)

    assert rotated.key_id == "new"
    assert rotated.ciphertext == envelope.ciphertext
    assert rotated.payload_nonce == envelope.payload_nonce
    assert rotating.rotate(rotated, context=CONTEXT) is rotated
    with rotating.decrypt(rotated, context=CONTEXT) as lease:
        assert lease.buffer.tobytes() == b"fixture-secret"


@pytest.mark.unit
def test_keyring_and_context_validation() -> None:
    with pytest.raises(ValueError, match="missing"):
        EnvelopeCipher({"old": OLD_KEY}, active_key_id="new")
    with pytest.raises(ValueError, match="32 bytes"):
        EnvelopeCipher({"old": b"short"}, active_key_id="old")

    cipher = EnvelopeCipher({"old": OLD_KEY}, active_key_id="old")
    with pytest.raises(ValueError, match="context"):
        cipher.encrypt(b"secret", context="")


@pytest.mark.unit
def test_malformed_unsupported_and_missing_key_envelopes_are_rejected() -> None:
    with pytest.raises(InvalidEnvelopeError, match="malformed"):
        EncryptedEnvelope.from_bytes(b"not-json")

    cipher = EnvelopeCipher({"old": OLD_KEY}, active_key_id="old")
    envelope = cipher.encrypt(b"fixture-secret", context=CONTEXT)
    value = json.loads(envelope.to_bytes())
    value["version"] = 999
    with pytest.raises(InvalidEnvelopeError, match="unsupported"):
        EncryptedEnvelope.from_bytes(json.dumps(value).encode())
    value["version"] = 1
    value["payloadNonce"] = "AA=="
    with pytest.raises(InvalidEnvelopeError, match="nonce"):
        EncryptedEnvelope.from_bytes(json.dumps(value).encode())

    without_old_key = EnvelopeCipher({"new": NEW_KEY}, active_key_id="new")
    with pytest.raises(InvalidEnvelopeError, match="unavailable"):
        without_old_key.rotate(envelope, context=CONTEXT)
