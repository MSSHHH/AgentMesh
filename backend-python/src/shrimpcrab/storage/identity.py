"""Server-controlled object identities and tenant authorization."""

from __future__ import annotations

import re
import uuid

from shrimpcrab.principal import Principal
from shrimpcrab.storage.contracts import ObjectAuthorizationError, ObjectIdentity

_NAMESPACE = re.compile(r"^[a-z][a-z0-9-]{0,63}$")
_OBJECT_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$")


def issue_identity(
    principal: Principal,
    *,
    namespace: str,
    object_id: str | None = None,
    version: int = 1,
) -> ObjectIdentity:
    if not _NAMESPACE.fullmatch(namespace):
        raise ValueError("namespace must be a lowercase slug")
    if version < 1:
        raise ValueError("version must be positive")
    resolved_object_id = object_id or uuid.uuid4().hex
    if not _OBJECT_ID.fullmatch(resolved_object_id):
        raise ValueError("object identity contains unsafe characters")
    return ObjectIdentity(
        tenant_id=principal.user_id,
        namespace=namespace,
        object_id=resolved_object_id,
        version=version,
    )


def authorize(principal: Principal, identity: ObjectIdentity) -> None:
    if principal.user_id != identity.tenant_id:
        raise ObjectAuthorizationError("object is not visible to this principal")
