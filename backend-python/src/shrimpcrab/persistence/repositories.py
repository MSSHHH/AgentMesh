"""Tenant-scoped repository contracts and SQLAlchemy implementation."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import Protocol

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql import Select

from shrimpcrab.persistence.models import Base
from shrimpcrab.principal import Principal


class ResourceNotFoundError(LookupError):
    """Resource is absent or invisible to the principal."""


class OwnershipViolationError(PermissionError):
    """An entity attempts to claim ownership for another tenant."""


class TenantRepositoryProtocol[ModelT: Base](Protocol):
    """Private-resource persistence operations that always require a principal."""

    async def get(self, principal: Principal, resource_id: str) -> ModelT:
        """Return one owned resource without disclosing foreign resources."""

    async def list(self, principal: Principal, *, limit: int = 100) -> Sequence[ModelT]:
        """List only resources owned by the principal."""

    async def add(self, principal: Principal, entity: ModelT) -> ModelT:
        """Persist an entity only when its owner matches the principal."""

    async def mutate(
        self,
        principal: Principal,
        resource_id: str,
        mutation: Callable[[ModelT], None],
    ) -> ModelT:
        """Mutate an owned entity loaded through the scoped query."""

    async def delete(self, principal: Principal, resource_id: str) -> None:
        """Delete an owned entity without revealing foreign existence."""


class TenantRepository[ModelT: Base]:
    """SQLAlchemy repository that makes unscoped private access impossible."""

    def __init__(
        self,
        session: AsyncSession,
        model: type[ModelT],
        *,
        owner_attribute: str = "user_id",
        id_attribute: str = "id",
    ) -> None:
        if not hasattr(model, owner_attribute):
            raise TypeError(f"{model.__name__} has no owner attribute {owner_attribute}")
        if not hasattr(model, id_attribute):
            raise TypeError(f"{model.__name__} has no id attribute {id_attribute}")
        self.session = session
        self.model = model
        self.owner_attribute = owner_attribute
        self.id_attribute = id_attribute

    def _owned(self, principal: Principal) -> Select[tuple[ModelT]]:
        owner_column = getattr(self.model, self.owner_attribute)
        return select(self.model).where(owner_column == principal.user_id)

    async def get(self, principal: Principal, resource_id: str) -> ModelT:
        id_column = getattr(self.model, self.id_attribute)
        entity = await self.session.scalar(self._owned(principal).where(id_column == resource_id))
        if entity is None:
            raise ResourceNotFoundError(f"{self.model.__name__} not found")
        return entity

    async def list(self, principal: Principal, *, limit: int = 100) -> Sequence[ModelT]:
        if limit < 1 or limit > 1000:
            raise ValueError("limit must be between 1 and 1000")
        id_column = getattr(self.model, self.id_attribute)
        result = await self.session.scalars(self._owned(principal).order_by(id_column).limit(limit))
        return result.all()

    async def add(self, principal: Principal, entity: ModelT) -> ModelT:
        owner = getattr(entity, self.owner_attribute, None)
        if owner != principal.user_id:
            raise OwnershipViolationError("entity owner does not match principal")
        self.session.add(entity)
        await self.session.flush()
        return entity

    async def mutate(
        self,
        principal: Principal,
        resource_id: str,
        mutation: Callable[[ModelT], None],
    ) -> ModelT:
        entity = await self.get(principal, resource_id)
        mutation(entity)
        if getattr(entity, self.owner_attribute, None) != principal.user_id:
            raise OwnershipViolationError("mutation cannot change entity ownership")
        await self.session.flush()
        return entity

    async def delete(self, principal: Principal, resource_id: str) -> None:
        entity = await self.get(principal, resource_id)
        await self.session.delete(entity)
        await self.session.flush()
