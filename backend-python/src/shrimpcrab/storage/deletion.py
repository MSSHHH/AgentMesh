"""Recoverable project deletion orchestration without physical data removal."""

from __future__ import annotations

from sqlalchemy.ext.asyncio import AsyncSession

from shrimpcrab.persistence.control_plane import Project
from shrimpcrab.persistence.jobs import JobRepository
from shrimpcrab.persistence.outbox import OutboxWriter
from shrimpcrab.persistence.repositories import ResourceNotFoundError
from shrimpcrab.principal import Principal


class ProjectDeletionOrchestrator:
    """Immediately revokes a project and records deferred retention work."""

    def __init__(
        self,
        session: AsyncSession,
        *,
        outbox: OutboxWriter | None = None,
    ) -> None:
        self.session = session
        self.outbox = outbox or OutboxWriter()

    async def revoke_and_schedule(
        self, principal: Principal, project_id: str
    ) -> Project:
        project = await self.session.get(Project, project_id, with_for_update=True)
        if project is None or project.user_id != principal.user_id:
            raise ResourceNotFoundError("project was not found")
        project.status = "deletion-pending"
        await JobRepository(self.session).enqueue(
            principal,
            queue="retention",
            kind="project-retention",
            payload={
                "projectId": project.id,
                "policy": "retain-until-manual-approval",
                "include": ["storage", "executions", "memory"],
                "exclude": ["marketplace-sources"],
            },
        )
        await self.outbox.enqueue(
            self.session,
            principal,
            aggregate_type="project",
            aggregate_id=project.id,
            topic="project.access-revoked",
            payload={"projectId": project.id},
            dedupe_key=f"project-revocation:{project.id}",
        )
        return project
