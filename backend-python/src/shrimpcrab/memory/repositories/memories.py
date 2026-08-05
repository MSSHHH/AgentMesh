"""Transactional immutable memory-version persistence."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import json
import math
from typing import Any, Sequence
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

from psycopg.types.json import Jsonb

from shrimpcrab.memory.contracts import CurationJobRequest
from shrimpcrab.memory.curation.source_client import SourceContent
from shrimpcrab.memory.db import (
    Database,
    ProjectDeletedError,
    ensure_project_state,
    lock_project_write,
)
from shrimpcrab.memory.domain.decisions import decide_candidate
from shrimpcrab.memory.domain.models import (
    CommitResult,
    CuratorDecision,
    MemoryCandidate,
    MemoryEntryRecord,
    MemoryRelation,
    MemoryVersion,
    MemoryVersionRecord,
)
from shrimpcrab.memory.repositories.jobs import MemoryJob
from shrimpcrab.memory.retrieval.lexical import normalize_lexical_text


class MemoryCommitError(ValueError):
    """A decision cannot be committed against the persisted job state."""


class StaleMatchError(MemoryCommitError):
    """The state used by a matcher changed before the commit lock."""

    code = "stale_match"
    retryable = True

    def __init__(self) -> None:
        super().__init__(self.code)


class StaleEmbeddingGenerationError(StaleMatchError):
    """The Project switched generation after embedding but before commit."""

    code = "stale_embedding_generation"


@dataclass(frozen=True, slots=True)
class MemoryMatch:
    candidate_id: UUID
    current_version_id: UUID | None
    project_revision: int
    current: MemoryVersion | None
    relation: MemoryRelation


class MemoryRepository:
    def __init__(
        self,
        database: Database,
        *,
        default_embedding_generation: int = 1,
    ) -> None:
        if default_embedding_generation < 1:
            raise ValueError("default embedding generation must be positive")
        self._database = database
        self._default_embedding_generation = default_embedding_generation

    def active_embedding_generation(self, job: MemoryJob) -> int:
        with self._database.transaction() as connection:
            row = ensure_project_state(
                connection,
                job.user_id,
                job.project_id,
                self._default_embedding_generation,
            )
        return row.embedding_generation

    def commit_decision(
        self,
        job: MemoryJob,
        candidate: MemoryCandidate,
        relation: MemoryRelation,
        *,
        match_snapshot: MemoryMatch,
        embedding: Sequence[float] | None = None,
        embedding_model: str | None = None,
        embedding_generation: int | None = None,
        require_embedding: bool = True,
        commit_started_at: datetime | None = None,
    ) -> CommitResult:
        if relation not in {
            "none",
            "equivalent",
            "supports",
            "contradicts",
        }:
            raise MemoryCommitError("unsupported memory relation")
        if (
            match_snapshot.candidate_id != candidate.id
            or match_snapshot.relation != relation
        ):
            raise StaleMatchError
        embedding_is_complete = self._validate_embedding_bundle(
            embedding,
            embedding_model,
            embedding_generation,
        )
        self._validate_identity(job, candidate)
        with self._database.transaction() as connection:
            try:
                ensure_project_state(
                    connection,
                    job.user_id,
                    job.project_id,
                    self._default_embedding_generation,
                )
            except ProjectDeletedError:
                raise MemoryCommitError(
                    "Project memory has been deleted"
                ) from None
            lock_project_write(connection, job.user_id, job.project_id)
            locked_job = self._lock_job(connection, job)
            locked_candidate = self._lock_candidate(
                connection, job, candidate
            )
            sources = self._lock_sources(
                connection, locked_job, locked_candidate, candidate
            )
            trusted_candidate = self._trusted_candidate(
                locked_job, locked_candidate, sources
            )

            state = self._lock_project_state(connection, locked_job)
            if (
                embedding_is_complete
                and embedding_generation != state.embedding_generation
            ):
                raise StaleEmbeddingGenerationError
            entry = self._lock_entry(
                connection, locked_job, trusted_candidate
            )
            current = self._lock_current_version(
                connection, locked_job, entry
            )
            if (
                state.current_revision != match_snapshot.project_revision
                or (
                    None if current is None else current.id
                )
                != match_snapshot.current_version_id
            ):
                raise StaleMatchError
            current_memory = (
                None
                if current is None
                else MemoryVersion(
                    content=current.content,
                    authority_rank=current.authority_rank,
                    execution_id=current.execution_id,
                )
            )
            decision = decide_candidate(
                trusted_candidate, current_memory, relation
            )
            if (
                decision.operation in {"INSERT", "SUPERSEDE"}
                and require_embedding
                and not embedding_is_complete
            ):
                raise MemoryCommitError(
                    "embedding metadata is required for active versions"
                )
            revision = state.current_revision
            version_id: UUID | None = None
            memory_id: UUID | None = None
            if entry is not None:
                memory_id = entry.id
                version_id = entry.current_version_id

            if decision.operation == "INSERT":
                if entry is not None:
                    raise MemoryCommitError(
                        "INSERT requires a new memory topic"
                    )
                revision += 1
                memory_id = uuid4()
                version_id = uuid4()
                connection.execute(
                    """
                    INSERT INTO memory_entries (
                      id, user_id, project_id, type, topic_key, description,
                      status, current_version_id, importance,
                      project_revision
                    ) VALUES (
                      %(id)s, %(user_id)s, %(project_id)s, %(type)s,
                      %(topic_key)s, %(description)s, 'active', NULL,
                      %(importance)s, %(revision)s
                    )
                    """,
                    {
                        "id": memory_id,
                        "user_id": locked_job.user_id,
                        "project_id": locked_job.project_id,
                        "type": trusted_candidate.type,
                        "topic_key": trusted_candidate.topic_key,
                        "description": trusted_candidate.description,
                        "importance": trusted_candidate.importance,
                        "revision": revision,
                    },
                )
                self._insert_version(
                    connection,
                    locked_job,
                    trusted_candidate,
                    memory_id=memory_id,
                    version_id=version_id,
                    version_no=1,
                    supersedes_version_id=None,
                )
                self._link_sources(
                    connection,
                    locked_job,
                    version_id,
                    trusted_candidate.source_ids,
                )
                connection.execute(
                    """
                    UPDATE memory_entries
                    SET current_version_id = %(version_id)s,
                        updated_at = now()
                    WHERE id = %(memory_id)s
                      AND user_id = %(user_id)s
                      AND project_id = %(project_id)s
                    """,
                    {
                        "version_id": version_id,
                        "memory_id": memory_id,
                        "user_id": locked_job.user_id,
                        "project_id": locked_job.project_id,
                    },
                )
            elif decision.operation in {
                "MERGE",
                "SUPERSEDE",
                "DISPUTE",
            }:
                if (
                    entry is None
                    or entry.current_version_id is None
                    or current is None
                ):
                    raise MemoryCommitError(
                        f"{decision.operation} requires an active memory"
                    )
                memory_id = entry.id
                revision += 1
                if decision.operation == "MERGE":
                    version_id = current.id
                    self._link_sources(
                        connection,
                        locked_job,
                        version_id,
                        trusted_candidate.source_ids,
                    )
                    self._touch_entry(
                        connection,
                        locked_job,
                        memory_id,
                        revision,
                        status="active",
                        current_version_id=version_id,
                    )
                elif decision.operation == "SUPERSEDE":
                    version_id = uuid4()
                    connection.execute(
                        """
                        UPDATE memory_versions
                        SET valid_to = now()
                        WHERE id = %(version_id)s
                          AND user_id = %(user_id)s
                          AND project_id = %(project_id)s
                          AND valid_to IS NULL
                        """,
                        {
                            "version_id": current.id,
                            "user_id": locked_job.user_id,
                            "project_id": locked_job.project_id,
                        },
                    )
                    self._insert_version(
                        connection,
                        locked_job,
                        trusted_candidate,
                        memory_id=memory_id,
                        version_id=version_id,
                        version_no=current.version_no + 1,
                        supersedes_version_id=current.id,
                    )
                    self._link_sources(
                        connection,
                        locked_job,
                        version_id,
                        trusted_candidate.source_ids,
                    )
                    self._touch_entry(
                        connection,
                        locked_job,
                        memory_id,
                        revision,
                        status="active",
                        current_version_id=version_id,
                    )
                else:
                    version_id = current.id
                    self._touch_entry(
                        connection,
                        locked_job,
                        memory_id,
                        revision,
                        status="disputed",
                        current_version_id=version_id,
                    )
                    self._create_review_item(
                        connection,
                        locked_job,
                        trusted_candidate,
                        decision,
                        memory_id=memory_id,
                        current_version_id=version_id,
                    )
            elif decision.operation == "REVIEW":
                self._create_review_item(
                    connection,
                    locked_job,
                    trusted_candidate,
                    decision,
                    memory_id=memory_id,
                    current_version_id=version_id,
                )
            elif decision.operation != "IGNORE":
                raise MemoryCommitError(
                    f"unsupported operation: {decision.operation}"
                )

            if revision != state.current_revision:
                connection.execute(
                    """
                    UPDATE project_memory_state
                    SET current_revision = %(revision)s, updated_at = now()
                    WHERE user_id = %(user_id)s
                      AND project_id = %(project_id)s
                    """,
                    {
                        "revision": revision,
                        "user_id": locked_job.user_id,
                        "project_id": locked_job.project_id,
                    },
                )
            if (
                version_id is not None
                and decision.operation in {"INSERT", "SUPERSEDE"}
            ):
                self._insert_embedding(
                    connection,
                    locked_job,
                    version_id,
                    embedding=embedding,
                    model=embedding_model,
                    generation=embedding_generation,
                )
            self._finish_candidate(
                connection, locked_job, trusted_candidate, decision
            )
            self._advance_or_finish_job(
                connection,
                locked_job,
                commit_started_at=commit_started_at,
            )
            return CommitResult(
                memory_id=memory_id,
                version_id=version_id,
                project_revision=revision,
                operation=decision.operation,
            )

    def persist_extraction(
        self,
        job: MemoryJob,
        sources: Sequence[SourceContent],
        candidates: Sequence[MemoryCandidate],
    ) -> list[MemoryCandidate]:
        manifest = CurationJobRequest.model_validate(job.manifest)
        manifest_by_id = {
            item.source_id: item for item in manifest.sources
        }
        fetched_by_id = {source.source_id: source for source in sources}
        if (
            len(manifest_by_id) != len(manifest.sources)
            or len(fetched_by_id) != len(sources)
            or set(fetched_by_id) != set(manifest_by_id)
        ):
            raise MemoryCommitError(
                "fetched sources do not match accepted manifest"
            )
        source_ids = {
            source_id: self._source_uuid(job, source_id)
            for source_id in manifest_by_id
        }
        with self._database.transaction() as connection:
            lock_project_write(connection, job.user_id, job.project_id)
            self._lock_job(connection, job)
            for source_id, item in manifest_by_id.items():
                fetched = fetched_by_id[source_id]
                if (
                    fetched.content_hash != item.content_hash
                    or fetched.execution_id != job.execution_id
                ):
                    raise MemoryCommitError(
                        "fetched source identity does not match manifest"
                    )
                row = connection.execute(
                    """
                    INSERT INTO memory_sources (
                      id, user_id, project_id, source_type, execution_id,
                      logical_path, content_hash, observed_at,
                      authority_rank
                    ) VALUES (
                      %(id)s, %(user_id)s, %(project_id)s, %(source_type)s,
                      %(execution_id)s, %(logical_path)s, %(content_hash)s,
                      %(observed_at)s, %(authority_rank)s
                    )
                    ON CONFLICT (id) DO UPDATE SET id = EXCLUDED.id
                    WHERE memory_sources.user_id = EXCLUDED.user_id
                      AND memory_sources.project_id = EXCLUDED.project_id
                      AND memory_sources.source_type = EXCLUDED.source_type
                      AND memory_sources.execution_id = EXCLUDED.execution_id
                      AND memory_sources.logical_path IS NOT DISTINCT FROM
                          EXCLUDED.logical_path
                      AND memory_sources.content_hash = EXCLUDED.content_hash
                      AND memory_sources.observed_at = EXCLUDED.observed_at
                      AND memory_sources.authority_rank =
                          EXCLUDED.authority_rank
                    RETURNING id
                    """,
                    {
                        "id": source_ids[source_id],
                        "user_id": job.user_id,
                        "project_id": job.project_id,
                        "source_type": item.source_type,
                        "execution_id": job.execution_id,
                        "logical_path": item.logical_path,
                        "content_hash": item.content_hash,
                        "observed_at": item.observed_at,
                        "authority_rank": item.authority_rank,
                    },
                ).fetchone()
                if row is None:
                    raise MemoryCommitError(
                        "persisted source conflicts with manifest"
                    )

            for candidate in candidates:
                external_source_ids = tuple(
                    str(source_id) for source_id in candidate.source_ids
                )
                if (
                    not external_source_ids
                    or len(external_source_ids)
                    != len(set(external_source_ids))
                    or any(
                        source_id not in source_ids
                        for source_id in external_source_ids
                    )
                ):
                    raise MemoryCommitError(
                        "candidate source is not in accepted manifest"
                    )
                persisted_source_ids = tuple(
                    source_ids[source_id]
                    for source_id in external_source_ids
                )
                candidate_id = self._candidate_uuid(
                    job, candidate, persisted_source_ids
                )
                row = connection.execute(
                    """
                    INSERT INTO memory_candidates (
                      id, user_id, project_id, job_id, type, topic_key,
                      description, normalized_content, structured_value,
                      confidence, proposed_operation, status, execution_id
                    ) VALUES (
                      %(id)s, %(user_id)s, %(project_id)s, %(job_id)s,
                      %(type)s, %(topic_key)s, %(description)s,
                      %(content)s, %(structured_value)s, %(confidence)s,
                      'AUTO', 'pending', %(execution_id)s
                    )
                    ON CONFLICT (id) DO UPDATE SET id = EXCLUDED.id
                    WHERE memory_candidates.job_id = EXCLUDED.job_id
                      AND memory_candidates.user_id = EXCLUDED.user_id
                      AND memory_candidates.project_id = EXCLUDED.project_id
                      AND memory_candidates.type = EXCLUDED.type
                      AND memory_candidates.topic_key = EXCLUDED.topic_key
                      AND memory_candidates.description =
                          EXCLUDED.description
                      AND memory_candidates.normalized_content =
                          EXCLUDED.normalized_content
                      AND memory_candidates.structured_value =
                          EXCLUDED.structured_value
                      AND memory_candidates.confidence = EXCLUDED.confidence
                      AND memory_candidates.execution_id =
                          EXCLUDED.execution_id
                    RETURNING id
                    """,
                    {
                        "id": candidate_id,
                        "user_id": job.user_id,
                        "project_id": job.project_id,
                        "job_id": job.id,
                        "type": candidate.type,
                        "topic_key": candidate.topic_key,
                        "description": candidate.description,
                        "content": candidate.content,
                        "structured_value": Jsonb(
                            candidate.structured_value
                        ),
                        "confidence": candidate.confidence,
                        "execution_id": job.execution_id,
                    },
                ).fetchone()
                if row is None:
                    raise MemoryCommitError(
                        "persisted candidate conflicts with extraction"
                    )
                for order, source_id in enumerate(persisted_source_ids):
                    connection.execute(
                        """
                        INSERT INTO memory_candidate_sources (
                          user_id, project_id, candidate_id, source_id,
                          execution_id, source_order
                        ) VALUES (
                          %(user_id)s, %(project_id)s, %(candidate_id)s,
                          %(source_id)s, %(execution_id)s, %(source_order)s
                        )
                        ON CONFLICT (candidate_id, source_id) DO NOTHING
                        """,
                        {
                            "user_id": job.user_id,
                            "project_id": job.project_id,
                            "candidate_id": candidate_id,
                            "source_id": source_id,
                            "execution_id": job.execution_id,
                            "source_order": order,
                        },
                    )
            checkpoint = connection.execute(
                """
                UPDATE memory_jobs
                SET extraction_checkpoint = jsonb_build_object(
                      'schemaVersion', '1.0',
                      'candidateCount', %(candidate_count)s,
                      'completedAt', clock_timestamp()
                    ),
                    updated_at = now()
                WHERE id = %(job_id)s
                  AND user_id = %(user_id)s
                  AND project_id = %(project_id)s
                  AND status = 'processing'
                  AND lease_owner = %(lease_owner)s
                  AND lease_expires_at >= now()
                  AND extraction_checkpoint IS NULL
                RETURNING id
                """,
                {
                    "candidate_count": len(candidates),
                    "job_id": job.id,
                    "user_id": job.user_id,
                    "project_id": job.project_id,
                    "lease_owner": job.lease_owner,
                },
            ).fetchone()
            if checkpoint is None:
                raise MemoryCommitError(
                    "extraction checkpoint already exists or lease was lost"
                )
        return self.pending_candidates(job)

    def checkpointed_candidates(
        self,
        job: MemoryJob,
    ) -> list[MemoryCandidate] | None:
        with self._database.transaction() as connection:
            self._lock_job(connection, job)
            checkpoint = connection.execute(
                """
                SELECT extraction_checkpoint
                FROM memory_jobs
                WHERE id = %(job_id)s
                  AND user_id = %(user_id)s
                  AND project_id = %(project_id)s
                """,
                {
                    "job_id": job.id,
                    "user_id": job.user_id,
                    "project_id": job.project_id,
                },
            ).fetchone()
        if (
            checkpoint is None
            or checkpoint.extraction_checkpoint is None
        ):
            return None
        return self.pending_candidates(job)

    def pending_candidates(
        self,
        job: MemoryJob,
    ) -> list[MemoryCandidate]:
        with self._database.transaction() as connection:
            self._lock_job(connection, job)
            rows = connection.execute(
                """
                SELECT candidate.id, candidate.type, candidate.topic_key,
                       candidate.description, candidate.normalized_content,
                       candidate.structured_value, candidate.confidence,
                       candidate.execution_id,
                       array_agg(
                         association.source_id
                         ORDER BY association.source_order
                       ) AS source_ids,
                       max(source.authority_rank) AS authority_rank
                FROM memory_candidates AS candidate
                JOIN memory_candidate_sources AS association
                  ON association.candidate_id = candidate.id
                 AND association.user_id = candidate.user_id
                 AND association.project_id = candidate.project_id
                 AND association.execution_id = candidate.execution_id
                JOIN memory_sources AS source
                  ON source.id = association.source_id
                 AND source.user_id = association.user_id
                 AND source.project_id = association.project_id
                 AND source.execution_id = association.execution_id
                WHERE candidate.job_id = %(job_id)s
                  AND candidate.user_id = %(user_id)s
                  AND candidate.project_id = %(project_id)s
                  AND candidate.status = 'pending'
                GROUP BY candidate.id
                ORDER BY candidate.created_at, candidate.id
                """,
                {
                    "job_id": job.id,
                    "user_id": job.user_id,
                    "project_id": job.project_id,
                },
            ).fetchall()
        return [
            MemoryCandidate(
                id=row.id,
                job_id=job.id,
                user_id=job.user_id,
                project_id=job.project_id,
                type=row.type,
                topic_key=row.topic_key,
                description=row.description or "",
                content=row.normalized_content,
                structured_value=row.structured_value,
                confidence=row.confidence,
                authority_rank=row.authority_rank,
                source_ids=tuple(row.source_ids),
                execution_id=row.execution_id,
            )
            for row in rows
        ]

    def match_candidate(
        self,
        job: MemoryJob,
        candidate: MemoryCandidate,
        *,
        relation: MemoryRelation | None = None,
    ) -> MemoryMatch:
        if candidate.id is None:
            raise MemoryCommitError(
                "persisted candidate identity is required for matching"
            )
        with self._database.transaction() as connection:
            self._lock_job(connection, job)
            state = connection.execute(
                """
                SELECT current_revision
                FROM project_memory_state
                WHERE user_id = %(user_id)s
                  AND project_id = %(project_id)s
                """,
                {
                    "user_id": job.user_id,
                    "project_id": job.project_id,
                },
            ).fetchone()
            row = connection.execute(
                """
                SELECT version.id, version.content, version.authority_rank,
                       version.execution_id
                FROM memory_entries AS entry
                JOIN memory_versions AS version
                  ON version.id = entry.current_version_id
                 AND version.user_id = entry.user_id
                 AND version.project_id = entry.project_id
                WHERE entry.user_id = %(user_id)s
                  AND entry.project_id = %(project_id)s
                  AND entry.type = %(type)s
                  AND (
                    entry.topic_key = %(topic_key)s
                    OR (
                      %(type)s = 'feedback'
                      AND version.execution_id = %(execution_id)s
                    )
                  )
                ORDER BY (
                  version.execution_id = %(execution_id)s
                ) DESC NULLS LAST
                LIMIT 1
                """,
                {
                    "user_id": job.user_id,
                    "project_id": job.project_id,
                    "type": candidate.type,
                    "topic_key": candidate.topic_key,
                    "execution_id": candidate.execution_id,
                },
            ).fetchone()
        project_revision = (
            0 if state is None else state.current_revision
        )
        if row is None:
            return MemoryMatch(
                candidate_id=candidate.id,
                current_version_id=None,
                project_revision=project_revision,
                current=None,
                relation="none" if relation is None else relation,
            )
        current = MemoryVersion(
            content=row.content,
            authority_rank=row.authority_rank,
            execution_id=row.execution_id,
        )
        matched_relation: MemoryRelation = (
            relation
            if relation is not None
            else (
                "equivalent"
                if row.content.strip() == candidate.content.strip()
                else "contradicts"
            )
        )
        return MemoryMatch(
            candidate_id=candidate.id,
            current_version_id=row.id,
            project_revision=project_revision,
            current=current,
            relation=matched_relation,
        )

    @staticmethod
    def _source_uuid(job: MemoryJob, source_id: str) -> UUID:
        return uuid5(
            NAMESPACE_URL,
            (
                f"project-memory-source:{job.user_id}:{job.project_id}:"
                f"{job.execution_id}:{source_id}"
            ),
        )

    @staticmethod
    def _candidate_uuid(
        job: MemoryJob,
        candidate: MemoryCandidate,
        source_ids: tuple[UUID, ...],
    ) -> UUID:
        identity = json.dumps(
            {
                "type": candidate.type,
                "topicKey": candidate.topic_key,
                "description": candidate.description,
                "content": candidate.content,
                "structuredValue": candidate.structured_value,
                "confidence": candidate.confidence,
                "sourceIds": [str(source_id) for source_id in source_ids],
                "executionId": job.execution_id,
            },
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
        )
        return uuid5(job.id, identity)

    def get_entry(
        self, memory_id: UUID, user_id: str, project_id: str
    ) -> MemoryEntryRecord:
        with self._database.transaction() as connection:
            row = connection.execute(
                """
                SELECT id, user_id, project_id, type, topic_key, status,
                       current_version_id, importance, project_revision
                FROM memory_entries
                WHERE id = %(memory_id)s
                  AND user_id = %(user_id)s
                  AND project_id = %(project_id)s
                """,
                {
                    "memory_id": memory_id,
                    "user_id": user_id,
                    "project_id": project_id,
                },
            ).fetchone()
        if row is None:
            raise KeyError(memory_id)
        return MemoryEntryRecord(**row._asdict())

    def get_version(
        self, version_id: UUID, user_id: str, project_id: str
    ) -> MemoryVersionRecord:
        with self._database.transaction() as connection:
            row = connection.execute(
                """
                SELECT id, user_id, project_id, memory_id, version_no,
                       content, structured_value, confidence,
                       authority_rank, valid_from, valid_to,
                       supersedes_version_id, curator_version,
                       execution_id
                FROM memory_versions
                WHERE id = %(version_id)s
                  AND user_id = %(user_id)s
                  AND project_id = %(project_id)s
                """,
                {
                    "version_id": version_id,
                    "user_id": user_id,
                    "project_id": project_id,
                },
            ).fetchone()
        if row is None:
            raise KeyError(version_id)
        return MemoryVersionRecord(**row._asdict())

    @staticmethod
    def _validate_identity(
        job: MemoryJob, candidate: MemoryCandidate
    ) -> None:
        required = {
            "id": candidate.id,
            "job_id": candidate.job_id,
            "user_id": candidate.user_id,
            "project_id": candidate.project_id,
        }
        if any(value is None for value in required.values()):
            raise MemoryCommitError(
                "persisted candidate identity is required"
            )
        if (
            candidate.job_id != job.id
            or candidate.user_id != job.user_id
            or candidate.project_id != job.project_id
        ):
            raise MemoryCommitError(
                "candidate identity does not match job tenant"
            )

    @staticmethod
    def _lock_job(connection: Any, job: MemoryJob) -> Any:
        row = connection.execute(
            """
            SELECT id, user_id, project_id, execution_id,
                   curator_version, lease_owner
            FROM memory_jobs
            WHERE id = %(job_id)s
              AND user_id = %(user_id)s
              AND project_id = %(project_id)s
              AND status = 'processing'
              AND lease_owner = %(lease_owner)s
              AND lease_expires_at >= now()
            FOR UPDATE
            """,
            {
                "job_id": job.id,
                "user_id": job.user_id,
                "project_id": job.project_id,
                "lease_owner": job.lease_owner,
            },
        ).fetchone()
        if row is None:
            raise MemoryCommitError(
                "job is not actively leased for processing"
            )
        return row

    @staticmethod
    def _lock_candidate(
        connection: Any,
        job: MemoryJob,
        candidate: MemoryCandidate,
    ) -> Any:
        row = connection.execute(
            """
            SELECT id, type, topic_key, description, normalized_content,
                   structured_value, confidence, execution_id
            FROM memory_candidates
            WHERE id = %(candidate_id)s
              AND job_id = %(job_id)s
              AND user_id = %(user_id)s
              AND project_id = %(project_id)s
              AND status = 'pending'
            FOR UPDATE
            """,
            {
                "candidate_id": candidate.id,
                "job_id": job.id,
                "user_id": job.user_id,
                "project_id": job.project_id,
            },
        ).fetchone()
        if row is None:
            raise MemoryCommitError(
                "candidate is not pending for this job"
            )
        if (
            row.type != candidate.type
            or row.topic_key != candidate.topic_key
            or row.description != candidate.description
            or row.normalized_content != candidate.content
            or row.structured_value != candidate.structured_value
            or row.confidence != candidate.confidence
        ):
            raise MemoryCommitError(
                "candidate content does not match persisted candidate"
            )
        if (
            row.type == "feedback"
            and candidate.execution_id != row.execution_id
        ):
            raise MemoryCommitError(
                "candidate execution identity does not match persisted data"
            )
        return row

    @staticmethod
    def _lock_sources(
        connection: Any,
        locked_job: Any,
        locked_candidate: Any,
        candidate: MemoryCandidate,
    ) -> tuple[Any, ...]:
        rows = connection.execute(
            """
            SELECT source.id, source.authority_rank,
                   source.execution_id, association.source_order
            FROM memory_candidate_sources AS association
            JOIN memory_sources AS source
              ON source.id = association.source_id
             AND source.user_id = association.user_id
             AND source.project_id = association.project_id
             AND source.execution_id = association.execution_id
            WHERE association.candidate_id = %(candidate_id)s
              AND association.user_id = %(user_id)s
              AND association.project_id = %(project_id)s
              AND association.execution_id = %(execution_id)s
            ORDER BY association.source_order, source.id
            FOR UPDATE OF association, source
            """,
            {
                "candidate_id": locked_candidate.id,
                "user_id": locked_job.user_id,
                "project_id": locked_job.project_id,
                "execution_id": locked_candidate.execution_id,
            },
        ).fetchall()
        if not rows:
            raise MemoryCommitError(
                "persisted candidate source is required"
            )
        persisted_source_ids = tuple(row.id for row in rows)
        if candidate.source_ids != persisted_source_ids:
            raise MemoryCommitError(
                "candidate sources do not match persisted data"
            )
        if locked_candidate.execution_id != locked_job.execution_id:
            raise MemoryCommitError(
                "persisted candidate execution does not match its job"
            )
        if any(
            row.execution_id != locked_job.execution_id for row in rows
        ):
            raise MemoryCommitError(
                "candidate source execution does not match its job"
            )
        return tuple(rows)

    @staticmethod
    def _trusted_candidate(
        locked_job: Any,
        locked_candidate: Any,
        sources: tuple[Any, ...],
    ) -> MemoryCandidate:
        return MemoryCandidate(
            id=locked_candidate.id,
            job_id=locked_job.id,
            user_id=locked_job.user_id,
            project_id=locked_job.project_id,
            type=locked_candidate.type,
            topic_key=locked_candidate.topic_key,
            description=locked_candidate.description or "",
            content=locked_candidate.normalized_content,
            structured_value=locked_candidate.structured_value,
            confidence=locked_candidate.confidence,
            authority_rank=max(
                source.authority_rank for source in sources
            ),
            source_ids=tuple(source.id for source in sources),
            execution_id=locked_candidate.execution_id,
        )

    def _lock_project_state(
        self, connection: Any, job: MemoryJob
    ) -> Any:
        return connection.execute(
            """
            SELECT current_revision, embedding_generation
            FROM project_memory_state
            WHERE user_id = %(user_id)s AND project_id = %(project_id)s
            FOR UPDATE
            """,
            {"user_id": job.user_id, "project_id": job.project_id},
        ).fetchone()

    @staticmethod
    def _lock_entry(
        connection: Any,
        job: MemoryJob,
        candidate: MemoryCandidate,
    ) -> Any:
        return connection.execute(
            """
            SELECT entry.id, entry.current_version_id
            FROM memory_entries AS entry
            LEFT JOIN memory_versions AS version
              ON version.id = entry.current_version_id
             AND version.user_id = entry.user_id
             AND version.project_id = entry.project_id
            WHERE entry.user_id = %(user_id)s
              AND entry.project_id = %(project_id)s
              AND entry.type = %(type)s
              AND (
                entry.topic_key = %(topic_key)s
                OR (
                  %(type)s = 'feedback'
                  AND version.execution_id = %(execution_id)s
                )
              )
            ORDER BY (
              version.execution_id = %(execution_id)s
            ) DESC NULLS LAST
            LIMIT 1
            FOR UPDATE OF entry
            """,
            {
                "user_id": job.user_id,
                "project_id": job.project_id,
                "type": candidate.type,
                "topic_key": candidate.topic_key,
                "execution_id": candidate.execution_id,
            },
        ).fetchone()

    @staticmethod
    def _lock_current_version(
        connection: Any,
        job: MemoryJob,
        entry: Any | None,
    ) -> Any | None:
        if entry is None or entry.current_version_id is None:
            return None
        current = connection.execute(
            """
            SELECT *
            FROM memory_versions
            WHERE id = %(version_id)s
              AND user_id = %(user_id)s
              AND project_id = %(project_id)s
            FOR UPDATE
            """,
            {
                "version_id": entry.current_version_id,
                "user_id": job.user_id,
                "project_id": job.project_id,
            },
        ).fetchone()
        if current is None:
            raise MemoryCommitError(
                "current memory version does not exist"
            )
        return current

    @staticmethod
    def _insert_version(
        connection: Any,
        job: MemoryJob,
        candidate: MemoryCandidate,
        *,
        memory_id: UUID,
        version_id: UUID,
        version_no: int,
        supersedes_version_id: UUID | None,
    ) -> None:
        search_text = normalize_lexical_text(candidate.content)
        connection.execute(
            """
            INSERT INTO memory_versions (
              id, user_id, project_id, memory_id, version_no, content,
              structured_value, confidence, authority_rank, valid_from,
              supersedes_version_id, curator_version, search_text,
              lexical_document, execution_id
            ) VALUES (
              %(id)s, %(user_id)s, %(project_id)s, %(memory_id)s,
              %(version_no)s, %(content)s, %(structured_value)s,
              %(confidence)s, %(authority_rank)s, now(),
              %(supersedes_version_id)s, %(curator_version)s,
              %(search_text)s, to_tsvector('simple', %(search_text)s),
              %(execution_id)s
            )
            """,
            {
                "id": version_id,
                "user_id": job.user_id,
                "project_id": job.project_id,
                "memory_id": memory_id,
                "version_no": version_no,
                "content": candidate.content,
                "structured_value": Jsonb(candidate.structured_value),
                "confidence": candidate.confidence,
                "authority_rank": candidate.authority_rank,
                "supersedes_version_id": supersedes_version_id,
                "curator_version": job.curator_version,
                "search_text": search_text,
                "execution_id": (
                    candidate.execution_id
                    if candidate.type == "feedback"
                    else None
                ),
            },
        )

    @staticmethod
    def _link_sources(
        connection: Any,
        job: MemoryJob,
        version_id: UUID,
        source_ids: tuple[UUID, ...],
    ) -> None:
        for source_id in source_ids:
            connection.execute(
                """
                INSERT INTO memory_version_sources (
                  user_id, project_id, version_id, source_id
                ) VALUES (
                  %(user_id)s, %(project_id)s, %(version_id)s,
                  %(source_id)s
                )
                ON CONFLICT (version_id, source_id) DO NOTHING
                """,
                {
                    "user_id": job.user_id,
                    "project_id": job.project_id,
                    "version_id": version_id,
                    "source_id": source_id,
                },
            )

    @staticmethod
    def _insert_embedding(
        connection: Any,
        job: MemoryJob,
        version_id: UUID,
        *,
        embedding: Sequence[float] | None,
        model: str | None,
        generation: int | None,
    ) -> None:
        if embedding is None or model is None or generation is None:
            return
        if not embedding or not model or generation < 1:
            raise MemoryCommitError("invalid embedding metadata")
        connection.execute(
            """
            INSERT INTO memory_embeddings (
              id, user_id, project_id, version_id, generation,
              model, dimension, embedding
            ) VALUES (
              %(id)s, %(user_id)s, %(project_id)s, %(version_id)s,
              %(generation)s, %(model)s, %(dimension)s, %(embedding)s
            )
            ON CONFLICT (version_id, generation) DO NOTHING
            """,
            {
                "id": uuid4(),
                "user_id": job.user_id,
                "project_id": job.project_id,
                "version_id": version_id,
                "generation": generation,
                "model": model,
                "dimension": len(embedding),
                "embedding": list(embedding),
            },
        )

    @staticmethod
    def _validate_embedding_bundle(
        embedding: Sequence[float] | None,
        model: str | None,
        generation: int | None,
    ) -> bool:
        provided = (
            embedding is not None,
            model is not None,
            generation is not None,
        )
        if any(provided) and not all(provided):
            raise MemoryCommitError(
                "embedding vector, model, and generation are all-or-none"
            )
        if not all(provided):
            return False
        assert embedding is not None
        assert model is not None
        assert generation is not None
        if (
            not embedding
            or not model.strip()
            or generation < 1
            or any(not math.isfinite(float(value)) for value in embedding)
        ):
            raise MemoryCommitError("invalid embedding metadata")
        return True

    @staticmethod
    def _touch_entry(
        connection: Any,
        job: MemoryJob,
        memory_id: UUID,
        revision: int,
        *,
        status: str,
        current_version_id: UUID,
    ) -> None:
        connection.execute(
            """
            UPDATE memory_entries
            SET status = %(status)s,
                current_version_id = %(current_version_id)s,
                project_revision = %(revision)s,
                updated_at = now()
            WHERE id = %(memory_id)s
              AND user_id = %(user_id)s
              AND project_id = %(project_id)s
            """,
            {
                "status": status,
                "current_version_id": current_version_id,
                "revision": revision,
                "memory_id": memory_id,
                "user_id": job.user_id,
                "project_id": job.project_id,
            },
        )

    @staticmethod
    def _create_review_item(
        connection: Any,
        job: MemoryJob,
        candidate: MemoryCandidate,
        decision: CuratorDecision,
        *,
        memory_id: UUID | None,
        current_version_id: UUID | None,
    ) -> None:
        connection.execute(
            """
            INSERT INTO memory_review_items (
              id, user_id, project_id, memory_id, candidate_id,
              current_version_id, reason, evidence
            ) VALUES (
              %(id)s, %(user_id)s, %(project_id)s, %(memory_id)s,
              %(candidate_id)s, %(current_version_id)s, %(reason)s,
              %(evidence)s
            )
            """,
            {
                "id": uuid4(),
                "user_id": job.user_id,
                "project_id": job.project_id,
                "memory_id": memory_id,
                "candidate_id": candidate.id,
                "current_version_id": current_version_id,
                "reason": decision.reason,
                "evidence": Jsonb(
                    [str(source_id) for source_id in candidate.source_ids]
                ),
            },
        )

    @staticmethod
    def _finish_candidate(
        connection: Any,
        job: MemoryJob,
        candidate: MemoryCandidate,
        decision: CuratorDecision,
    ) -> None:
        status = {
            "INSERT": "accepted",
            "MERGE": "accepted",
            "SUPERSEDE": "accepted",
            "DISPUTE": "review",
            "REVIEW": "review",
            "IGNORE": "ignored",
        }[decision.operation]
        connection.execute(
            """
            UPDATE memory_candidates
            SET status = %(status)s,
                proposed_operation = %(decision)s,
                decision = %(decision)s,
                decision_reason = %(reason)s,
                decided_at = now()
            WHERE id = %(candidate_id)s
              AND job_id = %(job_id)s
              AND user_id = %(user_id)s
              AND project_id = %(project_id)s
            """,
            {
                "status": status,
                "decision": decision.operation,
                "reason": decision.reason,
                "candidate_id": candidate.id,
                "job_id": job.id,
                "user_id": job.user_id,
                "project_id": job.project_id,
            },
        )

    @staticmethod
    def _advance_or_finish_job(
        connection: Any,
        job: MemoryJob,
        *,
        commit_started_at: datetime | None = None,
    ) -> None:
        pending = connection.execute(
            """
            SELECT 1
            FROM memory_candidates
            WHERE job_id = %(job_id)s
              AND user_id = %(user_id)s
              AND project_id = %(project_id)s
              AND status = 'pending'
            LIMIT 1
            """,
            {
                "job_id": job.id,
                "user_id": job.user_id,
                "project_id": job.project_id,
            },
        ).fetchone()
        if pending is None:
            connection.execute(
                """
                UPDATE memory_jobs
                SET status = 'completed',
                    stage = 'completed',
                    stage_timings = CASE
                      WHEN CAST(
                        %(commit_started_at)s AS timestamptz
                      ) IS NULL
                      THEN stage_timings
                      ELSE stage_timings || jsonb_build_object(
                        'commit',
                        coalesce(
                          stage_timings -> 'commit', '{}'::jsonb
                        ) || jsonb_build_object(
                          'durationMs',
                          extract(
                            epoch FROM (
                              clock_timestamp() - CAST(
                                %(commit_started_at)s AS timestamptz
                              )
                            )
                          ) * 1000,
                          'completedAt', clock_timestamp()
                        )
                      )
                    END,
                    lease_owner = NULL,
                    lease_expires_at = NULL,
                    completed_at = now(),
                    updated_at = now()
                WHERE id = %(job_id)s
                  AND user_id = %(user_id)s
                  AND project_id = %(project_id)s
                  AND status = 'processing'
                """,
                {
                    "job_id": job.id,
                    "user_id": job.user_id,
                    "project_id": job.project_id,
                    "commit_started_at": commit_started_at,
                },
            )
        else:
            connection.execute(
                """
                UPDATE memory_jobs
                SET stage = 'commit', updated_at = now()
                WHERE id = %(job_id)s
                  AND user_id = %(user_id)s
                  AND project_id = %(project_id)s
                  AND status = 'processing'
                """,
                {
                    "job_id": job.id,
                    "user_id": job.user_id,
                    "project_id": job.project_id,
                },
            )
