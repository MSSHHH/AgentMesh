"""Durable workflow model and bounded state-packing unit tests."""

import pytest

from shrimpcrab.persistence.models import Base
from shrimpcrab.workflow.runtime import RuntimeStatePacker


@pytest.mark.unit
def test_workflow_runtime_registers_all_authoritative_tables() -> None:
    tables = {
        table.name for table in Base.metadata.tables.values() if table.schema == "workflow_runtime"
    }
    assert {
        "workflow_definition_snapshots",
        "workflow_executions",
        "workflow_activations",
        "workflow_attempts",
        "workflow_checkpoints",
        "workflow_interrupts",
        "workflow_pending_messages",
        "workflow_events",
        "workflow_artifact_references",
        "workflow_idempotency_records",
    } <= tables


@pytest.mark.unit
def test_state_packer_is_bounded_and_retains_artifact_references() -> None:
    packer = RuntimeStatePacker(max_bytes=1200, max_upstream_results=3)
    packed = packer.pack(
        task={"prompt": "build"},
        upstream_results=[{"text": "x" * 400} for _ in range(5)],
        memory_context=[{"text": "m" * 400} for _ in range(5)],
        artifact_references=[{"objectId": "object-1", "sha256": "a" * 64}],
    )
    assert packed.encoded_bytes <= 1200
    assert packed.context["artifactReferences"] == [{"objectId": "object-1", "sha256": "a" * 64}]
    assert packed.dropped_keys


@pytest.mark.unit
def test_state_packer_rejects_oversized_authoritative_input() -> None:
    with pytest.raises(ValueError, match="exceed runtime context budget"):
        RuntimeStatePacker(max_bytes=1024).pack(
            task={"prompt": "x" * 2000},
            upstream_results=[],
            memory_context=[],
            artifact_references=[],
        )
