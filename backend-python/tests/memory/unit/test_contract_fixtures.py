import json
from pathlib import Path

import pytest
from pydantic import ValidationError

from shrimpcrab.memory.contracts import (
    CurationJobInspectionRequest,
    CurationJobRequest,
    MemorySearchRequest,
    MemorySearchResponse,
    ReviewListResponse,
    ReviewResolutionRequest,
    curation_job_idempotency_key,
)


FIXTURES_DIR = (
    Path(__file__).resolve().parents[3]
    / "contracts"
    / "project-memory"
    / "v1"
    / "fixtures"
)
FIXTURE_PATH = FIXTURES_DIR / "curation-job-request.json"
SEARCH_RESPONSE_PATH = FIXTURES_DIR / "search-response.json"


def test_curation_fixture_matches_pydantic_contract() -> None:
    payload = json.loads(FIXTURE_PATH.read_text())
    request = CurationJobRequest.model_validate(payload)
    assert request.execution_status == "succeeded"
    assert request.workflow_completed_at.isoformat().startswith(
        "2026-07-26T10:05:00"
    )
    assert request.sources[0].authority_rank == 80
    assert request.sources[0].content_size_bytes == 1024
    assert request.total_content_size_bytes == 1024


def test_curation_rejects_source_larger_than_one_mebibyte() -> None:
    payload = json.loads(FIXTURE_PATH.read_text())
    payload["sources"][0]["contentSizeBytes"] = 1_048_577

    with pytest.raises(ValidationError):
        CurationJobRequest.model_validate(payload)


def test_curation_rejects_sources_larger_than_ten_mebibytes_in_aggregate() -> None:
    payload = json.loads(FIXTURE_PATH.read_text())
    source = payload["sources"][0]
    source["contentSizeBytes"] = 1_048_576
    payload["sources"] = [
        source | {"sourceId": f"source_doc_{index}"} for index in range(10)
    ] + [source | {"sourceId": "source_doc_10", "contentSizeBytes": 1}]

    with pytest.raises(ValidationError):
        CurationJobRequest.model_validate(payload)


def test_curation_rejects_declared_total_larger_than_ten_mebibytes() -> None:
    payload = json.loads(FIXTURE_PATH.read_text())
    payload["totalContentSizeBytes"] = 10_485_761

    with pytest.raises(ValidationError):
        CurationJobRequest.model_validate(payload)


def test_curation_rejects_declared_total_that_does_not_match_item_sum() -> None:
    payload = json.loads(FIXTURE_PATH.read_text())
    payload["totalContentSizeBytes"] = 1_025

    with pytest.raises(ValidationError):
        CurationJobRequest.model_validate(payload)


def test_curation_fixture_derives_the_documented_idempotency_key() -> None:
    request = CurationJobRequest.model_validate(json.loads(FIXTURE_PATH.read_text()))

    assert curation_job_idempotency_key(request) == "project_contract:wf_contract:curator-v1"


def test_job_inspection_requires_user_and_project_scope() -> None:
    request = CurationJobInspectionRequest.model_validate(
        {"userId": "user_contract", "projectId": "project_contract"}
    )
    assert request.user_id == "user_contract"
    assert request.project_id == "project_contract"

    with pytest.raises(ValidationError):
        CurationJobInspectionRequest.model_validate({"userId": "user_contract"})


def test_search_response_requires_version_and_source() -> None:
    payload = json.loads(SEARCH_RESPONSE_PATH.read_text())
    response = MemorySearchResponse.model_validate(payload)
    assert response.results[0].version_id == "memv_contract_1"
    assert response.results[0].sources[0].content_hash.startswith("sha256:")
    assert response.metadata.selected_version_ids == ["memv_contract_1"]
    assert response.metadata.packed_token_count == 11


def test_search_request_rejects_duplicate_memory_types() -> None:
    payload = json.loads((FIXTURES_DIR / "search-request.json").read_text())
    payload["types"] = ["semantic", "semantic"]

    with pytest.raises(ValidationError):
        MemorySearchRequest.model_validate(payload)


@pytest.mark.parametrize(
    "required_field",
    ["availableInputTokens", "targetModel"],
)
def test_search_request_requires_server_budget_and_tokenizer_inputs(
    required_field: str,
) -> None:
    payload = json.loads((FIXTURES_DIR / "search-request.json").read_text())
    del payload[required_field]

    with pytest.raises(ValidationError):
        MemorySearchRequest.model_validate(payload)


def test_review_correction_requires_nonempty_correction_text() -> None:
    with pytest.raises(ValidationError):
        ReviewResolutionRequest.model_validate(
            {
                "userId": "user_contract",
                "projectId": "project_contract",
                "resolution": "correct",
                "correction": " ",
            }
        )


def test_review_list_rejects_more_than_one_hundred_items() -> None:
    item = {
        "reviewId": "review-contract",
        "userId": "user-contract",
        "projectId": "project-contract",
        "memoryId": None,
        "reason": "authority conflict",
        "status": "pending",
        "candidate": {
            "candidateId": "candidate-contract",
            "type": "semantic",
            "topicKey": "database",
            "content": "Use PostgreSQL.",
            "confidence": 0.8,
            "sources": [
                {
                    "sourceId": "source-contract",
                    "sourceType": "project_document",
                    "logicalPath": "architecture.md",
                    "contentHash": f"sha256:{'a' * 64}",
                    "evidenceExcerpt": "Use PostgreSQL.",
                }
            ],
        },
        "currentVersion": None,
        "createdAt": "2026-07-26T00:00:00Z",
        "resolvedAt": None,
        "resolvedByUserId": None,
        "resolution": None,
        "resolutionReason": None,
    }

    with pytest.raises(ValidationError):
        ReviewListResponse.model_validate(
            {
                "projectRevision": 4,
                "items": [item] * 101,
                "nextOffset": None,
            }
        )
