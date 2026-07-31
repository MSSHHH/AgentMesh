from __future__ import annotations

from fastapi.testclient import TestClient

from shrimpcrab.memory.contracts import curation_job_idempotency_key
from shrimpcrab.memory.main import create_app


def test_duplicate_job_request_returns_original_job(
    job_repo, curation_request
) -> None:
    client = TestClient(
        create_app(
            job_repository=job_repo,
            service_token="test-service-token",
        )
    )
    headers = {
        "Authorization": "Bearer test-service-token",
        "Idempotency-Key": curation_job_idempotency_key(curation_request),
    }
    payload = curation_request.model_dump(mode="json", by_alias=True)

    first = client.post(
        "/internal/v1/curation-jobs", json=payload, headers=headers
    )
    second = client.post(
        "/internal/v1/curation-jobs", json=payload, headers=headers
    )

    assert first.status_code == 202
    assert second.status_code == 202
    assert first.json()["jobId"] == second.json()["jobId"]
    assert first.json()["status"] == "pending"
    assert first.json()["userId"] == curation_request.user_id
    assert first.json()["projectId"] == curation_request.project_id
    assert first.json()["executionId"] == curation_request.execution_id
    assert first.json()["curatorVersion"] == curation_request.curator_version


def test_job_api_requires_exact_bearer_token(
    job_repo, curation_request
) -> None:
    client = TestClient(
        create_app(
            job_repository=job_repo,
            service_token="test-service-token",
        )
    )
    payload = curation_request.model_dump(mode="json", by_alias=True)
    idempotency_key = curation_job_idempotency_key(curation_request)

    missing = client.post(
        "/internal/v1/curation-jobs",
        json=payload,
        headers={"Idempotency-Key": idempotency_key},
    )
    incorrect = client.post(
        "/internal/v1/curation-jobs",
        json=payload,
        headers={
            "Authorization": "Bearer wrong-token",
            "Idempotency-Key": idempotency_key,
        },
    )

    assert missing.status_code == 401
    assert incorrect.status_code == 401


def test_job_api_rejects_idempotency_key_body_mismatch(
    job_repo, curation_request
) -> None:
    client = TestClient(
        create_app(
            job_repository=job_repo,
            service_token="test-service-token",
        )
    )

    response = client.post(
        "/internal/v1/curation-jobs",
        json=curation_request.model_dump(mode="json", by_alias=True),
        headers={
            "Authorization": "Bearer test-service-token",
            "Idempotency-Key": "other-project:other-execution:curator-v1",
        },
    )

    assert response.status_code == 409


def test_job_status_lookup_is_tenant_scoped(
    job_repo, curation_request
) -> None:
    client = TestClient(
        create_app(
            job_repository=job_repo,
            service_token="test-service-token",
        )
    )
    headers = {
        "Authorization": "Bearer test-service-token",
        "Idempotency-Key": curation_job_idempotency_key(curation_request),
    }
    accepted = client.post(
        "/internal/v1/curation-jobs",
        json=curation_request.model_dump(mode="json", by_alias=True),
        headers=headers,
    ).json()

    found = client.get(
        f"/internal/v1/curation-jobs/{accepted['jobId']}",
        params={
            "userId": curation_request.user_id,
            "projectId": curation_request.project_id,
        },
        headers={"Authorization": "Bearer test-service-token"},
    )
    wrong_tenant = client.get(
        f"/internal/v1/curation-jobs/{accepted['jobId']}",
        params={"userId": "other-user", "projectId": "other-project"},
        headers={"Authorization": "Bearer test-service-token"},
    )

    assert found.status_code == 200
    assert found.json() == accepted
    assert wrong_tenant.status_code == 404


def test_authentication_precedes_all_request_validation(
    job_repo, curation_request
) -> None:
    client = TestClient(
        create_app(
            job_repository=job_repo,
            service_token="test-service-token",
        )
    )

    malformed_body = client.post(
        "/internal/v1/curation-jobs",
        json={"schemaVersion": "not-the-contract"},
    )
    missing_idempotency_key = client.post(
        "/internal/v1/curation-jobs",
        json=curation_request.model_dump(mode="json", by_alias=True),
    )
    invalid_job_id = client.get(
        "/internal/v1/curation-jobs/not-a-uuid",
        params={
            "userId": curation_request.user_id,
            "projectId": curation_request.project_id,
        },
    )

    assert malformed_body.status_code == 401
    assert missing_idempotency_key.status_code == 401
    assert invalid_job_id.status_code == 401


def test_authentication_precedes_malformed_json_decoding(
    job_repo,
) -> None:
    client = TestClient(
        create_app(
            job_repository=job_repo,
            service_token="test-service-token",
        )
    )
    json_headers = {"Content-Type": "application/json"}

    missing = client.post(
        "/internal/v1/curation-jobs",
        content="{",
        headers=json_headers,
    )
    incorrect = client.post(
        "/internal/v1/curation-jobs",
        content="{",
        headers={
            **json_headers,
            "Authorization": "Bearer wrong-token",
        },
    )
    authenticated = client.post(
        "/internal/v1/curation-jobs",
        content="{",
        headers={
            **json_headers,
            "Authorization": "Bearer test-service-token",
        },
    )

    assert missing.status_code == 401
    assert incorrect.status_code == 401
    assert missing.json() == {"detail": "Unauthorized"}
    assert incorrect.json() == {"detail": "Unauthorized"}
    assert authenticated.status_code == 422
