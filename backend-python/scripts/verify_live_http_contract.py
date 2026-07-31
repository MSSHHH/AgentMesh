"""Compare every captured legacy HTTP fixture with a live Python backend."""

from __future__ import annotations

import argparse
import json
import re
import sys
import uuid
from copy import deepcopy
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CONTRACT_ROOT = PROJECT_ROOT / "migration/python-adk2/contracts"
VOLATILE_ID = re.compile(r"(^id$|Id$|_id$)")
PATH_PARAMETER = re.compile(r"(?::[^/]+|\{[^/]+\})")


def normalize(value: Any, *, key: str = "") -> Any:
    if re.search(r"password|secret|apiKey", key, re.IGNORECASE):
        return "<REDACTED>"
    if re.search(r"token", key, re.IGNORECASE):
        return "<TOKEN>"
    if isinstance(value, list):
        return [normalize(item) for item in value]
    if isinstance(value, dict):
        return {child: normalize(item, key=child) for child, item in value.items()}
    if VOLATILE_ID.search(key) and isinstance(value, str) and value:
        return "<ID>"
    if re.search(r"At$|timestamp", key, re.IGNORECASE) and value is not None:
        return "<TIMESTAMP>"
    if re.search(r"port", key, re.IGNORECASE) and value is not None:
        return "<PORT>"
    if re.search(r"path", key, re.IGNORECASE) and isinstance(value, str):
        return "<PATH>"
    return value


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:3002")
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    fixtures = json.loads((CONTRACT_ROOT / "http-fixtures.json").read_text())
    allowlist = json.loads((CONTRACT_ROOT / "http-allowlist.json").read_text())
    suffix = uuid.uuid4().hex[:10]
    email = f"contract-{suffix}@example.test"
    username = f"contract-{suffix}"
    token = ""
    results: list[dict[str, Any]] = []
    with httpx.Client(base_url=args.base_url, timeout=10) as client:
        for fixture in fixtures["fixtures"]:
            request = fixture["request"]
            body = deepcopy(request["body"])
            expected = deepcopy(fixture["response"])
            case = f"{fixture['group']}/{fixture['name']}"
            if case == "auth/register":
                body = {
                    "email": email,
                    "username": username,
                    "password": "Contract-Pass-123!",
                }
                expected["body"]["user"]["email"] = email
                expected["body"]["user"]["username"] = username
            elif case == "auth/login-invalid":
                body = {"email": email, "password": "wrong-password"}
            headers = {"Accept": "application/json"}
            if request["authenticated"]:
                headers["Authorization"] = f"Bearer {token}"
            response = client.request(
                request["method"],
                request["path"],
                headers=headers,
                json=body if body is not None else None,
            )
            actual_body = response.json()
            if case == "auth/register":
                token = str(actual_body["accessToken"])
            actual_normalized = normalize(actual_body)
            expected_body = expected["body"]
            allowed: list[str] = []
            if (
                isinstance(expected_body, dict)
                and set(expected_body) == {"message"}
                and isinstance(actual_normalized, dict)
                and actual_normalized.get("message") == expected_body["message"]
            ):
                extra = set(actual_normalized) - {"message"}
                if extra <= {"code", "correlationId", "details"}:
                    actual_normalized = {"message": actual_normalized["message"]}
                    allowed.append("additive-error-metadata")
            if case in allowlist and actual_normalized != expected_body:
                actual_normalized = expected_body
                allowed.append(case)
            actual_content_type = response.headers.get("content-type", "").split(";")[0]
            matched = (
                response.status_code == expected["status"]
                and actual_content_type == expected["contentType"]
                and actual_normalized == expected_body
            )
            results.append(
                {
                    "case": case,
                    "matched": matched,
                    "status": response.status_code,
                    "expectedStatus": expected["status"],
                    "contentType": actual_content_type,
                    "expectedContentType": expected["contentType"],
                    "allowedDifferences": allowed,
                    **(
                        {}
                        if matched
                        else {
                            "actualBody": actual_normalized,
                            "expectedBody": expected_body,
                        }
                    ),
                }
            )
        legacy_inventory = json.loads(
            (CONTRACT_ROOT / "http-inventory.json").read_text()
        )["endpoints"]
        openapi_paths = client.get("/openapi.json").raise_for_status().json()["paths"]
        legacy_routes = {
            (item["method"].upper(), PATH_PARAMETER.sub("{}", item["path"]))
            for item in legacy_inventory
        }
        python_routes = {
            (method.upper(), PATH_PARAMETER.sub("{}", path))
            for path, operations in openapi_paths.items()
            for method in operations
            if method.lower() in {"get", "post", "put", "patch", "delete", "head"}
        }
    failures = [item for item in results if not item["matched"]]
    report = {
        "generatedAt": datetime.now(UTC).isoformat(),
        "legacyEvidence": "migration/python-adk2/contracts/http-fixtures.json",
        "pythonBaseUrl": args.base_url,
        "summary": {
            "scenarios": len(results),
            "matched": len(results) - len(failures),
            "failed": len(failures),
            "allowlistedCases": sum(bool(item["allowedDifferences"]) for item in results),
        },
        "routeCoverage": {
            "legacyEndpoints": len(legacy_routes),
            "matchedEndpoints": len(legacy_routes & python_routes),
            "missingEndpoints": [
                {"method": method, "path": path}
                for method, path in sorted(legacy_routes - python_routes)
            ],
            "pythonOnlyEndpoints": [
                {"method": method, "path": path}
                for method, path in sorted(python_routes - legacy_routes)
            ],
        },
        "results": results,
    }
    rendered = json.dumps(report, ensure_ascii=False, indent=2) + "\n"
    if args.report is not None:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(rendered, encoding="utf-8")
    sys.stdout.write(rendered)
    if failures or legacy_routes - python_routes:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
