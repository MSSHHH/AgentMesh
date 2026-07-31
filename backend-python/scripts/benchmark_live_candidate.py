"""Compare local legacy and Python HTTP/WebSocket latency against release budgets."""

from __future__ import annotations

import argparse
import asyncio
import json
import platform
import statistics
import sys
import time
import urllib.parse
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

import httpx
import websockets


@dataclass(frozen=True, slots=True)
class Target:
    name: str
    http: str
    websocket: str
    token: str
    project_id: str


def _percentile(samples: list[float], percentile: float) -> float:
    ordered = sorted(samples)
    index = min(len(ordered) - 1, max(0, round((len(ordered) - 1) * percentile)))
    return ordered[index]


def _prepare(name: str, http_base: str, websocket_base: str) -> Target:
    suffix = time.time_ns()
    with httpx.Client(base_url=http_base, timeout=15) as client:
        registration = client.post(
            "/auth/register",
            json={
                "email": f"perf-{name}-{suffix}@example.test",
                "username": f"perf-{name}-{suffix}",
                "password": "Performance-Pass-123!",
            },
        )
        registration.raise_for_status()
        token = str(registration.json()["accessToken"])
        project = client.post(
            "/api/projects",
            headers={"Authorization": f"Bearer {token}"},
            json={"name": f"Performance {name} project"},
        )
        project.raise_for_status()
        project_id = str(project.json()["project"]["id"])
    return Target(name, http_base, websocket_base, token, project_id)


def _http_benchmark(target: Target, *, samples: int, warmup: int) -> dict[str, Any]:
    cases: tuple[tuple[str, str, dict[str, str]], ...] = (
        ("health", "/health", {}),
        (
            "agent-list",
            "/api/agents",
            {"Authorization": f"Bearer {target.token}"},
        ),
    )
    output: dict[str, Any] = {}
    with httpx.Client(base_url=target.http, timeout=10) as client:
        for name, path, headers in cases:
            for _ in range(warmup):
                client.get(path, headers=headers).raise_for_status()
            latencies: list[float] = []
            failures = 0
            for _ in range(samples):
                started = time.perf_counter()
                response = client.get(path, headers=headers)
                latencies.append((time.perf_counter() - started) * 1000)
                failures += int(response.status_code >= 400)
            output[name] = {
                "samples": samples,
                "p50Ms": round(statistics.median(latencies), 3),
                "p95Ms": round(_percentile(latencies, 0.95), 3),
                "p99Ms": round(_percentile(latencies, 0.99), 3),
                "errorRate": failures / samples,
            }
    return output


async def _websocket_benchmark(
    target: Target,
    *,
    samples: int,
    warmup: int,
) -> dict[str, Any]:
    token = urllib.parse.quote(target.token, safe="")
    project_id = urllib.parse.quote(target.project_id, safe="")
    url = (
        f"{target.websocket.rstrip('/')}/?token={token}"
        f"&channel=workflow&projectId={project_id}"
    )
    latencies: list[float] = []
    failures = 0
    async with websockets.connect(url, open_timeout=10) as socket:
        connected = cast(dict[str, Any], json.loads(await socket.recv()))
        if connected.get("type") != "connected":
            raise RuntimeError(f"{target.name} did not emit connected envelope")
        for index in range(samples + warmup):
            started = time.perf_counter()
            await socket.send(json.dumps({"type": "ping"}))
            response = cast(dict[str, Any], json.loads(await socket.recv()))
            latency = (time.perf_counter() - started) * 1000
            if index >= warmup:
                latencies.append(latency)
                failures += int(response.get("type") != "pong")
    return {
        "samples": samples,
        "p50Ms": round(statistics.median(latencies), 3),
        "p95Ms": round(_percentile(latencies, 0.95), 3),
        "p99Ms": round(_percentile(latencies, 0.99), 3),
        "errorRate": failures / samples,
    }


def _evaluate(candidate: dict[str, Any], legacy: dict[str, Any]) -> list[dict[str, Any]]:
    gates: list[dict[str, Any]] = []
    for case in ("health", "agent-list"):
        candidate_case = candidate["http"][case]
        legacy_case = legacy["http"][case]
        p95_limit = min(250.0, legacy_case["p95Ms"] * 1.2)
        p99_limit = min(500.0, legacy_case["p99Ms"] * 1.3)
        gates.extend(
            [
                {
                    "metric": f"http.{case}.p95",
                    "actualMs": candidate_case["p95Ms"],
                    "limitMs": round(p95_limit, 3),
                    "passed": candidate_case["p95Ms"] <= p95_limit,
                },
                {
                    "metric": f"http.{case}.p99",
                    "actualMs": candidate_case["p99Ms"],
                    "limitMs": round(p99_limit, 3),
                    "passed": candidate_case["p99Ms"] <= p99_limit,
                },
                {
                    "metric": f"http.{case}.error-rate",
                    "actual": candidate_case["errorRate"],
                    "limit": 0.005,
                    "passed": candidate_case["errorRate"] < 0.005,
                },
            ]
        )
    gates.extend(
        [
            {
                "metric": "websocket.p95",
                "actualMs": candidate["websocket"]["p95Ms"],
                "limitMs": 200.0,
                "passed": candidate["websocket"]["p95Ms"] <= 200.0,
            },
            {
                "metric": "websocket.p99",
                "actualMs": candidate["websocket"]["p99Ms"],
                "limitMs": 1000.0,
                "passed": candidate["websocket"]["p99Ms"] <= 1000.0,
            },
        ]
    )
    return gates


async def _run(args: argparse.Namespace) -> dict[str, Any]:
    candidate_target = _prepare("python", args.candidate_http, args.candidate_ws)
    legacy_target = _prepare("legacy", args.legacy_http, args.legacy_ws)
    candidate = {
        "http": _http_benchmark(candidate_target, samples=args.samples, warmup=args.warmup),
        "websocket": await _websocket_benchmark(
            candidate_target, samples=args.samples, warmup=args.warmup
        ),
    }
    legacy = {
        "http": _http_benchmark(legacy_target, samples=args.samples, warmup=args.warmup),
        "websocket": await _websocket_benchmark(
            legacy_target, samples=args.samples, warmup=args.warmup
        ),
    }
    gates = _evaluate(candidate, legacy)
    return {
        "generatedAt": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "environment": {
            "platform": platform.platform(),
            "python": platform.python_version(),
            "samples": args.samples,
            "warmup": args.warmup,
            "scope": "local loopback rehearsal; production-shaped gates remain required",
        },
        "candidate": candidate,
        "legacy": legacy,
        "gates": gates,
        "summary": {
            "gates": len(gates),
            "passed": sum(bool(gate["passed"]) for gate in gates),
            "failed": sum(not bool(gate["passed"]) for gate in gates),
        },
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate-http", default="http://127.0.0.1:3002")
    parser.add_argument("--candidate-ws", default="ws://127.0.0.1:3003")
    parser.add_argument("--legacy-http", default="http://127.0.0.1:3102")
    parser.add_argument("--legacy-ws", default="ws://127.0.0.1:3103")
    parser.add_argument("--samples", type=int, default=100)
    parser.add_argument("--warmup", type=int, default=10)
    parser.add_argument(
        "--report",
        type=Path,
        default=Path("../migration/python-adk2/evidence/local-performance.json"),
    )
    args = parser.parse_args()
    report = asyncio.run(_run(args))
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2) + "\n")
    sys.stdout.write(json.dumps(report["summary"], indent=2) + "\n")
    return 0 if report["summary"]["failed"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
