"""Liveness and readiness endpoints for the Project Memory service."""

from fastapi import APIRouter, Request, Response, status

from shrimpcrab.memory.config import SERVICE_NAME


health_router = APIRouter()


@health_router.get("/health")
def health(request: Request, response: Response) -> dict[str, object]:
    return _readiness(request, response)


@health_router.get("/ready")
def ready(request: Request, response: Response) -> dict[str, object]:
    return _readiness(request, response)


@health_router.get("/live")
def live() -> dict[str, str]:
    return {"status": "alive", "service": SERVICE_NAME}


def _readiness(request: Request, response: Response) -> dict[str, object]:
    readiness = getattr(request.app.state, "readiness", None)
    if readiness is None:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        return {
            "status": "not_ready",
            "service": SERVICE_NAME,
            "checks": {"readiness": "failed"},
        }
    checks = readiness.check()
    ready = bool(checks) and all(
        result == "ok" for result in checks.values()
    )
    if not ready:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
    return {
        "status": "ok" if ready else "not_ready",
        "service": SERVICE_NAME,
        "checks": checks,
    }
