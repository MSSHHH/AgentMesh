"""Low-cardinality Prometheus metrics for platform roles."""

import asyncio
from collections import Counter
from time import monotonic
from typing import Any

from fastapi import FastAPI
from fastapi.responses import PlainTextResponse
from sqlalchemy import text

from shrimpcrab.memory.metrics import REGISTRY
from shrimpcrab.persistence.database import Database


class HttpMetricsMiddleware:
    def __init__(self, app: Any, *, counters: Counter[str]) -> None:
        self.app = app
        self.counters = counters

    async def __call__(
        self,
        scope: dict[str, Any],
        receive: Any,
        send: Any,
    ) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        started = monotonic()
        status_code = 500

        async def tracked_send(message: dict[str, Any]) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = int(message["status"])
            await send(message)

        try:
            await self.app(scope, receive, tracked_send)
        finally:
            family = f"{status_code // 100}xx"
            self.counters[f"http_requests_total:{family}"] += 1
            self.counters["http_request_duration_ms_sum"] += int(
                (monotonic() - started) * 1000
            )


def install_platform_metrics(
    app: FastAPI,
    *,
    database: Database | None,
    role: str,
) -> None:
    counters: Counter[str] = Counter()
    app.add_middleware(HttpMetricsMiddleware, counters=counters)

    @app.get("/metrics", include_in_schema=False)
    async def metrics() -> PlainTextResponse:
        values: dict[str, float] = {}
        if database is not None:
            try:
                async with asyncio.timeout(1.5), database.session() as session:
                    row = (
                        await session.execute(
                            text(
                                """
                                SELECT
                                  count(*) FILTER (
                                    WHERE status IN ('queued', 'retry')
                                  ) AS queued,
                                  coalesce(
                                    extract(epoch FROM (
                                      now() - min(available_at) FILTER (
                                        WHERE status IN ('queued', 'retry')
                                      )
                                    )),
                                    0
                                  ) AS oldest_age,
                                  count(*) FILTER (
                                    WHERE status = 'leased'
                                      AND lease_expires_at < now()
                                  ) AS expired
                                FROM workflow_runtime.background_jobs
                                """
                            )
                        )
                    ).one()
                    values["shrimpcrab_jobs_queued"] = float(row.queued)
                    values["shrimpcrab_job_oldest_age_seconds"] = float(
                        row.oldest_age
                    )
                    values["shrimpcrab_leases_expired"] = float(row.expired)
                    values["shrimpcrab_process_orphans"] = float(
                        await session.scalar(
                            text(
                                "SELECT count(*) FROM "
                                "workflow_runtime.workflow_attempts "
                                "WHERE orphaned = true"
                            )
                        )
                        or 0
                    )
                    values["shrimpcrab_event_replay_lag"] = float(
                        await session.scalar(
                            text(
                                """
                                SELECT coalesce(max(lag), 0) FROM (
                                  SELECT max(sequence) - min(sequence) AS lag
                                  FROM workflow_runtime.workflow_events
                                  GROUP BY execution_id
                                ) AS stream_lag
                                """
                            )
                        )
                        or 0
                    )
            except Exception:
                counters["metrics_database_errors_total"] += 1
            pool: Any = database.engine.pool
            values["shrimpcrab_database_pool_checked_out"] = float(
                pool.checkedout()
            )
            values["shrimpcrab_database_pool_size"] = float(pool.size())
        lines = [
            f'shrimpcrab_role_info{{role="{role}"}} 1',
            (
                f'shrimpcrab_worker_up{{role="{role}"}} '
                f"{1 if role.endswith('-worker') else 0}"
            ),
            *(
                f'shrimpcrab_http_requests_total{{status_family="{key.rsplit(":", 1)[1]}"}} {value}'
                for key, value in sorted(counters.items())
                if key.startswith("http_requests_total:")
            ),
            *(
                f"{key} {value}"
                for key, value in sorted(values.items())
            ),
            (
                "shrimpcrab_metrics_database_errors_total "
                f"{counters['metrics_database_errors_total']}"
            ),
            (
                "shrimpcrab_storage_failures_total "
                f"{counters['storage_failures_total']}"
            ),
        ]
        if role == "memory-worker":
            lines.append(REGISTRY.render().rstrip())
        return PlainTextResponse(
            "\n".join(lines) + "\n",
            media_type="text/plain; version=0.0.4",
        )
