from __future__ import annotations

import asyncio
import logging
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI

from .api import router
from .provider import VastAiProvider
from .service import OrchestratorService
from .store import SqliteStore

LOGGER = logging.getLogger(__name__)


def create_app(
    *,
    database_path: str | None = None,
    vast_api_key: str | None = None,
    lease_seconds: int | None = None,
) -> FastAPI:
    store = SqliteStore(
        database_path
        or os.environ.get("ORCHESTRATOR_DATABASE_PATH", "/var/lib/ati-worker-orchestrator/state.db")
    )
    vast = VastAiProvider(
        vast_api_key if vast_api_key is not None else os.environ.get("VAST_API_KEY")
    )
    orchestrator = OrchestratorService(
        store,
        vast,
        lease_seconds=(
            lease_seconds
            if lease_seconds is not None
            else int(os.environ.get("ORCHESTRATOR_LEASE_SECONDS", "90"))
        ),
    )
    orchestrator.seed_default_images()
    orchestrator.migrate_worker_image_bindings()

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        await orchestrator.reap_expired_leases()

        async def reaper() -> None:
            while True:
                await asyncio.sleep(15)
                await orchestrator.reap_expired_leases()
                await orchestrator.reap_stale_workers(
                    int(os.environ.get("ORCHESTRATOR_WORKER_STALE_SECONDS", "90"))
                )

        task = asyncio.create_task(reaper())
        provider_task: asyncio.Task[None] | None = None
        if orchestrator.vast.enabled:
            async def provider_reconciler() -> None:
                interval = max(
                    30,
                    int(os.environ.get("ORCHESTRATOR_PROVIDER_RECONCILE_SECONDS", "60")),
                )
                while True:
                    await asyncio.sleep(interval)
                    try:
                        await orchestrator.reconcile_vast_containers()
                    except Exception:
                        LOGGER.exception("Vast container reconciliation failed")

            provider_task = asyncio.create_task(provider_reconciler())
        try:
            yield
        finally:
            task.cancel()
            if provider_task is not None:
                provider_task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            if provider_task is not None:
                try:
                    await provider_task
                except asyncio.CancelledError:
                    pass

    app = FastAPI(
        title="ATI Worker Orchestrator",
        version="0.1.0",
        docs_url="/docs",
        redoc_url=None,
        lifespan=lifespan,
    )
    app.state.orchestrator = orchestrator
    app.include_router(router)

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok", "service": "ati-worker-orchestrator"}

    return app
