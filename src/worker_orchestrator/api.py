from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Header, HTTPException, Query, Request, Response, status

from .contracts import (
    ImageTemplateWrite,
    TaskCompletion,
    TaskLogAppend,
    TaskSpec,
    TaskStart,
    TaskState,
    VastContainerCreate,
    VastOfferSearch,
    WorkerHeartbeat,
    WorkerRegistration,
    WorkerState,
)
from .service import OrchestratorConflict, OrchestratorNotFound, OrchestratorService

router = APIRouter(prefix="/v1")


def service(request: Request) -> OrchestratorService:
    return request.app.state.orchestrator


def key(value: str | None) -> str:
    normalized = str(value or "").strip()
    if not normalized or len(normalized) > 191:
        raise HTTPException(status_code=428, detail="Idempotency-Key is required")
    return normalized


def translate(error: Exception) -> HTTPException:
    if isinstance(error, OrchestratorNotFound):
        return HTTPException(status_code=404, detail=str(error))
    if isinstance(error, OrchestratorConflict):
        return HTTPException(status_code=409, detail=str(error))
    return HTTPException(status_code=503, detail=str(error))


@router.get("/tasks")
async def list_tasks(
    request: Request,
    upstream_service: str | None = Query(default=None, alias="upstreamService"),
    worker_id: str | None = Query(default=None, alias="workerId"),
    state: Annotated[list[TaskState] | None, Query()] = None,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=50, ge=1, le=100, alias="pageSize"),
) -> dict:
    items, total = service(request).list_tasks_page(
        upstream_service,
        worker_id=worker_id,
        states=set(state or ()),
        limit=page_size,
        offset=(page - 1) * page_size,
    )
    return {
        "items": items,
        "total": total,
        "page": page,
        "pageSize": page_size,
    }


@router.post("/tasks", status_code=201)
async def create_task(
    payload: TaskSpec,
    request: Request,
    response: Response,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> dict:
    try:
        task, created = await service(request).create_task(payload, key(idempotency_key))
    except (OrchestratorNotFound, OrchestratorConflict) as error:
        raise translate(error) from error
    if not created:
        response.status_code = status.HTTP_200_OK
    return {"task": task, "created": created}


@router.get("/tasks/{task_id}")
async def get_task(task_id: str, request: Request) -> dict:
    try:
        return {"task": service(request).get_task_detail(task_id)}
    except (OrchestratorNotFound, OrchestratorConflict) as error:
        raise translate(error) from error


@router.post("/tasks/{task_id}:cancel")
async def cancel_task(
    task_id: str,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> dict:
    try:
        return {"task": await service(request).cancel_task(task_id, key(idempotency_key))}
    except (OrchestratorNotFound, OrchestratorConflict) as error:
        raise translate(error) from error


@router.post("/tasks/{task_id}:retry")
async def retry_task(
    task_id: str,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> dict:
    try:
        return {"task": await service(request).retry_task(task_id, key(idempotency_key))}
    except (OrchestratorNotFound, OrchestratorConflict) as error:
        raise translate(error) from error


@router.post("/tasks/{task_id}:complete")
async def complete_task(task_id: str, payload: TaskCompletion, request: Request) -> dict:
    try:
        return {"task": await service(request).complete_task(task_id, payload)}
    except (OrchestratorNotFound, OrchestratorConflict) as error:
        raise translate(error) from error


@router.post("/tasks/{task_id}:start")
async def start_task(task_id: str, payload: TaskStart, request: Request) -> dict:
    try:
        return {"task": await service(request).start_task(task_id, payload)}
    except (OrchestratorNotFound, OrchestratorConflict) as error:
        raise translate(error) from error


@router.post("/tasks/{task_id}:append-logs")
async def append_task_logs(task_id: str, payload: TaskLogAppend, request: Request) -> dict:
    try:
        sequence = await service(request).append_task_logs(task_id, payload)
        return {"appended": len(payload.entries), "lastSequence": sequence}
    except (OrchestratorNotFound, OrchestratorConflict) as error:
        raise translate(error) from error


@router.get("/events")
async def list_events(
    request: Request,
    after: int = Query(default=0, ge=0),
    upstream_service: str | None = Query(default=None, alias="upstreamService"),
) -> dict:
    return {"items": service(request).events(after, upstream_service)}


@router.get("/workers")
async def list_workers(
    request: Request,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=50, ge=1, le=100, alias="pageSize"),
) -> dict:
    items, total = service(request).list_workers_page(
        limit=page_size, offset=(page - 1) * page_size
    )
    return {"items": items, "total": total, "page": page, "pageSize": page_size}


@router.post("/workers")
async def register_worker(payload: WorkerRegistration, request: Request) -> dict:
    try:
        return {"worker": await service(request).register_worker(payload)}
    except (OrchestratorNotFound, OrchestratorConflict) as error:
        raise translate(error) from error


@router.post("/workers/{worker_id}:drain")
async def drain_worker(
    worker_id: str,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> dict:
    try:
        worker = await service(request).set_worker_state(
            worker_id, WorkerState.DRAINING, key(idempotency_key)
        )
        return {"worker": worker}
    except OrchestratorNotFound as error:
        raise translate(error) from error


@router.post("/workers/{worker_id}:heartbeat")
async def heartbeat_worker(worker_id: str, payload: WorkerHeartbeat, request: Request) -> dict:
    try:
        return {"worker": await service(request).heartbeat_worker(worker_id, payload)}
    except (OrchestratorNotFound, OrchestratorConflict) as error:
        raise translate(error) from error


@router.post("/workers/{worker_id}:resume")
async def resume_worker(
    worker_id: str,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> dict:
    try:
        worker = await service(request).set_worker_state(
            worker_id, WorkerState.ACTIVE, key(idempotency_key)
        )
        return {"worker": worker}
    except OrchestratorNotFound as error:
        raise translate(error) from error


@router.post("/workers/{worker_id}:revoke")
async def revoke_worker(
    worker_id: str,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> dict:
    try:
        worker = await service(request).set_worker_state(
            worker_id, WorkerState.REVOKED, key(idempotency_key)
        )
        return {"worker": worker}
    except OrchestratorNotFound as error:
        raise translate(error) from error


@router.post("/maintenance/reap-stale-workers")
async def reap_stale_workers(
    request: Request,
    stale_after_seconds: int = Query(default=90, alias="staleAfterSeconds", ge=15, le=3600),
) -> dict:
    return await service(request).reap_stale_workers(stale_after_seconds)


@router.post("/maintenance/reap-expired-leases")
async def reap_expired_leases(request: Request) -> dict:
    return await service(request).reap_expired_leases()


@router.get("/placements/{task_id}")
async def get_placement(task_id: str, request: Request) -> dict:
    item = service(request).store.get("placement", task_id)
    if item is None:
        raise HTTPException(status_code=404, detail="placement_not_found")
    return {"placement": item}


@router.post("/placements:dry-run")
async def dry_run_placement(payload: TaskSpec, request: Request) -> dict:
    return {"placement": service(request).dry_run_placement(payload)}


@router.get("/image-templates")
async def list_images(
    request: Request,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=50, ge=1, le=100, alias="pageSize"),
) -> dict:
    items, total = service(request).list_images_page(
        limit=page_size, offset=(page - 1) * page_size
    )
    return {"items": items, "total": total, "page": page, "pageSize": page_size}


@router.post("/image-templates")
async def create_image(
    payload: ImageTemplateWrite,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> dict:
    return {
        "imageTemplate": service(request).save_image(None, payload, key(idempotency_key))
    }


@router.patch("/image-templates/{image_id}")
async def update_image(
    image_id: str,
    payload: ImageTemplateWrite,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> dict:
    return {
        "imageTemplate": service(request).save_image(
            image_id, payload, key(idempotency_key)
        )
    }


@router.post("/image-templates/{image_id}:verify")
async def verify_image(
    image_id: str,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> dict:
    try:
        return {
            "imageTemplate": service(request).verify_image(
                image_id, key(idempotency_key)
            )
        }
    except (OrchestratorNotFound, OrchestratorConflict) as error:
        raise translate(error) from error


@router.get("/providers/vast-ai/status")
async def vast_status(request: Request) -> dict:
    return {"provider": "vast-ai", "configured": service(request).vast.enabled}


@router.post("/providers/vast-ai/offers:search")
async def vast_search(payload: VastOfferSearch, request: Request) -> dict:
    try:
        return await service(request).vast_search(payload)
    except Exception as error:
        raise translate(error) from error


@router.get("/containers")
async def list_containers(
    request: Request,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=50, ge=1, le=100, alias="pageSize"),
) -> dict:
    items, total = service(request).list_containers_page(
        limit=page_size, offset=(page - 1) * page_size
    )
    return {"items": items, "total": total, "page": page, "pageSize": page_size}


@router.post("/containers")
async def create_container(
    payload: VastContainerCreate,
    request: Request,
    response: Response,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> dict:
    normalized_key = key(idempotency_key)
    try:
        container, created = await service(request).vast_create(payload, normalized_key)
    except Exception as error:
        raise translate(error) from error
    if not created:
        response.status_code = status.HTTP_200_OK
    return {"container": container, "created": created}


@router.post("/providers/vast-ai/containers:reconcile")
async def reconcile_vast_containers(request: Request) -> dict:
    try:
        return await service(request).reconcile_vast_containers()
    except Exception as error:
        raise translate(error) from error


@router.post("/containers/{container_id}:start")
async def start_container(
    container_id: str,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> dict:
    normalized_key = key(idempotency_key)
    try:
        return {
            "container": await service(request).vast_manage(
                container_id, "running", normalized_key
            )
        }
    except Exception as error:
        raise translate(error) from error


@router.post("/containers/{container_id}:stop")
async def stop_container(
    container_id: str,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> dict:
    normalized_key = key(idempotency_key)
    try:
        return {
            "container": await service(request).vast_manage(
                container_id, "stopped", normalized_key
            )
        }
    except Exception as error:
        raise translate(error) from error


@router.delete("/containers/{container_id}", status_code=204)
async def destroy_container(
    container_id: str,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> Response:
    normalized_key = key(idempotency_key)
    try:
        await service(request).vast_destroy(container_id, normalized_key)
    except Exception as error:
        raise translate(error) from error
    return Response(status_code=204)
