from __future__ import annotations

import asyncio
import json
import logging
import os
from contextlib import suppress
from typing import Annotated

from fastapi import (
    APIRouter,
    Header,
    HTTPException,
    Query,
    Request,
    Response,
    WebSocket,
    WebSocketDisconnect,
    status,
)
from fastapi.responses import StreamingResponse
from pydantic import ValidationError

from .contracts import (
    ImageTemplateWrite,
    TaskCompletion,
    TaskLogAppend,
    TaskSpec,
    TaskStart,
    TaskState,
    VastContainerCreate,
    VastOfferSearch,
    Location,
    WorkerHeartbeat,
    WorkerRegistration,
    WorkerState,
)
from .service import OrchestratorConflict, OrchestratorNotFound, OrchestratorService

router = APIRouter(prefix="/v1")


@router.get('/capabilities')
async def capabilities() -> dict:
    return {'schemaVersion': 'worker-execution-capabilities.v1',
            'taskConstraints': {'allowedLocations': True, 'allowedWorkerIds': True}}
LOGGER = logging.getLogger(__name__)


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
    worker_id: str | None = Query(default=None, alias="workerId"),
) -> dict:
    return {"items": service(request).events(after, upstream_service, worker_id)}


@router.get("/events/stream")
async def stream_events(
    request: Request,
    after: int = Query(default=0, ge=0),
    upstream_service: str | None = Query(default=None, alias="upstreamService"),
    worker_id: str | None = Query(default=None, alias="workerId"),
) -> StreamingResponse:
    """Push durable events to long-lived upstream subscribers."""

    async def body():
        cursor = after
        while True:
            try:
                events = await service(request).wait_for_events(
                    cursor,
                    upstream_service,
                    worker_id,
                    timeout_seconds=20,
                )
            except TimeoutError:
                # Keep the already-open SSE connection alive without reading
                # or refreshing task state.
                yield ": keepalive\n\n"
                continue
            for event in events:
                cursor = max(cursor, int(event["eventId"]))
                yield (
                    f"id: {event['eventId']}\n"
                    f"event: {event['eventType']}\n"
                    f"data: {json.dumps(event, separators=(',', ':'))}\n\n"
                )

    return StreamingResponse(
        body(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@router.get("/workers")
async def list_workers(
    request: Request,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=50, ge=1, le=100, alias="pageSize"),
    tenantId: str | None = None,
    userId: str | None = None,
) -> dict:
    orchestrator = service(request)
    items, total = orchestrator.list_workers_page(
        limit=page_size, offset=(page - 1) * page_size, tenant_id=tenantId)
    from .remote_workers import may_execute
    result = []
    for item in items:
        value = item.model_dump(mode="json", by_alias=True)
        remote = orchestrator.store.get("remote_worker", item.worker_id)
        if remote:
            value["metadata"]["canActivate"] = bool(remote.get("endpoint") and may_execute(
                orchestrator, item.worker_id, {"tenantId": tenantId, "userId": userId}))
        result.append(value)
    return {"items": result, "total": total, "page": page, "pageSize": page_size}


@router.post("/workers")
async def register_worker(payload: WorkerRegistration, request: Request) -> dict:
    if service(request).store.get("remote_worker", payload.worker_id):
        raise HTTPException(403, "remote_worker_requires_credential_control_stream")
    try:
        return {"worker": await service(request).register_worker(payload)}
    except (OrchestratorNotFound, OrchestratorConflict) as error:
        raise translate(error) from error


@router.websocket("/workers/{worker_id}/stream")
async def worker_stream(worker_id: str, websocket: WebSocket, *, remote_enrollment: dict | None = None) -> None:
    """Maintain one bidirectional worker control connection.

    Registration, lease heartbeats, assignments, and cancellations all share
    this connection.  The worker never needs to refresh task state over HTTP;
    the event cursor makes reconnects replay-safe.
    """

    from uuid import uuid4
    session = uuid4().hex
    await websocket.accept()
    orchestrator: OrchestratorService = websocket.app.state.orchestrator
    send_lock = asyncio.Lock()
    connected = False

    async def send(message: dict) -> None:
        async with send_lock:
            await websocket.send_json(message)

    async def reject(code: str, detail: str) -> None:
        with suppress(WebSocketDisconnect, RuntimeError):
            await send({"type": "error", "code": code, "detail": detail})
            await websocket.close(code=1008)

    try:
        registration_message = await asyncio.wait_for(websocket.receive_json(), timeout=15)
        if not isinstance(registration_message, dict):
            await reject("invalid_registration", "registration_must_be_object")
            return
        if registration_message.get("type") != "register":
            await reject("invalid_registration", "first_message_must_register")
            return
        registration = WorkerRegistration.model_validate(registration_message.get("worker"))
        if registration.worker_id != worker_id:
            await reject("worker_id_mismatch", "worker_id_mismatch")
            return
        if worker_id in orchestrator.worker_connections:
            await reject("worker_already_connected", "worker_already_connected")
            return
        if remote_enrollment is not None:
            if (registration.image_template_ids != set(remote_enrollment["imageTemplateIds"])
                or registration.capabilities != set(remote_enrollment["capabilities"])
                or registration.max_parallel_tasks != remote_enrollment["maxParallelTasks"]):
                await reject("enrollment_mismatch", "worker_configuration_must_match_enrollment")
                return
            registration = registration.model_copy(update={
                "provider": "vast-ai" if remote_enrollment["provider"] == "VAST_AI" else "self-managed",
                "location": Location.CLOUD if remote_enrollment["provider"] == "VAST_AI" else Location.NETWORK,
                "metadata": {"remoteEnrollment": True, "tenantId": remote_enrollment["tenantId"]},
            })
        elif orchestrator.store.get("remote_worker", worker_id):
            await reject("credential_required", "remote_worker_requires_credential")
            return
        orchestrator.worker_connections[worker_id] = session
        connected = True
        try:
            requested_cursor = max(
                0, int(registration_message.get("afterEventId") or 0)
            )
            worker = await orchestrator.register_worker(registration)
        except (OrchestratorNotFound, OrchestratorConflict) as error:
            await reject("registration_rejected", str(error))
            return

        recovery_tasks = []
        if requested_cursor == 0:
            # A fresh worker process has no useful replay cursor. Replaying the
            # entire durable event history can monopolize the API event loop and
            # make the WebSocket fail its own keepalive. Fast-forward to the
            # current high-water mark and explicitly deliver the authoritative
            # assignments that still belong to this worker.
            cursor = orchestrator.store.latest_event_id()
            recovery_tasks = orchestrator.list_tasks(
                worker_id=worker_id,
                states={TaskState.ASSIGNED},
            )
        else:
            cursor = requested_cursor

        await send(
            {
                "type": "registered",
                "worker": worker.model_dump(mode="json", by_alias=True),
                "eventCursor": cursor,
            }
        )
        for task in recovery_tasks:
            task_snapshot = task.model_dump(mode="json", by_alias=True)
            await send(
                {
                    "type": "event",
                    "event": {
                        "eventId": cursor,
                        "upstreamService": task.spec.upstream_service,
                        "upstreamTaskRef": task.spec.upstream_task_ref,
                        "eventType": "task.assigned",
                        "subjectId": task.task_id,
                        "payload": {
                            "workerId": worker_id,
                            "leaseId": task.lease_id,
                            "task": task_snapshot,
                        },
                        "task": task_snapshot,
                    },
                }
            )

        async def send_events() -> None:
            nonlocal cursor
            while True:
                events = await orchestrator.wait_for_events(cursor, None, worker_id)
                for event in events:
                    cursor = max(cursor, int(event["eventId"]))
                    await send({"type": "event", "event": event})

        async def receive_commands() -> None:
            while True:
                message = await asyncio.wait_for(websocket.receive_json(), timeout=float(
                    os.environ.get("ORCHESTRATOR_WORKER_STALE_SECONDS", "90")))
                if remote_enrollment is not None:
                    from .remote_workers import authenticate
                    authenticate(orchestrator, worker_id, websocket.headers.get("authorization"))
                if not isinstance(message, dict):
                    await reject("invalid_message", "message_must_be_object")
                    return
                message_type = str(message.get("type") or "")
                if message_type == "close":
                    return
                if message_type != "heartbeat":
                    await reject("invalid_message", "unsupported_worker_message")
                    return
                heartbeat = WorkerHeartbeat.model_validate(
                    {"runningTaskIds": message.get("runningTaskIds", [])}
                )
                try:
                    await orchestrator.heartbeat_worker(worker_id, heartbeat)
                except (OrchestratorNotFound, OrchestratorConflict) as error:
                    await reject("heartbeat_rejected", str(error))
                    return
                # Heartbeats are lease-renewal frames, not a task/worker
                # status read.  The acknowledgement carries no snapshot.
                await send({"type": "heartbeat.ack"})

        event_task = asyncio.create_task(send_events(), name=f"worker-events:{worker_id}")
        receive_task = asyncio.create_task(
            receive_commands(), name=f"worker-control:{worker_id}"
        )
        try:
            done, pending = await asyncio.wait(
                {event_task, receive_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
            for task in pending:
                task.cancel()
            for task in pending:
                with suppress(asyncio.CancelledError):
                    await task
            for task in done:
                task.result()
        finally:
            for task in (event_task, receive_task):
                if not task.done():
                    task.cancel()
            for task in (event_task, receive_task):
                with suppress(asyncio.CancelledError):
                    await task
    except WebSocketDisconnect:
        return
    except (ValidationError, TypeError, ValueError) as error:
        await reject("invalid_message", str(error))
    except asyncio.CancelledError:
        raise
    except Exception:
        LOGGER.exception("Worker control stream failed for %s", worker_id)
        await reject("stream_failed", "worker_control_stream_failed")
    finally:
        if connected and orchestrator.worker_connections.get(worker_id) == session:
            orchestrator.worker_connections.pop(worker_id, None)
            raw = orchestrator.store.get("worker", worker_id)
            if raw and raw.get("state") != "REVOKED":
                await orchestrator.set_worker_state(worker_id, WorkerState.OFFLINE, "disconnect-" + session)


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
    if service(request).store.get("remote_worker", worker_id):
        raise HTTPException(403, "remote_worker_requires_credential_control_stream")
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
