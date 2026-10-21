"""Durable, owner-scoped remote worker enrollment and pairing (push only).

Management routes are INTERNAL, reached through Cloud's authenticated facade.
Only the explicitly token-authenticated transport routes may be exposed by Gateway.
"""
from __future__ import annotations

import asyncio
from contextlib import suppress

import hashlib
import hmac
import json
import secrets
import base64
import time
from urllib.parse import urlsplit
from typing import Literal
from uuid import uuid4

from fastapi import APIRouter, HTTPException, Query, Request, WebSocket
from .demand_stream import DemandStreamingResponse as StreamingResponse
from pydantic import BaseModel, ConfigDict, Field

router = APIRouter(prefix="/v1/remote-workers")


class Enrollment(BaseModel):
    model_config = ConfigDict(extra="forbid")
    tenantId: str = Field(min_length=1, max_length=191)
    creatorUserId: str = Field(min_length=1, max_length=191)
    name: str = Field(min_length=1, max_length=120)
    provider: Literal["LAN", "VAST_AI"]
    networkId: str | None = Field(default=None, max_length=128)
    endpoint: str | None = Field(default=None, max_length=512)
    imageTemplateIds: list[str] = Field(min_length=1, max_length=20)
    capabilities: list[str] = Field(min_length=1, max_length=30)
    maxParallelTasks: int = Field(default=1, ge=1, le=256)


class Pairing(BaseModel):
    model_config = ConfigDict(extra="forbid")
    tenantId: str = Field(min_length=1, max_length=191)
    userId: str = Field(min_length=1, max_length=191)
    researchServiceId: str = Field(min_length=1, max_length=191)
    mode: Literal["LAN_DIRECT", "CREATOR_MANUAL"]
    networkId: str | None = Field(default=None, max_length=128)


class ConnectionGrant(Pairing):
    purpose: Literal["worker-status", "worker-execution"] = "worker-status"


def record(service, worker_id):
    value = service.store.get("remote_worker", worker_id)
    if not value:
        raise HTTPException(404, "remote_worker_not_found")
    return value


def authenticate(service, worker_id, authorization):
    value = record(service, worker_id)
    supplied = str(authorization or "").removeprefix("Bearer ")
    if value.get("revoked") or not hmac.compare_digest(
        hashlib.sha256(supplied.encode()).hexdigest(), value["credentialHash"]
    ):
        raise HTTPException(401, "worker_credential_invalid")
    return value


def summary(service, value, user_id):
    worker = service.store.get("worker", value["workerId"]) or {}
    pairing = service.store.get("worker_pairing", pairing_key(value["tenantId"], user_id, value["workerId"]))
    observation = service.store.latest_worker_observation(value["workerId"], getattr(service, "observation_epoch", None))
    return {key: value.get(key) for key in (
        "workerId", "name", "provider", "networkId", "endpoint", "creatorUserId", "createdAt", "registeredAt", "revoked",
        "capabilities", "imageTemplateIds", "maxParallelTasks",
    )} | {
        "state": "REVOKED" if value.get("revoked") else worker.get("state", "AWAITING_CONNECTION"),
        "onlineStatus": observation.get("status", "UNCHECKED"),
        "observedAt": observation.get("observedAt") or (service.store.get("worker_last_observation", value["workerId"]) or {}).get("observedAt"),
        "runningTasks": observation.get("runningTasks", worker.get("runningTasks", 0)),
        "lastHeartbeatAt": worker.get("lastHeartbeatAt"),
        "pairing": ({key: pairing.get(key) for key in ("mode", "researchServiceId", "pairedAt")} if pairing else None),
        "canPairManually": value["creatorUserId"] == user_id,
    }


def pairing_key(tenant_id, user_id, worker_id):
    return hashlib.sha256(json.dumps([tenant_id, user_id, worker_id]).encode()).hexdigest()


def may_execute(service, worker_id, scope):
    value = service.store.get("remote_worker", worker_id)
    if not value:
        return True  # Existing internal workers keep their established contract.
    if value.get("revoked") or not scope or scope.get("tenantId") != value["tenantId"]:
        return False
    return service.store.get("worker_pairing", pairing_key(
        scope.get("tenantId"), scope.get("userId"), worker_id)) is not None


@router.post("")
async def enroll(payload: Enrollment, request: Request):
    service = request.app.state.orchestrator
    if payload.provider == "LAN" and not payload.networkId:
        raise HTTPException(422, "lan_network_id_required")
    if any((service.store.get("image", image) or {}).get("state") != "VERIFIED"
           for image in payload.imageTemplateIds):
        raise HTTPException(409, "verified_images_required")
    address = urlsplit(payload.endpoint or "")
    if payload.endpoint and (address.scheme not in {"http", "https"} or not address.hostname or address.username
        or address.password or address.query or address.fragment or address.path not in {"", "/"}):
        raise HTTPException(422, "worker_endpoint_invalid")
    if payload.endpoint and payload.provider == "VAST_AI" and address.scheme != "https":
        raise HTTPException(422, "vast_endpoint_requires_tls")
    token = secrets.token_urlsafe(48)
    now = service._now().isoformat()
    value = {**payload.model_dump(), "workerId": "remote-" + uuid4().hex,
             "createdAt": now, "revoked": False,
             "credentialHash": hashlib.sha256(token.encode()).hexdigest()}
    service.store.put("remote_worker", value["workerId"], value, now)
    # An idle installation is selectable without keeping an execution socket.
    # ACTIVE is entered only by an authenticated execution demand.
    service.store.put("worker", value["workerId"], {
        "workerId": value["workerId"], "location": "NETWORK" if value["provider"] == "LAN" else "CLOUD",
        "provider": "self-managed" if value["provider"] == "LAN" else "vast-ai",
        "capabilities": value["capabilities"], "imageTemplateIds": value["imageTemplateIds"],
        "maxParallelTasks": value["maxParallelTasks"], "runningTasks": 0, "state": "OFFLINE",
        "lastHeartbeatAt": now, "metadata": {"remoteEnrollment": True, "tenantId": value["tenantId"]}
    }, now)
    service._event("worker", "worker.enrolled", value["workerId"], {})
    return {"worker": summary(service, value, payload.creatorUserId), "credential": token}


@router.get("")
async def directory(request: Request, tenantId: str, userId: str,
                    page: int = Query(1, ge=1), pageSize: int = Query(25, ge=1, le=100)):
    service = request.app.state.orchestrator
    # SQL pagination/filter, never load all tenant workers for a visible page.
    values, total = service.store.list_page("remote_worker", limit=pageSize,
        offset=(page - 1) * pageSize, tenant_id=tenantId)
    return {"items": [summary(service, value, userId) for value in values],
            "total": total, "page": page, "pageSize": pageSize}


@router.get("/stream")
async def stream(request: Request, tenantId: str, userId: str,
                 page: int = Query(1, ge=1), pageSize: int = Query(25, ge=1, le=100)):
    service = request.app.state.orchestrator

    async def body():
        cursor = service.store.latest_event_id()
        snapshot = await directory(request, tenantId, userId, page, pageSize)
        yield "event: workers.snapshot\ndata: " + json.dumps(snapshot) + "\n\n"
        pending = None
        try:
            while True:
                pending = asyncio.create_task(service.wait_for_events(cursor, "worker"))
                while not (await asyncio.wait({pending}, timeout=20))[0]:
                    yield ": keepalive\n\n"
                events = pending.result()
                cursor = max(int(event["eventId"]) for event in events)
                touched = set()
                for event in events:
                    touched.add(event["subjectId"])
                    task = event.get("task") or {}
                    touched.add(task.get("assignedWorkerId"))
                    touched.add((event.get("payload") or {}).get("workerId"))
                if any((service.store.get("remote_worker", worker_id) or {}).get("tenantId") == tenantId
                       for worker_id in touched if worker_id):
                    snapshot = await directory(request, tenantId, userId, page, pageSize)
                    yield "event: workers.snapshot\ndata: " + json.dumps(snapshot) + "\n\n"
        finally:
            if pending is not None:
                pending.cancel()
                with suppress(asyncio.CancelledError):
                    await pending
    return StreamingResponse(body(), media_type="text/event-stream",
        headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"})


@router.post("/{worker_id}/pairings")
async def pair(worker_id: str, payload: Pairing, request: Request):
    service = request.app.state.orchestrator
    value = record(service, worker_id)
    if value["tenantId"] != payload.tenantId:
        raise HTTPException(404, "remote_worker_not_found")
    if value.get("revoked"):
        raise HTTPException(409, "worker_revoked")
    if value["provider"] == "VAST_AI":
        if payload.mode != "CREATOR_MANUAL" or value["creatorUserId"] != payload.userId:
            raise HTTPException(403, "vast_pairing_requires_creator_manual_action")
    elif (payload.mode != "LAN_DIRECT" or not payload.networkId
          or payload.networkId != value.get("networkId")):
        raise HTTPException(403, "lan_network_scope_mismatch")
    saved = {**payload.model_dump(), "workerId": worker_id, "pairedAt": service._now().isoformat()}
    service.store.put("worker_pairing", pairing_key(payload.tenantId, payload.userId, worker_id), saved, saved["pairedAt"])
    service._event("worker", "worker.paired", worker_id, {})
    await service.schedule()
    return {"worker": summary(service, value, payload.userId)}


@router.post("/{worker_id}/revoke")
async def revoke(worker_id: str, request: Request):
    payload = await request.json()
    service = request.app.state.orchestrator
    value = record(service, worker_id)
    if (value["tenantId"], value["creatorUserId"]) != (payload.get("tenantId"), payload.get("userId")):
        raise HTTPException(403, "creator_required")
    value["revoked"] = True
    service.store.put("remote_worker", worker_id, value, service._now().isoformat())
    from .contracts import WorkerState
    if service.store.get("worker", worker_id):
        from .contracts import TaskState
        active_tasks = service.list_tasks(worker_id=worker_id, states={TaskState.ASSIGNED, TaskState.RUNNING})
        await service.set_worker_state(worker_id, WorkerState.REVOKED, "remote-revoke-" + uuid4().hex)
        for task in active_tasks:
            service._event(task.spec.upstream_service, "task.cancelled", task.task_id,
                {"workerId": worker_id, "leaseId": task.lease_id, "reason": "WORKER_REVOKED"})
    service._event("worker", "worker.revoked", worker_id, {})
    return {"revoked": True}


@router.websocket("/{worker_id}/stream")
async def transport(worker_id: str, websocket: WebSocket):
    from .api import worker_stream
    try:
        value = authenticate(websocket.app.state.orchestrator, worker_id,
                             websocket.headers.get("authorization"))
    except HTTPException:
        await websocket.close(code=4401)
        return
    await worker_stream(worker_id, websocket, remote_enrollment=value)


@router.post("/{worker_id}/tasks/{task_id}:{action}")
async def task_transport(worker_id: str, task_id: str,
                         action: Literal["start", "complete", "append-logs"], request: Request):
    from .contracts import TaskStart, TaskCompletion, TaskLogAppend
    service = request.app.state.orchestrator
    authenticate(service, worker_id, request.headers.get("authorization"))
    from .service import OrchestratorNotFound, OrchestratorConflict
    from pydantic import ValidationError
    try:
        task = service.get_task(task_id)
        if task.assigned_worker_id != worker_id:
            raise HTTPException(403, "task_not_assigned_to_worker")
        payload = await request.json()
        if action == "start":
            result = await service.start_task(task_id, TaskStart.model_validate(payload))
        elif action == "complete":
            result = await service.complete_task(task_id, TaskCompletion.model_validate(payload))
        else:
            sequence = await service.append_task_logs(task_id, TaskLogAppend.model_validate(payload))
            return {"lastSequence": sequence}
        return {"task": result}
    except OrchestratorNotFound as error:
        raise HTTPException(404, "task_not_found") from error
    except OrchestratorConflict as error:
        raise HTTPException(409, "task_lease_or_state_conflict") from error
    except (ValidationError, ValueError) as error:
        raise HTTPException(422, "worker_task_payload_invalid") from error


@router.post("/{worker_id}/register")
async def installed(worker_id: str, request: Request):
    service = request.app.state.orchestrator
    value = authenticate(service, worker_id, request.headers.get("authorization"))
    # Registration is a short exchange. It does not assert online status or
    # open an execution connection. No socket is retained after installation.
    value["registeredAt"] = service._now().isoformat()
    service.store.put("remote_worker", worker_id, value, value["registeredAt"])
    service._event("worker", "worker.installed", worker_id, {})
    return {"registered": True, "workerId": worker_id}


@router.post("/{worker_id}/connection-grant")
async def connection_grant(worker_id: str, payload: ConnectionGrant, request: Request):
    service = request.app.state.orchestrator
    value = record(service, worker_id)
    if not may_execute(service, worker_id, {"tenantId": payload.tenantId, "userId": payload.userId}):
        raise HTTPException(403, "worker_pairing_required")
    if value["provider"] == "VAST_AI" and value["creatorUserId"] != payload.userId:
        raise HTTPException(403, "creator_required")
    if not value.get("endpoint"):
        raise HTTPException(409, "worker_endpoint_not_configured")
    claims = {"workerId": worker_id, "tenantId": payload.tenantId, "userId": payload.userId,
              "aud": payload.purpose, "exp": int(time.time()) + 60, "nonce": secrets.token_hex(16)}
    body = base64.urlsafe_b64encode(json.dumps(claims, separators=(",", ":")).encode()).decode().rstrip("=")
    signature = hmac.new(bytes.fromhex(value["credentialHash"]), body.encode(), hashlib.sha256).hexdigest()
    return {"grant": body + "." + signature, "endpoint": value["endpoint"], "expiresIn": 60}


@router.post("/{worker_id}/observations")
async def observe(worker_id: str, request: Request):
    service = request.app.state.orchestrator
    value = record(service, worker_id)
    payload = await request.json()
    if payload.get("tenantId") != value["tenantId"]:
        raise HTTPException(404, "remote_worker_not_found")
    if not may_execute(service, worker_id, payload):
        raise HTTPException(403, "worker_pairing_required")
    status = payload.get("status")
    if status not in {"ONLINE", "UNREACHABLE", "UNCHECKED"}:
        raise HTTPException(422, "invalid_worker_observation")
    monitor_id = str(payload.get("monitorId") or "")
    if not monitor_id or len(monitor_id) > 64:
        raise HTTPException(422, "monitor_id_required")
    saved = {"workerId": worker_id, "tenantId": value["tenantId"], "userId": payload["userId"],
             "observedAt": service._now().isoformat(), "status": status,
             "epoch": getattr(service, "observation_epoch", None), "active": status != "UNCHECKED", "runningTasks": max(0, min(256, int(payload.get("runningTasks", 0))))}
    if saved["active"]:
        service.store.put("worker_observation", worker_id + ":" + monitor_id, saved, saved["observedAt"])
        service.store.put("worker_last_observation", worker_id, saved, saved["observedAt"])
    else:
        service.store.delete("worker_observation", worker_id + ":" + monitor_id)
    timers = getattr(service, "observation_timers", None)
    if timers is None:
        timers = service.observation_timers = {}
    timer_key = worker_id + ":" + monitor_id
    previous = timers.pop(timer_key, None)
    if previous:
        previous.cancel()
    if saved["active"]:
        def expire():
            timers.pop(timer_key, None)
            service.store.delete("worker_observation", timer_key)
            service._event("worker", "worker.observation_expired", worker_id, {})
        timers[timer_key] = asyncio.get_running_loop().call_later(90, expire)
    service._event("worker", "worker.observed", worker_id, {})
    return {"accepted": True}


@router.post("/{worker_id}/endpoint")
async def update_endpoint(worker_id: str, request: Request):
    service = request.app.state.orchestrator
    value = record(service, worker_id)
    payload = await request.json()
    if (value["tenantId"], value["creatorUserId"]) != (payload.get("tenantId"), payload.get("userId")):
        raise HTTPException(403, "creator_required")
    endpoint = payload.get("endpoint")
    if endpoint is not None and not isinstance(endpoint, str):
        raise HTTPException(422, "worker_endpoint_invalid")
    if endpoint:
        address = urlsplit(endpoint)
        if (not isinstance(endpoint, str) or len(endpoint) > 512 or address.scheme not in {"http", "https"}
            or not address.hostname or address.username or address.password or address.query or address.fragment
            or address.path not in {"", "/"} or (value["provider"] == "VAST_AI" and address.scheme != "https")):
            raise HTTPException(422, "worker_endpoint_invalid")
    value["endpoint"] = endpoint or None
    service.store.put("remote_worker", worker_id, value, service._now().isoformat())
    service._event("worker", "worker.endpoint_changed", worker_id, {})
    return {"worker": summary(service, value, payload["userId"])}


@router.get("/{worker_id}")
async def get_registered_worker(worker_id: str, request: Request, tenantId: str, userId: str):
    service = request.app.state.orchestrator
    value = record(service, worker_id)
    if value["tenantId"] != tenantId:
        raise HTTPException(404, "remote_worker_not_found")
    return {"worker": summary(service, value, userId)}
