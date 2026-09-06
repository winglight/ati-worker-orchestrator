from __future__ import annotations

import asyncio
import re
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any
from uuid import uuid4

from .contracts import (
    ImageTemplateWrite,
    Location,
    Task,
    TaskCompletion,
    TaskSpec,
    TaskStart,
    TaskState,
    VastContainerCreate,
    VastOfferSearch,
    Worker,
    WorkerHeartbeat,
    WorkerRegistration,
    WorkerState,
)
from .provider import VastAiProvider
from .store import SqliteStore


class OrchestratorNotFound(RuntimeError):
    pass


class OrchestratorConflict(RuntimeError):
    pass


_DIGEST_PATTERN = re.compile(r"^sha256:[0-9a-f]{64}$")
_VAST_OWNERSHIP_PREFIX = "ati-orchestrator:"
_VAST_IDEMPOTENCY_NAMESPACE = "provider-container:vast-ai"


DEFAULT_IMAGES = (
    {
        "imageTemplateId": "image-python-cpu",
        "name": "ATI Python CPU",
        "image": "ati/ml-python-cpu@sha256:" + "1" * 64,
        "digest": "sha256:" + "1" * 64,
        "entrypoint": ["python", "-m", "ati_ml_runner"],
        "defaultCapabilities": ["cpu", "python"],
    },
    {
        "imageTemplateId": "image-pytorch-cpu",
        "name": "ATI PyTorch CPU",
        "image": "ati/ml-pytorch-cpu@sha256:" + "4" * 64,
        "digest": "sha256:" + "4" * 64,
        "entrypoint": ["python", "-m", "ati_ml_runner"],
        "defaultCapabilities": ["cpu", "checkpoint", "python"],
    },
    {
        "imageTemplateId": "image-pytorch-cuda",
        "name": "ATI PyTorch CUDA",
        "image": "ati/ml-pytorch-cuda@sha256:" + "2" * 64,
        "digest": "sha256:" + "2" * 64,
        "entrypoint": ["python", "-m", "ati_ml_runner"],
        "defaultCapabilities": ["gpu", "cuda", "checkpoint", "python"],
    },
    {
        "imageTemplateId": "image-ati-core",
        "name": "ATI Core Runtime",
        "image": "ati/core-runtime@sha256:" + "3" * 64,
        "digest": "sha256:" + "3" * 64,
        "entrypoint": ["python", "-m", "ati_ml_runner"],
        "defaultCapabilities": ["ati-core"],
    },
)


class OrchestratorService:
    def __init__(
        self,
        store: SqliteStore,
        vast: VastAiProvider,
        *,
        lease_seconds: int = 90,
    ) -> None:
        self.store = store
        self.vast = vast
        self.lease_seconds = max(15, int(lease_seconds))
        self._schedule_lock = asyncio.Lock()

    @staticmethod
    def _now() -> datetime:
        return datetime.now(UTC)

    @staticmethod
    def _id(prefix: str) -> str:
        return f"{prefix}_{uuid4().hex}"

    def _event(
        self, upstream: str, event_type: str, subject_id: str, payload: dict[str, Any]
    ) -> None:
        self.store.append_event(upstream, event_type, subject_id, payload, self._now().isoformat())

    def seed_default_images(self) -> None:
        now = self._now().isoformat()
        for image in DEFAULT_IMAGES:
            image_id = str(image["imageTemplateId"])
            current = self.store.get("image", image_id)
            # Built-in image ids are a system contract. Older databases may
            # contain records created before the command-prefix allowlist was
            # mandatory; repair those records on startup instead of leaving a
            # VERIFIED image that cannot safely execute any task.
            if current is not None and all(
                current.get(key) == image.get(key)
                for key in ("image", "digest", "entrypoint", "defaultCapabilities")
            ):
                continue
            self.store.put(
                "image",
                image_id,
                {
                    **image,
                    "state": "VERIFIED",
                    "verifiedAt": (current or {}).get("verifiedAt") or now,
                    "updatedAt": now,
                },
                now,
            )

    def migrate_worker_image_bindings(self) -> None:
        """Keep pre-contract workers visible but offline until they re-register."""

        now = self._now().isoformat()
        for worker in self.store.list("worker"):
            if worker.get("imageTemplateIds"):
                continue
            capabilities = set(worker.get("capabilities") or ())
            image_template_id = (
                "image-ati-core"
                if "ati-core" in capabilities
                else "image-pytorch-cuda"
                if {"gpu", "cuda"} & capabilities
                else "image-python-cpu"
            )
            metadata = {
                **dict(worker.get("metadata") or {}),
                "migrationRequiresReregistration": True,
            }
            migrated = {
                **worker,
                "imageTemplateIds": [image_template_id],
                "state": WorkerState.OFFLINE,
                "runningTasks": 0,
                "metadata": metadata,
            }
            self.store.put("worker", str(worker["workerId"]), migrated, now)

    async def create_task(self, spec: TaskSpec, idempotency_key: str) -> tuple[Task, bool]:
        image = self.store.get("image", spec.image_template_id)
        if image is None:
            raise OrchestratorConflict("image_template_not_found")
        if image.get("state") != "VERIFIED" or not _DIGEST_PATTERN.fullmatch(
            str(image.get("digest") or "")
        ):
            raise OrchestratorConflict("image_template_not_verified")
        entrypoint = list(image.get("entrypoint") or ())
        if not entrypoint or spec.command[: len(entrypoint)] != entrypoint:
            raise OrchestratorConflict("task_command_not_allowed_by_image")
        now = self._now()
        task = Task(
            taskId=self._id("task"),
            spec=spec,
            state=TaskState.QUEUED,
            attempt=0,
            createdAt=now,
            updatedAt=now,
        )
        task_id, created = self.store.create_task_once(
            upstream_service=spec.upstream_service,
            idempotency_key=idempotency_key,
            task_id=task.task_id,
            task_payload=task.model_dump(mode="json", by_alias=True),
            created_at=now.isoformat(),
        )
        if not created:
            return self.get_task(task_id), False
        return await self.schedule(task.task_id), True

    def get_task(self, task_id: str) -> Task:
        payload = self.store.get("task", task_id)
        if payload is None:
            raise OrchestratorNotFound("task_not_found")
        return Task.model_validate(payload)

    def list_tasks(
        self,
        upstream_service: str | None = None,
        *,
        worker_id: str | None = None,
        states: set[TaskState] | None = None,
    ) -> list[Task]:
        tasks = [Task.model_validate(item) for item in self.store.list("task")]
        return [
            task
            for task in tasks
            if not upstream_service or task.spec.upstream_service == upstream_service
            if not worker_id or task.assigned_worker_id == worker_id
            if not states or task.state in states
        ]

    def list_tasks_page(
        self,
        upstream_service: str | None = None,
        *,
        worker_id: str | None = None,
        states: set[TaskState] | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[Task], int]:
        rows, total = self.store.list_task_page(
            upstream_service=upstream_service,
            worker_id=worker_id,
            states={state.value for state in states or set()},
            limit=limit,
            offset=offset,
        )
        return [Task.model_validate(item) for item in rows], total

    def list_workers(self) -> list[Worker]:
        return [Worker.model_validate(item) for item in self.store.list("worker")]

    def list_workers_page(self, *, limit: int = 50, offset: int = 0) -> tuple[list[Worker], int]:
        rows, total = self.store.list_page("worker", limit=limit, offset=offset)
        return [Worker.model_validate(item) for item in rows], total

    async def register_worker(self, payload: WorkerRegistration) -> Worker:
        invalid_images = sorted(
            image_id
            for image_id in payload.image_template_ids
            if (self.store.get("image", image_id) or {}).get("state") != "VERIFIED"
        )
        if invalid_images:
            raise OrchestratorConflict(
                "worker_image_templates_not_verified:" + ",".join(invalid_images)
            )
        running = len(
            self.list_tasks(
                worker_id=payload.worker_id,
                states={TaskState.ASSIGNED, TaskState.RUNNING},
            )
        )
        worker = Worker(
            **payload.model_dump(),
            state=WorkerState.ACTIVE,
            runningTasks=running,
            lastHeartbeatAt=self._now(),
        )
        self.store.put(
            "worker",
            worker.worker_id,
            worker.model_dump(mode="json", by_alias=True),
            worker.last_heartbeat_at.isoformat(),
        )
        self._event(
            "worker",
            "worker.registered",
            worker.worker_id,
            {"location": worker.location, "capabilities": sorted(worker.capabilities)},
        )
        await self.schedule()
        return worker

    async def heartbeat_worker(self, worker_id: str, payload: WorkerHeartbeat) -> Worker:
        raw = self.store.get("worker", worker_id)
        if raw is None:
            raise OrchestratorNotFound("worker_not_found")
        worker = Worker.model_validate(raw)
        assigned = {
            task.task_id
            for task in self.list_tasks()
            if task.assigned_worker_id == worker_id
            and task.state in {TaskState.ASSIGNED, TaskState.RUNNING}
        }
        reported = set(payload.running_task_ids)
        if not reported.issubset(assigned):
            raise OrchestratorConflict("heartbeat_contains_unassigned_task")
        now = self._now()
        for task_id in reported:
            task = self.get_task(task_id)
            renewed = task.model_copy(
                update={
                    "lease_expires_at": now + timedelta(seconds=self.lease_seconds),
                    "updated_at": now,
                }
            )
            self.store.put(
                "task",
                task_id,
                renewed.model_dump(mode="json", by_alias=True),
                now.isoformat(),
            )
        worker = worker.model_copy(
            update={"running_tasks": len(assigned), "last_heartbeat_at": now}
        )
        self.store.put(
            "worker",
            worker_id,
            worker.model_dump(mode="json", by_alias=True),
            worker.last_heartbeat_at.isoformat(),
        )
        await self.schedule()
        return worker

    async def reap_expired_leases(self) -> dict[str, int]:
        """Recover tasks whose container agent stopped renewing its durable lease."""

        now = self._now()
        requeued = 0
        failed = 0
        affected_workers: set[str] = set()
        async with self._schedule_lock:
            for task in self.list_tasks(
                states={TaskState.ASSIGNED, TaskState.RUNNING},
            ):
                if task.lease_expires_at is None or task.lease_expires_at > now:
                    continue
                previous_worker_id = task.assigned_worker_id
                if previous_worker_id:
                    affected_workers.add(previous_worker_id)
                can_retry = task.attempt < task.spec.max_attempts
                recovered = task.model_copy(
                    update={
                        "state": TaskState.QUEUED if can_retry else TaskState.FAILED,
                        "assigned_worker_id": None,
                        "lease_id": None,
                        "lease_expires_at": None,
                        "error": None
                        if can_retry
                        else {"code": "LEASE_EXPIRED", "retryable": False},
                        "updated_at": now,
                    }
                )
                self.store.put(
                    "task",
                    task.task_id,
                    recovered.model_dump(mode="json", by_alias=True),
                    now.isoformat(),
                )
                self._event(
                    task.spec.upstream_service,
                    "task.requeued" if can_retry else "task.failed",
                    task.task_id,
                    {
                        "reason": "LEASE_EXPIRED",
                        "previousWorkerId": previous_worker_id,
                        "expiredLeaseId": task.lease_id,
                    },
                )
                requeued += int(can_retry)
                failed += int(not can_retry)
            for worker_id in affected_workers:
                raw = self.store.get("worker", worker_id)
                if raw is None:
                    continue
                current = Worker.model_validate(raw)
                worker = current.model_copy(
                    update={
                        "state": (
                            WorkerState.OFFLINE
                            if current.state in {WorkerState.ACTIVE, WorkerState.DRAINING}
                            else current.state
                        ),
                        "running_tasks": 0,
                    }
                )
                self.store.put(
                    "worker",
                    worker_id,
                    worker.model_dump(mode="json", by_alias=True),
                    now.isoformat(),
                )
                if worker.state is WorkerState.OFFLINE:
                    self._event(
                        "worker",
                        "worker.offline",
                        worker_id,
                        {"reason": "LEASE_EXPIRED"},
                    )
        if requeued:
            await self.schedule()
        return {"tasksRequeued": requeued, "tasksFailed": failed}

    async def set_worker_state(self, worker_id: str, state: WorkerState) -> Worker:
        payload = self.store.get("worker", worker_id)
        if payload is None:
            raise OrchestratorNotFound("worker_not_found")
        now = self._now()
        worker = Worker.model_validate(payload).model_copy(
            update={
                "state": state,
                "last_heartbeat_at": now,
                **({"running_tasks": 0} if state is WorkerState.REVOKED else {}),
            }
        )
        self.store.put(
            "worker",
            worker_id,
            worker.model_dump(mode="json", by_alias=True),
            worker.last_heartbeat_at.isoformat(),
        )
        self._event("worker", "worker.state", worker_id, {"state": state})
        if state is WorkerState.REVOKED:
            for task in self.list_tasks(
                worker_id=worker_id,
                states={TaskState.ASSIGNED, TaskState.RUNNING},
            ):
                can_retry = task.attempt < task.spec.max_attempts
                recovered = task.model_copy(
                    update={
                        "state": TaskState.QUEUED if can_retry else TaskState.FAILED,
                        "assigned_worker_id": None,
                        "lease_id": None,
                        "lease_expires_at": None,
                        "error": None
                        if can_retry
                        else {"code": "WORKER_REVOKED", "retryable": False},
                        "updated_at": now,
                    }
                )
                self.store.put(
                    "task",
                    recovered.task_id,
                    recovered.model_dump(mode="json", by_alias=True),
                    now.isoformat(),
                )
                self._event(
                    task.spec.upstream_service,
                    "task.requeued" if can_retry else "task.failed",
                    task.task_id,
                    {"reason": "WORKER_REVOKED", "previousWorkerId": worker_id},
                )
            await self.schedule()
        elif state is WorkerState.ACTIVE:
            await self.schedule()
        return worker

    async def reap_stale_workers(self, stale_after_seconds: int = 90) -> dict[str, int]:
        now = self._now()
        stale = 0
        requeued = 0
        failed = 0
        for worker in self.list_workers():
            age = (now - worker.last_heartbeat_at).total_seconds()
            if (
                worker.state not in {WorkerState.ACTIVE, WorkerState.DRAINING}
                or age <= stale_after_seconds
            ):
                continue
            stale += 1
            offline = worker.model_copy(update={"state": WorkerState.OFFLINE, "running_tasks": 0})
            self.store.put(
                "worker",
                worker.worker_id,
                offline.model_dump(mode="json", by_alias=True),
                now.isoformat(),
            )
            self._event("worker", "worker.offline", worker.worker_id, {"heartbeatAgeSeconds": age})
            for task in self.list_tasks(
                worker_id=worker.worker_id,
                states={TaskState.ASSIGNED, TaskState.RUNNING},
            ):
                can_retry = task.attempt < task.spec.max_attempts
                recovered = task.model_copy(
                    update={
                        "state": TaskState.QUEUED if can_retry else TaskState.FAILED,
                        "assigned_worker_id": None,
                        "lease_id": None,
                        "lease_expires_at": None,
                        "error": None
                        if can_retry
                        else {"code": "WORKER_HEARTBEAT_EXPIRED", "retryable": False},
                        "updated_at": now,
                    }
                )
                self.store.put(
                    "task",
                    task.task_id,
                    recovered.model_dump(mode="json", by_alias=True),
                    now.isoformat(),
                )
                self._event(
                    task.spec.upstream_service,
                    "task.requeued" if can_retry else "task.failed",
                    task.task_id,
                    {"reason": "WORKER_HEARTBEAT_EXPIRED", "previousWorkerId": worker.worker_id},
                )
                requeued += int(can_retry)
                failed += int(not can_retry)
        if stale:
            await self.schedule()
        return {"workersMarkedOffline": stale, "tasksRequeued": requeued, "tasksFailed": failed}

    def _worker_matches(self, worker: Worker, task: Task) -> bool:
        return (
            worker.state is WorkerState.ACTIVE
            and worker.running_tasks < worker.max_parallel_tasks
            and task.spec.image_template_id in worker.image_template_ids
            and task.spec.required_capabilities.issubset(worker.capabilities)
        )

    def _worker_rank(self, worker: Worker, task: Task) -> tuple[int, int, str]:
        preferred = task.spec.preferred_locations
        location_rank = (
            preferred.index(worker.location) if worker.location in preferred else len(preferred)
        )
        return location_rank, worker.running_tasks, worker.worker_id

    def dry_run_placement(self, spec: TaskSpec) -> dict[str, Any]:
        """Resolve placement without creating, leasing, or executing a task."""
        image = self.store.get("image", spec.image_template_id)
        if image is None:
            return {"accepted": False, "reasons": ["IMAGE_TEMPLATE_NOT_FOUND"]}
        if image.get("state") != "VERIFIED" or not _DIGEST_PATTERN.fullmatch(
            str(image.get("digest") or "")
        ):
            return {"accepted": False, "reasons": ["IMAGE_TEMPLATE_NOT_VERIFIED"]}
        entrypoint = list(image.get("entrypoint") or ())
        if not entrypoint or spec.command[: len(entrypoint)] != entrypoint:
            return {"accepted": False, "reasons": ["COMMAND_NOT_ALLOWED_BY_IMAGE"]}
        probe = Task(
            taskId="dry-run",
            spec=spec,
            state=TaskState.QUEUED,
            attempt=0,
            createdAt=self._now(),
            updatedAt=self._now(),
        )
        candidates = sorted(
            (worker for worker in self.list_workers() if self._worker_matches(worker, probe)),
            key=lambda worker: self._worker_rank(worker, probe),
        )
        if not candidates:
            return {
                "accepted": False,
                "reasons": ["NO_MATCHING_ACTIVE_WORKER"],
                "requiredCapabilities": sorted(spec.required_capabilities),
            }
        worker = candidates[0]
        return {
            "accepted": True,
            "location": worker.location,
            "workerId": worker.worker_id,
            "reasons": [],
        }

    async def schedule(self, task_id: str | None = None) -> Task | None:
        async with self._schedule_lock:
            tasks = [self.get_task(task_id)] if task_id else self.list_tasks()
            workers = self.list_workers()
            selected_task: Task | None = None
            for task in sorted(tasks, key=lambda item: (-item.spec.priority, item.created_at)):
                if task.state not in {TaskState.QUEUED, TaskState.WAITING_FOR_EXECUTOR}:
                    continue
                candidates = sorted(
                    (worker for worker in workers if self._worker_matches(worker, task)),
                    key=lambda worker: self._worker_rank(worker, task),
                )
                now = self._now()
                if not candidates:
                    task = task.model_copy(
                        update={"state": TaskState.WAITING_FOR_EXECUTOR, "updated_at": now}
                    )
                else:
                    worker = candidates[0]
                    lease_id = self._id("lease")
                    task = task.model_copy(
                        update={
                            "state": TaskState.ASSIGNED,
                            "assigned_worker_id": worker.worker_id,
                            "lease_id": lease_id,
                            "lease_expires_at": now
                            + timedelta(seconds=self.lease_seconds),
                            "attempt": task.attempt + 1,
                            "updated_at": now,
                        }
                    )
                    worker = worker.model_copy(
                        update={"running_tasks": worker.running_tasks + 1, "last_heartbeat_at": now}
                    )
                    placement = {
                            "taskId": task.task_id,
                            "workerId": worker.worker_id,
                            "leaseId": lease_id,
                            "leaseExpiresAt": task.lease_expires_at.isoformat(),
                            "attempt": task.attempt,
                            "createdAt": now.isoformat(),
                        }
                    self.store.put_many_with_event(
                        [
                            (
                                "worker",
                                worker.worker_id,
                                worker.model_dump(mode="json", by_alias=True),
                                now.isoformat(),
                            ),
                            (
                                "placement",
                                task.task_id,
                                placement,
                                now.isoformat(),
                            ),
                            (
                                "task",
                                task.task_id,
                                task.model_dump(mode="json", by_alias=True),
                                now.isoformat(),
                            ),
                        ],
                        upstream_service=task.spec.upstream_service,
                        event_type="task.assigned",
                        subject_id=task.task_id,
                        event_payload={"workerId": worker.worker_id, "leaseId": lease_id},
                        created_at=now.isoformat(),
                    )
                    workers = [
                        worker if item.worker_id == worker.worker_id else item for item in workers
                    ]
                if not candidates:
                    self.store.put(
                        "task",
                        task.task_id,
                        task.model_dump(mode="json", by_alias=True),
                        now.isoformat(),
                    )
                selected_task = task
            return selected_task

    async def complete_task(self, task_id: str, payload: TaskCompletion) -> Task:
        task = self.get_task(task_id)
        now = self._now()
        if (
            task.lease_id != payload.lease_id
            or task.state not in {TaskState.ASSIGNED, TaskState.RUNNING}
            or task.lease_expires_at is None
            or task.lease_expires_at <= now
        ):
            raise OrchestratorConflict("invalid_or_expired_lease")
        state = TaskState.SUCCEEDED if payload.succeeded else TaskState.FAILED
        task = task.model_copy(
            update={
                "state": state,
                "result": {
                    "outputArtifacts": payload.output_artifacts,
                    "metrics": payload.metrics,
                    "actualCredits": payload.actual_credits,
                }
                if payload.succeeded
                else None,
                "error": payload.error if not payload.succeeded else None,
                "lease_expires_at": None,
                "updated_at": now,
            }
        )
        entities = [
            (
                "task",
                task_id,
                task.model_dump(mode="json", by_alias=True),
                now.isoformat(),
            )
        ]
        if task.assigned_worker_id:
            raw = self.store.get("worker", task.assigned_worker_id)
            if raw:
                worker = Worker.model_validate(raw).model_copy(
                    update={
                        "running_tasks": max(0, Worker.model_validate(raw).running_tasks - 1),
                        "last_heartbeat_at": now,
                    }
                )
                entities.append(
                    (
                        "worker",
                        worker.worker_id,
                        worker.model_dump(mode="json", by_alias=True),
                        now.isoformat(),
                    )
                )
        self.store.put_many_with_event(
            entities,
            upstream_service=task.spec.upstream_service,
            event_type="task.completed",
            subject_id=task_id,
            event_payload={"state": state, "result": task.result, "error": task.error},
            created_at=now.isoformat(),
        )
        await self.schedule()
        return task

    async def start_task(self, task_id: str, payload: TaskStart) -> Task:
        task = self.get_task(task_id)
        now = self._now()
        if (
            task.lease_id != payload.lease_id
            or task.state is not TaskState.ASSIGNED
            or task.lease_expires_at is None
            or task.lease_expires_at <= now
        ):
            raise OrchestratorConflict("invalid_or_expired_lease")
        task = task.model_copy(
            update={
                "state": TaskState.RUNNING,
                "lease_expires_at": now + timedelta(seconds=self.lease_seconds),
                "updated_at": now,
            }
        )
        self.store.put_many_with_event(
            [
                (
                    "task",
                    task_id,
                    task.model_dump(mode="json", by_alias=True),
                    now.isoformat(),
                )
            ],
            upstream_service=task.spec.upstream_service,
            event_type="task.started",
            subject_id=task_id,
            event_payload={
                "workerId": task.assigned_worker_id,
                "leaseId": task.lease_id,
            },
            created_at=now.isoformat(),
        )
        return task

    def _released_worker(self, task: Task, now: datetime) -> Worker | None:
        if not task.assigned_worker_id:
            return None
        raw = self.store.get("worker", task.assigned_worker_id)
        if not raw:
            return None
        current = Worker.model_validate(raw)
        return current.model_copy(
            update={
                "running_tasks": max(0, current.running_tasks - 1),
                "last_heartbeat_at": now,
            }
        )

    async def cancel_task(self, task_id: str) -> Task:
        task = self.get_task(task_id)
        if task.state in {TaskState.SUCCEEDED, TaskState.FAILED, TaskState.CANCELLED}:
            raise OrchestratorConflict("task_is_terminal")
        now = self._now()
        task = task.model_copy(
            update={
                "state": TaskState.CANCELLED,
                "lease_expires_at": None,
                "updated_at": now,
            }
        )
        entities = [
            (
                "task",
                task_id,
                task.model_dump(mode="json", by_alias=True),
                now.isoformat(),
            )
        ]
        worker = self._released_worker(task, now)
        if worker is not None:
            entities.append(
                (
                    "worker",
                    worker.worker_id,
                    worker.model_dump(mode="json", by_alias=True),
                    now.isoformat(),
                )
            )
        self.store.put_many_with_event(
            entities,
            upstream_service=task.spec.upstream_service,
            event_type="task.cancelled",
            subject_id=task_id,
            event_payload={"state": task.state},
            created_at=now.isoformat(),
        )
        await self.schedule()
        return task

    async def retry_task(self, task_id: str) -> Task:
        task = self.get_task(task_id)
        if task.state is not TaskState.FAILED or task.attempt >= task.spec.max_attempts:
            raise OrchestratorConflict("task_not_retryable")
        now = self._now()
        task = task.model_copy(
            update={
                "state": TaskState.QUEUED,
                "assigned_worker_id": None,
                "lease_id": None,
                "lease_expires_at": None,
                "error": None,
                "updated_at": now,
            }
        )
        self.store.put(
            "task", task_id, task.model_dump(mode="json", by_alias=True), now.isoformat()
        )
        return (await self.schedule(task_id)) or task

    def events(self, after: int, upstream_service: str | None) -> list[dict[str, Any]]:
        return self.store.events(after, upstream_service)

    def list_images(self) -> list[dict[str, Any]]:
        return self.store.list("image")

    def list_images_page(
        self, *, limit: int = 50, offset: int = 0
    ) -> tuple[list[dict[str, Any]], int]:
        return self.store.list_page("image", limit=limit, offset=offset)

    def save_image(self, image_id: str | None, payload: ImageTemplateWrite) -> dict[str, Any]:
        now = self._now().isoformat()
        identity = image_id or self._id("image")
        item = {
            "imageTemplateId": identity,
            **payload.model_dump(mode="json", by_alias=True),
            "state": "DRAFT",
            "updatedAt": now,
        }
        self.store.put("image", identity, item, now)
        return item

    def verify_image(self, image_id: str) -> dict[str, Any]:
        item = self.store.get("image", image_id)
        if item is None:
            raise OrchestratorNotFound("image_not_found")
        if not _DIGEST_PATTERN.fullmatch(str(item.get("digest") or "")):
            raise OrchestratorConflict("immutable_sha256_digest_required")
        if "@sha256:" not in str(item.get("image") or ""):
            raise OrchestratorConflict("digest_pinned_image_reference_required")
        if not list(item.get("entrypoint") or ()):
            raise OrchestratorConflict("image_entrypoint_allowlist_required")
        item = {**item, "state": "VERIFIED", "verifiedAt": self._now().isoformat()}
        self.store.put("image", image_id, item, item["verifiedAt"])
        return item

    async def vast_search(self, payload: VastOfferSearch) -> dict[str, Any]:
        return await self.vast.search_offers(
            payload.filters, limit=payload.limit, instance_type=payload.instance_type
        )

    async def vast_create(
        self, payload: VastContainerCreate, idempotency_key: str
    ) -> tuple[dict[str, Any], bool]:
        image_template = self.store.get("image", payload.image_template_id)
        if image_template is None:
            raise OrchestratorNotFound("image_template_not_found")
        if image_template.get("state") != "VERIFIED" or not _DIGEST_PATTERN.fullmatch(
            str(image_template.get("digest") or "")
        ):
            raise OrchestratorConflict("image_template_not_verified")
        now = self._now().isoformat()
        container_id = self._id("container")
        provider_label = f"{_VAST_OWNERSHIP_PREFIX}{container_id}:{payload.label}"[:1024]
        pending = {
            "containerId": container_id,
            "provider": "vast-ai",
            "providerInstanceId": None,
            "location": Location.CLOUD,
            "state": "PROVISIONING",
            "desiredState": payload.target_state.upper(),
            "label": payload.label,
            "providerLabel": provider_label,
            "image": image_template["image"],
            "imageTemplateId": payload.image_template_id,
            "imageDigest": image_template["digest"],
            "createdAt": now,
            "lastReconciledAt": None,
        }
        reserved_id, created = self.store.reserve_entity_once(
            namespace=_VAST_IDEMPOTENCY_NAMESPACE,
            idempotency_key=idempotency_key,
            entity_type="container",
            entity_id=container_id,
            payload=pending,
            created_at=now,
        )
        if not created:
            existing = self.store.get("container", reserved_id)
            if existing is None:
                raise OrchestratorConflict("container_create_reservation_corrupt")
            if existing.get("providerInstanceId") is None:
                raise OrchestratorConflict("container_create_pending_reconciliation")
            return existing, False

        result = await self.vast.create_instance(
            payload.offer_id,
            {
                "image": image_template["image"],
                "label": provider_label,
                "disk": payload.disk_gb,
                "runtype": "ssh_direct",
                "target_state": payload.target_state,
                "env": payload.environment,
            },
        )
        instance_id = int(result["new_contract"])
        record = {
            **pending,
            "providerInstanceId": instance_id,
            "providerCreateResponseReceivedAt": self._now().isoformat(),
        }
        self.store.put("container", record["containerId"], record, now)
        self._event(
            "provider",
            "container.created",
            record["containerId"],
            {"provider": "vast-ai", "providerInstanceId": instance_id},
        )
        return record, True

    def list_containers(self) -> list[dict[str, Any]]:
        return self.store.list("container")

    def list_containers_page(
        self, *, limit: int = 50, offset: int = 0
    ) -> tuple[list[dict[str, Any]], int]:
        return self.store.list_page("container", limit=limit, offset=offset)

    @staticmethod
    def _provider_cost(instance: dict[str, Any]) -> dict[str, str | int | None]:
        try:
            hourly_rate = Decimal(str(instance.get("dph_total")))
            runtime_seconds = max(0, int(float(instance.get("client_run_time") or 0)))
            estimated_cost = hourly_rate * Decimal(runtime_seconds) / Decimal(3600)
            return {
                "observedHourlyRateUsd": format(hourly_rate, "f"),
                "observedRuntimeSeconds": runtime_seconds,
                "estimatedProviderCostUsd": format(
                    estimated_cost.quantize(Decimal("0.000001")), "f"
                ),
            }
        except (InvalidOperation, TypeError, ValueError):
            return {
                "observedHourlyRateUsd": None,
                "observedRuntimeSeconds": None,
                "estimatedProviderCostUsd": None,
            }

    @staticmethod
    def _provider_state(actual_status: Any) -> str:
        return {
            "running": "RUNNING",
            "stopped": "STOPPED",
            "frozen": "FROZEN",
            "exited": "FAILED",
            "unknown": "UNAVAILABLE",
            "offline": "UNAVAILABLE",
            "rebooting": "PROVISIONING",
            "loading": "PROVISIONING",
        }.get(str(actual_status or "").lower(), "PROVISIONING")

    def _reconciled_container(
        self, record: dict[str, Any], instance: dict[str, Any], now: str
    ) -> dict[str, Any]:
        return {
            **record,
            "providerInstanceId": int(instance["id"]),
            "state": self._provider_state(instance.get("actual_status")),
            "providerStatus": instance.get("actual_status"),
            "providerStatusMessage": instance.get("status_msg"),
            **self._provider_cost(instance),
            "lastReconciledAt": now,
        }

    async def reconcile_vast_containers(self) -> dict[str, Any]:
        """Converge durable records with Vast and surface orphan rentals."""

        if not self.vast.enabled:
            raise OrchestratorConflict("vast_ai_not_configured")
        now = self._now().isoformat()
        provider_instances = await self.vast.list_instances()
        owned = [
            item
            for item in provider_instances
            if str(item.get("label") or "").startswith(_VAST_OWNERSHIP_PREFIX)
        ]
        by_id = {int(item["id"]): item for item in owned}
        by_label = {str(item.get("label")): item for item in owned}
        tracked = [
            item
            for item in self.list_containers()
            if item.get("provider") == "vast-ai" and item.get("state") != "DESTROYED"
        ]
        matched_ids: set[int] = set()
        updated = missing = discovered = 0
        for record in tracked:
            provider_id = record.get("providerInstanceId")
            instance = by_id.get(int(provider_id)) if provider_id is not None else None
            if instance is None:
                instance = by_label.get(str(record.get("providerLabel") or ""))
            if instance is None:
                reconciled = {
                    **record,
                    "state": "MISSING",
                    "providerStatus": "not_found",
                    "lastReconciledAt": now,
                }
                missing += 1
            else:
                matched_ids.add(int(instance["id"]))
                reconciled = self._reconciled_container(record, instance, now)
                if record.get("state") == "ORPHANED":
                    reconciled["state"] = "ORPHANED"
                updated += 1
            self.store.put("container", record["containerId"], reconciled, now)
            self._event(
                "provider",
                "container.reconciled",
                record["containerId"],
                {
                    "state": reconciled["state"],
                    "providerStatus": reconciled["providerStatus"],
                },
            )

        for instance in owned:
            provider_id = int(instance["id"])
            if provider_id in matched_ids:
                continue
            provider_label = str(instance.get("label") or "")
            embedded_id = provider_label[len(_VAST_OWNERSHIP_PREFIX) :].split(":", 1)[0]
            container_id = (
                embedded_id if embedded_id.startswith("container_") else self._id("container")
            )
            existing = self.store.get("container", container_id)
            if existing is not None and existing.get("state") == "DESTROYED":
                continue
            orphan = self._reconciled_container(
                {
                    "containerId": container_id,
                    "provider": "vast-ai",
                    "providerInstanceId": provider_id,
                    "location": Location.CLOUD,
                    "state": "ORPHANED",
                    "desiredState": None,
                    "label": provider_label.split(":", 2)[-1],
                    "providerLabel": provider_label,
                    "image": instance.get("image_uuid"),
                    "imageTemplateId": None,
                    "imageDigest": None,
                    "createdAt": now,
                },
                instance,
                now,
            )
            orphan["state"] = "ORPHANED"
            self.store.put("container", container_id, orphan, now)
            self._event(
                "provider",
                "container.orphaned",
                container_id,
                {"provider": "vast-ai", "providerInstanceId": provider_id},
            )
            discovered += 1
        return {
            "provider": "vast-ai",
            "trackedUpdated": updated,
            "trackedMissing": missing,
            "orphansDiscovered": discovered,
            "reconciledAt": now,
        }

    async def vast_manage(self, container_id: str, state: str) -> dict[str, Any]:
        record = self.store.get("container", container_id)
        if record is None:
            raise OrchestratorNotFound("container_not_found")
        await self.vast.manage_instance(int(record["providerInstanceId"]), state.lower())
        record = {
            **record,
            "desiredState": state.upper(),
            "state": "PROVISIONING",
            "updatedAt": self._now().isoformat(),
        }
        self.store.put("container", container_id, record, record["updatedAt"])
        return record

    async def vast_destroy(self, container_id: str) -> None:
        record = self.store.get("container", container_id)
        if record is None:
            raise OrchestratorNotFound("container_not_found")
        await self.vast.destroy_instance(int(record["providerInstanceId"]))
        record = {**record, "state": "DESTROYED", "destroyedAt": self._now().isoformat()}
        self.store.put("container", container_id, record, record["destroyedAt"])
