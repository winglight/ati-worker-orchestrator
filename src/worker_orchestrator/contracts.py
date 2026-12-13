from __future__ import annotations

from datetime import datetime
from enum import StrEnum
import re
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, model_validator

OPTION_ARCHIVE_CAPABILITY = 'options.qqq.archive'
OPTION_ARCHIVE_TASK = 'options.qqq_intraday_study.v1'


class Contract(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="forbid")


class Location(StrEnum):
    LOCAL = "LOCAL"
    NETWORK = "NETWORK"
    CLOUD = "CLOUD"


class WorkerState(StrEnum):
    ACTIVE = "ACTIVE"
    DRAINING = "DRAINING"
    OFFLINE = "OFFLINE"
    REVOKED = "REVOKED"


class TaskState(StrEnum):
    QUEUED = "QUEUED"
    WAITING_FOR_EXECUTOR = "WAITING_FOR_EXECUTOR"
    ASSIGNED = "ASSIGNED"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


class TaskSpec(Contract):
    upstream_service: str = Field(alias="upstreamService", min_length=1, max_length=191)
    upstream_task_ref: str = Field(alias="upstreamTaskRef", min_length=1, max_length=191)
    task_type: str = Field(alias="taskType", min_length=1, max_length=128)
    input_artifacts: list[dict[str, Any]] = Field(default_factory=list, alias="inputArtifacts")
    output_contract: dict[str, Any] = Field(default_factory=dict, alias="outputContract")
    required_capabilities: set[str] = Field(default_factory=set, alias="requiredCapabilities")
    preferred_locations: list[Location] = Field(default_factory=list, alias="preferredLocations")
    allowed_locations: list[Location] | None = Field(
        default=None, min_length=1, alias="allowedLocations"
    )
    allowed_worker_ids: set[str] | None = Field(
        default=None, min_length=1, alias="allowedWorkerIds"
    )
    execution_scope: dict[str, str] | None = Field(default=None, alias="executionScope")
    image_template_id: str = Field(alias="imageTemplateId", min_length=1, max_length=191)
    command: list[str] = Field(min_length=1)
    environment_refs: list[str] = Field(default_factory=list, alias="environmentRefs")
    priority: int = Field(default=100, ge=0, le=1000)
    max_attempts: int = Field(default=1, alias="maxAttempts", ge=1, le=20)

    @model_validator(mode='after')
    def protect_local_option_archives(self):
        if self.task_type != OPTION_ARCHIVE_TASK:
            if OPTION_ARCHIVE_CAPABILITY in self.required_capabilities:
                raise ValueError('The local option archive accepts only the registered study task type')
            return self
        if (self.upstream_service != 'strategy-studio' or self.allowed_locations != [Location.LOCAL]
                or not self.allowed_worker_ids or self.required_capabilities != {OPTION_ARCHIVE_CAPABILITY}
                or self.command != ['python3', '-m', 'ati_options.historical_ev.worker_job']
                or self.environment_refs or self.output_contract != {'artifactType': 'OPTION_STUDY_RECEIPT'}
                or len(self.input_artifacts) != 1):
            raise ValueError('QQQ option jobs run on allowlisted local archive workers with a receipt-only output')
        artifact = self.input_artifacts[0]
        identity = artifact.get('contentHash')
        if (not isinstance(identity, str) or not re.fullmatch(r'[a-f0-9]{64}', identity)
                or artifact != {'artifactType': 'OPTION_STUDY_MANIFEST', 'contentHash': identity,
                                'storageUri': f'local-study:{identity}'}):
            raise ValueError('QQQ option job input must name one retained local manifest')
        return self


class Task(Contract):
    task_id: str = Field(alias="taskId")
    spec: TaskSpec
    state: TaskState
    attempt: int
    assigned_worker_id: str | None = Field(default=None, alias="assignedWorkerId")
    lease_id: str | None = Field(default=None, alias="leaseId")
    lease_expires_at: datetime | None = Field(default=None, alias="leaseExpiresAt")
    result: dict[str, Any] | None = None
    error: dict[str, Any] | None = None
    logs: list[dict[str, Any]] = Field(default_factory=list)
    logs_truncated: bool = Field(default=False, alias="logsTruncated")
    created_at: datetime = Field(alias="createdAt")
    updated_at: datetime = Field(alias="updatedAt")


class WorkerRegistration(Contract):
    worker_id: str = Field(alias="workerId", min_length=1, max_length=191)
    location: Location
    provider: str = Field(default="self-managed", min_length=1, max_length=64)
    capabilities: set[str]
    image_template_ids: set[str] = Field(alias="imageTemplateIds", min_length=1)
    max_parallel_tasks: int = Field(default=1, alias="maxParallelTasks", ge=1, le=256)
    metadata: dict[str, Any] = Field(default_factory=dict)


class Worker(WorkerRegistration):
    state: WorkerState
    running_tasks: int = Field(alias="runningTasks", ge=0)
    last_heartbeat_at: datetime = Field(alias="lastHeartbeatAt")


class TaskCompletion(Contract):
    lease_id: str = Field(alias="leaseId", min_length=1)
    succeeded: bool
    output_artifacts: list[dict[str, Any]] = Field(default_factory=list, alias="outputArtifacts")
    metrics: dict[str, Any] = Field(default_factory=dict)
    actual_credits: str = Field(
        default="0.000000", alias="actualCredits", pattern=r"^\d+(\.\d{1,6})?$"
    )
    error: dict[str, Any] | None = None


class TaskStart(Contract):
    lease_id: str = Field(alias="leaseId", min_length=1)


class TaskLogEntry(Contract):
    stream: str = Field(pattern="^(STDERR|SYSTEM)$")
    message: str = Field(min_length=1, max_length=4000)


class TaskLogAppend(Contract):
    lease_id: str = Field(alias="leaseId", min_length=1)
    entries: list[TaskLogEntry] = Field(min_length=1, max_length=50)


class WorkerHeartbeat(Contract):
    running_task_ids: list[str] = Field(default_factory=list, alias="runningTaskIds")


class ImageTemplateWrite(Contract):
    name: str = Field(min_length=1, max_length=191)
    image: str = Field(min_length=1, max_length=512)
    digest: str | None = None
    entrypoint: list[str] = Field(default_factory=list)
    default_capabilities: set[str] = Field(default_factory=set, alias="defaultCapabilities")


class VastOfferSearch(Contract):
    filters: dict[str, Any] = Field(default_factory=dict)
    limit: int = Field(default=10, ge=1, le=100)
    instance_type: str = Field(default="ondemand", alias="instanceType")


class VastContainerCreate(Contract):
    offer_id: int = Field(alias="offerId", ge=1)
    image_template_id: str = Field(alias="imageTemplateId", min_length=1, max_length=191)
    label: str = Field(min_length=1, max_length=1024)
    disk_gb: float = Field(default=32, alias="diskGb", ge=8, le=2048)
    target_state: str = Field(default="running", alias="targetState", pattern="^(running|stopped)$")
    environment: dict[str, str] = Field(default_factory=dict)
