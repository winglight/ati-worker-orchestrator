"""Worker agent for local, network, and provider-created containers."""

from __future__ import annotations

import asyncio
import json
import inspect
import logging
import os
import re
import socket
import sys
from collections import deque
from contextlib import suppress
from pathlib import Path
from typing import Any
from urllib.parse import quote

import httpx

from .contracts import OPTION_ARCHIVE_CAPABILITY, OPTION_ARCHIVE_TASK, TaskSpec
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed

LOGGER = logging.getLogger(__name__)


class WorkerAgent:
    def __init__(self) -> None:
        self.base_url = os.environ.get(
            "ORCHESTRATOR_URL", "http://ati-worker-orchestrator:8120"
        ).rstrip("/")
        self.cloud_mode = bool(os.environ.get("WORKER_CLOUD_GATEWAY_URL"))
        self.cloud_token = ""
        if self.cloud_mode:
            from .installation import load_installation
            installation = load_installation(os.environ["WORKER_INSTALLATION_FILE"])
            self.base_url = os.environ["WORKER_CLOUD_GATEWAY_URL"].rstrip("/")
            if not self.base_url.startswith("https://") and not self.base_url.startswith("http://localhost:") and not self.base_url.startswith("http://127.0.0.1:"):
                raise RuntimeError("cloud_worker_requires_tls")
            self.cloud_token = installation["credential"]
            os.environ["WORKER_ID"] = installation["worker"]["workerId"]
            os.environ["WORKER_CAPABILITIES"] = ",".join(installation["worker"]["capabilities"])
            os.environ["WORKER_IMAGE_TEMPLATE_IDS"] = ",".join(installation["worker"]["imageTemplateIds"])
            os.environ["WORKER_MAX_PARALLEL_TASKS"] = str(installation["worker"]["maxParallelTasks"])
        self.worker_id = os.environ.get("WORKER_ID", f"worker-{socket.gethostname()}")
        self.api_url = (self.base_url + "/cloud/ml-workers/" + quote(self.worker_id, safe="")
                        if self.cloud_mode else self.base_url + "/v1")
        self.location = os.environ.get("WORKER_LOCATION", "LOCAL")
        self.capabilities = sorted(
            {
                item.strip()
                for item in os.environ.get("WORKER_CAPABILITIES", "cpu,python").split(",")
                if item.strip()
            }
        )
        self.image_template_ids = sorted(
            {
                item.strip()
                for item in os.environ.get("WORKER_IMAGE_TEMPLATE_IDS", "").split(",")
                if item.strip()
            }
        )
        if not self.image_template_ids:
            raise RuntimeError("worker_image_template_ids_required")
        self.max_parallel = int(os.environ.get("WORKER_MAX_PARALLEL_TASKS", "1"))
        self.heartbeat_seconds = float(
            os.environ.get("WORKER_HEARTBEAT_SECONDS", "30")
        )
        self.retry_seconds = float(os.environ.get("WORKER_RETRY_SECONDS", "2"))
        self.running: set[str] = set()
        # Heartbeat snapshots and task transitions use different transports.
        # Keep a snapshot stable until its server acknowledgement, otherwise an
        # empty heartbeat sent just before :start can revoke the new lease.
        self._lease_transition = asyncio.Lock()
        self._heartbeat_ack = asyncio.Event()
        self.execution_tasks: set[asyncio.Task[None]] = set()
        self._scheduled_tasks: set[str] = set()
        self._cancel_requested: set[str] = set()
        self._cancel_events: dict[str, asyncio.Event] = {}
        self._event_cursor = 0
        self._demand_execution_task = None
        self._demand_idle_deadline = None
        self._execution_connected = asyncio.Event()

    @staticmethod
    def _task_directory(task_id: str) -> Path:
        safe_task_id = re.sub(r"[^A-Za-z0-9_.-]", "_", task_id)
        root = Path(os.environ.get("WORKER_TASK_ROOT", "/tmp/ati-worker-tasks")).resolve()
        directory = (root / safe_task_id).resolve()
        if root not in directory.parents:
            raise ValueError("invalid_task_id")
        directory.mkdir(parents=True, exist_ok=True)
        return directory

    @staticmethod
    def _execution_environment(task: dict[str, Any], task_directory: Path) -> dict[str, str]:
        spec = dict(task["spec"])
        environment = ({key: os.environ[key] for key in ('PATH', 'PYTHONPATH', 'LANG', 'TZ', 'WORKER_LOCATION',
                        'ATI_OPTIONS_RESEARCH_ROOT') if key in os.environ}
                       if spec['taskType'] == OPTION_ARCHIVE_TASK else dict(os.environ))
        environment.update(
            {
                "ATI_TASK_ID": str(task["taskId"]),
                "ATI_TASK_TYPE": str(spec["taskType"]),
                "ATI_TASK_SPEC_JSON": json.dumps(spec, sort_keys=True, separators=(",", ":")),
                "ATI_INPUT_ARTIFACTS_JSON": json.dumps(
                    spec.get("inputArtifacts") or [], sort_keys=True, separators=(",", ":")
                ),
                "ATI_OUTPUT_CONTRACT_JSON": json.dumps(
                    spec.get("outputContract") or {}, sort_keys=True, separators=(",", ":")
                ),
                "ATI_TASK_WORK_DIR": str(task_directory),
                "ATI_ARTIFACT_OUTPUT_DIR": os.environ.get(
                    "WORKER_ARTIFACT_OUTPUT_ROOT", str(task_directory / "outputs")
                ),
            }
        )
        return environment

    @staticmethod
    def _resolved_command(raw: list[Any]) -> list[str]:
        command = [str(item) for item in raw]
        if command and command[0] in {"python", "python3"}:
            # Bind to the verified image interpreter instead of its ambient PATH.
            command[0] = os.environ.get("WORKER_PYTHON_BIN", sys.executable)
        return command

    @staticmethod
    def _require_isolated_runtime() -> None:
        declared = os.environ.get("WORKER_RUNTIME_MODE", "").strip().lower()
        in_container = Path("/.dockerenv").exists() or os.environ.get(
            "DOCKER_CONTAINER", ""
        ).strip().lower() in {"1", "true", "yes", "on"}
        if declared != "container" or not in_container:
            raise RuntimeError("worker_container_runtime_required")

    @staticmethod
    def _validated_result(raw: Any, output_contract: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(raw, dict):
            raise ValueError("worker_result_must_be_object")
        outputs = raw.get("outputArtifacts")
        if not isinstance(outputs, list) or not outputs:
            raise ValueError("worker_result_requires_output_artifact")
        expected_type = str(output_contract.get("artifactType") or "").strip()
        for artifact in outputs:
            if not isinstance(artifact, dict):
                raise ValueError("worker_output_artifact_must_be_object")
            artifact_type = str(artifact.get("artifactType") or "").strip()
            content_hash = str(artifact.get("contentHash") or "").strip().lower()
            storage_uri = str(artifact.get("storageUri") or "").strip()
            if not artifact_type or not re.fullmatch(r"[0-9a-f]{64}", content_hash):
                raise ValueError("worker_output_artifact_contract_invalid")
            if not storage_uri:
                raise ValueError("worker_output_artifact_storage_uri_required")
            if expected_type and artifact_type != expected_type:
                raise ValueError("worker_output_artifact_type_mismatch")
        metrics = raw.get("metrics", {})
        if not isinstance(metrics, dict):
            raise ValueError("worker_metrics_must_be_object")
        actual_credits = str(raw.get("actualCredits", "0.000000"))
        if not re.fullmatch(r"\d+(?:\.\d{1,6})?", actual_credits):
            raise ValueError("worker_actual_credits_invalid")
        return {
            "outputArtifacts": outputs,
            "metrics": metrics,
            "actualCredits": actual_credits,
        }

    async def _retry_request(
        self,
        client: httpx.AsyncClient,
        method: str,
        url: str,
        **kwargs: Any,
    ) -> httpx.Response:
        while True:
            try:
                response = await client.request(method, url, **kwargs)
                response.raise_for_status()
                return response
            except (httpx.TransportError, httpx.TimeoutException):
                await asyncio.sleep(self.retry_seconds)

    async def register(self, client: httpx.AsyncClient) -> None:
        response = await client.post(
            f"{self.base_url}/v1/workers",
            json=self._registration_payload(),
        )
        response.raise_for_status()

    def _registration_payload(self) -> dict[str, Any]:
        return {
            "workerId": self.worker_id,
            "location": self.location,
            "provider": os.environ.get("WORKER_PROVIDER", "self-managed"),
            "capabilities": self.capabilities,
            "imageTemplateIds": self.image_template_ids,
            "maxParallelTasks": self.max_parallel,
            "metadata": {
                "hostname": socket.gethostname(),
                "agentVersion": "0.3.0-demand-worker",
            },
        }

    def _worker_stream_url(self) -> str:
        if self.base_url.startswith("https://"):
            base_url = "wss://" + self.base_url[len("https://") :]
        elif self.base_url.startswith("http://"):
            base_url = "ws://" + self.base_url[len("http://") :]
        else:
            raise ValueError("orchestrator_url_must_use_http_scheme")
        if self.cloud_mode:
            return f"{base_url}/cloud/ml-workers/{quote(self.worker_id, safe='')}/stream"
        return f"{base_url}/v1/workers/{quote(self.worker_id, safe='')}/stream"

    async def _handle_orchestrator_event(
        self,
        event: dict[str, Any],
        client: httpx.AsyncClient | None = None,
    ) -> None:
        event_type = str(event.get("eventType") or "")
        payload = event.get("payload")
        if event_type == "task.assigned":
            current_task = event.get("task")
            if (
                isinstance(current_task, dict)
                and str(current_task.get("state") or "") != "ASSIGNED"
            ):
                # Replayed assignment events carry the current durable task
                # snapshot. Do not resurrect a task that has already started
                # or reached a terminal state after a worker reconnect.
                return
            # The event payload is immutable history and may contain an expired
            # lease after reconnect. wait_for_events attaches the current
            # durable task snapshot at the top level; always prefer it so the
            # worker starts the currently assigned attempt rather than replaying
            # a stale lease and silently losing the newer assignment event.
            task = (
                current_task
                if isinstance(current_task, dict)
                else payload.get("task") if isinstance(payload, dict) else None
            )
            assigned_worker_id = (
                str(task.get("assignedWorkerId") or "")
                if isinstance(task, dict)
                else ""
            )
            if (
                client is not None
                and isinstance(payload, dict)
                and payload.get("workerId") == self.worker_id
                and isinstance(task, dict)
                and (not assigned_worker_id or assigned_worker_id == self.worker_id)
                and str(task.get("taskId") or "") not in self._cancel_requested
            ):
                self.spawn(client, task)
            return
        if event_type != "task.cancelled":
            return
        task_id = str(event.get("subjectId") or "").strip()
        if not task_id:
            return
        self._cancel_requested.add(task_id)
        cancel_event = self._cancel_events.get(task_id)
        if cancel_event is not None:
            cancel_event.set()

    async def _consume_worker_stream(
        self,
        connection: Any,
        stop_event: asyncio.Event,
        client: httpx.AsyncClient,
        cursor: int,
    ) -> int:
        await connection.send(
            json.dumps(
                {
                    "type": "register",
                    "worker": self._registration_payload(),
                    "afterEventId": cursor,
                },
                separators=(",", ":"),
            )
        )
        registration = json.loads(await connection.recv())
        if not isinstance(registration, dict) or registration.get("type") != "registered":
            raise RuntimeError("worker_stream_registration_failed")
        cursor = max(cursor, int(registration.get("eventCursor") or 0))
        self._event_cursor = cursor
        self._execution_connected.set()

        async def send_heartbeats() -> None:
            while not stop_event.is_set():
                async with self._lease_transition:
                    self._heartbeat_ack.clear()
                    await connection.send(
                        json.dumps(
                            {
                                "type": "heartbeat",
                                "runningTaskIds": sorted(self.running),
                            },
                            separators=(",", ":"),
                        )
                    )
                    await self._heartbeat_ack.wait()
                try:
                    await asyncio.wait_for(
                        stop_event.wait(), timeout=self.heartbeat_seconds
                    )
                except TimeoutError:
                    continue

        heartbeat_task = asyncio.create_task(
            send_heartbeats(), name="worker-orchestrator-heartbeat"
        )
        try:
            while not stop_event.is_set():
                message = json.loads(await connection.recv())
                if not isinstance(message, dict):
                    raise RuntimeError("worker_stream_message_must_be_object")
                message_type = str(message.get("type") or "")
                if message_type == "heartbeat.ack":
                    self._heartbeat_ack.set()
                    continue
                if message_type == "error":
                    raise RuntimeError(str(message.get("detail") or "worker_stream_error"))
                if message_type != "event":
                    raise RuntimeError("worker_stream_unsupported_message")
                event = message.get("event")
                if not isinstance(event, dict):
                    raise RuntimeError("worker_stream_event_must_be_object")
                await self._handle_orchestrator_event(event, client)
                cursor = max(cursor, int(event.get("eventId") or 0))
                # Persist progress on the agent before awaiting another frame.
                # If the socket drops, the caller must not restart from zero and
                # replay the full durable history again.
                self._event_cursor = cursor
        finally:
            heartbeat_task.cancel()
            with suppress(asyncio.CancelledError):
                await heartbeat_task
        return cursor

    async def _subscribe_orchestrator_events(
        self,
        stop_event: asyncio.Event,
        client: httpx.AsyncClient,
    ) -> None:
        """Keep one bidirectional stream for worker control and lease renewal."""

        proxy_options = {"proxy": None} if "proxy" in inspect.signature(connect).parameters else {}
        while not stop_event.is_set():
            try:
                async with connect(
                    self._worker_stream_url(),
                    additional_headers={"Authorization": "Bearer " + self.cloud_token} if self.cloud_mode else None,
                    open_timeout=10,
                    ping_interval=20,
                    ping_timeout=20,
                    **proxy_options,
                ) as connection:
                    await self._consume_worker_stream(
                        connection, stop_event, client, self._event_cursor
                    )
            except asyncio.CancelledError:
                raise
            except (
                ConnectionClosed,
                OSError,
                RuntimeError,
                ValueError,
                json.JSONDecodeError,
            ) as exc:
                LOGGER.warning("Worker Orchestrator control stream failed: %s", exc)
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=1.0)
            except TimeoutError:
                continue

    async def _forward_stderr(
        self,
        client: httpx.AsyncClient,
        task_id: str,
        lease_id: str,
        reader: asyncio.StreamReader,
    ) -> str:
        """Drain container stderr and persist small event-driven batches."""

        pending: list[dict[str, str]] = []
        tail: deque[str] = deque(maxlen=200)

        async def flush() -> None:
            if not pending:
                return
            entries = pending[:]
            pending.clear()
            try:
                await self._retry_request(
                    client,
                    "POST",
                    f"{self.api_url}/tasks/{task_id}:append-logs",
                    json={"leaseId": lease_id, "entries": entries},
                )
            except httpx.HTTPStatusError as error:
                # Cancellation invalidates the lease before the container can
                # finish draining its pipe. A conflict means the durable task
                # is already terminal; do not retry or resurrect it.
                if error.response.status_code != 409:
                    raise

        while True:
            try:
                raw = await asyncio.wait_for(reader.readline(), timeout=1.0)
            except TimeoutError:
                await flush()
                continue
            if not raw:
                await flush()
                return "\n".join(tail)[-8000:]
            message = raw.decode(errors="replace").rstrip("\r\n")
            if not message:
                continue
            # The API contract bounds an individual line. Preserve the useful
            # tail without allowing one malformed process line to grow state.
            message = message[-4000:]
            tail.append(message)
            pending.append({"stream": "STDERR", "message": message})
            if len(pending) >= 20:
                await flush()

    async def execute(self, client: httpx.AsyncClient, task: dict[str, Any]) -> None:
        task_id = str(task["taskId"])
        lease_id = str(task["leaseId"])
        archive = task['spec'].get('taskType') == OPTION_ARCHIVE_TASK
        if OPTION_ARCHIVE_CAPABILITY in self.capabilities or archive:
            spec = TaskSpec.model_validate(task['spec'])
            if (not archive or OPTION_ARCHIVE_CAPABILITY not in self.capabilities
                    or self.location != 'LOCAL' or self.worker_id not in spec.allowed_worker_ids):
                raise RuntimeError('local_option_archive_task_not_authorized')
        command = self._resolved_command(task["spec"]["command"])
        task_directory = self._task_directory(task_id)
        execution_environment = self._execution_environment(task, task_directory)
        cancel_event = self._cancel_events.setdefault(task_id, asyncio.Event())
        try:
            if task_id in self._cancel_requested or cancel_event.is_set():
                return
            async with self._lease_transition:
                self.running.add(task_id)
                await self._retry_request(
                    client,
                    "POST",
                    f"{self.api_url}/tasks/{task_id}:start",
                    json={"leaseId": lease_id},
                )
            process = await asyncio.create_subprocess_exec(
                *command,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                cwd=task_directory,
                env=execution_environment,
            )
            assert process.stdout is not None
            assert process.stderr is not None
            stdout_read = asyncio.create_task(process.stdout.read())
            stderr_forward = asyncio.create_task(process.stderr.read() if archive else
                self._forward_stderr(client, task_id, lease_id, process.stderr))
            if task_id in self._cancel_requested or cancel_event.is_set():
                process.terminate()
                await process.wait()
                await stdout_read
                await stderr_forward
                return
            process_wait = asyncio.create_task(process.wait())
            cancel_wait = asyncio.create_task(cancel_event.wait())
            try:
                done, _ = await asyncio.wait(
                    {process_wait, cancel_wait},
                    return_when=asyncio.FIRST_COMPLETED,
                )
            finally:
                cancel_wait.cancel()
                with suppress(asyncio.CancelledError):
                    await cancel_wait
            if cancel_wait in done and not process_wait.done():
                process.terminate()
                try:
                    await asyncio.wait_for(process.wait(), timeout=5)
                except TimeoutError:
                    process.kill()
                    await process.wait()
                await stdout_read
                await stderr_forward
                return
            await process_wait
            stdout = await stdout_read
            stderr_tail = await stderr_forward
            if archive:
                stderr_tail = ''
            if cancel_event.is_set():
                return
            succeeded = process.returncode == 0
            result: dict[str, Any] = {}
            if succeeded:
                try:
                    result = self._validated_result(
                        json.loads(stdout.decode().strip() or "{}"),
                        dict(task["spec"].get("outputContract") or {}),
                    )
                except (json.JSONDecodeError, ValueError) as exc:
                    succeeded = False
                    stderr_tail = f"{stderr_tail}\ninvalid worker result: {exc}".strip()
            async with self._lease_transition:
                await self._retry_request(
                    client,
                    "POST",
                    f"{self.api_url}/tasks/{task_id}:complete",
                    json={
                        "leaseId": lease_id,
                        "succeeded": succeeded,
                        "outputArtifacts": result.get("outputArtifacts", []),
                        "metrics": result.get("metrics", {}),
                        "actualCredits": result.get("actualCredits", "0.000000"),
                        "error": None
                        if succeeded
                        else {
                            "code": "WORKER_COMMAND_FAILED",
                            "exitCode": process.returncode,
                            "stderr": stderr_tail[-8000:],
                        },
                    },
                )
                self.running.discard(task_id)
        finally:
            async with self._lease_transition:
                self.running.discard(task_id)
            self._scheduled_tasks.discard(task_id)
            self._cancel_events.pop(task_id, None)
            self._cancel_requested.discard(task_id)

    def spawn(self, client: httpx.AsyncClient, task: dict[str, Any]) -> None:
        task_id = str(task.get("taskId") or "").strip()
        if (
            not task_id
            or task_id in self._scheduled_tasks
            or task_id in self.running
            or len(self._scheduled_tasks) >= self.max_parallel
        ):
            return
        if self._demand_idle_deadline is not None:
            self._demand_idle_deadline.cancel()
            self._demand_idle_deadline = None
        self._scheduled_tasks.add(task_id)
        execution = asyncio.create_task(self.execute(client, task))
        self.execution_tasks.add(execution)
        execution.add_done_callback(self._execution_finished)

    def _execution_finished(self, execution: asyncio.Task[None]) -> None:
        self.execution_tasks.discard(execution)
        if self.cloud_mode and not self.execution_tasks:
            self._arm_demand_idle(10)
        if execution.cancelled():
            return
        try:
            error = execution.exception()
        except asyncio.CancelledError:
            return
        if error is not None:
            LOGGER.error(
                "Worker task execution failed before completion could be published",
                exc_info=(type(error), error, error.__traceback__),
            )

    def _arm_demand_idle(self, seconds):
        if self._demand_idle_deadline is not None:
            self._demand_idle_deadline.cancel()
        def stop_if_idle():
            self._demand_idle_deadline = None
            if not self.execution_tasks and self._demand_execution_task is not None:
                self._demand_execution_task.cancel()
        self._demand_idle_deadline = asyncio.get_running_loop().call_later(seconds, stop_if_idle)

    async def activate_execution(self):
        """Open task control only for an explicit authorized execution demand."""
        if self._demand_execution_task is None or self._demand_execution_task.done():
            self._execution_connected.clear()
            async def session():
                stop = asyncio.Event()
                async with httpx.AsyncClient(timeout=30, trust_env=False,
                    headers={"Authorization": "Bearer " + self.cloud_token}) as client:
                    try:
                        await self._subscribe_orchestrator_events(stop, client)
                    finally:
                        stop.set()
                        self._execution_connected.clear()
            self._demand_execution_task = asyncio.create_task(session(), name="demand-worker-execution")
        self._arm_demand_idle(60)
        await asyncio.wait_for(self._execution_connected.wait(), timeout=15)

    async def run(self) -> None:
        self._require_isolated_runtime()
        if self.cloud_mode:
            from .status_server import serve
            await serve(self)
            return
        async with httpx.AsyncClient(timeout=30, headers=(
            {"Authorization": "Bearer " + self.cloud_token} if self.cloud_mode else None)) as client:
            stop_event = asyncio.Event()
            event_subscription = asyncio.create_task(
                self._subscribe_orchestrator_events(stop_event, client),
                name="worker-orchestrator-events",
            )
            try:
                await event_subscription
            finally:
                stop_event.set()
                event_subscription.cancel()
                with suppress(asyncio.CancelledError):
                    await event_subscription


def main() -> None:
    asyncio.run(WorkerAgent().run())


if __name__ == "__main__":
    main()
