"""Pull-style worker agent for local, network, and provider-created containers."""

from __future__ import annotations

import asyncio
import json
import os
import re
import socket
import sys
from collections import deque
from pathlib import Path
from typing import Any

import httpx


class WorkerAgent:
    def __init__(self) -> None:
        self.base_url = os.environ.get(
            "ORCHESTRATOR_URL", "http://ati-worker-orchestrator:8120"
        ).rstrip("/")
        self.worker_id = os.environ.get("WORKER_ID", f"worker-{socket.gethostname()}")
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
        self.poll_seconds = float(os.environ.get("WORKER_POLL_SECONDS", "2"))
        self.running: set[str] = set()
        self.execution_tasks: set[asyncio.Task[None]] = set()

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
        environment = dict(os.environ)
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
                await asyncio.sleep(self.poll_seconds)

    async def register(self, client: httpx.AsyncClient) -> None:
        response = await client.post(
            f"{self.base_url}/v1/workers",
            json={
                "workerId": self.worker_id,
                "location": self.location,
                "provider": os.environ.get("WORKER_PROVIDER", "self-managed"),
                "capabilities": self.capabilities,
                "imageTemplateIds": self.image_template_ids,
                "maxParallelTasks": self.max_parallel,
                "metadata": {"hostname": socket.gethostname(), "agentVersion": "0.1.0"},
            },
        )
        response.raise_for_status()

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
                    f"{self.base_url}/v1/tasks/{task_id}:append-logs",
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
        command = self._resolved_command(task["spec"]["command"])
        task_directory = self._task_directory(task_id)
        execution_environment = self._execution_environment(task, task_directory)
        self.running.add(task_id)
        try:
            await self._retry_request(
                client,
                "POST",
                f"{self.base_url}/v1/tasks/{task_id}:start",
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
            stderr_forward = asyncio.create_task(
                self._forward_stderr(client, task_id, lease_id, process.stderr)
            )
            process_wait = asyncio.create_task(process.wait())
            while not process_wait.done():
                await asyncio.sleep(min(self.poll_seconds, 2))
                try:
                    current = await client.get(f"{self.base_url}/v1/tasks/{task_id}")
                    current.raise_for_status()
                except (httpx.TransportError, httpx.TimeoutException):
                    continue
                if current.json()["task"]["state"] != "CANCELLED":
                    continue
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
            await self._retry_request(
                client,
                "POST",
                f"{self.base_url}/v1/tasks/{task_id}:complete",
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
        finally:
            self.running.discard(task_id)

    def spawn(self, client: httpx.AsyncClient, task: dict[str, Any]) -> None:
        execution = asyncio.create_task(self.execute(client, task))
        self.execution_tasks.add(execution)
        execution.add_done_callback(self._execution_finished)

    def _execution_finished(self, execution: asyncio.Task[None]) -> None:
        self.execution_tasks.discard(execution)
        if execution.cancelled():
            return
        try:
            execution.exception()
        except asyncio.CancelledError:
            return

    async def run(self) -> None:
        self._require_isolated_runtime()
        async with httpx.AsyncClient(timeout=30) as client:
            registered = False
            while True:
                try:
                    if not registered:
                        await self.register(client)
                        registered = True
                    heartbeat = await client.post(
                        f"{self.base_url}/v1/workers/{self.worker_id}:heartbeat",
                        json={"runningTaskIds": sorted(self.running)},
                    )
                    if heartbeat.status_code == 404:
                        registered = False
                        continue
                    heartbeat.raise_for_status()
                    response = await client.get(
                        f"{self.base_url}/v1/tasks",
                        params=[("workerId", self.worker_id), ("state", "ASSIGNED")],
                    )
                    response.raise_for_status()
                    available = max(0, self.max_parallel - len(self.running))
                    for task in response.json().get("items", [])[:available]:
                        self.spawn(client, task)
                except (httpx.TransportError, httpx.TimeoutException, httpx.HTTPStatusError):
                    registered = False
                await asyncio.sleep(self.poll_seconds)


def main() -> None:
    asyncio.run(WorkerAgent().run())


if __name__ == "__main__":
    main()
