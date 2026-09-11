from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

import httpx
import pytest
from worker_orchestrator.worker_agent import WorkerAgent


def _task() -> dict:
    return {
        "taskId": "task-1",
        "spec": {
            "taskType": "TRAIN",
            "inputArtifacts": [{"artifactType": "DATASET", "contentHash": "a" * 64}],
            "outputContract": {"artifactType": "MODEL_CANDIDATE"},
        },
    }


def test_execution_environment_contains_immutable_task_context(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("WORKER_ARTIFACT_OUTPUT_ROOT", str(tmp_path / "artifacts"))

    environment = WorkerAgent._execution_environment(_task(), tmp_path / "task")

    assert environment["ATI_TASK_ID"] == "task-1"
    assert environment["ATI_TASK_TYPE"] == "TRAIN"
    assert '"artifactType":"DATASET"' in environment["ATI_INPUT_ARTIFACTS_JSON"]
    assert environment["ATI_ARTIFACT_OUTPUT_DIR"] == str(tmp_path / "artifacts")


def test_python_task_uses_worker_interpreter_not_ambient_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("WORKER_PYTHON_BIN", raising=False)
    assert WorkerAgent._resolved_command(["python", "-m", "ati_ml_runner", "train"])[
        0
    ] == sys.executable
    monkeypatch.setenv("WORKER_PYTHON_BIN", "/runtime/python")
    assert WorkerAgent._resolved_command(["python3", "job.py"])[0] == "/runtime/python"
    assert WorkerAgent._resolved_command(["bash", "job.sh"])[0] == "bash"


def test_worker_refuses_undeclared_host_runtime(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("WORKER_RUNTIME_MODE", raising=False)
    monkeypatch.delenv("DOCKER_CONTAINER", raising=False)
    monkeypatch.setattr(Path, "exists", lambda self: False)
    with pytest.raises(RuntimeError, match="worker_container_runtime_required"):
        WorkerAgent._require_isolated_runtime()

    monkeypatch.setenv("WORKER_RUNTIME_MODE", "container")
    monkeypatch.setenv("DOCKER_CONTAINER", "true")
    WorkerAgent._require_isolated_runtime()


def test_worker_registration_requires_declared_image_templates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("WORKER_IMAGE_TEMPLATE_IDS", raising=False)
    with pytest.raises(RuntimeError, match="worker_image_template_ids_required"):
        WorkerAgent()

    monkeypatch.setenv("WORKER_IMAGE_TEMPLATE_IDS", "image-python-cpu,image-ati-core")
    agent = WorkerAgent()
    assert agent.image_template_ids == ["image-ati-core", "image-python-cpu"]


def test_worker_result_must_match_output_contract() -> None:
    valid = {
        "outputArtifacts": [
            {
                "artifactType": "MODEL_CANDIDATE",
                "contentHash": "a" * 64,
                "storageUri": "file:///artifacts/model.json",
            }
        ],
        "metrics": {"auc": 0.71},
        "actualCredits": "0.250000",
    }

    assert WorkerAgent._validated_result(
        valid, {"artifactType": "MODEL_CANDIDATE"}
    ) == valid

    invalid = {
        **valid,
        "outputArtifacts": [{**valid["outputArtifacts"][0], "artifactType": "SHELL_OUTPUT"}],
    }
    with pytest.raises(ValueError, match="type_mismatch"):
        WorkerAgent._validated_result(invalid, {"artifactType": "MODEL_CANDIDATE"})


def test_worker_result_rejects_non_hash_and_missing_artifact() -> None:
    with pytest.raises(ValueError, match="requires_output_artifact"):
        WorkerAgent._validated_result(
            {"outputArtifacts": [], "metrics": {}, "actualCredits": "0.0"},
            {"artifactType": "MODEL_CANDIDATE"},
        )
    with pytest.raises(ValueError, match="contract_invalid"):
        WorkerAgent._validated_result(
            {
                "outputArtifacts": [
                    {
                        "artifactType": "MODEL_CANDIDATE",
                        "contentHash": "not-a-hash",
                        "storageUri": "file:///artifacts/model.json",
                    }
                ],
                "metrics": {},
                "actualCredits": "0.0",
            },
            {"artifactType": "MODEL_CANDIDATE"},
        )


@pytest.mark.asyncio
async def test_worker_cancellation_is_received_from_task_event() -> None:
    agent = WorkerAgent.__new__(WorkerAgent)
    agent._cancel_requested = set()
    cancel_event = asyncio.Event()
    agent._cancel_events = {"task-1": cancel_event}

    await agent._handle_orchestrator_event(
        {"eventType": "task.cancelled", "subjectId": "task-1"}
    )

    assert "task-1" in agent._cancel_requested
    assert cancel_event.is_set()


@pytest.mark.asyncio
async def test_worker_assignment_is_received_from_task_event() -> None:
    agent = WorkerAgent.__new__(WorkerAgent)
    agent._cancel_requested = set()
    agent._scheduled_tasks = set()
    agent.running = set()
    agent.max_parallel = 1
    agent.worker_id = "worker-1"
    received: list[dict] = []
    agent.spawn = lambda _client, task: received.append(task)  # type: ignore[method-assign]

    task = {"taskId": "task-1", "spec": {"command": ["python", "job.py"]}}
    await agent._handle_orchestrator_event(
        {
            "eventType": "task.assigned",
            "payload": {"workerId": "worker-1", "task": task},
        },
        client=object(),  # type: ignore[arg-type]
    )

    assert received == [task]


@pytest.mark.asyncio
async def test_worker_forwards_stderr_in_bounded_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("WORKER_IMAGE_TEMPLATE_IDS", "image-python-cpu")
    agent = WorkerAgent()
    requests: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(json.loads(request.content))
        return httpx.Response(200, json={"task": {}})

    reader = asyncio.StreamReader()
    for index in range(21):
        reader.feed_data(f"container log {index}\n".encode())
    reader.feed_eof()
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        tail = await agent._forward_stderr(client, "task-1", "lease-1", reader)

    assert [len(item["entries"]) for item in requests] == [20, 1]
    assert all(item["leaseId"] == "lease-1" for item in requests)
    assert tail.endswith("container log 20")
