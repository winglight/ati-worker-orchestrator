from fastapi.testclient import TestClient
from test_orchestrator_api import task, worker

from worker_orchestrator.application import create_app


def test_local_only_never_falls_through_to_available_cloud_worker(tmp_path):
    with TestClient(create_app(database_path=str(tmp_path / "state.db"))) as client:
        client.post("/v1/workers", json=worker("cloud-idle", location="CLOUD", capacity=4))
        spec = {
            **task("local-only"),
            "preferredLocations": ["CLOUD"],
            "allowedLocations": ["LOCAL"],
        }
        result = client.post(
            "/v1/tasks", json=spec, headers={"Idempotency-Key": "local-only"}
        ).json()["task"]
        assert result["state"] == "WAITING_FOR_EXECUTOR" and result["assignedWorkerId"] is None
        client.post("/v1/workers", json=worker("local-approved", capacity=4))
        restored = client.get(f"/v1/tasks/{result['taskId']}").json()["task"]
        assert restored["assignedWorkerId"] == "local-approved"
        assert client.get("/v1/capabilities").json()["taskConstraints"] == {
            "allowedLocations": True,
            "allowedWorkerIds": True,
        }


def test_pinned_worker_identity_is_required_for_preview_and_real_assignment(tmp_path):
    with TestClient(create_app(database_path=str(tmp_path / "state.db"))) as client:
        client.post("/v1/workers", json=worker("other-local", capacity=4))
        client.post("/v1/workers", json=worker("paired-worker", location="CLOUD", capacity=4))
        spec = {
            **task("pinned"),
            "allowedLocations": ["LOCAL"],
            "allowedWorkerIds": ["paired-worker"],
        }
        assert not client.post("/v1/placements:dry-run", json=spec).json()["placement"]["accepted"]
        result = client.post("/v1/tasks", json=spec, headers={"Idempotency-Key": "pinned"}).json()[
            "task"
        ]
        assert result["state"] == "WAITING_FOR_EXECUTOR"
        client.post("/v1/workers", json=worker("paired-worker", location="LOCAL", capacity=4))
        restored = client.get(f"/v1/tasks/{result['taskId']}").json()["task"]
        assert restored["assignedWorkerId"] == "paired-worker"


def test_empty_hard_constraints_are_not_interpreted_as_unrestricted(tmp_path):
    with TestClient(create_app(database_path=str(tmp_path / "state.db"))) as client:
        for key in ("allowedLocations", "allowedWorkerIds"):
            result = client.post(
                "/v1/tasks", json={**task(key), key: []}, headers={"Idempotency-Key": key}
            )
            assert result.status_code == 422
