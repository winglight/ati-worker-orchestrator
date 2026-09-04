from __future__ import annotations

from datetime import UTC, datetime, timedelta

from fastapi.testclient import TestClient

from worker_orchestrator.application import create_app


def worker(
    worker_id: str,
    *,
    location: str = "LOCAL",
    capabilities: list[str] | None = None,
    capacity: int = 1,
) -> dict:
    return {
        "workerId": worker_id,
        "location": location,
        "capabilities": capabilities or ["cpu", "python"],
        "maxParallelTasks": capacity,
    }


def task(reference: str, *, capabilities: list[str] | None = None) -> dict:
    return {
        "upstreamService": "ml-research",
        "upstreamTaskRef": reference,
        "taskType": "TRAIN_MODEL",
        "requiredCapabilities": capabilities or ["cpu", "python"],
        "preferredLocations": ["LOCAL", "NETWORK", "CLOUD"],
        "imageTemplateId": "image-python-cpu",
        "command": ["python", "-m", "ati_ml_runner", "train", reference],
        "maxAttempts": 2,
    }


def test_health_and_internal_api_has_no_cloud_auth(tmp_path) -> None:
    with TestClient(create_app(database_path=str(tmp_path / "state.db"))) as client:
        assert client.get("/healthz").json()["status"] == "ok"
        assert client.get("/v1/workers").status_code == 200
        assert client.post("/v1/tasks", json=task("job-1")).status_code == 428


def test_task_lifecycle_capacity_and_idempotency(tmp_path) -> None:
    with TestClient(create_app(database_path=str(tmp_path / "state.db"))) as client:
        registered = client.post("/v1/workers", json=worker("local-1"))
        assert registered.status_code == 200

        first = client.post(
            "/v1/tasks",
            json=task("job-1"),
            headers={"Idempotency-Key": "job-1-attempt-1"},
        ).json()["task"]
        assert first["state"] == "ASSIGNED"
        assert first["assignedWorkerId"] == "local-1"

        replay = client.post(
            "/v1/tasks",
            json=task("job-1"),
            headers={"Idempotency-Key": "job-1-attempt-1"},
        )
        assert replay.status_code == 200
        assert replay.json()["created"] is False
        assert replay.json()["task"]["taskId"] == first["taskId"]

        second = client.post(
            "/v1/tasks",
            json=task("job-2"),
            headers={"Idempotency-Key": "job-2-attempt-1"},
        ).json()["task"]
        assert second["state"] == "WAITING_FOR_EXECUTOR"

        invalid = client.post(f"/v1/tasks/{first['taskId']}:start", json={"leaseId": "wrong"})
        assert invalid.status_code == 409
        started = client.post(
            f"/v1/tasks/{first['taskId']}:start",
            json={"leaseId": first["leaseId"]},
        ).json()["task"]
        assert started["state"] == "RUNNING"

        completed = client.post(
            f"/v1/tasks/{first['taskId']}:complete",
            json={
                "leaseId": first["leaseId"],
                "succeeded": True,
                "outputArtifacts": [{"uri": "s3://artifacts/model.bin"}],
                "metrics": {"auc": 0.71},
            },
        ).json()["task"]
        assert completed["state"] == "SUCCEEDED"
        assert completed["result"]["metrics"]["auc"] == 0.71

        scheduled_second = client.get(f"/v1/tasks/{second['taskId']}").json()["task"]
        assert scheduled_second["state"] == "ASSIGNED"
        assert scheduled_second["assignedWorkerId"] == "local-1"


def test_location_is_topology_and_compute_is_capability(tmp_path) -> None:
    with TestClient(create_app(database_path=str(tmp_path / "state.db"))) as client:
        client.post(
            "/v1/workers",
            json=worker("network-gpu", location="NETWORK", capabilities=["gpu", "cuda"]),
        )
        client.post(
            "/v1/workers",
            json=worker("cloud-gpu", location="CLOUD", capabilities=["gpu", "cuda"]),
        )
        spec = task("sequence-job", capabilities=["gpu", "cuda"])
        spec["preferredLocations"] = ["CLOUD", "NETWORK"]
        result = client.post(
            "/v1/tasks",
            json=spec,
            headers={"Idempotency-Key": "sequence-job-1"},
        ).json()["task"]
        assert result["assignedWorkerId"] == "cloud-gpu"
        locations = {item["location"] for item in client.get("/v1/workers").json()["items"]}
        assert locations == {"NETWORK", "CLOUD"}


def test_dry_run_placement_has_no_task_or_lease_side_effect(tmp_path) -> None:
    with TestClient(create_app(database_path=str(tmp_path / "state.db"))) as client:
        client.post("/v1/workers", json=worker("local-1"))
        before = client.get("/v1/tasks").json()["items"]
        result = client.post("/v1/placements:dry-run", json=task("probe")).json()["placement"]
        after = client.get("/v1/tasks").json()["items"]

    assert result == {
        "accepted": True,
        "location": "LOCAL",
        "workerId": "local-1",
        "reasons": [],
    }
    assert before == after == []


def test_cancel_releases_slot_and_event_stream_is_ordered(tmp_path) -> None:
    with TestClient(create_app(database_path=str(tmp_path / "state.db"))) as client:
        client.post("/v1/workers", json=worker("local-1"))
        first = client.post(
            "/v1/tasks",
            json=task("job-1"),
            headers={"Idempotency-Key": "job-1"},
        ).json()["task"]
        second = client.post(
            "/v1/tasks",
            json=task("job-2"),
            headers={"Idempotency-Key": "job-2"},
        ).json()["task"]
        assert second["state"] == "WAITING_FOR_EXECUTOR"
        assert client.post(f"/v1/tasks/{first['taskId']}:cancel").status_code == 200
        assert client.get(f"/v1/tasks/{second['taskId']}").json()["task"]["state"] == "ASSIGNED"

        events = client.get("/v1/events", params={"upstreamService": "ml-research"}).json()["items"]
        assert [item["eventId"] for item in events] == sorted(item["eventId"] for item in events)
        assert {item["eventType"] for item in events} >= {
            "task.created",
            "task.assigned",
            "task.cancelled",
        }


def test_image_template_lifecycle_and_provider_status(tmp_path) -> None:
    with TestClient(create_app(database_path=str(tmp_path / "state.db"))) as client:
        created = client.post(
            "/v1/image-templates",
            json={
                "name": "Python CPU",
                "image": f"registry.example/ati/python-cpu@sha256:{'a' * 64}",
                "digest": f"sha256:{'a' * 64}",
                "entrypoint": ["python", "-m", "ati_ml_runner"],
                "defaultCapabilities": ["cpu", "python"],
            },
        ).json()["imageTemplate"]
        assert created["state"] == "DRAFT"
        verified = client.post(f"/v1/image-templates/{created['imageTemplateId']}:verify").json()[
            "imageTemplate"
        ]
        assert verified["state"] == "VERIFIED"
        assert client.get("/v1/providers/vast-ai/status").json()["configured"] is False


def test_task_rejects_unknown_or_unverified_image(tmp_path) -> None:
    with TestClient(create_app(database_path=str(tmp_path / "state.db"))) as client:
        missing = task("unknown-image")
        missing["imageTemplateId"] = "missing"
        assert (
            client.post(
                "/v1/tasks", json=missing, headers={"Idempotency-Key": "missing-image"}
            ).status_code
            == 409
        )
        draft = client.post(
            "/v1/image-templates",
            json={
                "name": "Mutable image",
                "image": "registry.example/ati/python-cpu:latest",
                "defaultCapabilities": ["cpu"],
            },
        ).json()["imageTemplate"]
        invalid = task("draft-image")
        invalid["imageTemplateId"] = draft["imageTemplateId"]
        assert (
            client.post(
                "/v1/tasks", json=invalid, headers={"Idempotency-Key": "draft-image"}
            ).status_code
            == 409
        )
        assert (
            client.post(f"/v1/image-templates/{draft['imageTemplateId']}:verify").status_code == 409
        )


def test_task_rejects_command_outside_verified_image_entrypoint(tmp_path) -> None:
    with TestClient(create_app(database_path=str(tmp_path / "state.db"))) as client:
        payload = task("unsafe-command")
        payload["command"] = ["sh", "-c", "whoami"]
        response = client.post(
            "/v1/tasks",
            json=payload,
            headers={"Idempotency-Key": "unsafe-command"},
        )

    assert response.status_code == 409
    assert response.json()["detail"] == "task_command_not_allowed_by_image"


def test_startup_repairs_legacy_builtin_image_without_entrypoint(tmp_path) -> None:
    app = create_app(database_path=str(tmp_path / "orchestrator.db"))
    with TestClient(app) as client:
        service = app.state.orchestrator
        current = service.store.get("image", "image-python-cpu")
        service.store.put(
            "image",
            "image-python-cpu",
            {**current, "entrypoint": []},
            current["updatedAt"],
        )
        service.seed_default_images()

        repaired = client.get("/v1/image-templates").json()["items"]
        cpu = next(item for item in repaired if item["imageTemplateId"] == "image-python-cpu")

    assert cpu["state"] == "VERIFIED"
    assert cpu["entrypoint"] == ["python", "-m", "ati_ml_runner"]


def test_assignment_filter_and_stale_worker_recovery(tmp_path) -> None:
    app = create_app(database_path=str(tmp_path / "state.db"))
    with TestClient(app) as client:
        client.post("/v1/workers", json=worker("local-stale"))
        assigned = client.post(
            "/v1/tasks",
            json=task("recover-me"),
            headers={"Idempotency-Key": "recover-me"},
        ).json()["task"]
        filtered = client.get(
            "/v1/tasks",
            params={"workerId": "local-stale", "state": "ASSIGNED"},
        ).json()["items"]
        assert [item["taskId"] for item in filtered] == [assigned["taskId"]]

        raw = app.state.orchestrator.store.get("worker", "local-stale")
        raw["lastHeartbeatAt"] = (datetime.now(UTC) - timedelta(minutes=5)).isoformat()
        app.state.orchestrator.store.put("worker", "local-stale", raw, raw["lastHeartbeatAt"])
        recovered = client.post(
            "/v1/maintenance/reap-stale-workers",
            params={"staleAfterSeconds": 30},
        ).json()
        assert recovered == {
            "workersMarkedOffline": 1,
            "tasksRequeued": 1,
            "tasksFailed": 0,
        }
        assert client.get("/v1/workers").json()["items"][0]["state"] == "OFFLINE"
        assert (
            client.get(f"/v1/tasks/{assigned['taskId']}").json()["task"]["state"]
            == "WAITING_FOR_EXECUTOR"
        )


def test_revoke_invalidates_active_lease_and_requeues_to_another_worker(tmp_path) -> None:
    with TestClient(create_app(database_path=str(tmp_path / "state.db"))) as client:
        client.post("/v1/workers", json=worker("local-a"))
        assigned = client.post(
            "/v1/tasks",
            json=task("revoke-me"),
            headers={"Idempotency-Key": "revoke-me"},
        ).json()["task"]
        assert assigned["assignedWorkerId"] == "local-a"
        client.post("/v1/workers", json=worker("local-b"))
        revoked = client.post("/v1/workers/local-a:revoke")
        reassigned = client.get(f"/v1/tasks/{assigned['taskId']}").json()["task"]
        late = client.post(
            f"/v1/tasks/{assigned['taskId']}:complete",
            json={"leaseId": assigned["leaseId"], "succeeded": True},
        )
    assert revoked.json()["worker"]["state"] == "REVOKED"
    assert reassigned["state"] == "ASSIGNED"
    assert reassigned["assignedWorkerId"] == "local-b"
    assert reassigned["leaseId"] != assigned["leaseId"]
    assert late.status_code == 409
