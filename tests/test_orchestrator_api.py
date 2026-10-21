from __future__ import annotations

import hashlib

import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient
from worker_orchestrator.application import create_app as create_unconfigured_app
from worker_orchestrator.contracts import TaskSpec

def create_app(**kwargs):
    """Explicit metadata fixtures for scheduler tests; these are not image execution evidence."""
    import hashlib
    from worker_orchestrator.contracts import ImageTemplateWrite
    from worker_orchestrator.service import DEFAULT_IMAGES
    app=create_unconfigured_app(**kwargs)
    service=app.state.orchestrator
    for item in DEFAULT_IMAGES:
        stored=service.store.get("image",item["imageTemplateId"])
        if stored.get("digest") != item["digest"]:
            continue
        digest="sha256:"+hashlib.sha256(item["imageTemplateId"].encode()).hexdigest()
        service.save_image(item["imageTemplateId"],ImageTemplateWrite(name=item["name"],
            image=item["image"].split("@")[0]+"@"+digest,digest=digest,entrypoint=item["entrypoint"],
            defaultCapabilities=item["defaultCapabilities"]),"fixture-image-"+item["imageTemplateId"])
        service.verify_image(item["imageTemplateId"],"fixture-verify-"+item["imageTemplateId"])
    return app



class FakeVastProvider:
    enabled = True

    def __init__(self) -> None:
        self.create_calls: list[tuple[int, dict]] = []
        self.manage_calls: list[tuple[int, str]] = []
        self.destroy_calls: list[int] = []
        self.instances: list[dict] = []

    async def create_instance(self, offer_id: int, body: dict) -> dict:
        self.create_calls.append((offer_id, body))
        return {"success": True, "new_contract": 707}

    async def list_instances(self) -> list[dict]:
        return self.instances

    async def manage_instance(self, instance_id: int, state: str) -> dict:
        self.manage_calls.append((instance_id, state))
        return {"success": True, "id": instance_id, "state": state}

    async def destroy_instance(self, instance_id: int) -> dict:
        self.destroy_calls.append(instance_id)
        return {"success": True, "id": instance_id}


def worker(
    worker_id: str,
    *,
    location: str = "LOCAL",
    capabilities: list[str] | None = None,
    capacity: int = 1,
    image_template_ids: list[str] | None = None,
) -> dict:
    return {
        "workerId": worker_id,
        "location": location,
        "capabilities": capabilities or ["cpu", "python"],
        "imageTemplateIds": image_template_ids or ["image-python-cpu"],
        "maxParallelTasks": capacity,
    }


def task(
    reference: str,
    *,
    capabilities: list[str] | None = None,
    upstream_service: str = "ml-research",
    max_attempts: int = 2,
) -> dict:
    return {
        "upstreamService": upstream_service,
        "upstreamTaskRef": reference,
        "taskType": "TRAIN_MODEL",
        "requiredCapabilities": capabilities or ["cpu", "python"],
        "preferredLocations": ["LOCAL", "NETWORK", "CLOUD"],
        "imageTemplateId": "image-python-cpu",
        "command": ["python", "-m", "ati_ml_runner", "train", reference],
        "maxAttempts": max_attempts,
    }


def test_generic_task_contract_is_shared_by_independent_upstreams(tmp_path) -> None:
    """The queue is infrastructure, not an ML/Strategy business repository."""

    with TestClient(create_app(database_path=str(tmp_path / "state.db"))) as client:
        assert client.post(
            "/v1/workers", json=worker("shared-cpu", capacity=2)
        ).status_code == 200

        # Idempotency keys are deliberately identical.  Their namespace is the
        # upstream service, so two unrelated callers cannot replay each other.
        first = client.post(
            "/v1/tasks",
            json=task("job-1", upstream_service="forecast-service"),
            headers={"Idempotency-Key": "dispatch-1"},
        )
        second = client.post(
            "/v1/tasks",
            json=task("job-1", upstream_service="document-analysis"),
            headers={"Idempotency-Key": "dispatch-1"},
        )

        assert first.status_code == second.status_code == 201
        assert first.json()["task"]["taskId"] != second.json()["task"]["taskId"]
        assert first.json()["task"]["assignedWorkerId"] == "shared-cpu"
        assert second.json()["task"]["assignedWorkerId"] == "shared-cpu"

        forecast = client.get(
            "/v1/tasks", params={"upstreamService": "forecast-service"}
        ).json()
        documents = client.get(
            "/v1/tasks", params={"upstreamService": "document-analysis"}
        ).json()
        assert forecast["total"] == documents["total"] == 1
        assert forecast["items"][0]["spec"]["upstreamService"] == "forecast-service"
        assert documents["items"][0]["spec"]["upstreamService"] == "document-analysis"

        # Business-specific identifiers must stay in the upstream service.  An
        # accidental Strategy/Backtest field is rejected rather than persisted
        # as a second source of business truth in the scheduler.
        leaked_business_spec = task("job-2", upstream_service="forecast-service")
        leaked_business_spec["strategyId"] = "strategy-owned-by-upstream"
        rejected = client.post(
            "/v1/tasks",
            json=leaked_business_spec,
            headers={"Idempotency-Key": "dispatch-2"},
        )
        assert rejected.status_code == 422


def test_health_and_internal_api_has_no_cloud_auth(tmp_path) -> None:
    with TestClient(create_app(database_path=str(tmp_path / "state.db"))) as client:
        assert client.get("/healthz").json()["status"] == "ok"
        assert client.get("/v1/workers").status_code == 200
        assert client.post("/v1/tasks", json=task("job-1")).status_code == 428


def test_worker_control_stream_carries_registration_and_heartbeat(tmp_path) -> None:
    with TestClient(create_app(database_path=str(tmp_path / "state.db"))) as client:
        with client.websocket_connect("/v1/workers/stream-worker/stream") as socket:
            socket.send_json(
                {
                    "type": "register",
                    "worker": worker("stream-worker"),
                    "afterEventId": 0,
                }
            )
            registered = socket.receive_json()
            assert registered["type"] == "registered"
            assert registered["worker"]["workerId"] == "stream-worker"
            assert isinstance(registered["eventCursor"], int)

            socket.send_json({"type": "heartbeat", "runningTaskIds": []})
            heartbeat = socket.receive_json()
            assert heartbeat["type"] == "heartbeat.ack"
            assert "worker" not in heartbeat


def test_operational_lists_are_paginated_inside_sqlite(tmp_path) -> None:
    with TestClient(create_app(database_path=str(tmp_path / "state.db"))) as client:
        for worker_id in ("local-1", "local-2", "local-3"):
            assert client.post("/v1/workers", json=worker(worker_id)).status_code == 200
        for index in range(3):
            assert client.post(
                "/v1/tasks",
                json=task(f"job-{index}"),
                headers={"Idempotency-Key": f"job-{index}"},
            ).status_code == 201

        workers_page = client.get("/v1/workers", params={"page": 2, "pageSize": 2})
        tasks_page = client.get(
            "/v1/tasks",
            params={
                "page": 1,
                "pageSize": 2,
                "upstreamService": "ml-research",
                "state": "ASSIGNED",
            },
        )
        images_page = client.get("/v1/image-templates", params={"pageSize": 1})
        containers_page = client.get("/v1/containers", params={"pageSize": 1})
        invalid = client.get("/v1/tasks", params={"pageSize": 101})

    assert workers_page.json()["total"] == 3
    assert workers_page.json()["page"] == 2
    assert len(workers_page.json()["items"]) == 1
    assert tasks_page.json()["total"] == 3
    assert len(tasks_page.json()["items"]) == 2
    assert all(item["state"] == "ASSIGNED" for item in tasks_page.json()["items"])
    assert images_page.json()["total"] >= 1
    assert len(images_page.json()["items"]) == 1
    assert containers_page.json() == {
        "items": [],
        "total": 0,
        "page": 1,
        "pageSize": 1,
    }
    assert invalid.status_code == 422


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
        assert first["leaseExpiresAt"] is not None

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


def test_running_task_logs_are_lease_scoped_durable_and_bounded(tmp_path) -> None:
    with TestClient(create_app(database_path=str(tmp_path / "state.db"))) as client:
        client.post("/v1/workers", json=worker("local-logs"))
        assigned = client.post(
            "/v1/tasks",
            json=task("job-with-logs"),
            headers={"Idempotency-Key": "job-with-logs"},
        ).json()["task"]
        task_id = assigned["taskId"]

        rejected = client.post(
            f"/v1/tasks/{task_id}:append-logs",
            json={
                "leaseId": assigned["leaseId"],
                "entries": [{"stream": "STDERR", "message": "too early"}],
            },
        )
        assert rejected.status_code == 409
        client.post(
            f"/v1/tasks/{task_id}:start", json={"leaseId": assigned["leaseId"]}
        ).raise_for_status()

        for offset in range(0, 510, 50):
            response = client.post(
                f"/v1/tasks/{task_id}:append-logs",
                json={
                    "leaseId": assigned["leaseId"],
                    "entries": [
                        {"stream": "STDERR", "message": f"line {index}"}
                        for index in range(offset, min(offset + 50, 510))
                    ],
                },
            )
            assert response.status_code == 200

        detail = client.get(f"/v1/tasks/{task_id}").json()["task"]
        listed = client.get("/v1/tasks").json()["items"][0]
    events = client.get(
        "/v1/events", params={"upstreamService": "ml-research"}
    ).json()["items"]

    assert len(detail["logs"]) == 500
    assert detail["logs"][0]["message"] == "line 10"
    assert detail["logs"][-1]["message"] == "line 509"
    assert detail["logsTruncated"] is True
    assert listed["logs"] == []
    assert sum(event["eventType"] == "task.logs.appended" for event in events) == 11
    log_event = next(
        event for event in events if event["eventType"] == "task.logs.appended"
    )
    assert len(log_event["task"]["logs"]) == 500
    assert log_event["task"]["logsTruncated"] is True


@pytest.mark.asyncio
async def test_concurrent_idempotent_creation_has_one_task_and_one_creation_event(
    tmp_path,
) -> None:
    app = create_app(database_path=str(tmp_path / "state.db"))
    spec = TaskSpec.model_validate(task("same-upstream-job"))

    results = await asyncio.gather(
        *(app.state.orchestrator.create_task(spec, "same-key") for _ in range(8))
    )

    assert sum(int(created) for _, created in results) == 1
    assert len({item.task_id for item, _ in results}) == 1
    assert len(app.state.orchestrator.list_tasks()) == 1
    created_events = [
        item
        for item in app.state.orchestrator.events(0, "ml-research")
        if item["eventType"] == "task.created"
    ]
    assert len(created_events) == 1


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


def test_worker_can_only_receive_tasks_for_declared_verified_image(tmp_path) -> None:
    with TestClient(create_app(database_path=str(tmp_path / "state.db"))) as client:
        invalid = worker("invalid-image", image_template_ids=["missing-image"])
        assert client.post("/v1/workers", json=invalid).status_code == 409

        client.post(
            "/v1/workers",
            json=worker("core-only", image_template_ids=["image-ati-core"]),
        )
        queued = client.post(
            "/v1/tasks",
            json=task("python-task"),
            headers={"Idempotency-Key": "python-task"},
        ).json()["task"]

    assert queued["state"] == "WAITING_FOR_EXECUTOR"
    assert queued["assignedWorkerId"] is None


def test_legacy_worker_is_migrated_offline_until_container_reregisters(tmp_path) -> None:
    database = str(tmp_path / "state.db")
    first = create_app(database_path=database)
    now = datetime.now(UTC).isoformat()
    first.state.orchestrator.store.put(
        "worker",
        "legacy-core",
        {
            "workerId": "legacy-core",
            "location": "LOCAL",
            "provider": "self-managed",
            "capabilities": ["ati-core", "cpu", "python"],
            "maxParallelTasks": 1,
            "metadata": {},
            "state": "ACTIVE",
            "runningTasks": 0,
            "lastHeartbeatAt": now,
        },
        now,
    )

    restarted = create_app(database_path=database)
    with TestClient(restarted) as client:
        migrated = client.get("/v1/workers").json()["items"][0]

    assert migrated["state"] == "OFFLINE"
    assert migrated["imageTemplateIds"] == ["image-ati-core"]
    assert migrated["metadata"]["migrationRequiresReregistration"] is True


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
        assert client.post(
            f"/v1/tasks/{first['taskId']}:cancel",
            headers={"Idempotency-Key": "cancel-first"},
        ).status_code == 200
        replay = client.post(
            f"/v1/tasks/{first['taskId']}:cancel",
            headers={"Idempotency-Key": "cancel-first"},
        )
        assert replay.status_code == 200
        assert replay.json()["task"]["state"] == "CANCELLED"
        assert client.get(f"/v1/tasks/{second['taskId']}").json()["task"]["state"] == "ASSIGNED"

        events = client.get("/v1/events", params={"upstreamService": "ml-research"}).json()["items"]
        assert [item["eventId"] for item in events] == sorted(item["eventId"] for item in events)
        assert {item["eventType"] for item in events} >= {
            "task.created",
            "task.assigned",
            "task.cancelled",
        }
        assert sum(item["eventType"] == "task.cancelled" for item in events) == 1


def test_retry_requires_key_and_same_key_cannot_schedule_twice(tmp_path) -> None:
    with TestClient(create_app(database_path=str(tmp_path / "state.db"))) as client:
        client.post("/v1/workers", json=worker("local-retry"))
        assigned = client.post(
            "/v1/tasks",
            json=task("retry-job"),
            headers={"Idempotency-Key": "retry-job"},
        ).json()["task"]
        client.post(
            f"/v1/tasks/{assigned['taskId']}:start",
            json={"leaseId": assigned["leaseId"]},
        ).raise_for_status()
        client.post(
            f"/v1/tasks/{assigned['taskId']}:complete",
            json={
                "leaseId": assigned["leaseId"],
                "succeeded": False,
                "error": {"code": "EXPECTED_TEST_FAILURE"},
            },
        ).raise_for_status()

        assert client.post(f"/v1/tasks/{assigned['taskId']}:retry").status_code == 428
        first = client.post(
            f"/v1/tasks/{assigned['taskId']}:retry",
            headers={"Idempotency-Key": "retry-once"},
        )
        replay = client.post(
            f"/v1/tasks/{assigned['taskId']}:retry",
            headers={"Idempotency-Key": "retry-once"},
        )
        events = client.get(
            "/v1/events", params={"upstreamService": "ml-research"}
        ).json()["items"]

    assert first.status_code == replay.status_code == 200
    assert first.json()["task"]["attempt"] == replay.json()["task"]["attempt"] == 2
    assert sum(event["eventType"] == "task.retry_requested" for event in events) == 1


def test_image_template_lifecycle_and_provider_status(tmp_path) -> None:
    with TestClient(create_app(database_path=str(tmp_path / "state.db"))) as client:
        created = client.post(
            "/v1/image-templates",
            headers={"Idempotency-Key": "create-python-cpu-image"},
            json={
                "name": "Python CPU",
                "image": f"registry.example/ati/python-cpu@sha256:{hashlib.sha256(b'fixture-a').hexdigest()}",
                "digest": f"sha256:{hashlib.sha256(b'fixture-a').hexdigest()}",
                "entrypoint": ["python", "-m", "ati_ml_runner"],
                "defaultCapabilities": ["cpu", "python"],
            },
        ).json()["imageTemplate"]
        replay_created = client.post(
            "/v1/image-templates",
            headers={"Idempotency-Key": "create-python-cpu-image"},
            json={
                "name": "Python CPU",
                "image": f"registry.example/ati/python-cpu@sha256:{hashlib.sha256(b'fixture-a').hexdigest()}",
                "digest": f"sha256:{hashlib.sha256(b'fixture-a').hexdigest()}",
                "entrypoint": ["python", "-m", "ati_ml_runner"],
                "defaultCapabilities": ["cpu", "python"],
            },
        ).json()["imageTemplate"]
        assert created["state"] == "DRAFT"
        verified = client.post(
            f"/v1/image-templates/{created['imageTemplateId']}:verify",
            headers={"Idempotency-Key": "verify-python-cpu-image"},
        ).json()[
            "imageTemplate"
        ]
        replay_verified = client.post(
            f"/v1/image-templates/{created['imageTemplateId']}:verify",
            headers={"Idempotency-Key": "verify-python-cpu-image"},
        ).json()["imageTemplate"]
        assert verified["state"] == "VERIFIED"
        assert replay_created["imageTemplateId"] == created["imageTemplateId"]
        assert replay_verified["verifiedAt"] == verified["verifiedAt"]
        image_events = [event for event in client.get(
            "/v1/events", params={"upstreamService": "image"}
        ).json()["items"] if event.get("subjectId") == created["imageTemplateId"]]
        assert sum(event["eventType"] == "image.created" for event in image_events) == 1
        assert sum(event["eventType"] == "image.verified" for event in image_events) == 1
        assert client.get("/v1/providers/vast-ai/status").json()["configured"] is False


def test_image_verification_rejects_a_reference_with_a_different_digest(tmp_path) -> None:
    with TestClient(create_app(database_path=str(tmp_path / "state.db"))) as client:
        draft = client.post(
            "/v1/image-templates",
            headers={"Idempotency-Key": "create-mismatched-image"},
            json={
                "name": "Mismatched image",
                "image": f"registry.example/ati/python-cpu@sha256:{hashlib.sha256(b'fixture-a').hexdigest()}",
                "digest": f"sha256:{hashlib.sha256(b'fixture-b').hexdigest()}",
                "entrypoint": ["python", "-m", "ati_ml_runner"],
                "defaultCapabilities": ["cpu", "python"],
            },
        ).json()["imageTemplate"]

        response = client.post(
            f"/v1/image-templates/{draft['imageTemplateId']}:verify",
            headers={"Idempotency-Key": "verify-mismatched-image"},
        )

        assert response.status_code == 409
        assert response.json()["detail"] == "image_reference_digest_mismatch"


def test_vast_create_is_reserved_before_paid_call_and_idempotent(tmp_path) -> None:
    app = create_app(database_path=str(tmp_path / "state.db"))
    fake = FakeVastProvider()
    app.state.orchestrator.vast = fake
    payload = {
        "offerId": 42,
        "imageTemplateId": "image-pytorch-cuda",
        "label": "gpu-training",
        "diskGb": 48,
    }
    with TestClient(app) as client:
        missing_key = client.post("/v1/containers", json=payload)
        first = client.post(
            "/v1/containers",
            json=payload,
            headers={"Idempotency-Key": "rent-gpu-once"},
        )
        replay = client.post(
            "/v1/containers",
            json=payload,
            headers={"Idempotency-Key": "rent-gpu-once"},
        )

    assert missing_key.status_code == 428
    assert first.status_code == 200
    assert first.json()["created"] is True
    assert first.json()["container"]["state"] == "PROVISIONING"
    assert replay.json()["created"] is False
    assert replay.json()["container"]["containerId"] == first.json()["container"]["containerId"]
    assert len(fake.create_calls) == 1
    assert fake.create_calls[0][1]["label"].startswith(
        f"ati-orchestrator:{first.json()['container']['containerId']}:"
    )


def test_vast_lifecycle_commands_require_keys_and_do_not_repeat_provider_calls(
    tmp_path,
) -> None:
    app = create_app(database_path=str(tmp_path / "state.db"))
    fake = FakeVastProvider()
    app.state.orchestrator.vast = fake
    with TestClient(app) as client:
        created = client.post(
            "/v1/containers",
            json={
                "offerId": 42,
                "imageTemplateId": "image-pytorch-cuda",
                "label": "lifecycle-gpu",
            },
            headers={"Idempotency-Key": "create-lifecycle-gpu"},
        ).json()["container"]
        container_id = created["containerId"]

        assert client.post(f"/v1/containers/{container_id}:start").status_code == 428
        for _ in range(2):
            assert client.post(
                f"/v1/containers/{container_id}:start",
                headers={"Idempotency-Key": "start-lifecycle-gpu"},
            ).status_code == 200
        for _ in range(2):
            assert client.post(
                f"/v1/containers/{container_id}:stop",
                headers={"Idempotency-Key": "stop-lifecycle-gpu"},
            ).status_code == 200
        for _ in range(2):
            assert client.delete(
                f"/v1/containers/{container_id}",
                headers={"Idempotency-Key": "destroy-lifecycle-gpu"},
            ).status_code == 204

    assert fake.manage_calls == [(707, "running"), (707, "stopped")]
    assert fake.destroy_calls == [707]


def test_vast_reconcile_updates_cost_recovers_pending_and_surfaces_orphan(tmp_path) -> None:
    app = create_app(database_path=str(tmp_path / "state.db"))
    fake = FakeVastProvider()
    app.state.orchestrator.vast = fake
    payload = {
        "offerId": 42,
        "imageTemplateId": "image-pytorch-cuda",
        "label": "gpu-training",
    }
    with TestClient(app) as client:
        created = client.post(
            "/v1/containers",
            json=payload,
            headers={"Idempotency-Key": "rent-gpu"},
        ).json()["container"]
        # Simulate a crash after Vast accepted the rental but before the final
        # provider instance id was durably written. The stable label recovers it.
        pending = {**created, "providerInstanceId": None}
        app.state.orchestrator.store.put(
            "container", created["containerId"], pending, created["createdAt"]
        )
        fake.instances = [
            {
                "id": 707,
                "label": created["providerLabel"],
                "actual_status": "running",
                "status_msg": None,
                "image_uuid": created["image"],
                "dph_total": 0.72,
                "client_run_time": 1800,
            },
            {
                "id": 808,
                "label": "ati-orchestrator:container_orphan:forgotten-rental",
                "actual_status": "running",
                "status_msg": "healthy",
                "image_uuid": "registry.example/orphan@sha256:" + hashlib.sha256(b"fixture-f").hexdigest(),
                "dph_total": 1.2,
                "client_run_time": 3600,
            },
        ]
        report = client.post("/v1/providers/vast-ai/containers:reconcile")
        containers = client.get("/v1/containers").json()["items"]

    assert report.status_code == 200
    assert report.json()["trackedUpdated"] == 1
    assert report.json()["orphansDiscovered"] == 1
    tracked = next(item for item in containers if item["containerId"] == created["containerId"])
    assert tracked["state"] == "RUNNING"
    assert tracked["observedHourlyRateUsd"] == "0.72"
    assert tracked["observedRuntimeSeconds"] == 1800
    assert tracked["estimatedProviderCostUsd"] == "0.360000"
    orphan = next(item for item in containers if item["containerId"] == "container_orphan")
    assert orphan["state"] == "ORPHANED"
    assert orphan["providerInstanceId"] == 808


def test_vast_reconcile_completes_a_lost_lifecycle_receipt(tmp_path) -> None:
    app = create_app(database_path=str(tmp_path / "state.db"))
    fake = FakeVastProvider()
    app.state.orchestrator.vast = fake
    with TestClient(app) as client:
        created = client.post(
            "/v1/containers",
            json={
                "offerId": 42,
                "imageTemplateId": "image-pytorch-cuda",
                "label": "recover-stop",
            },
            headers={"Idempotency-Key": "create-recover-stop"},
        ).json()["container"]
        pending = {
            **created,
            "pendingCommand": "STOPPED",
            "pendingCommandKey": "stop-receipt-lost",
        }
        app.state.orchestrator.store.reserve_entity_once(
            namespace=f"provider-container-command:{created['containerId']}:STOPPED",
            idempotency_key="stop-receipt-lost",
            entity_type="container",
            entity_id=created["containerId"],
            payload=pending,
            created_at=created["createdAt"],
        )
        fake.instances = [
            {
                "id": 707,
                "label": created["providerLabel"],
                "actual_status": "stopped",
                "image_uuid": created["image"],
                "dph_total": 0.0,
                "client_run_time": 0,
            }
        ]
        report = client.post("/v1/providers/vast-ai/containers:reconcile")
        replay = client.post(
            f"/v1/containers/{created['containerId']}:stop",
            headers={"Idempotency-Key": "stop-receipt-lost"},
        )

    assert report.status_code == replay.status_code == 200
    assert replay.json()["container"]["state"] == "STOPPED"
    assert replay.json()["container"]["lastCommandKey"] == "stop-receipt-lost"
    assert replay.json()["container"]["pendingCommandKey"] is None
    assert fake.manage_calls == []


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
            headers={"Idempotency-Key": "create-mutable-image"},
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
            client.post(
                f"/v1/image-templates/{draft['imageTemplateId']}:verify",
                headers={"Idempotency-Key": "verify-mutable-image"},
            ).status_code
            == 409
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


def test_startup_preserves_customized_image_without_silently_repairing_authority(tmp_path) -> None:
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
    # Customized image metadata is retained; seed startup cannot grant new authority.
    assert cpu["entrypoint"] == []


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


def test_valid_heartbeat_reactivates_offline_worker_and_reschedules(tmp_path) -> None:
    app = create_app(database_path=str(tmp_path / "state.db"))
    with TestClient(app) as client:
        client.post("/v1/workers", json=worker("local-reconnect"))
        assigned = client.post(
            "/v1/tasks",
            json=task("reconnect-me"),
            headers={"Idempotency-Key": "reconnect-me"},
        ).json()["task"]
        raw = app.state.orchestrator.store.get("worker", "local-reconnect")
        raw["lastHeartbeatAt"] = (
            datetime.now(UTC) - timedelta(minutes=5)
        ).isoformat()
        app.state.orchestrator.store.put(
            "worker", "local-reconnect", raw, raw["lastHeartbeatAt"]
        )
        client.post(
            "/v1/maintenance/reap-stale-workers",
            params={"staleAfterSeconds": 30},
        )

        heartbeat = client.post(
            "/v1/workers/local-reconnect:heartbeat",
            json={"runningTaskIds": []},
        )
        rescheduled = client.get(f"/v1/tasks/{assigned['taskId']}").json()["task"]
        events = client.get(
            "/v1/events", params={"upstreamService": "worker"}
        ).json()["items"]

    assert heartbeat.status_code == 200
    assert heartbeat.json()["worker"]["state"] == "ACTIVE"
    assert rescheduled["state"] == "ASSIGNED"
    assert rescheduled["assignedWorkerId"] == "local-reconnect"
    assert rescheduled["leaseId"] != assigned["leaseId"]
    assert any(event["eventType"] == "worker.reconnected" for event in events)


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
        revoked = client.post(
            "/v1/workers/local-a:revoke",
            headers={"Idempotency-Key": "revoke-local-a"},
        )
        replay = client.post(
            "/v1/workers/local-a:revoke",
            headers={"Idempotency-Key": "revoke-local-a"},
        )
        reassigned = client.get(f"/v1/tasks/{assigned['taskId']}").json()["task"]
        late = client.post(
            f"/v1/tasks/{assigned['taskId']}:complete",
            json={"leaseId": assigned["leaseId"], "succeeded": True},
        )
    assert revoked.json()["worker"]["state"] == "REVOKED"
    assert replay.json()["worker"]["state"] == "REVOKED"
    assert reassigned["state"] == "ASSIGNED"
    assert reassigned["assignedWorkerId"] == "local-b"
    assert reassigned["leaseId"] != assigned["leaseId"]
    assert late.status_code == 409


def test_heartbeat_renews_only_reported_container_tasks(tmp_path) -> None:
    app = create_app(database_path=str(tmp_path / "state.db"), lease_seconds=30)
    now = datetime(2026, 9, 4, 4, 0, tzinfo=UTC)
    app.state.orchestrator._now = lambda: now
    with TestClient(app) as client:
        client.post("/v1/workers", json=worker("local-1", capacity=2))
        running = client.post(
            "/v1/tasks",
            json=task("running"),
            headers={"Idempotency-Key": "running"},
        ).json()["task"]
        assigned = client.post(
            "/v1/tasks",
            json=task("assigned"),
            headers={"Idempotency-Key": "assigned"},
        ).json()["task"]
        client.post(
            f"/v1/tasks/{running['taskId']}:start",
            json={"leaseId": running["leaseId"]},
        )

        now = now + timedelta(seconds=20)
        app.state.orchestrator._now = lambda: now
        heartbeat = client.post(
            "/v1/workers/local-1:heartbeat",
            json={"runningTaskIds": [running["taskId"]]},
        )

        renewed = client.get(f"/v1/tasks/{running['taskId']}").json()["task"]
        untouched = client.get(f"/v1/tasks/{assigned['taskId']}").json()["task"]

    assert heartbeat.status_code == 200
    assert datetime.fromisoformat(renewed["leaseExpiresAt"]) == now + timedelta(seconds=30)
    assert datetime.fromisoformat(untouched["leaseExpiresAt"]) < datetime.fromisoformat(
        renewed["leaseExpiresAt"]
    )


def test_heartbeat_immediately_recovers_unreported_running_task(tmp_path) -> None:
    app = create_app(database_path=str(tmp_path / "state.db"), lease_seconds=90)
    with TestClient(app) as client:
        client.post("/v1/workers", json=worker("local-1"))
        original = client.post(
            "/v1/tasks",
            json=task("lost-process", max_attempts=2),
            headers={"Idempotency-Key": "lost-process"},
        ).json()["task"]
        client.post(
            f"/v1/tasks/{original['taskId']}:start",
            json={"leaseId": original["leaseId"]},
        )

        heartbeat = client.post(
            "/v1/workers/local-1:heartbeat",
            json={"runningTaskIds": []},
        )
        recovered = client.get(f"/v1/tasks/{original['taskId']}").json()["task"]

    assert heartbeat.status_code == 200
    assert recovered["state"] == "ASSIGNED"
    assert recovered["attempt"] == 2
    assert recovered["leaseId"] != original["leaseId"]


def test_heartbeat_fails_lost_process_after_last_attempt(tmp_path) -> None:
    app = create_app(database_path=str(tmp_path / "state.db"), lease_seconds=90)
    with TestClient(app) as client:
        client.post("/v1/workers", json=worker("local-1"))
        original = client.post(
            "/v1/tasks",
            json=task("lost-process", max_attempts=1),
            headers={"Idempotency-Key": "lost-process"},
        ).json()["task"]
        client.post(
            f"/v1/tasks/{original['taskId']}:start",
            json={"leaseId": original["leaseId"]},
        )

        client.post(
            "/v1/workers/local-1:heartbeat",
            json={"runningTaskIds": []},
        )
        failed = client.get(f"/v1/tasks/{original['taskId']}").json()["task"]

    assert failed["state"] == "FAILED"
    assert failed["error"] == {"code": "WORKER_PROCESS_LOST", "retryable": False}


def test_expired_lease_survives_restart_and_waits_for_worker_reregistration(tmp_path) -> None:
    database = str(tmp_path / "state.db")
    now = datetime(2026, 9, 4, 4, 0, tzinfo=UTC)
    first_app = create_app(database_path=database, lease_seconds=30)
    first_app.state.orchestrator._now = lambda: now
    with TestClient(first_app) as client:
        client.post("/v1/workers", json=worker("local-1"))
        original = client.post(
            "/v1/tasks",
            json=task("restart"),
            headers={"Idempotency-Key": "restart"},
        ).json()["task"]
        client.post(
            f"/v1/tasks/{original['taskId']}:start",
            json={"leaseId": original["leaseId"]},
        )

    restarted_app = create_app(database_path=database, lease_seconds=30)
    restarted_app.state.orchestrator._now = lambda: now + timedelta(seconds=31)
    with TestClient(restarted_app) as client:
        recovered = client.get(f"/v1/tasks/{original['taskId']}").json()["task"]
        persisted_worker = client.get("/v1/workers").json()["items"][0]
        late = client.post(
            f"/v1/tasks/{original['taskId']}:complete",
            json={"leaseId": original["leaseId"], "succeeded": True},
        )
        client.post("/v1/workers", json=worker("local-1"))
        reassigned = client.get(f"/v1/tasks/{original['taskId']}").json()["task"]

    assert recovered["state"] == "WAITING_FOR_EXECUTOR"
    assert recovered["leaseId"] is None
    assert persisted_worker["state"] == "OFFLINE"
    assert late.status_code == 409
    assert reassigned["state"] == "ASSIGNED"
    assert reassigned["leaseId"] != original["leaseId"]
    assert reassigned["attempt"] == 2


def test_single_attempt_task_fails_closed_after_agent_loss_and_reconnects_worker(
    tmp_path,
) -> None:
    """Strategy Studio tasks must not rerun after an ambiguous agent loss."""

    database = str(tmp_path / "state.db")
    now = datetime(2026, 9, 6, 10, 0, tzinfo=UTC)
    first_app = create_app(database_path=database, lease_seconds=30)
    first_app.state.orchestrator._now = lambda: now
    with TestClient(first_app) as client:
        client.post(
            "/v1/workers",
            json=worker(
                "local-ati-core-01",
                capabilities=["ati-core", "cpu", "python"],
                image_template_ids=["image-ati-core"],
            ),
        )
        original = client.post(
            "/v1/tasks",
            json={
                **task(
                    "sbt-agent-loss",
                    capabilities=["ati-core", "cpu"],
                    upstream_service="strategy-studio",
                    max_attempts=1,
                ),
                "taskType": "BACKTEST",
                "imageTemplateId": "image-ati-core",
            },
            headers={"Idempotency-Key": "strategy-studio:BACKTEST:sbt-agent-loss"},
        ).json()["task"]
        client.post(
            f"/v1/tasks/{original['taskId']}:start",
            json={"leaseId": original["leaseId"]},
        )

    restarted_app = create_app(database_path=database, lease_seconds=30)
    restarted_app.state.orchestrator._now = lambda: now + timedelta(seconds=31)
    with TestClient(restarted_app) as client:
        failed = client.get(f"/v1/tasks/{original['taskId']}").json()["task"]
        late = client.post(
            f"/v1/tasks/{original['taskId']}:complete",
            json={"leaseId": original["leaseId"], "succeeded": True},
        )
        heartbeat = client.post(
            "/v1/workers/local-ati-core-01:heartbeat",
            json={"runningTaskIds": []},
        )
        after_reconnect = client.get(
            f"/v1/tasks/{original['taskId']}"
        ).json()["task"]

    assert failed["state"] == "FAILED"
    assert failed["attempt"] == 1
    assert failed["leaseId"] is None
    assert failed["error"] == {"code": "LEASE_EXPIRED", "retryable": False}
    assert late.status_code == 409
    assert heartbeat.status_code == 200
    assert heartbeat.json()["worker"]["state"] == "ACTIVE"
    assert after_reconnect["state"] == "FAILED"
    assert after_reconnect["attempt"] == 1


def test_fresh_image_examples_are_drafts_and_cannot_be_verified_as_real_images(tmp_path):
    app=create_unconfigured_app(database_path=str(tmp_path/'fresh.db'))
    with TestClient(app) as client:
        images=client.get('/v1/image-templates').json()['items']
        assert all(image['state']=='DRAFT' for image in images)
        response=client.post('/v1/image-templates/image-python-cpu:verify',headers={'Idempotency-Key':'reject-placeholder'})
        assert response.status_code==409 and response.json()['detail']=='placeholder_image_digest_forbidden'


def test_real_image_configuration_survives_restart_and_cuda_stays_unconfigured(tmp_path):
    from worker_orchestrator.contracts import ImageTemplateWrite
    path=str(tmp_path/'images.db')
    first=create_unconfigured_app(database_path=path)
    service=first.state.orchestrator
    digest='sha256:'+hashlib.sha256(b'actual-immutable-image-contract').hexdigest()
    service.save_image('image-pytorch-cpu',ImageTemplateWrite(name='Pinned CPU dependency fixture',
        image='example/pytorch@'+digest,digest=digest,entrypoint=['python','-m','ati_ml_runner'],
        defaultCapabilities={'cpu','checkpoint','python'}),'configure-image')
    verified=service.verify_image('image-pytorch-cpu','verify-pinned')
    restarted=create_unconfigured_app(database_path=path)
    assert restarted.state.orchestrator.store.get('image','image-pytorch-cpu')==verified
    assert restarted.state.orchestrator.store.get('image','image-pytorch-cuda')['state']=='DRAFT'
