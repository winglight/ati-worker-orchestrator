import asyncio
import hashlib
import json
import time
from pathlib import Path

import pytest

from worker_orchestrator.local_connector import Connector, atomic_json
from worker_orchestrator.local_pool import dispatch, live_capacity, prepare_pool, task_key
from worker_orchestrator.local_pool_executor import PoolExecutor


def task(number):
    packet = {"input": number}
    return {
        "taskId": str(number),
        "attempt": 1,
        "leaseId": "lease-" + str(number),
        "leaseExpiresAt": time.time() + 60,
        "kind": "BACKTEST",
        "packet": packet,
        "packetHash": hashlib.sha256(
            json.dumps(packet, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest(),
    }


def enqueue(root, value):
    key = task_key(value)
    atomic_json(
        root / "leases" / (key + ".json"), {"deadline": time.time() + 60, "researchPermit": None}
    )
    atomic_json(root / "queued" / (key + ".json"), value)
    return key


@pytest.fixture
def root_mode(monkeypatch):
    monkeypatch.setattr("os.geteuid", lambda: 0)


@pytest.mark.asyncio
async def test_two_executors_overlap_and_never_share_attempt(tmp_path, root_mode):
    root = prepare_pool(tmp_path / "spool")
    workers = [PoolExecutor(root, tmp_path / str(i)) for i in range(2)]
    started, finished = [], []
    release = asyncio.Event()

    async def execute(value):
        started.append(value["taskId"])
        await release.wait()
        finished.append(value["taskId"])
        return {"done": value["taskId"]}

    for worker in workers:
        worker.execute = execute
    values = [task(i) for i in range(2)]
    for value in values:
        enqueue(root, value)
    runners = [asyncio.create_task(worker.run()) for worker in workers]
    requests = [asyncio.create_task(dispatch(root, value)) for value in values]
    try:
        for _ in range(100):
            if len(started) == 2:
                break
            await asyncio.sleep(0.01)
        assert sorted(started) == ["0", "1"]
        assert not finished
        assert live_capacity(root, 32) == 2
        release.set()
        assert await asyncio.gather(*requests) == [{"done": "0"}, {"done": "1"}]
        # Repeat delivery of one already claimed lease does not launch again.
        atomic_json(root / "queued" / (task_key(values[0]) + ".json"), values[0])
        assert all(worker.claim() is None for worker in workers)
        assert len(started) == 2
    finally:
        for future in runners + requests:
            future.cancel()
        await asyncio.gather(*runners, *requests, return_exceptions=True)


def test_atomic_claim_across_executors(tmp_path, root_mode):
    from concurrent.futures import ThreadPoolExecutor

    root = prepare_pool(tmp_path / "spool")
    value = task(1)
    enqueue(root, value)
    workers = [PoolExecutor(root, tmp_path / str(i)) for i in range(12)]
    with ThreadPoolExecutor(max_workers=12) as pool:
        claims = list(pool.map(lambda w: w.claim(), workers))
    assert sum(value is not None for value in claims) == 1


def test_stale_presence_cannot_create_capacity(tmp_path):
    root = prepare_pool(tmp_path)
    atomic_json(root / "workers" / "old.json", {"seenAt": 0})
    atomic_json(root / "workers" / "future.json", {"seenAt": 200})
    atomic_json(root / "workers" / "ok.json", {"seenAt": 99})
    assert live_capacity(root, 32, now=100) == 1
    assert live_capacity(root, 0, now=100) == 0


def test_executor_never_loads_cloud_identity_and_lease_not_in_user_directory(tmp_path, root_mode):
    worker = PoolExecutor(tmp_path / "pool", tmp_path / "private")
    value = task(1)
    value["_poolKey"] = task_key(value)
    enqueue(worker.root, value)
    worker.mirror_lease(value)
    assert not list(tmp_path.rglob("installation.json"))
    assert worker.lease_file(value).parent != worker.task_root / value["_poolKey"]
    assert worker.lease_file(value).stat().st_mode & 0o777 == 0o644
    assert worker.root.stat().st_mode & 0o777 == 0o700
    lease = json.loads(worker.lease_file(value).read_text())
    assert lease["deadline"] <= time.time() + 2
    atomic_json(worker.root / "cancelled" / (value["_poolKey"] + ".json"), {})
    with pytest.raises(RuntimeError, match="CANCELLED"):
        worker.mirror_lease(value)


@pytest.mark.asyncio
async def test_cancellation_fences_shared_lease_and_worker(tmp_path, root_mode):
    root = prepare_pool(tmp_path / "pool")
    worker = PoolExecutor(root, tmp_path / "private")
    value = task(1)
    enqueue(root, value)
    started, stopped = asyncio.Event(), asyncio.Event()

    async def execute(task):
        started.set()
        try:
            await asyncio.sleep(100)
        finally:
            stopped.set()

    worker.execute = execute
    runner = asyncio.create_task(worker.run())
    request = asyncio.create_task(dispatch(root, value))
    try:
        await asyncio.wait_for(started.wait(), 2)
        request.cancel()
        with pytest.raises(asyncio.CancelledError):
            await request
        await asyncio.wait_for(stopped.wait(), 2)
        receipt = json.loads((root / "results" / (task_key(value) + ".json")).read_text())
        assert receipt["error"] == "LOCAL_POOL_LEASE_LOST"
    finally:
        runner.cancel()
        await asyncio.gather(runner, return_exceptions=True)


@pytest.mark.asyncio
async def test_pool_coordinator_uses_pool_not_own_cpu_and_leases_are_attempt_scoped(
    tmp_path, root_mode, monkeypatch
):
    monkeypatch.setenv("ATI_RESEARCH_EXECUTION_MODE", "pool")
    monkeypatch.setenv("ATI_RESEARCH_POOL_SIZE", "8")
    monkeypatch.setenv("ATI_RESEARCH_POOL_ROOT", str(tmp_path / "pool"))
    c = Connector("http://testserver", tmp_path / "identity")
    try:
        assert c.max_parallel == 8
        first = task(1)
        second = dict(first, attempt=2, leaseId="new-lease")
        assert c.lease_file(first) != c.lease_file(second)
        assert c.lease_file(first).parent == c.pool_root / "leases"
    finally:
        await c.http.aclose()


@pytest.mark.asyncio
async def test_real_executor_processes_overlap_and_cancel_independently(
    tmp_path, root_mode, monkeypatch
):
    import sys

    monkeypatch.setenv("PYTHONPATH", str(Path(__file__).resolve().parents[1] / "src"))
    root = prepare_pool(tmp_path / "pool")
    workers = [PoolExecutor(root, tmp_path / str(i)) for i in range(2)]
    values = [task(i) for i in range(2)]
    for value in values:
        enqueue(root, value)
    for worker in workers:

        async def execute(value, worker=worker):
            directory = worker.task_root / value["_poolKey"]
            directory.mkdir(mode=0o700)
            worker.mirror_lease(value)
            code = (
                "import time,pathlib,json;"
                'pathlib.Path("started").write_text(str(time.time()));'
                'time.sleep(0.8);print("ok")'
            )
            # The sandbox cannot setuid. Exercise real process/watchdog behavior
            # here; privilege arguments are covered separately with spawn mocks.
            result = await worker.supervise(
                dict(value, kind="AI"), [sys.executable, "-c", code], directory
            )
            return {"output": result.decode().strip()}

        worker.execute = execute
    runners = [asyncio.create_task(worker.run()) for worker in workers]
    requests = [asyncio.create_task(dispatch(root, value)) for value in values]
    try:
        for _ in range(100):
            starts = list(tmp_path.glob("*/**/started"))
            if len(starts) == 2:
                break
            await asyncio.sleep(0.01)
        assert len(starts) == 2
        timestamps = [float(path.read_text()) for path in starts]
        assert max(timestamps) - min(timestamps) < 0.5
        requests[0].cancel()
        with pytest.raises(asyncio.CancelledError):
            await requests[0]
        assert await asyncio.wait_for(requests[1], 5) == {"output": "ok"}
    finally:
        for future in runners + requests:
            future.cancel()
        await asyncio.gather(*runners, *requests, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("cancelled", [False, True])
async def test_expired_or_cancelled_queued_job_never_starts_native_process(
    tmp_path, root_mode, cancelled
):
    from unittest.mock import AsyncMock

    root = prepare_pool(tmp_path / "pool")
    worker = PoolExecutor(root, tmp_path / "private")
    value = task(1)
    key = enqueue(root, value)
    if cancelled:
        atomic_json(root / "cancelled" / (key + ".json"), {})
    else:
        atomic_json(root / "leases" / (key + ".json"), {"deadline": 0})
    value = worker.claim()
    worker.supervise = AsyncMock()
    await worker.handle(value)
    worker.supervise.assert_not_awaited()
    assert json.loads((root / "results" / (key + ".json")).read_text())["error"]


def test_acknowledgement_only_cleans_matching_lease(tmp_path):
    from worker_orchestrator.local_pool import acknowledge

    root = prepare_pool(tmp_path)
    values = [task(1), task(2)]
    for value in values:
        key = enqueue(root, value)
        atomic_json(root / "results" / (key + ".json"), {"leaseId": value["leaseId"], "result": {}})
    acknowledge(root, values[0]["leaseId"])
    assert not (root / "results" / (task_key(values[0]) + ".json")).exists()
    assert (root / "results" / (task_key(values[1]) + ".json")).exists()


@pytest.mark.asyncio
async def test_admin_commands_can_bind_nonroot_without_initializing_pool(tmp_path, monkeypatch):
    monkeypatch.setattr("os.geteuid", lambda: 1000)
    monkeypatch.setenv("ATI_RESEARCH_EXECUTION_MODE", "pool")
    monkeypatch.setenv("ATI_RESEARCH_POOL_ROOT", str(tmp_path / "pool"))
    c = Connector("http://testserver", tmp_path / "identity", enable_pool=False)
    try:
        assert c.pool_root is None
        assert not (tmp_path / "pool").exists()
    finally:
        await c.http.aclose()


def test_capacity_cli_only_reads_authorization(tmp_path, monkeypatch, capsys):
    import httpx

    from worker_orchestrator import local_connector

    identity = tmp_path / "identity"
    identity.mkdir()
    original = json.dumps({"credential": "test-credential", "installId": "fixture"})
    (identity / "installation.json").write_text(original)
    monkeypatch.setattr("os.geteuid", lambda: 1000)
    monkeypatch.setenv("ATI_RESEARCH_EXECUTION_MODE", "pool")
    monkeypatch.setenv("ATI_RESEARCH_POOL_ROOT", str(tmp_path / "pool"))
    seen = []

    def respond(request):
        seen.append((request.method, request.url.path))
        assert request.headers["Authorization"] == "Bearer test-credential"
        return httpx.Response(200, json={"membershipMaxParallel": 8, "protocolMaxParallel": 32})

    client = httpx.AsyncClient
    monkeypatch.setattr(
        local_connector.httpx,
        "AsyncClient",
        lambda **kwargs: client(**kwargs, trust_env=False, transport=httpx.MockTransport(respond)),
    )
    monkeypatch.setattr(
        "sys.argv",
        ["connector", "capacity", "--gateway", "http://testserver", "--state-dir", str(identity)],
    )
    local_connector.main()
    assert json.loads(capsys.readouterr().out) == {
        "membershipMaxParallel": 8,
        "protocolMaxParallel": 32,
    }
    assert seen == [("GET", "/cloud/local-execution/capacity")]
    assert (identity / "installation.json").read_text() == original
    assert not (identity / ".identity.lock").exists()
    assert not (tmp_path / "pool").exists()


@pytest.mark.asyncio
async def test_lease_loss_does_not_interrupt_process_cleanup_with_second_cancel(
    tmp_path, root_mode
):
    root = prepare_pool(tmp_path / "pool")
    worker = PoolExecutor(root, tmp_path / "private")
    value = task(1)
    key = enqueue(root, value)
    value = worker.claim()
    entered, cleaning, cleaned = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def execute(task):
        entered.set()
        try:
            await asyncio.sleep(100)
        finally:
            cleaning.set()
            await asyncio.sleep(0.1)
            cleaned.set()

    worker.execute = execute
    run = asyncio.create_task(worker.handle(value))
    await entered.wait()
    atomic_json(root / "cancelled" / (key + ".json"), {})
    await asyncio.wait_for(run, 2)
    assert cleaning.is_set() and cleaned.is_set()
    assert (root / "results" / (key + ".json")).exists()
