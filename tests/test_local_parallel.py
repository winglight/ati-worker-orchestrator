import asyncio
import fcntl
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

from worker_orchestrator import local_connector as m


@pytest.mark.asyncio
@pytest.mark.parametrize("grant,expected", [(3, 3), (1, 1), (0, 0), (None, 1)])
async def test_parallel_admission_and_shutdown(tmp_path, grant, expected):
    c = m.Connector("http://testserver", tmp_path)
    c.max_parallel = 3
    c.connect = AsyncMock()
    started, stopped = [], []
    barrier = asyncio.Event()
    claims = 0

    async def execute(task):
        started.append(task["taskId"])
        try:
            await barrier.wait()
        finally:
            stopped.append(task["taskId"])

    async def post(path, payload):
        nonlocal claims
        if path == "heartbeat":
            return {} if grant is None else {"concurrency": {"RESEARCH": {"maxParallel": grant}}}
        if path == "claim":
            claims += 1
            return {
                "task": {
                    "taskId": str(claims),
                    "leaseId": str(claims),
                    "leaseExpiresAt": 9999999999,
                }
            }
        raise AssertionError(path)

    c.execute, c.post = execute, post
    runner = asyncio.create_task(c.run())
    try:
        for _ in range(20):
            await asyncio.sleep(0)
        assert len(started) == expected
        assert claims == expected
        assert len(set(started)) == expected
        runner.cancel()
        with pytest.raises(asyncio.CancelledError):
            await runner
        assert sorted(started) == sorted(stopped)
        assert c.active == {}
    finally:
        runner.cancel()
        await asyncio.gather(runner, return_exceptions=True)
        await c.http.aclose()


@pytest.mark.asyncio
async def test_duplicate_delivery_never_executes_twice(tmp_path):
    c = m.Connector("http://testserver", tmp_path)
    c.max_parallel = 3
    c.connect = AsyncMock()
    c.execute = AsyncMock(side_effect=lambda task: asyncio.sleep(100))

    # Use a true coroutine to keep execution pending.
    async def execute(task):
        await asyncio.sleep(100)

    c.execute = AsyncMock(side_effect=execute)

    async def post(path, body):
        if path == "heartbeat":
            return {"concurrency": {"RESEARCH": {"maxParallel": 3}}}
        return {"task": {"taskId": "same", "leaseId": "l", "leaseExpiresAt": 9999999999}}

    c.post = post
    runner = asyncio.create_task(c.run())
    try:
        for _ in range(20):
            await asyncio.sleep(0)
        assert len(c.active) == 1
        assert c.execute.await_count == 1
    finally:
        runner.cancel()
        await asyncio.gather(runner, return_exceptions=True)
        await c.http.aclose()


@pytest.mark.asyncio
async def test_second_daemon_cannot_claim(tmp_path):
    c = m.Connector("http://testserver", tmp_path)
    c.connect = AsyncMock()
    try:
        with (tmp_path / "research-runner.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with pytest.raises(RuntimeError, match="ALREADY_RUNNING"):
                await c.run()
        c.connect.assert_not_awaited()
    finally:
        await c.http.aclose()


def test_capacity_respects_cgroup_memory_cpu_and_config(monkeypatch):
    monkeypatch.setattr(m.os, "geteuid", lambda: 0)
    monkeypatch.setattr(m.os, "sched_getaffinity", lambda _: set(range(16)), raising=False)
    monkeypatch.setattr(
        m.os, "sysconf", lambda name: 4096 if name == "SC_PAGE_SIZE" else 8 * 1024**3 // 4096
    )

    def read(path):
        if str(path).endswith("cpu.max"):
            return "200000 100000"
        if str(path).endswith("memory.max"):
            return str(4 * 1024**3)
        raise FileNotFoundError()

    monkeypatch.setattr(Path, "read_text", read)
    monkeypatch.setenv("ATI_RESEARCH_MAX_PARALLEL", "auto")
    monkeypatch.setenv("ATI_RESEARCH_MEMORY_PER_TASK_MB", "1536")
    assert m.research_capacity() == 2
    monkeypatch.setenv("ATI_RESEARCH_MAX_PARALLEL", "1")
    assert m.research_capacity() == 1
    monkeypatch.setenv("ATI_RESEARCH_MAX_PARALLEL", "10")
    monkeypatch.setenv("ATI_RESEARCH_MEMORY_PER_TASK_MB", "4096")
    assert m.research_capacity() == 1
    monkeypatch.setattr(m.os, "geteuid", lambda: 1000)
    assert m.research_capacity() == 1


@pytest.mark.asyncio
async def test_two_process_handles_are_independent(tmp_path, monkeypatch):
    c = m.Connector("http://testserver", tmp_path, component="AGENT")

    class Process:
        returncode = 0
        pid = 1000000000

        async def communicate(self, _):
            await asyncio.sleep(0)
            return self.output, b""

    processes = []

    async def spawn(*args, **kwargs):
        p = Process()
        p.output = str(len(processes)).encode()
        processes.append(p)
        return p

    monkeypatch.setattr(m.asyncio, "create_subprocess_exec", spawn)
    monkeypatch.setattr(m.os, "killpg", lambda *_: None)
    try:
        results = await asyncio.gather(
            *(c.supervise({"taskId": str(i), "kind": "AI"}, ["unused"], tmp_path) for i in range(2))
        )
        assert results == [b"0", b"1"]
    finally:
        await c.http.aclose()


@pytest.mark.asyncio
async def test_cancel_one_real_process_keeps_other_running(tmp_path, monkeypatch):
    import sys
    import time

    monkeypatch.setenv("PYTHONPATH", str(Path(__file__).resolve().parents[1] / "src"))
    c = m.Connector("http://testserver", tmp_path, component="AGENT")
    first = {"taskId": "first", "kind": "AI"}
    second = {"taskId": "second", "kind": "AI"}
    c.save_lease(first, time.time() + 60)
    c.save_lease(second, time.time() + 60)
    a = asyncio.create_task(
        c.supervise(first, [sys.executable, "-c", "import time;time.sleep(30)"], tmp_path)
    )
    b = asyncio.create_task(
        c.supervise(
            second,
            [sys.executable, "-c", 'import time;time.sleep(0.3);print("survived")'],
            tmp_path,
        )
    )
    try:
        await asyncio.sleep(0.1)
        a.cancel()
        with pytest.raises(asyncio.CancelledError):
            await a
        assert (await asyncio.wait_for(b, 5)).strip() == b"survived"
    finally:
        a.cancel()
        b.cancel()
        await asyncio.gather(a, b, return_exceptions=True)
        await c.http.aclose()


@pytest.mark.asyncio
async def test_outbox_recovery_skips_live_publication(tmp_path):
    c = m.Connector("http://testserver", tmp_path)
    path = tmp_path / "research-outbox" / "live.json"
    m.atomic_json(path, {"leaseId": "one", "result": {"ok": True}})
    c.active["live"] = object()
    c.publish_result = AsyncMock()
    try:
        await c.recover_outbox()
        c.publish_result.assert_not_awaited()
        assert path.exists()
        c.active.clear()
        await c.recover_outbox()
        c.publish_result.assert_awaited_once()
        assert not path.exists()
    finally:
        await c.http.aclose()


@pytest.mark.asyncio
async def test_research_slots_drop_to_distinct_unprivileged_uids(tmp_path, monkeypatch):
    monkeypatch.setattr(m.os, "geteuid", lambda: 0)
    monkeypatch.setenv("ATI_RESEARCH_EXECUTOR_UID", "65534")
    monkeypatch.setenv("ATI_RESEARCH_MAX_PARALLEL", "2")
    c = m.Connector("http://testserver", tmp_path)
    owners, spawned = [], []
    monkeypatch.setattr(m.os, "chown", lambda path, uid, gid: owners.append((path, uid, gid)))
    monkeypatch.setattr(m.os, "killpg", lambda *_: None)

    class Process:
        returncode = 0
        pid = 1000000000

        async def communicate(self, _):
            await asyncio.sleep(0)
            return b"ok", b""

    async def spawn(*args, **kwargs):
        spawned.append(kwargs)
        return Process()

    monkeypatch.setattr(m.asyncio, "create_subprocess_exec", spawn)
    tasks = [{"taskId": str(i), "attempt": 1, "kind": "BACKTEST", "_slot": i} for i in range(2)]
    try:
        for task in tasks:
            c.task_directory(task).mkdir(parents=True, mode=0o700)
        await asyncio.gather(
            *(c.supervise(task, ["unused"], c.task_directory(task)) for task in tasks)
        )
        assert [args["user"] for args in spawned] == [65534, 65535]
        assert [args["group"] for args in spawned] == [65534, 65535]
        assert all(args["extra_groups"] == [] and args["start_new_session"] for args in spawned)
        assert {uid for _, uid, _ in owners} == {65534, 65535}
        assert all(c.task_directory(task).stat().st_mode & 0o777 == 0o700 for task in tasks)
    finally:
        await c.http.aclose()
