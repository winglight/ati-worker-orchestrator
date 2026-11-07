import asyncio
import json
import stat
from pathlib import Path

import pytest

from worker_orchestrator import local_connector as module


class StopLoop(BaseException):
    pass


@pytest.fixture(autouse=True)
def isolated_http(monkeypatch):
    from functools import partial

    monkeypatch.setattr(
        module.httpx, "AsyncClient", partial(module.httpx.AsyncClient, trust_env=False)
    )


@pytest.mark.parametrize(
    "component,with_trading,claims",
    [("TRADING", True, False), ("RESEARCH", False, True), ("RESEARCH", True, True)],
)
def test_component_capabilities_and_claim_isolation(
    tmp_path, monkeypatch, component, with_trading, claims
):
    if with_trading:
        (tmp_path / "trading-enabled").touch()
    # Old research receipts must never be replayed in trading-only mode.
    (tmp_path / "research-outbox").mkdir()
    (tmp_path / "research-outbox" / "old.json").write_text('{"result": "retained"}')
    calls = []

    async def connect(*args, **kwargs):
        pass

    async def sleep(delay):
        raise StopLoop()

    async def scenario():
        connector = module.Connector("http://testserver", tmp_path, component=component)

        async def post(path, payload):
            calls.append((path, payload))
            if path == "claim":
                return {"task": None}
            if path == "trading-grant":
                return {"lease": {"id": "fixture"}}
            return {}

        connector.connect = connect
        connector.post = post
        try:
            with pytest.raises(StopLoop):
                await connector.run()
        finally:
            await connector.http.aclose()

    monkeypatch.setattr(module.asyncio, "sleep", sleep)
    asyncio.run(scenario())
    paths = [x[0] for x in calls]
    assert ("claim" in paths) == claims
    assert ("trading-grant" in paths) == with_trading
    assert calls[0][1]["components"][component]["capabilities"] == (
        ["TRADING"]
        if component == "TRADING"
        else ["BACKTEST", "SIMULATION", "MONTE_CARLO", "RESEARCH_COMPUTE"]
    )
    if component == "TRADING":
        assert paths == ["heartbeat", "trading-grant"]
        assert (tmp_path / "research-outbox" / "old.json").exists()


def test_grant_authorization_remains_server_enforced(tmp_path, monkeypatch):
    import httpx

    calls = []

    async def scenario():
        connector = module.Connector("http://testserver", tmp_path, component="TRADING")

        async def connect(*args, **kwargs):
            pass

        async def post(path, payload):
            calls.append(path)
            raise httpx.HTTPStatusError(
                "revoked",
                request=httpx.Request("POST", "http://testserver/heartbeat"),
                response=httpx.Response(401),
            )

        connector.connect = connect
        connector.post = post
        try:
            with pytest.raises(RuntimeError, match="ENVIRONMENT_AUTHORIZATION_REVOKED"):
                await connector.run()
        finally:
            await connector.http.aclose()

    asyncio.run(scenario())
    assert calls == ["heartbeat"]
    assert json.loads((tmp_path / "trading/runtime-grant.json").read_text()) == {
        "status": "revoked"
    }


def test_research_lease_is_readable_when_atomically_published(tmp_path, monkeypatch):
    monkeypatch.setenv("ATI_LOCAL_LEASE_ROOT", str(tmp_path / "leases"))
    replace = Path.replace

    def check_readable_before_replace(source, target):
        if target.parent == tmp_path / "leases":
            assert stat.S_IMODE(source.stat().st_mode) == 0o644
        return replace(source, target)

    monkeypatch.setattr(Path, "replace", check_readable_before_replace)

    async def scenario():
        connector = module.Connector("http://testserver", tmp_path)
        task = {"taskId": "test-lease"}
        try:
            connector.save_lease(task, 100)
            connector.save_lease(task, 120)
            assert json.loads(connector.lease_file(task).read_text())["deadline"] == 120
            assert stat.S_IMODE((tmp_path / "installation.json").stat().st_mode) == 0o600
        finally:
            await connector.http.aclose()

    asyncio.run(scenario())
