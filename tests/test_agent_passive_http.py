import asyncio
import json
import time
from uuid import uuid4

import httpx
import pytest
from worker_orchestrator.agent_passive_http import PassiveHttpWorker, inference_url
from worker_orchestrator.agent_session_store import SessionJournal, SessionProtocolError


@pytest.mark.parametrize("lost", ["claim", "result", "session"])
def test_lost_http_delivery_recovers_one_inference_without_a_websocket(tmp_path, lost):
    PassiveHttpInference = pytest.importorskip(
        "src.agent_sessions.passive_http"
    ).PassiveHttpInference
    AgentError = pytest.importorskip("src.agent_sessions.repository").AgentError

    async def check():
        clock = [time.time()]
        hub = PassiveHttpInference(clock=lambda: clock[0])
        journal = SessionJournal(tmp_path / "receipt.db")
        binding = {
            "installationId": "target",
            "environmentId": "env",
            "bindingGeneration": "generation",
        }
        calls = []
        attempts = []
        dropped = False
        delivered = asyncio.Event()

        def proof(*args):
            return dict(
                agentInstallationId="device", agentDeviceGeneration="gen", exp=clock[0] + 120
            )

        async def certificate(*args):
            return {"fixture": "proof"}

        async def infer(packet):
            calls.append(packet["id"])
            await asyncio.sleep(0.01)
            return {"text": '{"answer":"fixture"}'}

        async def respond(request):
            nonlocal dropped
            path = request.url.path.rsplit("/", 1)[-1]
            body = json.loads(request.content) if request.content else {}
            if path == "challenge":
                return httpx.Response(200, json=hub.challenge(binding))
            if path == "session":
                return httpx.Response(
                    200,
                    json=hub.open(
                        body["challenge"], body["certificate"], binding, "codex", "device", proof
                    ),
                )
            try:
                session = hub.authenticate(
                    request.headers.get("authorization"), binding, "codex", "device"
                )
                if path == "claim":
                    packet = await hub.claim(session, wait=0)
                    if lost == "claim" and packet and not dropped:
                        dropped = True
                        clock[0] += 11
                        raise httpx.ReadError("Response lost", request=request)
                    if packet is None:
                        await asyncio.sleep(0.01)
                    return httpx.Response(200, json={"request": packet})
                attempts.append(body["id"])
                if lost == "session" and not dropped:
                    dropped = True
                    clock[0] += 121
                    return httpx.Response(401, json={})
                result = hub.complete(session, body["id"], body["result"])
                if lost == "result" and not dropped:
                    dropped = True
                    raise httpx.ReadError("Result accepted; ACK lost", request=request)
                delivered.set()
                return httpx.Response(200, json=result)
            except AgentError as error:
                if error.status == 410:
                    delivered.set()
                return httpx.Response(error.status, json={"detail": {"code": error.code}})

        worker = PassiveHttpWorker(
            "https://backend/agent/inference",
            "codex",
            journal,
            certificate,
            infer,
            transport=httpx.MockTransport(respond),
            retry_delay=0.001,
        )
        task = asyncio.create_task(worker.run())
        answer = asyncio.create_task(
            hub.request(binding, "codex", "device", [{"role": "user", "content": "fixture"}], 300)
        )
        try:
            assert await asyncio.wait_for(answer, 2) == {"text": '{"answer":"fixture"}'}
            await asyncio.wait_for(delivered.wait(), 2)
            assert len(calls) == 1 and len(set(attempts)) == 1
            if lost != "claim":
                assert len(attempts) == 2
            assert (
                journal.db.execute("SELECT state FROM passive_inference_receipts").fetchone()[0]
                == "completed"
            )
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            answer.cancel()
            await asyncio.gather(answer, return_exceptions=True)
            journal.close()

    asyncio.run(check())


def test_started_cli_is_not_executed_again_after_process_restart(tmp_path):
    async def check():
        journal = SessionJournal(tmp_path / "restart.db")
        begun = asyncio.Event()
        calls = []

        async def infer(packet):
            calls.append(packet["id"])
            begun.set()
            await asyncio.Future()

        packet = dict(
            id=uuid4().hex,
            model="codex",
            messages=[{"role": "user", "content": "fixture"}],
            timeout=60,
            expiresAt=time.time() + 60,
        )
        worker = PassiveHttpWorker("https://backend", "codex", journal, None, infer)
        task = asyncio.create_task(worker.execute("scope", packet))
        await begun.wait()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        replacement = PassiveHttpWorker("https://backend", "codex", journal, None, infer)
        assert await replacement.execute("scope", packet) == {"error": "AGENT_OUTCOME_UNKNOWN"}
        assert len(calls) == 1
        with pytest.raises(SessionProtocolError, match="AGENT_IDEMPOTENCY_CONFLICT"):
            await replacement.execute(
                "scope", dict(packet, messages=[{"role": "user", "content": "changed"}])
            )
        journal.close()

    asyncio.run(check())


def test_http_delivery_keeps_the_configured_https_authority():
    assert (
        inference_url("wss://trading.example/api/agent/connect")
        == "https://trading.example/api/agent/inference"
    )
    for url in (
        "ws://trading.example/agent/connect",
        "wss://user:secret@trading.example/agent/connect",
        "wss://trading.example/agent/connect?token=x",
    ):
        with pytest.raises(SessionProtocolError):
            inference_url(url)
