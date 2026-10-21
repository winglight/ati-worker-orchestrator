"""Worker's inbound, on-demand status endpoint. No background Cloud connection."""
from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import os
import time
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, WebSocket, WebSocketDisconnect

from .installation import load_installation


def verify_grant(installation, token, audience="worker-status"):
    body, signature = token.split(".", 1)
    key = hashlib.sha256(installation["credential"].encode()).digest()
    if not hmac.compare_digest(hmac.new(key, body.encode(), hashlib.sha256).hexdigest(), signature):
        raise ValueError("invalid_worker_grant")
    value = json.loads(base64.urlsafe_b64decode(body + "=" * (-len(body) % 4)))
    if (value.get("workerId") != installation["worker"]["workerId"]
        or value.get("aud") != audience or not time.time() < value.get("exp", 0) <= time.time() + 65):
        raise ValueError("expired_or_mismatched_worker_grant")
    return value


def create_status_app(agent, installation=None, *, register=True):
    installation = installation or load_installation(os.environ["WORKER_INSTALLATION_FILE"])

    @asynccontextmanager
    async def lifespan(app):
        if register:
            # A single short automatic registration on startup. If Cloud cannot
            # be reached the process fails visibly; no registration/status poller.
            async with httpx.AsyncClient(timeout=20, trust_env=False) as client:
                response = await client.post(agent.base_url + "/cloud/ml-workers/" + agent.worker_id + "/register",
                    headers={"Authorization": "Bearer " + installation["credential"]}, json={})
                response.raise_for_status()
        try:
            yield
        finally:
            deadline = getattr(agent, "_demand_idle_deadline", None)
            if deadline is not None:
                deadline.cancel()
            session = getattr(agent, "_demand_execution_task", None)
            if session is not None:
                session.cancel()
                await asyncio.gather(session, return_exceptions=True)

    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None)

    @app.websocket("/execution/activate")
    async def activate(socket: WebSocket):
        try:
            verify_grant(installation, socket.headers.get("authorization", "").removeprefix("Bearer "), "worker-execution")
        except (ValueError, TypeError, KeyError):
            await socket.close(code=4401)
            return
        await socket.accept()
        try:
            await agent.activate_execution()
            await socket.send_json({"type": "execution.activated", "workerId": agent.worker_id})
        finally:
            await socket.close()

    @app.websocket("/status/stream")
    async def status(socket: WebSocket):
        try:
            verify_grant(installation, socket.headers.get("authorization", "").removeprefix("Bearer "))
        except (ValueError, TypeError, KeyError):
            await socket.close(code=4401)
            return
        await socket.accept()
        async def push():
            while True:
                await socket.send_json({"type": "worker.status", "workerId": agent.worker_id,
                    "runningTasks": len(agent.running), "observedAt": time.time()})
                # This is a worker-originated push heartbeat while a subscriber
                # exists, never a backend probe or a status request loop.
                await asyncio.sleep(30)
        async def receive():
            while True:
                message = await socket.receive()
                if message["type"] == "websocket.disconnect":
                    return
        tasks = {asyncio.create_task(push()), asyncio.create_task(receive())}
        try:
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()
        except (WebSocketDisconnect, RuntimeError):
            pass
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
    return app


async def serve(agent):
    import uvicorn
    config = uvicorn.Config(create_status_app(agent), host=os.environ.get("WORKER_LISTEN_HOST", "0.0.0.0"),
        port=int(os.environ.get("WORKER_LISTEN_PORT", "8121")),
        ssl_certfile=os.environ.get("WORKER_TLS_CERT_FILE"), ssl_keyfile=os.environ.get("WORKER_TLS_KEY_FILE"),
        access_log=False)
    await uvicorn.Server(config).serve()
