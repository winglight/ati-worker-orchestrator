from __future__ import annotations

import json
import time
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from test_orchestrator_api import create_app, task, worker
from worker_orchestrator.status_server import create_status_app, verify_grant


def enroll(client, provider="LAN", owner="creator", **changes):
    payload = {"tenantId": "tenant", "creatorUserId": owner, "name": "Installed worker",
        "provider": provider, "networkId": "office" if provider == "LAN" else None,
        "endpoint": "http://192.168.1.40:8121" if provider == "LAN" else "https://worker.example.com",
        "capabilities": ["cpu", "python"], "imageTemplateIds": ["image-python-cpu"], "maxParallelTasks": 1}
    response = client.post('/v1/remote-workers', json={**payload, **changes})
    assert response.status_code == 200, response.text
    return response.json()


def pair_payload(user="creator", mode="LAN_DIRECT", network="office"):
    return {"tenantId": "tenant", "userId": user, "researchServiceId": "local-service",
            "mode": mode, "networkId": network}


def directory(client, tenant="tenant", user="creator"):
    return client.get('/v1/remote-workers', params={"tenantId": tenant, "userId": user}).json()


def test_automatic_registration_does_not_claim_online_or_retain_connection(tmp_path):
    with TestClient(create_app(database_path=str(tmp_path / 'state.db'))) as client:
        value = enroll(client)
        identifier = value['worker']['workerId']
        assert client.post(f'/v1/remote-workers/{identifier}/register', headers={"Authorization": "Bearer " + value['credential']}, json={}).json()['registered']
        item = directory(client)['items'][0]
        assert item['onlineStatus'] == 'UNCHECKED'
        assert not client.app.state.orchestrator.worker_connections
        serialized = json.dumps(directory(client))
        assert value['credential'] not in serialized and 'credentialHash' not in serialized
        assert directory(client, tenant='another')['total'] == 0
        assert client.post(f'/v1/remote-workers/{identifier}/register', headers={"Authorization": "Bearer wrong"}, json={}).status_code == 401


def test_lan_direct_pair_requires_same_network_and_fences_task_admission(tmp_path):
    with TestClient(create_app(database_path=str(tmp_path / 'state.db'))) as client:
        value = enroll(client)
        identifier = value['worker']['workerId']
        service = client.app.state.orchestrator
        # A connected worker is still unusable until a tenant/user-scoped pair exists.
        raw = worker(identifier, location='NETWORK')
        service.store.put('worker', identifier, {**raw, 'state': 'ACTIVE', 'runningTasks': 0,
            'lastHeartbeatAt': service._now().isoformat()}, service._now().isoformat())
        request = task('paired-only') | {'allowedWorkerIds': [identifier], 'executionScope': {'tenantId': 'tenant', 'userId': 'creator'}}
        response = client.post('/v1/tasks', json=request, headers={'Idempotency-Key': 'paired-only'})
        assert response.json()['task']['assignedWorkerId'] is None
        assert client.post(f'/v1/remote-workers/{identifier}/pairings', json=pair_payload(network='wrong')).status_code == 403
        assert client.post(f'/v1/remote-workers/{identifier}/pairings', json=pair_payload()).status_code == 200
        saved = client.get('/v1/tasks/' + response.json()['task']['taskId']).json()['task']
        assert saved['assignedWorkerId'] == identifier
        assert not __import__('worker_orchestrator.remote_workers', fromlist=['may_execute']).may_execute(service, identifier, {'tenantId': 'tenant', 'userId': 'another'})


def test_vast_only_creator_can_manually_pair_grant_and_revoke(tmp_path):
    with TestClient(create_app(database_path=str(tmp_path / 'state.db'))) as client:
        value = enroll(client, provider='VAST_AI')
        identifier = value['worker']['workerId']
        path = f'/v1/remote-workers/{identifier}'
        assert client.post(path + '/pairings', json=pair_payload()).status_code == 403
        assert client.post(path + '/pairings', json=pair_payload(user='other-admin', mode='CREATOR_MANUAL')).status_code == 403
        assert client.post(path + '/pairings', json=pair_payload(mode='CREATOR_MANUAL')).status_code == 200
        response = client.post(path + '/connection-grant', json=pair_payload(mode='CREATOR_MANUAL'))
        claims = verify_grant(value, response.json()['grant'])
        assert claims['workerId'] == identifier and claims['exp'] <= time.time() + 61
        with pytest.raises(ValueError):
            verify_grant(value, response.json()['grant'] + 'bad')
        assert client.post(path + '/revoke', json={'tenantId': 'tenant', 'userId': 'other-admin'}).status_code == 403
        assert client.post(path + '/revoke', json={'tenantId': 'tenant', 'userId': 'creator'}).status_code == 200
        assert client.post(path + '/connection-grant', json=pair_payload(mode='CREATOR_MANUAL')).status_code == 403
        assert client.post(path + '/register', headers={'Authorization': 'Bearer ' + value['credential']}, json={}).status_code == 401


def test_inbound_status_endpoint_pushes_and_disconnects_without_cloud_connection(tmp_path):
    with TestClient(create_app(database_path=str(tmp_path / 'state.db'))) as client:
        value = enroll(client)
        identifier = value['worker']['workerId']
        path = f'/v1/remote-workers/{identifier}'
        client.post(path + '/pairings', json=pair_payload()).raise_for_status()
        grant = client.post(path + '/connection-grant', json=pair_payload()).json()['grant']
        agent = SimpleNamespace(worker_id=identifier, running={'task-1'})
        with TestClient(create_status_app(agent, value, register=False)) as local:
            with local.websocket_connect('/status/stream', headers={'Authorization': 'Bearer ' + grant}) as socket:
                message = socket.receive_json()
                assert message['workerId'] == identifier and message['runningTasks'] == 1
            # The listener's lifetime never initiates an outbound execution stream.
            assert not client.app.state.orchestrator.worker_connections


def test_observation_released_with_last_subscriber_and_no_stale_online_on_restart(tmp_path):
    database = str(tmp_path / 'state.db')
    with TestClient(create_app(database_path=database)) as client:
        value = enroll(client); identifier = value['worker']['workerId']
        path = f'/v1/remote-workers/{identifier}'
        client.post(path + '/pairings', json=pair_payload()).raise_for_status()
        common = {'tenantId': 'tenant', 'userId': 'creator', 'monitorId': 'page-1', 'status': 'ONLINE'}
        client.post(path + '/observations', json=common).raise_for_status()
        assert directory(client)['items'][0]['onlineStatus'] == 'ONLINE'
        client.post(path + '/observations', json={**common, 'monitorId': 'page-2'}).raise_for_status()
        client.post(path + '/observations', json={**common, 'status': 'UNCHECKED'}).raise_for_status()
        assert directory(client)['items'][0]['onlineStatus'] == 'ONLINE'
        client.post(path + '/observations', json={**common, 'monitorId': 'page-2', 'status': 'UNCHECKED'}).raise_for_status()
        assert directory(client)['items'][0]['onlineStatus'] == 'UNCHECKED'
        client.post(path + '/observations', json=common).raise_for_status()
    with TestClient(create_app(database_path=database)) as restarted:
        assert directory(restarted)['items'][0]['onlineStatus'] == 'UNCHECKED'


def test_no_recurring_worker_reaper_is_installed():
    from pathlib import Path
    source = Path(__import__('worker_orchestrator.application', fromlist=['__file__']).__file__).read_text()
    assert 'reap_stale_workers(' not in source


def test_installed_listener_registers_once_on_startup_without_background_discovery(tmp_path, monkeypatch):
    import httpx
    calls = []
    value = {'worker': {'workerId': 'installed-once'}, 'credential': 'creator-issued-fixture-credential'}
    def transport(request):
        calls.append(request)
        return httpx.Response(200, json={'registered': True})
    client_class = httpx.AsyncClient
    monkeypatch.setattr(httpx, 'AsyncClient', lambda **kwargs: client_class(transport=httpx.MockTransport(transport), **kwargs))
    agent = SimpleNamespace(base_url='https://cloud.example.test', worker_id='installed-once', running=set())
    with TestClient(create_status_app(agent, value)):
        assert len(calls) == 1
        assert calls[0].url.path == '/cloud/ml-workers/installed-once/register'
        assert calls[0].headers['authorization'] == 'Bearer ' + value['credential']
    assert len(calls) == 1


def test_workers_without_reachable_endpoint_remain_unchecked(tmp_path):
    with TestClient(create_app(database_path=str(tmp_path / 'state.db'))) as client:
        value = enroll(client, provider='VAST_AI', endpoint=None)
        identifier = value['worker']['workerId']
        client.post(f'/v1/remote-workers/{identifier}/pairings', json=pair_payload(mode='CREATOR_MANUAL')).raise_for_status()
        assert directory(client)['items'][0]['onlineStatus'] == 'UNCHECKED'
        assert client.post(f'/v1/remote-workers/{identifier}/connection-grant', json=pair_payload(mode='CREATOR_MANUAL')).status_code == 409


def test_idle_paired_worker_is_in_scoped_execution_catalog_without_status_connection(tmp_path):
    with TestClient(create_app(database_path=str(tmp_path / 'state.db'))) as client:
        value = enroll(client); identifier = value['worker']['workerId']
        path = f'/v1/remote-workers/{identifier}'
        client.post(path + '/pairings', json=pair_payload()).raise_for_status()
        snapshot = client.get('/v1/workers', params={'tenantId': 'tenant', 'userId': 'creator'}).json()
        assert snapshot['total'] == 1
        assert snapshot['items'][0]['state'] == 'OFFLINE'
        assert snapshot['items'][0]['metadata']['canActivate']
        assert not client.app.state.orchestrator.worker_connections
        assert client.get('/v1/workers', params={'tenantId': 'other', 'userId': 'creator'}).json()['total'] == 0
        assert client.post('/v1/workers', json=worker(identifier)).status_code == 403
        assert client.post(f'/v1/workers/{identifier}:heartbeat', json={'runningTaskIds': []}).status_code == 403


def test_status_grant_cannot_activate_execution(tmp_path):
    from starlette.websockets import WebSocketDisconnect
    with TestClient(create_app(database_path=str(tmp_path / 'state.db'))) as client:
        value = enroll(client); identifier = value['worker']['workerId']
        path = f'/v1/remote-workers/{identifier}'
        client.post(path + '/pairings', json=pair_payload()).raise_for_status()
        token = client.post(path + '/connection-grant', json=pair_payload()).json()['grant']
        with TestClient(create_status_app(SimpleNamespace(worker_id=identifier, running=set()), value, register=False)) as local:
            with pytest.raises(WebSocketDisconnect):
                with local.websocket_connect('/execution/activate', headers={'Authorization': 'Bearer ' + token}):
                    pytest.fail('A status grant must not start execution')
