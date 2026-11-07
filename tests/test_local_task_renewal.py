import asyncio
import json
import time
from unittest.mock import AsyncMock

import httpx
import pytest

from worker_orchestrator.local_connector import Connector
from worker_orchestrator.local_connector import atomic_json


@pytest.mark.asyncio
async def test_single_renewal_uses_latest_grant_despite_heartbeat_and_transient_errors(tmp_path):
    c=Connector('http://testserver',tmp_path);now=[0];future=asyncio.get_running_loop().create_future()
    task={'taskId':'task','leaseId':'lease','leaseExpiresAt':90};renewals=[0]
    async def sleep(_):now[0]+=20
    async def post(path,body):
        if path=='heartbeat':raise httpx.ReadTimeout('presence unavailable')
        renewals[0]+=1
        if renewals[0]==2:
            now[0]=95  # The first grant extended the deadline to 200.
            raise httpx.ReadTimeout('transient request failure')
        if renewals[0]==3:future.set_result(None)
        return {'leaseExpiresAt':200+renewals[0]}
    c.post=post
    try:
        await c.maintain_task_lease(task,future,{},clock=lambda:now[0],sleep=sleep)
        assert not future.cancelled() and task['leaseExpiresAt']==203
        assert json.loads(c.lease_file(task).read_text())['deadline']==203
    finally:await c.http.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize('status',[403,409,503,None])
async def test_server_rejection_or_real_expiry_fences_execution(tmp_path,status):
    c=Connector('http://testserver',tmp_path);future=asyncio.get_running_loop().create_future();now=[0]
    task={'taskId':'task','leaseId':'lease','leaseExpiresAt':90}
    async def sleep(_):now[0]=91 if status in {None,503} else 20
    async def post(*args):
        if status is None:raise httpx.ReadTimeout('offline')
        req=httpx.Request('POST','http://testserver/renew')
        raise httpx.HTTPStatusError('server rejected',request=req,response=httpx.Response(status,request=req))
    c.post=post
    try:
        with pytest.raises(RuntimeError,match='LEASE'):
            await c.maintain_task_lease(task,future,{},clock=lambda:now[0],sleep=sleep)
        assert future.cancelled()
    finally:await c.http.aclose()


@pytest.mark.asyncio
async def test_native_subprocess_has_no_second_http_renewer(tmp_path,monkeypatch):
    import sys
    from pathlib import Path
    monkeypatch.setenv('PYTHONPATH',str(Path(__file__).resolve().parents[1]/'src'))
    c=Connector('http://testserver',tmp_path,component='AGENT');base=time.time()
    task={'taskId':'task','leaseId':'lease','leaseExpiresAt':base+90,'kind':'AI'}
    # Reproduce the incident: the outer renewer has published a valid new
    # deadline, but the old supervisor still holds its original deadline.
    c.save_lease(task,base+200);c.post=AsyncMock(side_effect=httpx.ReadTimeout('renew temporarily unavailable'))
    async def stale_wait(*args,**kwargs):return set(),set()
    monkeypatch.setattr(asyncio,'wait',stale_wait)
    monkeypatch.setattr(time,'time',lambda:base+95)
    directory=tmp_path/'task';directory.mkdir()
    try:
        raw=await c.supervise(task,[sys.executable,'-c','print("ok")'],directory)
        assert raw.strip()==b'ok';c.post.assert_not_awaited()
    finally:await c.http.aclose()


@pytest.mark.asyncio
async def test_explicit_presence_authorization_revocation_is_not_ignored(tmp_path):
    c=Connector('http://testserver',tmp_path);future=asyncio.get_running_loop().create_future()
    task={'taskId':'task','leaseId':'lease','leaseExpiresAt':90}
    async def sleep(_):pass
    async def post(path,body):
        if path=='heartbeat':
            request=httpx.Request('POST','http://testserver/heartbeat')
            raise httpx.HTTPStatusError('revoked',request=request,response=httpx.Response(403,request=request))
        return {'leaseExpiresAt':200}
    c.post=post
    try:
        with pytest.raises(RuntimeError,match='AUTHORIZATION_REVOKED'):
            await c.maintain_task_lease(task,future,{},clock=lambda:20,sleep=sleep)
        assert future.cancelled()
    finally:await c.http.aclose()


@pytest.mark.asyncio
async def test_oversized_completed_result_is_retained_and_failed_instead_of_recomputed(tmp_path):
    c=Connector('http://testserver',tmp_path);receipt={'leaseId':'original-lease','result':{'native':'exact report'},'error':None}
    path=tmp_path/'research-outbox'/'task.json';atomic_json(path,receipt);calls=[]
    async def post(path,body):
        calls.append(body)
        if body['result'] is not None:
            request=httpx.Request('POST','http://testserver/complete')
            raise httpx.HTTPStatusError('too large',request=request,response=httpx.Response(413,request=request))
        assert body['leaseId']=='original-lease' and body['error'].startswith('LOCAL_RESULT_TOO_LARGE')
        return {'status':'FAILED'}
    c.post=post;c.execute=AsyncMock(side_effect=AssertionError('must not recompute'))
    try:
        await c.recover_outbox()
        assert not path.exists()
        assert json.loads((tmp_path/'research-rejected-outbox/task.json').read_text())==receipt
        assert len(calls)==2;c.execute.assert_not_awaited()
    finally:await c.http.aclose()


@pytest.mark.asyncio
async def test_unknown_error_ack_keeps_exact_report_for_receipt_recovery(tmp_path):
    c=Connector('http://testserver',tmp_path);receipt={'leaseId':'lease','result':{'native':'retained'},'error':None}
    path=tmp_path/'research-outbox/task.json';atomic_json(path,receipt)
    async def post(path,body):
        if body['result'] is None:raise httpx.ReadTimeout('unknown acknowledgement')
        request=httpx.Request('POST','http://testserver/complete')
        raise httpx.HTTPStatusError('too large',request=request,response=httpx.Response(413,request=request))
    c.post=post
    try:
        with pytest.raises(httpx.ReadTimeout):await c.recover_outbox()
        assert json.loads(path.read_text())==receipt
        assert json.loads((tmp_path/'research-rejected-outbox/task.json').read_text())==receipt
    finally:await c.http.aclose()
