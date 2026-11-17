import asyncio
import time
import pytest
from worker_orchestrator.agent_session_store import SessionJournal,SessionProtocolError
from worker_orchestrator.agent_sessions import NativeSessionRuntime
from worker_orchestrator.agent_session_channel import SessionChannel,verify_product
from test_agent_sessions import Native,command


def grants():
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    from cryptography.hazmat.primitives import serialization
    from ati_shared_sdk.common.product_grants import encode,sign_grant
    from ati_shared_sdk.common.agent_session_grants import sign_peer
    key=Ed25519PrivateKey.generate()
    private=encode(key.private_bytes(serialization.Encoding.Raw,serialization.PrivateFormat.Raw,serialization.NoEncryption()))
    public=encode(key.public_key().public_bytes(serialization.Encoding.Raw,serialization.PublicFormat.Raw))
    binding=dict(installationId='target',environmentId='target-env',bindingGeneration='generation',leaseId='lease',tenantId='tenant',userId='user')
    now=int(time.time())
    claims=dict(binding,iss='ati-cloud-platform',aud='ati-local-products',iat=now,nbf=now,exp=now+600,features={'copilot':True})
    grant=sign_grant(claims,private_key=private,key_id='fixture')
    async def certificate(challenge,actual):
        assert actual==binding
        return sign_peer(dict(iss='ati-cloud-platform',aud='ati-agent-session-peer',purpose='agent-session-v2',iat=now,nbf=now,exp=now+120,
            targetInstallationId='target',targetEnvironmentId='target-env',targetBindingGeneration='generation',tenantId='tenant',userId='user',
            agentInstallationId='device',agentEnvironmentId='device-env',agentDeviceGeneration='device-generation',challenge=challenge),private_key=private,key_id='fixture')
    return binding,grant,{'fixture':public},certificate


def test_heartbeat_survives_unrelated_journal_wakeups(tmp_path,monkeypatch):
    from worker_orchestrator import agent_session_channel as module
    monkeypatch.setattr(module,'HEARTBEAT_SECONDS',.02)
    async def check():
        binding,grant,keys,certificate=grants()
        native=Native();journal=SessionJournal(tmp_path/'heartbeat.db')
        async def start():return native
        runtime=NativeSessionRuntime(journal,tmp_path/'workspace',start_client=start)
        await runtime.start()
        channel=SessionChannel(runtime,certificate,lambda:keys)
        inbox,outbox=asyncio.Queue(),asyncio.Queue()
        await inbox.put(dict(type='hello',binding=binding,productGrant=grant,provider='codex',challenge='c'*48))
        task=asyncio.create_task(channel.serve(inbox.get,outbox.put))
        try:
            await asyncio.wait_for(outbox.get(),1)
            await inbox.put(dict(type='subscribe',after=0))
            async def noisy():
                while True:
                    for queue in tuple(runtime.listeners):
                        if queue.empty():queue.put_nowait(True)
                    await asyncio.sleep(.002)
            noise=asyncio.create_task(noisy())
            try:
                for _ in range(3):
                    assert await asyncio.wait_for(outbox.get(),.2)=={'type':'heartbeat'}
            finally:
                noise.cancel();await asyncio.gather(noise,return_exceptions=True)
        finally:
            task.cancel();await asyncio.gather(task,return_exceptions=True)
            await runtime.close();journal.close()
    asyncio.run(check())


def test_failed_outbox_closes_channel_without_waiting_for_inbound_traffic(tmp_path,caplog):
    async def check():
        binding,grant,keys,certificate=grants()
        native=Native();journal=SessionJournal(tmp_path/'failed-outbox.db')
        async def start():return native
        runtime=NativeSessionRuntime(journal,tmp_path/'workspace',start_client=start)
        await runtime.start()
        channel=SessionChannel(runtime,certificate,lambda:keys)
        inbox,outbox=asyncio.Queue(),asyncio.Queue()
        await inbox.put(dict(type='hello',binding=binding,productGrant=grant,provider='codex',challenge='c'*48))
        task=asyncio.create_task(channel.serve(inbox.get,outbox.put))
        try:
            await asyncio.wait_for(outbox.get(),1)
            journal.db.execute('DROP TABLE events')
            await inbox.put(dict(type='subscribe',after=0))
            with pytest.raises(SessionProtocolError,match='AGENT_CHANNEL_DELIVERY_FAILED'):
                await asyncio.wait_for(task,1)
            assert 'task=outbox exception=OperationalError' in caplog.text
        finally:
            task.cancel();await asyncio.gather(task,return_exceptions=True)
            await runtime.close();journal.close()
    asyncio.run(check())


def test_signed_reverse_channel_serves_bounded_inference_without_native_conversation_commands(tmp_path,monkeypatch):
    from types import SimpleNamespace
    from worker_orchestrator import agent_session_channel as module
    clock=[time.time()]
    monkeypatch.setattr(module,'time',SimpleNamespace(time=lambda:clock[0]))
    async def check():
        binding,grant,keys,certificate=grants()
        native=Native();journal=SessionJournal(tmp_path/'inference.db')
        async def start():return native
        runtime=NativeSessionRuntime(journal,tmp_path/'workspace',start_client=start)
        await runtime.start()
        calls=[];held=asyncio.Event();begun=asyncio.Event()
        async def infer(packet):
            calls.append(packet)
            if packet['messages'][0]['content']=='held':
                begun.set();await held.wait()
            return {'text':'{"answer":"fixture"}'}
        channel=SessionChannel(runtime,certificate,lambda:keys,inference=infer)
        inbox,outbox=asyncio.Queue(),asyncio.Queue()
        await inbox.put(dict(type='hello',binding=binding,productGrant=grant,provider='codex',challenge='c'*48))
        task=asyncio.create_task(channel.serve(inbox.get,outbox.put))
        try:
            hello=await asyncio.wait_for(outbox.get(),1)
            assert hello['capabilities']['passiveInference'] is True
            await inbox.put(dict(type='subscribe',after=0))
            packet=dict(type='inference',id='a'*32,model='codex',messages=[dict(role='user',content='fixture')],timeout=10)
            await inbox.put(packet)
            reply=await asyncio.wait_for(outbox.get(),1)
            assert reply==dict(type='inference.result',id='a'*32,result={'text':'{"answer":"fixture"}'})
            await inbox.put(dict(packet,id='b'*32,model='claude'))
            refused=await asyncio.wait_for(outbox.get(),1)
            assert refused['result']['error']=='LOCAL_AGENT_REQUEST_FAILED'
            assert calls==[packet]
            await inbox.put(dict(packet,id='c'*32,messages=[dict(role='user',content='held')]))
            await asyncio.wait_for(begun.wait(),1)
            clock[0]+=91
            await inbox.put(dict(type='ack',sequence=0))
            assert await asyncio.wait_for(outbox.get(),1)=={'type':'draining'}
            held.set()
            completed=await asyncio.wait_for(outbox.get(),1)
            assert completed['id']=='c'*32 and completed['result']['text']=='{"answer":"fixture"}'
            await asyncio.wait_for(task,1)
        finally:
            task.cancel();await asyncio.gather(task,return_exceptions=True)
            await runtime.close();journal.close()
    asyncio.run(check())


def test_channel_sdk_contract_delivery_and_lost_connection_do_not_repeat_native_commands(tmp_path):
    from ati_shared_sdk.common.agent_session_grants import verify_peer
    async def check():
        binding,grant,keys,certificate=grants()
        native=Native();journal=SessionJournal(tmp_path/'journal.db')
        async def start():return native
        runtime=NativeSessionRuntime(journal,tmp_path/'workspace',start_client=start)
        await runtime.start();channel=SessionChannel(runtime,certificate,lambda:keys)
        inbox,outbox=asyncio.Queue(),asyncio.Queue()
        async def receive():return await inbox.get()
        async def send(packet):await outbox.put(packet)
        hello=dict(type='hello',binding=binding,productGrant=grant,provider='codex',challenge='c'*48,after=0)
        await inbox.put(hello);task=asyncio.create_task(channel.serve(receive,send))
        response=await asyncio.wait_for(outbox.get(),1)
        assert verify_peer(response['certificate'],public_keys=keys,binding=binding,challenge='c'*48)['agentInstallationId']=='device'
        await inbox.put({'type':'subscribe','after':0})
        owner='a'*64
        packet=dict(type='command',id='create',owner=owner,command=command('session.create'))
        await inbox.put(packet)
        assert (await asyncio.wait_for(outbox.get(),1))['state']=='completed'
        await inbox.put(packet)
        assert (await asyncio.wait_for(outbox.get(),1))['state']=='completed' and len(native.calls)==1
        await native.events.put(dict(method='item/agentMessage/delta',params={'threadId':'native-thread-from-peer','delta':'Synthetic visible text'}))
        event=await asyncio.wait_for(outbox.get(),1)
        assert event['type']=='event' and event['owner']==owner and event['sessionId']=='owned-session'
        await inbox.put({'type':'ack','sequence':event['sequence']})
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):await task
        assert not native.closed,'Transport disconnect never kills the native session owner'
        await runtime.close();journal.close()
    asyncio.run(check())


def test_sdk_product_authority_cannot_be_substituted_with_other_owner_or_peer_domain():
    binding,grant,keys,_=grants()
    assert verify_product(grant,binding,keys,int(time.time()))['features']['copilot'] is True
    for owner,cert,trust in [(dict(binding,userId='other'),grant,keys),(binding,dict(grant,version=2),keys),(binding,grant,{})]:
        with pytest.raises(SessionProtocolError):verify_product(cert,owner,trust,int(time.time()))


@pytest.mark.parametrize('failure',['upgrade','certificate'])
@pytest.mark.parametrize('origin',['','192.0.2.10'])
def test_reverse_reconnects_after_backend_or_cloud_restart(monkeypatch,failure,origin):
    from types import SimpleNamespace
    import httpx
    import websockets
    from worker_orchestrator import agent_session_channel as module
    monkeypatch.setenv('ATI_AGENT_REVERSE_ORIGIN_IP',origin)
    async def check():
        attempts=[];certificates=[];sent=[];delays=[]
        class Socket:
            async def recv(self):return '{"type":"challenge","challenge":"fresh-nonce","target":{"environmentId":"target"}}'
            async def send(self,value):sent.append(json.loads(value))
        class Connection:
            async def __aenter__(self):
                attempts.append(True)
                if len(attempts)==1 and failure=='upgrade':
                    raise websockets.exceptions.InvalidHandshake('updating')
                return Socket()
            async def __aexit__(self,*args):return False
        async def certificate(challenge,binding):
            certificates.append((challenge,binding))
            if len(attempts)==1 and failure=='certificate':raise httpx.ConnectError('updating')
            return {'fixture':'fresh-proof'}
        async def serve(receive,send):raise asyncio.CancelledError()
        async def reconnect(delay):delays.append(delay)
        def connect(*args,**kwargs):
            assert args[0]=='wss://target.example/api/agent/connect'
            assert kwargs['compression'] is None
            assert kwargs['ping_interval']==20 and kwargs['ping_timeout']==20
            if origin:
                assert kwargs['host']==origin and kwargs['port']==443
                assert kwargs['server_hostname']=='target.example' and kwargs['proxy'] is None
            else:assert 'host' not in kwargs and 'server_hostname' not in kwargs
            return Connection()
        monkeypatch.setattr(websockets,'connect',connect)
        monkeypatch.setattr(module.asyncio,'sleep',reconnect)
        channel=SimpleNamespace(certificate=certificate,runtime=SimpleNamespace(provider='codex'),serve=serve)
        with pytest.raises(asyncio.CancelledError):await module.reverse_channel(channel,'wss://target.example/api/agent/connect')
        assert len(attempts)==2 and delays==[2]
        assert sent==[{'type':'deviceProof','certificate':{'fixture':'fresh-proof'},'provider':'codex'}]
        assert len(certificates)==(1 if failure=='upgrade' else 2)
    import json
    asyncio.run(check())


@pytest.mark.parametrize('origin',['https://other.example','0.0.0.0','224.0.0.1'])
def test_reverse_rejects_invalid_origin_routing_before_connect(monkeypatch,origin):
    from worker_orchestrator.agent_session_channel import reverse_channel
    monkeypatch.setenv('ATI_AGENT_REVERSE_ORIGIN_IP',origin)
    with pytest.raises(SessionProtocolError,match='AGENT_REVERSE_ORIGIN_IP_INVALID'):
        asyncio.run(reverse_channel(None,'wss://target.example/api/agent/connect'))
