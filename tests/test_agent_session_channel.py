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
