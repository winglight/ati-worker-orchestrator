import asyncio
import pytest
from worker_orchestrator.agent_session_store import SessionJournal,SessionProtocolError
from worker_orchestrator.agent_sessions import NativeSessionRuntime


class Native:
    def __init__(self):self.closed=False;self.calls=[];self.events=asyncio.Queue();self.replies=[]
    async def call(self,method,params):
        self.calls.append((method,params))
        if method=='thread/start':return {'thread':{'id':'native-thread-from-peer'},'model':'fixture-native-model'}
        if method=='thread/read':return {'thread':{'id':params['threadId'],'turns':[{'id':'native-turn','status':'completed','items':[{'type':'reasoning','text':'never project this'}]}]}}
        if method=='turn/start':return {'turn':{'id':'native-turn','status':'inProgress'}}
        return {}
    async def next_event(self):return await self.events.get()
    async def respond(self,identity,*,request_token,result):self.replies.append((identity,request_token,result))
    async def close(self):self.closed=True


def command(method,request='request',epoch=1,params=None):
    return dict(sessionId='owned-session',requestId=request,writerEpoch=epoch,method=method,params=params or {})


def test_native_mapping_restart_command_dedup_writer_fencing_and_owner_isolation(tmp_path):
    async def check():
        path=tmp_path/'protocol.db';store=SessionJournal(path);peer=Native()
        async def start():return peer
        runtime=NativeSessionRuntime(store,tmp_path/'workspace',start_client=start)
        await runtime.start()
        created=await runtime.execute('owner',command('session.create'))
        assert created['result']['nativeSessionId']=='native-thread-from-peer'
        assert created['result']['nativeModel']=='fixture-native-model'
        assert created==await runtime.execute('owner',command('session.create'))
        assert len(peer.calls)==1 and peer.calls[0][1]['ephemeral'] is False
        assert 'disable' not in str(peer.calls[0][1]).lower()
        started=command('turn.start','turn-request',params={'text':'Synthetic user text'})
        result=await runtime.execute('owner',started)
        assert result['result']['nativeTurnId']=='native-turn'
        assert await runtime.execute('owner',started)==result
        assert len(peer.calls)==2
        with pytest.raises(SessionProtocolError,match='NOT_FOUND'):
            await runtime.execute('other-owner',command('session.read','stranger'))
        with pytest.raises(SessionProtocolError,match='IDEMPOTENCY_CONFLICT'):
            await runtime.execute('owner',command('turn.start','turn-request',params={'text':'changed'}))
        takeover=await runtime.execute('owner',command('writer.takeover','takeover',params={'nextEpoch':2}))
        assert takeover['result']['writerEpoch']==2
        with pytest.raises(SessionProtocolError,match='WRITER_FENCED'):
            await runtime.execute('owner',command('turn.start','old-writer',params={'text':'must not execute'}))
        # Simulate a crash after reserve, before receipt commit.
        interrupted=command('turn.start','crashed',epoch=2,params={'text':'unknown must never replay'})
        store.reserve('owner','owned-session','crashed',2,interrupted)
        await runtime.close();store.close()
        store=SessionJournal(path);peer=Native()
        runtime=NativeSessionRuntime(store,tmp_path/'workspace',start_client=start)
        await runtime.start()
        assert (await runtime.execute('owner',interrupted))['state']=='outcome_unknown'
        assert not peer.calls
        resumed=await runtime.execute('owner',command('session.resume','resume',epoch=2))
        assert resumed['result']['nativeSessionId']==created['result']['nativeSessionId']
        assert [item[0] for item in peer.calls]==['thread/resume','thread/read']
        assert 'items' not in resumed['result']['turns'][0]
        assert runtime.capabilities()['durableScheduler'] is True
        assert runtime.capabilities()['attachExisting'] is False
        await runtime.close();store.close()
    asyncio.run(check())


def test_empty_session_takeover_native_model_plan_mode_and_expired_approval_are_explicit(tmp_path):
    async def check():
        path=tmp_path/'journal.db';store=SessionJournal(path);peer=Native()
        async def start():return peer
        runtime=NativeSessionRuntime(store,tmp_path/'workspace',start_client=start);await runtime.start()
        assert (await runtime.execute('owner',command('writer.takeover','first-takeover',params={'nextEpoch':2})))['state']=='completed'
        await runtime.execute('owner',command('session.create','create',epoch=2))
        await runtime.execute('owner',command('turn.start','plan',epoch=2,params={'text':'Synthetic planning request','mode':'plan'}))
        request=peer.calls[-1][1]
        assert request['collaborationMode']==dict(mode='plan',settings=dict(model='fixture-native-model',developer_instructions=None))
        # A fast terminal notification can arrive before the turn/start receipt.
        store.event('native-thread-from-peer',dict(method='turn/completed',params={'threadId':'native-thread-from-peer','turn':{'id':'already-completed'}}))
        store.bind_turn('owner','owned-session','already-completed')
        assert store.session('owner','owned-session')['active_turn'] is None
        packet=dict(id=7,atiRequestToken='obsolete-token',method='item/commandExecution/requestApproval',params={'threadId':'native-thread-from-peer'})
        store.event('native-thread-from-peer',packet)
        await runtime.close();store.close()
        restored=SessionJournal(path)
        assert restored.events('owner','owned-session',0)[-1]['payload']['method']=='ati/requestExpired'
        count=len(restored.events('owner','owned-session',0));restored.close()
        restored=SessionJournal(path)
        assert len(restored.events('owner','owned-session',0))==count
        restored.close()
    asyncio.run(check())


def test_visible_events_are_durable_and_approval_tokens_are_single_use_and_scoped(tmp_path):
    async def check():
        store=SessionJournal(tmp_path/'journal.db');peer=Native()
        async def start():return peer
        runtime=NativeSessionRuntime(store,tmp_path/'workspace',start_client=start)
        await runtime.start();await runtime.execute('owner',command('session.create'))
        queue=asyncio.Queue(maxsize=1);runtime.listeners.add(queue)
        await peer.events.put(dict(method='item/started',params={'threadId':'native-thread-from-peer','item':{'type':'reasoning','text':'hidden'}}))
        packet=dict(id=7,atiRequestToken='native-request-token',method='item/commandExecution/requestApproval',params={'threadId':'native-thread-from-peer','command':'synthetic command'})
        await peer.events.put(packet);await asyncio.wait_for(queue.get(),1)
        events=store.events('owner','owned-session',0)
        assert len(events)==1 and events[0]['payload']==packet
        result=await runtime.execute('owner',command('request.reply','approval',params={'requestToken':'native-request-token','result':{'decision':'decline'}}))
        assert result['state']=='completed' and peer.replies==[(7,'native-request-token',{'decision':'decline'})]
        repeated=await runtime.execute('owner',command('request.reply','duplicate',params={'requestToken':'native-request-token','result':{'decision':'accept'}}))
        assert repeated['state']=='rejected' and len(peer.replies)==1
        store.acknowledge('backend',events[-1]['sequence']);store.acknowledge('backend',0)
        assert store.db.execute('SELECT seq FROM acks').fetchone()['seq']==events[-1]['sequence']
        assert store.events('owner','owned-session',events[-1]['sequence'])==[]
        packet=dict(id=0,atiRequestToken='native-mcp-approval',method='mcpServer/elicitation/request',params=dict(threadId='native-thread-from-peer',mode='form',requestedSchema=dict(type='object',properties={}),_meta=dict(codex_approval_kind='mcp_tool_call',persist=['session'])))
        await peer.events.put(packet);await asyncio.wait_for(queue.get(),1)
        reply=dict(action='accept',content=None,_meta=dict(persist='session'))
        approved=await runtime.execute('owner',command('request.reply','mcp-approval',params=dict(requestToken='native-mcp-approval',result=reply)))
        assert approved['state']=='completed' and peer.replies[-1]==(0,'native-mcp-approval',reply)
        await runtime.close();store.close()
    asyncio.run(check())
