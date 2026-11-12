"""Synthetic SDK peer, no host SDK installation, native login or model calls."""
import asyncio
from dataclasses import dataclass
from types import SimpleNamespace
from worker_orchestrator.agent_session_store import SessionJournal
from worker_orchestrator.claude_sessions import ClaudeSessionRuntime


@dataclass
class SystemMessage:subtype:str;data:dict
@dataclass
class TextBlock:text:str
@dataclass
class ThinkingBlock:thinking:str
@dataclass
class AssistantMessage:content:list;uuid:str='native-message-from-synthetic-sdk'
@dataclass
class ResultMessage:session_id:str;subtype:str='success';is_error:bool=False;uuid:str='native-result-from-synthetic-sdk'


def synthetic_sdk():
    records={};clients=[];permissions=[]
    class Client:
        def __init__(self,options):
            self.options=options;self.messages=asyncio.Queue();self.jobs=[];self.modes=[];clients.append(self)
            self.identity=getattr(options,'resume',None) or options.session_id
        async def connect(self):self.task=asyncio.current_task()
        async def disconnect(self):
            assert asyncio.current_task() is self.task,'SDK connection lifetime stays in the actor task'
            for task in self.jobs:task.cancel()
            await asyncio.gather(*self.jobs,return_exceptions=True)
        async def get_server_info(self):return {'claude_code_version':'synthetic-peer'}
        async def set_permission_mode(self,mode):self.modes.append(mode)
        async def receive_messages(self):
            while True:yield await self.messages.get()
        async def interrupt(self):await self.messages.put(ResultMessage(self.identity,subtype='error_during_execution',is_error=True))
        async def query(self,text):
            records[self.identity]=SimpleNamespace(session_id=self.identity,cwd=self.options.cwd)
            await self.messages.put(SystemMessage('init',{'session_id':self.identity,'model':'fixture-native-claude-model'}))
            async def respond():
                if text in {'approval','question'}:
                    tool='Bash' if text=='approval' else 'AskUserQuestion'
                    value={'command':'synthetic command'} if text=='approval' else {'questions':[dict(question='Synthetic native question?',header='Choice',options=[dict(label='A',description='First'),dict(label='B',description='Second')],multiSelect=False)]}
                    receipt=await self.options.can_use_tool(tool,value,SimpleNamespace(tool_use_id='native-tool-from-synthetic-peer'))
                    permissions.append(receipt)
                if text=='wait':return
                await self.messages.put(AssistantMessage([ThinkingBlock('HIDDEN_SYNTHETIC_REASONING'),TextBlock('Visible native response')]))
                await self.messages.put(ResultMessage(self.identity))
            self.jobs.append(asyncio.create_task(respond()))
    return SimpleNamespace(ClaudeSDKClient=Client,ClaudeAgentOptions=lambda **kwargs:SimpleNamespace(**kwargs),
        PermissionResultAllow=lambda **kwargs:dict(behavior='allow',**kwargs),PermissionResultDeny=lambda **kwargs:dict(behavior='deny',**kwargs),
        get_session_info=lambda identity,directory:records.get(identity),records=records,clients=clients,permissions=permissions)


def test_claude_native_identity_is_deferred_then_confirmed_and_resumed_without_copying_history(tmp_path):
    async def check():
        sdk=synthetic_sdk();path=tmp_path/'protocol.db';store=SessionJournal(path)
        runtime=ClaudeSessionRuntime(store,tmp_path/'workspace',sdk=sdk);await runtime.start()
        counter=0
        async def command(method,params=None,identity='session'):
            nonlocal counter;counter+=1
            return await runtime.execute('owner',dict(sessionId=identity,requestId='request-'+str(counter),writerEpoch=1,method=method,params=params or {}))
        created=await command('session.create')
        assert created['state']=='completed' and created['result']['nativePrepared']
        assert created['result']['nativeSessionId'] is None,'A requested SDK UUID is not a confirmed native session'
        queue=asyncio.Queue(maxsize=1);runtime.listeners.add(queue)
        started=await command('turn.start',dict(text='remember',mode='plan'))
        assert started['result']['nativeTurnId'] is None and started['result']['operationId']
        async with asyncio.timeout(2):
            while not any(row['payload']['method']=='turn/completed' for row in store.events('owner','session',0)):await queue.get()
        state=(await command('session.read'))['result']
        native=state['nativeSessionId']
        assert native and native in sdk.records and state['nativeModel']=='fixture-native-claude-model'
        assert sdk.clients[0].modes==['plan']
        assert 'HIDDEN_SYNTHETIC_REASONING' not in str(store.events('owner','session',0))
        await runtime.close();store.close()
        store=SessionJournal(path);runtime=ClaudeSessionRuntime(store,tmp_path/'workspace',sdk=sdk);await runtime.start()
        restored=(await command('session.resume'))['result']
        assert restored['nativeSessionId']==native
        assert sdk.clients[-1].options.resume==native and not hasattr(sdk.clients[-1].options,'session_id')
        assert not hasattr(sdk.clients[-1].options,'continue_conversation')
        await runtime.close();store.close()
    asyncio.run(check())


def test_claude_approval_and_original_question_answers_are_single_use_and_scoped(tmp_path):
    async def check():
        sdk=synthetic_sdk();store=SessionJournal(tmp_path/'journal.db');runtime=ClaudeSessionRuntime(store,tmp_path/'workspace',sdk=sdk);await runtime.start()
        count=0
        async def command(method,params=None):
            nonlocal count;count+=1
            return await runtime.execute('owner',dict(sessionId='session',requestId='request-'+str(count),writerEpoch=1,method=method,params=params or {}))
        await command('session.create');queue=asyncio.Queue(maxsize=1);runtime.listeners.add(queue)
        for text in ['approval','question']:
            await command('turn.start',{'text':text})
            actor=runtime.actors['owner','session']
            async with asyncio.timeout(2):
                while not actor.pending:await queue.get()
            token=next(iter(actor.pending));packet=actor.pending[token]['packet']
            if text=='approval':value={'decision':'decline'}
            else:
                assert packet['params']['questions'][0]['idKind']=='ati_question_index'
                value={'answers':{'question_0':{'answers':['B']}}}
            assert (await command('request.reply',{'requestToken':token,'result':value}))['state']=='completed'
            assert (await command('request.reply',{'requestToken':token,'result':value}))['state']=='rejected'
            async with asyncio.timeout(2):
                while actor.active:await queue.get()
        assert sdk.permissions[0]['behavior']=='deny'
        assert sdk.permissions[1]['updated_input']['answers']=={'Synthetic native question?':'B'}
        await runtime.close();store.close()
    asyncio.run(check())


def test_claude_sessions_have_separate_native_clients_and_missing_resume_never_starts_new_context(tmp_path):
    async def check():
        sdk=synthetic_sdk();store=SessionJournal(tmp_path/'journal.db');runtime=ClaudeSessionRuntime(store,tmp_path/'workspace',sdk=sdk);await runtime.start()
        async def command(identity,method,params=None,request='request'):
            return await runtime.execute('owner',dict(sessionId=identity,requestId=request,writerEpoch=1,method=method,params=params or {}))
        for identity in ['one','two']:
            await command(identity,'session.create')
            await command(identity,'turn.start',{'text':'wait'},'turn')
        assert len(sdk.clients)==2 and sdk.clients[0].identity!=sdk.clients[1].identity
        assert sdk.clients[0].options.cwd!=sdk.clients[1].options.cwd
        native=sdk.clients[0].identity
        await runtime.close();sdk.records.pop(native)
        runtime=ClaudeSessionRuntime(store,tmp_path/'workspace',sdk=sdk);await runtime.start()
        missing=await command('one','session.resume',request='resume')
        assert missing==dict(state='rejected',result={'code':'AGENT_NATIVE_SESSION_NOT_FOUND'})
        assert len(sdk.clients)==2,'Missing native context must not be silently replaced'
        await runtime.close();store.close()
    asyncio.run(check())
