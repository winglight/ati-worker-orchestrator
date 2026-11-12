"""Opt-in container-only native session smoke test, with synthetic input only.

Mount only /run/ati-poc-auth read-only and this repository's source. The test
copies native auth into its own temporary home, never logs credentials or raw
native frames, and removes its temporary state on exit. No ATI trading service
or MCP credentials are installed. Run deliberately, never from default pytest.
"""
import asyncio
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import tempfile
from uuid import uuid4
from worker_orchestrator.codex_session import CodexSessionClient


async def turn(client,thread,text,*,options=None,allowed_read=None):
    response=await client.call('turn/start',dict(threadId=thread,input=[dict(type='text',text=text)],**(options or {})))
    identity=response['turn']['id']
    output=[]
    methods=set()
    approvals=[]
    native_read=False
    while True:
        event=await asyncio.wait_for(client.next_event(),180)
        method=event.get('method','')
        methods.add(method)
        params=event.get('params') or {}
        if 'id' in event:
            approvals.append(method)
            # Only an exact literal cat of this synthetic fixture is approved.
            # No shell substitution, redirects, extra arguments or network access.
            if method=='item/commandExecution/requestApproval':
                command=params.get('command')
                try:
                    argv=shlex.split(command) if isinstance(command,str) else command
                    if isinstance(argv,list) and len(argv)==3 and argv[0] in {'/bin/sh','/bin/bash'} and argv[1] in {'-c','-lc'}:
                        argv=shlex.split(argv[2])
                except ValueError:
                    argv=None
                permitted=bool(allowed_read and argv in (['cat',str(allowed_read)],['/bin/cat',str(allowed_read)]))
                result={'decision':'accept' if permitted else 'decline'}
            elif method=='item/tool/requestUserInput':
                result={'answers':{q['id']:{'answers':['Synthetic test answer']} for q in params.get('questions',[])}}
            else:
                raise RuntimeError('NATIVE_REQUEST_REQUIRES_REVIEW:'+method)
            await client.respond(event['id'],request_token=event['atiRequestToken'],result=result)
        if method=='item/completed':
            item=params.get('item') or {}
            if item.get('type')=='commandExecution' and item.get('exitCode')==0 and item.get('status')=='completed':
                native_read=True
        if method=='item/agentMessage/delta':
            output.append(params.get('delta',''))
        if method=='turn/completed' and params.get('turn',{}).get('id')==identity:
            state=params['turn']['status']
            if state!='completed':
                raise RuntimeError('NATIVE_TURN_NOT_COMPLETED:'+state)
            return identity,''.join(output),sorted(methods),approvals,native_read


async def main():
    if not Path('/.dockerenv').exists() or os.environ.get('ATI_NATIVE_CODEX_POC')!='1':
        raise RuntimeError('This opt-in smoke test runs only in an isolated Docker container.')
    root=Path(tempfile.mkdtemp(prefix='ati-codex-session-poc-',dir=os.environ.get('ATI_NATIVE_POC_TMP','/tmp')))
    client=None
    report={'runtime':'codex','kind':'SYNTHETIC_NATIVE_PROTOCOL_TEST','checks':{}}
    try:
        home=root/'codex';home.mkdir()
        auth=Path('/run/ati-poc-auth')
        if not auth.is_file() or auth.stat().st_size>2*1024*1024:
            raise RuntimeError('NATIVE_AUTH_FILE_REQUIRED')
        shutil.copyfile(auth,home/'auth.json');os.chmod(home/'auth.json',0o600)
        os.environ['CODEX_HOME']=str(home)
        work=root/'workspace';work.mkdir()
        marker='ati-synthetic-'+uuid4().hex
        (work/'fixture.txt').write_text(marker)
        report['runtimeVersion']=subprocess.check_output(['codex','--version'],text=True).strip()
        client=await CodexSessionClient.start(cwd=str(work),experimental=True)
        started=await client.call('thread/start',dict(cwd=str(work),sandbox='read-only',approvalPolicy='on-request',ephemeral=False,
            developerInstructions='This is a bounded native API integration test. Do not delegate. Do not inspect credentials, environment variables, other workspaces, or the network. Only use fixture.txt when explicitly requested. Never call a trading service.'))
        native=started['thread']['id'];report['nativeSessionId']=native;report['model']=started['model']
        first,answer,methods,approvals,_=await turn(client,native,'Remember this synthetic token for this session: '+marker+'. Reply only ACK. Do not use tools.')
        report['checks']['firstTurn']=answer.strip()=='ACK'
        second,answer2,methods2,approvals2,_=await turn(client,native,'What exact synthetic token did I ask you to remember? Return only that token. Do not use tools.')
        report['checks']['multiTurnContext']=marker in answer2
        third,answer3,methods3,approvals3,read_executed=await turn(client,native,'Use the native shell tool to read only '+str(work/'fixture.txt')+' and return its exact content. Do not inspect any other file, credential, environment or network.',allowed_read=work/'fixture.txt')
        report['checks']['nativeTool']=any(name.startswith('item/commandExecution/') for name in methods3)
        report['checks']['nativeToolResult']=read_executed and marker in answer3
        report['checks']['nativeApproval']=bool(approvals3)
        question,answer_input,methods_input,requests_input,_=await turn(client,native,
            'Use request_user_input to ask one synthetic integration-test question with two choices. Continue only after receiving the harness answer. Do not use other tools.',
            options={'collaborationMode':{'mode':'plan','settings':{'model':started['model'],'developer_instructions':'Ask exactly one synthetic question through request_user_input, then acknowledge the answer. Do not read files, network, credentials or delegate.'}}})
        report['checks']['nativeUserInput']='item/tool/requestUserInput' in requests_input
        interrupted=await client.call('turn/start',dict(threadId=native,input=[dict(type='text',text='Use the native shell tool to run sleep 60. Do not inspect files, credentials, environment or network. The harness will interrupt before completion.')],
            collaborationMode={'mode':'default','settings':{'model':started['model'],'developer_instructions':'This is an interruption test. Use only the requested sleep command, never other tools or delegation.'}}))
        interrupted_id=interrupted['turn']['id']
        while True:
            event=await asyncio.wait_for(client.next_event(),60)
            params=event.get('params') or {}
            if (event.get('method')=='item/commandExecution/requestApproval' or event.get('method')=='item/started' and params.get('item',{}).get('type')=='commandExecution') and params.get('turnId')==interrupted_id:
                await client.call('turn/interrupt',dict(threadId=native,turnId=interrupted_id))
                break
            if event.get('method')=='turn/completed' and params.get('turn',{}).get('id')==interrupted_id:
                raise RuntimeError('INTERRUPTION_TEST_DID_NOT_REACH_RUNNING_TOOL')
        while True:
            event=await asyncio.wait_for(client.next_event(),30)
            if event.get('method')=='turn/completed' and event.get('params',{}).get('turn',{}).get('id')==interrupted_id:
                report['checks']['nativeInterrupt']=event['params']['turn']['status']=='interrupted'
                break
        await client.close();client=None
        client=await CodexSessionClient.start(cwd=str(work),experimental=True)
        resumed=await client.call('thread/resume',dict(threadId=native,cwd=str(work),sandbox='read-only',approvalPolicy='on-request'))
        report['checks']['resumeIdentity']=resumed['thread']['id']==native
        fourth,answer4,methods4,approvals4,_=await turn(client,native,'Without using tools, return only the synthetic token I asked you to remember at the start of this conversation.')
        report['checks']['contextAfterProcessRestart']=marker in answer4
        report['turnIds']=[first,second,third,question,interrupted_id,fourth]
        report['eventMethods']=sorted(set(methods+methods2+methods3+methods_input+methods4))
        report['approvalMethods']=sorted(set(approvals+approvals2+approvals3+requests_input+approvals4))
        report['checks']['all']=all(report['checks'].values())
        print(json.dumps(report),flush=True)
        if not report['checks']['all']:
            raise RuntimeError('NATIVE_CHECK_FAILED')
    except BaseException as error:
        report['errorType']=type(error).__name__
        print(json.dumps(report),flush=True)
        raise
    finally:
        if client is not None:await client.close()
        shutil.rmtree(root)


if __name__=='__main__':
    asyncio.run(main())
