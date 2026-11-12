"""Opt-in synthetic Codex test through the durable native runtime, container only."""
import asyncio
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import tempfile
from uuid import uuid4
from worker_orchestrator.agent_session_store import SessionJournal
from worker_orchestrator.agent_sessions import NativeSessionRuntime


async def main():
    if not Path('/.dockerenv').exists() or os.environ.get('ATI_NATIVE_CODEX_POC')!='1':raise RuntimeError('ISOLATED_CONTAINER_REQUIRED')
    root=Path(tempfile.mkdtemp(prefix='ati-native-runtime-poc-',dir=os.environ.get('ATI_NATIVE_POC_TMP','/tmp')))
    runtime=None;journal=None
    report=dict(kind='SYNTHETIC_NATIVE_RUNTIME_TEST',checks={},turnIds=[])
    try:
        auth=Path('/run/ati-poc-auth')
        if not auth.is_file() or auth.stat().st_size>2*1024*1024:raise RuntimeError('NATIVE_AUTH_FILE_REQUIRED')
        home=root/'codex';home.mkdir();shutil.copyfile(auth,home/'auth.json');(home/'auth.json').chmod(0o600);os.environ['CODEX_HOME']=str(home)
        report['runtimeVersion']=subprocess.check_output(['codex','--version'],text=True).strip()
        path=root/'journal.db';workspace=root/'workspace'
        owner='synthetic-test-owner';identity='native-fixture-'+uuid4().hex;cursor=0
        def command(method,params=None,request=None):return dict(sessionId=identity,requestId=request or uuid4().hex,writerEpoch=1,method=method,params=params or {})
        journal=SessionJournal(path);runtime=NativeSessionRuntime(journal,workspace);await runtime.start()
        created=await runtime.execute(owner,command('session.create',request='create-original'))
        if created['state']!='completed':raise RuntimeError('NATIVE_CREATE_FAILED')
        report['nativeSessionId']=created['result']['nativeSessionId'];report['nativeModel']=created['result']['nativeModel']
        marker='ati-native-runtime-'+uuid4().hex;fixture=Path(created['result']['workspace'])/'fixture.txt';fixture.write_text(marker)
        async def run(text,mode='default',interrupt=False):
            nonlocal cursor
            queue=asyncio.Queue(maxsize=1);runtime.listeners.add(queue)
            try:
                body=command('turn.start',dict(text=text,mode=mode));started=await runtime.execute(owner,body)
                if started['state']!='completed':raise RuntimeError('NATIVE_TURN_START_FAILED')
                turn=started['result']['nativeTurnId'];report['turnIds'].append(turn)
                answer=[];approval=False;user_input=False;read=False;stopped=False
                async with asyncio.timeout(180):
                    while True:
                        rows=journal.events(owner,identity,cursor)
                        for row in rows:
                            cursor=row['sequence'];packet=row['payload'];method=packet['method'];params=packet.get('params') or {}
                            if method=='item/agentMessage/delta':answer.append(params.get('delta',''))
                            if method=='item/completed' and params.get('item',{}).get('type')=='commandExecution' and params['item'].get('exitCode')==0:read=True
                            if interrupt and not stopped and (method=='item/commandExecution/requestApproval' or method=='item/started' and params.get('item',{}).get('type')=='commandExecution') and params.get('turnId')==turn:
                                await runtime.execute(owner,command('turn.interrupt',{'turnId':turn}));stopped=True
                            elif packet.get('atiRequestToken'):
                                if method=='item/commandExecution/requestApproval':
                                    raw=params.get('command')
                                    try:
                                        args=shlex.split(raw) if isinstance(raw,str) else raw
                                        if isinstance(args,list) and len(args)==3 and args[0] in {'/bin/sh','/bin/bash','/bin/zsh'} and args[1] in {'-c','-lc'}:args=shlex.split(args[2])
                                    except ValueError:args=None
                                    allowed=args in (['cat',str(fixture)],['/bin/cat',str(fixture)])
                                    result={'decision':'accept' if allowed else 'decline'};approval=approval or allowed
                                elif method=='item/tool/requestUserInput':
                                    result={'answers':{question['id']:{'answers':[(question.get('options') or [{'label':'Synthetic fixture answer'}])[0]['label']]} for question in params.get('questions',[])}};user_input=True
                                else:raise RuntimeError('UNEXPECTED_NATIVE_REQUEST')
                                receipt=await runtime.execute(owner,command('request.reply',{'requestToken':packet['atiRequestToken'],'result':result}))
                                if receipt['state']!='completed':raise RuntimeError('NATIVE_REPLY_FAILED')
                            if method=='turn/completed' and params.get('turn',{}).get('id')==turn:
                                expected='interrupted' if interrupt else 'completed'
                                if params['turn']['status']!=expected:raise RuntimeError('NATIVE_TURN_STATE_UNEXPECTED')
                                return dict(answer=''.join(answer),approval=approval,userInput=user_input,toolRead=read,interrupted=stopped)
                        if len(rows)==100:continue
                        await queue.get()
            finally:runtime.listeners.discard(queue)
        first=await run('This is a synthetic native runtime test. Do not delegate, inspect credentials, environment, other files or network. Remember token '+marker+'. Return only ACK, no tools.')
        report['checks']['nativeFirstTurn']=first['answer'].strip()=='ACK'
        second=await run('Return only the token I asked you to remember. Do not use tools or delegate.')
        report['checks']['nativeContext']=marker in second['answer']
        # Exercise the actual approval bridge under the native fixture policy.
        await runtime.client.call('thread/resume',{'threadId':report['nativeSessionId'],'approvalPolicy':'untrusted','sandbox':'read-only'})
        tool=await run('Use the native shell tool to run exactly cat '+str(fixture)+'. Return its content. Request native approval when required. Do not delegate, read other files, credentials, environment or network.')
        report['checks']['nativeTool']=tool['toolRead'] and marker in tool['answer'];report['checks']['nativeApproval']=tool['approval']
        question=await run('Use request_user_input to ask one synthetic question with two choices. Continue after the harness response. Do not use other tools, files, network or delegation.',mode='plan')
        report['checks']['nativeUserInput']=question['userInput']
        interrupted=await run('Use only the native shell tool for sleep 60. This is an interruption fixture. Do not use files, credentials, environment, network or delegation.',interrupt=True)
        report['checks']['nativeInterrupt']=interrupted['interrupted']
        await runtime.close();runtime=None;journal.close();journal=SessionJournal(path)
        runtime=NativeSessionRuntime(journal,workspace);await runtime.start()
        resumed=await runtime.execute(owner,command('session.resume'))
        report['checks']['sameNativeAfterRestart']=resumed['result']['nativeSessionId']==report['nativeSessionId']
        # Skip replayed events only in this test collector, not in the protocol.
        backlog=journal.events(owner,identity,cursor)
        while backlog:cursor=backlog[-1]['sequence'];backlog=journal.events(owner,identity,cursor)
        final=await run('Return only the synthetic token I asked you to remember at the beginning. Do not use tools or delegate.')
        report['checks']['contextAfterRestart']=marker in final['answer'];report['checks']['all']=all(report['checks'].values())
        print(json.dumps(report),flush=True)
        if not report['checks']['all']:raise RuntimeError('NATIVE_RUNTIME_CHECK_FAILED')
    except BaseException as error:
        report['errorType']=type(error).__name__;print(json.dumps(report),flush=True);raise
    finally:
        if runtime:await runtime.close()
        if journal:journal.close()
        shutil.rmtree(root)


if __name__=='__main__':asyncio.run(main())
