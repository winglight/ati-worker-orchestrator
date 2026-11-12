"""Opt-in container-only SDK initialization check; performs zero model queries."""
import asyncio
import json
import os
from pathlib import Path
import tempfile
from worker_orchestrator.agent_session_store import SessionJournal
from worker_orchestrator.claude_sessions import ClaudeSessionRuntime


async def main():
    if not Path('/.dockerenv').exists() or os.environ.get('ATI_NATIVE_CLAUDE_INITIALIZE_POC')!='1':
        raise RuntimeError('ISOLATED_CONTAINER_REQUIRED')
    with tempfile.TemporaryDirectory(prefix='ati-claude-runtime-') as directory:
        root=Path(directory);os.environ['CLAUDE_CONFIG_DIR']=str(root/'claude')
        journal=SessionJournal(root/'protocol.db');runtime=ClaudeSessionRuntime(journal,root/'workspace')
        try:
            await runtime.start()
            receipt=await runtime.execute('synthetic-owner',dict(sessionId='synthetic-session',requestId='create-original',writerEpoch=1,method='session.create',params={}))
            result=receipt.get('result') or {}
            assert receipt['state']=='completed' and result['nativePrepared'] and result['nativeSessionId'] is None
            print(json.dumps(dict(sdkInitialize=True,nativeSessionId=None,nativePrepared=True,modelCalls=0,configuredSource='fresh-container-without-auth')),flush=True)
        finally:
            await runtime.close();journal.close()


if __name__=='__main__':asyncio.run(main())
