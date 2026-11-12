"""Synthetic native protocol peer; no model, CLI account or financial writes."""
import asyncio
import sys
import pytest
from worker_orchestrator.codex_session import CodexSessionClient, AgentProtocolError, AgentOutcomeUnknown

PEER = '''
import json,sys
for line in sys.stdin:
 p=json.loads(line)
 if p.get('method')=='turn/start':
  print(json.dumps({'id':'approval-1','method':'item/commandExecution/requestApproval','params':{'threadId':'native-1','turnId':'turn-1'}}),flush=True)
 elif p.get('method')=='turn/steer':
  continue
 if 'id' in p and 'method' in p:
  print(json.dumps({'id':p['id'],'result':{'thread':{'id':'native-1'}}}),flush=True)
 elif p.get('id')=='approval-1':
  print(json.dumps({'method':'serverRequest/resolved','params':{'requestId':'approval-1'}}),flush=True)
'''


def test_native_session_requests_and_bidirectional_approvals(tmp_path):
    async def scenario():
        client = await CodexSessionClient.start(cwd=str(tmp_path), command=[sys.executable, '-u', '-c', PEER])
        try:
            original = await client.call('thread/start', {})
            resumed = await client.call('thread/resume', {'threadId': original['thread']['id']})
            assert original == resumed
            await client.call('turn/start', {'threadId': 'native-1'})
            request = await asyncio.wait_for(client.next_event(), 1)
            assert request['method'] == 'item/commandExecution/requestApproval'
            responses = await asyncio.gather(*(client.respond('approval-1', request_token=request['atiRequestToken'], result={'decision': 'decline'}) for _ in range(2)), return_exceptions=True)
            assert sum(isinstance(value, AgentProtocolError) for value in responses) == 1
            assert (await asyncio.wait_for(client.next_event(), 1))['method'] == 'serverRequest/resolved'
            with pytest.raises(AgentProtocolError):
                await client.respond('approval-1', request_token=request['atiRequestToken'], result={'decision': 'accept'})
            with pytest.raises(AgentProtocolError):
                await client.call('thread/shellCommand', {})
            with pytest.raises(AgentOutcomeUnknown):
                await client.call('turn/steer', {'threadId': 'native-1'}, timeout=.05)
        finally:
            await client.close()
    asyncio.run(scenario())


def test_malformed_native_response_resolves_waiters_as_unknown(tmp_path):
    peer = PEER.replace("if p.get('method')=='turn/start':", "if p.get('method')=='thread/read':\n  print(json.dumps({'id':{},'result':{}}),flush=True)\n  continue\n if p.get('method')=='turn/start':")
    async def scenario():
        client = await CodexSessionClient.start(cwd=str(tmp_path), command=[sys.executable, '-u', '-c', peer])
        try:
            with pytest.raises(AgentOutcomeUnknown):
                await client.call('thread/read', {}, timeout=1)
            with pytest.raises(AgentOutcomeUnknown):
                await client.next_event()
        finally:
            await client.close()
    asyncio.run(scenario())
