"""Agent-owned schedule loop; no Copilot process or trading strategy database."""
import asyncio
import time
from worker_orchestrator.agent_sessions import NativeSessionRuntime
from worker_orchestrator.agent_session_store import SessionJournal
from test_agent_sessions import Native,command

def test_agent_tasks_create_paused_modify_run_native_complete_cancel_and_restart(tmp_path):
 async def check():
  path=tmp_path/'journal.db';store=SessionJournal(path);native=Native()
  async def start():return native
  runtime=NativeSessionRuntime(store,tmp_path/'workspace',start_client=start);await runtime.start()
  await runtime.execute('owner',command('session.create'))
  params=dict(title='Declared harmless schedule',text='Reply only schedule smoke completed. Do not use tools or trade.',nextRunAt=time.time()+3600,intervalSeconds=60)
  created=await runtime.execute('owner',command('task.create','create-task',params=params));job=created['result']
  assert created['state']=='completed' and job['enabled'] is False
  assert len(native.calls)==1,'Saving creates no native turn'
  changed=await runtime.execute('owner',command('task.update','enable-task',params=dict(taskId=job['id'],expectedVersion=1,enabled=True,nextRunAt=time.time()+3600,title='Updated harmless schedule')))
  assert changed['result']['version']==2 and changed['result']['enabled']
  # Advance the isolated Agent clock, not browser state and not a broker.
  store.db.execute('UPDATE agent_tasks SET next_run=? WHERE id=?',(time.time()-1,job['id']))
  await runtime.tasks.run_due();await runtime.tasks.run_due()
  assert len([call for call in native.calls if call[0]=='turn/start'])==1
  assert store.session('owner','owned-session')['active_turn']=='native-turn'
  await native.events.put(dict(method='turn/completed',params=dict(threadId='native-thread-from-peer',turn=dict(id='native-turn',status='completed'))))
  for _ in range(100):
   if store.session('owner','owned-session')['active_turn'] is None:break
   await asyncio.sleep(.001)
  result=await runtime.execute('owner',command('task.list','list-task'))
  assert result['result']['items'][0]['runs'][0]['state']=='completed'
  assert result['result']['items'][0]['runs'][0]['nativeTurnId']=='native-turn'
  assert any(row['payload']['method']=='ati/taskChanged' for row in store.events('owner','owned-session',0))
  assert (await runtime.execute('owner',command('task.cancel','cancel-task',params=dict(taskId=job['id'],expectedVersion=2))))['result']['state']=='canceled'
  await runtime.close();store.close()
  store=SessionJournal(path);native=Native();runtime=NativeSessionRuntime(store,tmp_path/'workspace',start_client=start);await runtime.start()
  restored=await runtime.execute('owner',command('task.list','after-restart'))
  assert restored['result']['items'][0]['state']=='canceled' and not native.calls
  await runtime.close();store.close()
 asyncio.run(check())
