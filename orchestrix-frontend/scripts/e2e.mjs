import assert from 'node:assert/strict';
import {existsSync,mkdirSync,writeFileSync} from 'node:fs';
import {join} from 'node:path';
import {chromium} from 'playwright-core';

const root=process.argv[2]??'http://127.0.0.1:18080';
const artifacts=process.argv[3]??'artifacts';
mkdirSync(artifacts,{recursive:true});
const report=[];
const messages=[];
const socket=new WebSocket(root.replace('http','ws')+'/ws/events');
const ok=(name,details)=>{report.push({name,details});console.log('PASS '+name+' '+JSON.stringify(details));};
const sleep=ms=>new Promise(resolve=>setTimeout(resolve,ms));

async function api(path,body){
  const response=await fetch(root+'/api/v1'+path,body===undefined?{}:{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
  const data=await response.json();
  assert.equal(data.ok,true,data.error);
  return data.data;
}
async function until(label,check,seconds=16){
  const end=Date.now()+seconds*1000;
  while(Date.now()<end){
    const result=await check();
    if(result)return result;
    await sleep(180);
  }
  throw Error('Timed out waiting for '+label);
}
const tasks=id=>api('/tasks?runId='+id);
const runStatus=async(id,status,seconds=16)=>until(status+' / '+id,async()=>{
  const run=(await api('/runs')).find(candidate=>candidate.id===id);
  if(run && run.status!=='RUNNING') {
    assert.equal(run.status,status,JSON.stringify(await tasks(id)));
    return run;
  }
},seconds);
const scenario=id=>api('/scenarios/'+id+'/run',{});
const processInfo=async id=>(await api('/processes')).find(node=>node.id===id);
const waitUntilOnline=async(id,old)=>until(id+' replacement PID',async()=>{
  const current=await processInfo(id);
  return current.status==='ONLINE'&&current.pid!==old&&current;
},25);
const named=(name,after=0)=>messages.filter(event=>event.eventType===name&&event.eventId>after);

let browser;
try{
  socket.addEventListener('message',event=>messages.push(JSON.parse(event.data)));
  await until('WebSocket open',()=>socket.readyState===WebSocket.OPEN);
  const nodes=await api('/processes');
  assert.deepEqual(nodes.reduce((groups,n)=>({...groups,[n.role]:(groups[n.role]??0)+1}),{}),{COORDINATOR:1,RESOURCE:2,WORKER:3});
  assert.equal(new Set(nodes.map(n=>n.pid)).size,6);
  assert.ok(nodes.every(n=>n.status==='ONLINE'&&n.pid>0));
  const heartbeat=nodes.find(n=>n.id==='Worker-1').heartbeat;
  await until('worker heartbeat advancement',async()=>(await processInfo('Worker-1')).heartbeat!==heartbeat);
  ok('processes and heartbeats',nodes.map(({id,pid})=>({id,pid})));

  const chrome=process.env.ORCHESTRIX_BROWSER??[
    'C:/Program Files/Google/Chrome/Application/chrome.exe',
    'C:/Program Files (x86)/Microsoft/Edge/Application/msedge.exe',
    'C:/Program Files/Microsoft/Edge/Application/msedge.exe'
  ].find(existsSync);
  assert.ok(chrome,'Chrome or Edge executable is required. Set ORCHESTRIX_BROWSER.');
  browser=await chromium.launch({executablePath:chrome,headless:true});
  const page=await browser.newPage({viewport:{width:1440,height:1050}});
  const pageErrors=[];
  page.on('pageerror',e=>pageErrors.push(e.message));
  await page.addInitScript(()=>{
    const Native=window.WebSocket;
    window.WebSocket=class extends Native {
      constructor(...args){super(...args);window.testWebSocket=this;}
    };
  });
  const response=await page.goto(root);
  assert.equal(response.status(),200);
  await page.getByText('WebSocket 已连接').waitFor();
  await page.getByText('6 / 6 个节点在线').waitFor();
  await page.screenshot({path:join(artifacts,'dashboard.png'),fullPage:true});
  await page.evaluate(()=>window.testWebSocket.close());
  await page.getByText('WebSocket 重连中').waitFor();
  await page.getByText('WebSocket 已连接').waitFor();
  await page.getByText('6 / 6 个节点在线').waitFor();
  ok('packaged React, WebSocket and reconnect snapshot',await page.title());

  await page.getByRole('button',{name:/DAG 并行调度/}).click();
  const parallel=await until('parallel run submitted',async()=>(await api('/runs')).find(run=>run.workflowId==='lab-parallel'));
  await runStatus(parallel.id,'SUCCESS');
  const map=Object.fromEntries((await tasks(parallel.id)).map(task=>[task.taskId,task]));
  const millis=key=>field=>Date.parse(map[key][field]);
  assert.ok(millis('A')('finishedAt')<=Math.min(millis('B')('startedAt'),millis('C')('startedAt')));
  assert.ok(Math.max(millis('B')('startedAt'),millis('C')('startedAt'))<Math.min(millis('B')('finishedAt'),millis('C')('finishedAt')));
  assert.ok(millis('D')('startedAt')>=Math.max(millis('B')('finishedAt'),millis('C')('finishedAt')));
  assert.ok(millis('E')('startedAt')>=millis('D')('finishedAt'));
  await page.getByRole('link',{name:'工作流编排'}).click();
  await page.getByRole('combobox',{name:'载入工作流'}).selectOption('lab-parallel');
  await page.getByRole('cell',{name:'SUCCESS',exact:true}).first().waitFor();
  ok('DAG joins and browser status',Object.values(map).map(({taskId,assignedWorkerId})=>({taskId,assignedWorkerId})));

  const retry=await scenario('retry');
  await runStatus(retry.id,'SUCCESS');
  const retried=(await tasks(retry.id)).find(task=>task.taskId==='A');
  const attempts=await api('/tasks/'+retried.executionId+'/attempts');
  assert.equal(retried.attempt,2);
  assert.equal(attempts.find(a=>a.key.attempt===1).error,'Task timeout');
  ok('timeout and attempt persistence',attempts.map(a=>[a.key.attempt,a.status,a.error]));

  let baseline=(await api('/system/overview')).cursor;
  const contention=await scenario('contention');
  await runStatus(contention.id,'SUCCESS');
  assert.ok(named('RESOURCE_WAITING',baseline).length>=1);
  assert.equal(named('DEADLOCK_DETECTED',baseline).length,0);
  const contentionLocks=named('RESOURCE_ACQUIRED',baseline).filter(e=>e.payload.lock.resourceId==='R1');
  assert.equal(contentionLocks.length,2);
  assert.ok(contentionLocks[1].payload.lock.fencingToken>contentionLocks[0].payload.lock.fencingToken);
  const lastToken=contentionLocks[1].payload.lock.fencingToken;
  ok('ordinary contention and FIFO release',contentionLocks.map(e=>e.payload.lock.fencingToken));

  await api('/deadlocks/config',{autoDetect:false,autoResolve:false});
  await page.getByRole('link',{name:'死锁实验室'}).click();
  await page.getByRole('button',{name:/二节点死锁/}).click();
  const pair=await until('pair submitted',async()=>(await api('/runs')).find(run=>run.workflowId==='lab-deadlock-2'));
  await until('two actual waiting edges',async()=>(await api('/resources/waiting')).length===2);
  await page.getByRole('button',{name:'手动探测'}).click();
  const detected=await until('manual pair detection',async()=>(await api('/deadlocks')).find(dead=>dead.status==='DETECTED'&&dead.path.length===2));
  await page.getByRole('button',{name:'解除死锁'}).waitFor();
  await page.locator('.graph-node.failed').first().waitFor();
  await page.screenshot({path:join(artifacts,'two-node-deadlock.png'),fullPage:true});
  page.once('dialog',dialog=>dialog.accept());
  await page.getByRole('button',{name:'解除死锁'}).click();
  await runStatus(pair.id,'SUCCESS',25);
  assert.ok((await api('/deadlocks')).some(dead=>dead.id===detected.id&&dead.status==='RESOLVED'));
  ok('two-node manual Edge-Chasing and browser recovery',detected.path.map(e=>[e.waiter.workerId,e.owner.workerId,e.resourceId]));

  baseline=(await api('/system/overview')).cursor;
  await api('/deadlocks/config',{autoDetect:true,autoResolve:true});
  const triple=await scenario('deadlock-3');
  await runStatus(triple.id,'SUCCESS',25);
  const resolved=(await api('/deadlocks')).find(dead=>dead.path.length===3&&dead.status==='RESOLVED');
  assert.ok(resolved);
  assert.equal(new Set(resolved.path.map(edge=>edge.owner.workerId)).size,3);
  assert.ok(named('PROBE_SENT',baseline).some(event=>event.payload.path.length===3&&new Set(event.payload.path.map(edge=>edge.owner.workerId)).size===3));
  assert.ok(named('DEADLOCK_RESOLVED',baseline).some(event=>event.payload.id===resolved.id));
  assert.deepEqual((await tasks(triple.id)).map(task=>task.attempt).sort(),[1,1,2]);
  ok('three-node automatic Edge-Chasing with recovery',resolved.path.map(e=>[e.waiter.workerId,e.owner.workerId,e.resourceId]));

  baseline=(await api('/system/overview')).cursor;
  const andWorkflow=await api('/workflows',{name:'AND wait over two shards',tasks:[
    {taskId:'holdA',taskType:'LOCK_SEQUENCE',requiredResources:['R1'],payload:{worker:'Worker-1',millis:2500}},
    {taskId:'holdB',taskType:'LOCK_SEQUENCE',requiredResources:['R2'],payload:{worker:'Worker-2',millis:2900}},
    {taskId:'lead',taskType:'SLEEP',payload:{millis:700}},
    {taskId:'wait',taskType:'RESOURCE_WAIT',requiredResources:['R1','R2'],dependencies:['lead'],payload:{worker:'Worker-3',millis:300}}]});
  const andRun=await api('/workflows/'+andWorkflow.id+'/run',{});
  const waiting=await until('two wait edges on one attempt',async()=>{
    const edges=(await api('/resources/waiting')).filter(edge=>edge.waiter.workerId==='Worker-3');
    return edges.length===2&&edges;
  });
  assert.equal(new Set(waiting.map(edge=>edge.waiter.executionId)).size,1);
  await runStatus(andRun.id,'SUCCESS');
  assert.equal(named('DEADLOCK_DETECTED',baseline).length,0);
  ok('AND wait across both shards',waiting.map(edge=>edge.resourceId).sort());

  const violation=await scenario('2pl');
  await runStatus(violation.id,'FAILED');
  assert.match((await tasks(violation.id))[0].error,/SHRINKING/);
  assert.equal((await api('/resources/locks')).length,0);
  ok('cross-shard 2PL rejection',(await tasks(violation.id))[0].error);

  const worker=(await processInfo('Worker-1')).pid;
  const flow=await api('/workflows',{name:'Worker recovery',tasks:[
    {taskId:'work',taskType:'FAIL_ONCE',timeout:14000,maxRetries:2,retryInterval:500,payload:{worker:'Worker-1',firstMillis:10000,millis:100}}]});
  const crash=await api('/workflows/'+flow.id+'/run',{});
  await until('worker task running',async()=>(await tasks(crash.id))[0]?.status==='RUNNING');
  process.kill(worker);
  const replacement=await waitUntilOnline('Worker-1',worker);
  await runStatus(crash.id,'SUCCESS',25);
  assert.ok((await tasks(crash.id))[0].attempt>1);
  ok('worker crash, replacement JVM and task retry',{old:worker,new:replacement.pid});

  const resource=(await processInfo('ResourceNode-A')).pid;
  process.kill(resource);
  const newResource=await waitUntilOnline('ResourceNode-A',resource);
  baseline=(await api('/system/overview')).cursor;
  const afterRestart=await scenario('contention');
  await runStatus(afterRestart.id,'SUCCESS');
  assert.ok(named('RESOURCE_ACQUIRED',baseline).some(event=>event.payload.lock.fencingToken>lastToken));
  ok('resource restart and monotonic fencing',{old:resource,new:newResource.pid,lastToken});

  const graceful=(await processInfo('Worker-3')).pid;
  await api('/processes/stop',{id:'Worker-3'});
  await until('Worker-3 stopped',async()=>(await processInfo('Worker-3')).status==='STOPPED');
  await api('/processes/start',{id:'Worker-3'});
  const started=await waitUntilOnline('Worker-3',graceful);
  assert.ok(named('IPC_NODE_STOPPED').some(event=>event.source==='Worker-3'));
  ok('graceful Worker stop and start',{old:graceful,new:started.pid});

  await page.getByRole('link',{name:'IPC 时序'}).click();
  await page.getByRole('img',{name:'最近的 IPC 消息时序'}).waitFor();
  await page.getByRole('link',{name:'资源管理'}).click();
  await page.getByText('锁表与等待队列').waitFor();
  await page.getByRole('link',{name:'进程监控'}).click();
  await page.getByRole('cell',{name:String(started.pid),exact:true}).waitFor();
  await page.getByRole('link',{name:'事件日志'}).click();
  await page.getByRole('searchbox').fill('DEADLOCK_RESOLVED');
  await page.getByText('DEADLOCK_RESOLVED',{exact:true}).first().waitFor();
  assert.deepEqual(pageErrors,[]);
  ok('existing screens and filtered browser event data',pageErrors);

  await page.getByRole('link',{name:'答辩演示',exact:true}).click();
  assert.deepEqual((await api('/system/overview')).detection,{autoDetect:true,autoResolve:true});
  const existingRunIds=new Set((await api('/runs')).map(run=>run.id));
  await page.getByRole('button',{name:'启动演示'}).click();
  const guided=await until('guided run submitted',async()=>(await api('/runs')).find(run=>
    run.workflowId==='lab-deadlock-3'&&!existingRunIds.has(run.id)));
  const otherLocks=await until('guided barrier with three owned locks',async()=>{
    const locks=await api('/resources/locks');
    return locks.length===3&&locks;
  });
  const taskIds=new Set((await tasks(guided.id)).map(task=>task.executionId));
  assert.ok(otherLocks.every(lock=>taskIds.has(lock.owner.executionId)));
  const advance=page.getByRole('button',{name:'请求第二把锁'});
  await until('presenter can release first-lock barrier',()=>advance.isEnabled());
  assert.equal((await api('/resources/waiting')).length,0);
  await advance.click();
  const detect=page.getByRole('button',{name:'发起 Edge-Chasing 探测'});
  await until('presenter can start probes',()=>detect.isEnabled());
  await sleep(1700);
  assert.equal((await api('/deadlocks')).filter(dead=>taskIds.has(dead.victim.executionId)).length,0);
  await detect.click();
  const resolveButton=page.getByRole('button',{name:'解除死锁'});
  await resolveButton.waitFor();
  await page.locator('.demo-worker--deadlock').first().waitFor();
  await sleep(1700);
  const guidedCycle=(await api('/deadlocks')).find(dead=>taskIds.has(dead.victim.executionId));
  assert.equal(guidedCycle.status,'DETECTED');
  assert.equal(guidedCycle.path.length,3);
  const nextHop=page.getByRole('button',{name:'下一跳'});
  await nextHop.click();
  await page.getByText('第 1 / 3 跳',{exact:true}).waitFor();
  await page.getByText(/事件 #\d+/).waitFor();
  await page.getByText('Edge-Chasing 两轮权威边校验 (防幻影死锁)').waitFor();
  await page.getByText('选为受害者').first().waitFor();
  await page.screenshot({path:join(artifacts,'guided-deadlock.png'),fullPage:true});
  await nextHop.click();
  await nextHop.click();
  await page.getByText(/回到发起者/).waitFor();
  await resolveButton.click();
  await runStatus(guided.id,'SUCCESS');
  await page.getByText('已解除死锁',{exact:true}).waitFor();
  assert.equal((await api('/resources/waiting')).length,0);
  assert.deepEqual((await api('/system/overview')).detection,{autoDetect:true,autoResolve:true});
  ok('guided live barrier, manual detection, decision audit inspector and recovery',guidedCycle.path.length);

  await page.getByRole('tab',{name:/混沌故障注入台/}).click();
  const knownRuns=new Set((await api('/runs')).map(r=>r.id));
  await page.getByRole('button',{name:/1\. 启动弹性工作流/}).click();
  const failoverRun=await until('failover run submitted',async()=>(await api('/runs')).find(r=>r.workflowId==='lab-failover'&&!knownRuns.has(r.id)));
  const runningTask=await until('failover task A running',async()=>(await tasks(failoverRun.id)).find(t=>t.taskId==='A'&&t.status==='RUNNING'&&t.assignedWorkerId));
  const targetWorker=runningTask.assignedWorkerId;
  const beforeKillPid=(await processInfo(targetWorker)).pid;
  const killBtn=page.getByRole('button',{name:new RegExp('2\\. 杀死当前运行节点 \\('+targetWorker+'\\)')});
  await until('chaos kill button enabled',()=>killBtn.isEnabled());
  await killBtn.click();
  const respawned=await waitUntilOnline(targetWorker,beforeKillPid);
  await runStatus(failoverRun.id,'SUCCESS',25);
  await page.getByText(/自愈/).first().waitFor();
  await page.screenshot({path:join(artifacts,'chaos-failover.png'),fullPage:true});
  assert.ok(named('CHAOS_KILL_INJECTED').some(e=>e.source===targetWorker));
  assert.ok((await tasks(failoverRun.id)).find(t=>t.taskId==='A').attempt>=2);
  assert.deepEqual(pageErrors,[]);
  ok('UI chaos kill injection, cross-worker failover and PID self-healing',{worker:targetWorker,old:beforeKillPid,new:respawned.pid});
}finally{
  writeFileSync(join(artifacts,'e2e-report.json'),JSON.stringify(report,null,2));
  if(browser)await browser.close();
  socket.close();
}
