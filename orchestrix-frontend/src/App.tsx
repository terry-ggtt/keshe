import {useEffect,useState,type ReactNode} from 'react';
import {Activity,Box,CircleAlert,Download,Flame,GitBranch,LayoutDashboard,Maximize2,Minimize2,Network,Play,Plus,Presentation,Radio,RotateCcw,Save,ScanLine,Server,ShieldCheck,Siren,Square,Terminal,Type as TypeIcon,Workflow as Schematic} from 'lucide-react';
import {decodeToken,type Attempt,type Detection,type Event,type Overview,type Run,type Scenario,type Task,type Workflow} from './model';
import {api,useLive} from './live';
import {DagGraph,Throughput,Timeline,Topology,WaitGraph} from './Graphs';
import {DemoStage} from './DemoStage';
import {DecisionInspector,exportDefenseReport,findDecisionAudit} from './Inspector';

const pages=[
  ['overview','系统总览',LayoutDashboard],['demo','答辩演示',Presentation],['studio','工作流编排',GitBranch],['processes','进程监控',Server],
  ['resources','资源管理',Box],['deadlocks','死锁实验室',Siren],['ipc','IPC 时序',Radio],['events','事件日志',Terminal]
] as const;
type Page=typeof pages[number][0];
type Action=(path:string,body?:unknown,question?:string)=>Promise<void>;
const kinds=['SLEEP','COMPUTE','RANDOM_DELAY','FAIL_ONCE','LOCK_SEQUENCE','RESOURCE_WAIT'];
const terminal=['SUCCESS','FAILED','CANCELLED'];
const time=(value:string|null)=>value?new Date(value).toLocaleTimeString('zh-CN',{hour12:false}):'—';
const short=(value:string|null)=>value?.slice(0,8)??'—';
const payload=(entry:Event)=>entry.payload as Record<string,unknown>;
const newTask=(taskId:string):Task=>({taskId,name:'Task '+taskId,taskType:'SLEEP',dependencies:[],priority:0,timeout:15000,maxRetries:0,retryInterval:350,requiredResources:[],payload:{millis:800}});
const emptyDraft=():Workflow=>({id:null,name:'新建工作流',tasks:[newTask('A')],scheduling:'PRIORITY'});
const selectedPage=():Page=>pages.find(p=>p[0]===location.hash.slice(1))?.[0]??'overview';

function Status({value}:{value:string}) {
  return <span className={'status '+value.toLowerCase()}><i/>{value}</span>;
}

function Panel({title,side,children}:{title:string;side?:ReactNode;children:ReactNode}) {
  return <section className="panel"><div className="panel-header"><h2>{title}</h2>{side}</div>{children}</section>;
}

function ScenarioButtons({scenarios,action}:{scenarios:Scenario[];action:Action}) {
  return <div className="scenario-list">{scenarios.map(scene=><button key={scene.id} className="scenario" onClick={()=>void action('/scenarios/'+scene.id+'/run',{})}>
    <Play size={15}/><span><b>{scene.name}</b><small>{scene.description}</small></span>
  </button>)}</div>;
}

function Dashboard({data,events,scenarios,action}:{data:Overview;events:Event[];scenarios:Scenario[];action:Action}) {
  const count=(state:string)=>data.tasks.filter(task=>task.status===state).length;
  const blockedCount=count('BLOCKED');
  const failedCount=count('FAILED');
  const metrics=[
    ['在线 Worker',data.nodes.filter(n=>n.role==='WORKER'&&n.status==='ONLINE').length,Server,'','独立计算子进程'],
    ['资源节点',data.nodes.filter(n=>n.role==='RESOURCE'&&n.status==='ONLINE').length,Box,'','一致性哈希锁分片'],
    ['运行任务',count('RUNNING')+count('DISPATCHED'),Activity,'','活跃调度槽位'],
    ['阻塞任务',blockedCount,CircleAlert,blockedCount>0?'metric--warn':'','等待分片锁授予'],
    ['成功任务',count('SUCCESS'),ShieldCheck,'','已完成执行实例'],
    ['失败任务',failedCount,CircleAlert,failedCount>0?'metric--danger':'','超时 / 2PL违规 / 终止'],
    ['死锁次数',data.deadlocks.length,Siren,data.deadlocks.some(d=>d.status==='DETECTED')?'metric--danger':'','Edge-Chasing 闭环记录'],
    ['平均执行时间',Math.round(data.averageMillis)+' ms',Activity,'','端到端任务耗时']
  ] as const;

  return <>
    <section className="hero-banner">
      <div className="hero-banner-main">
        <span className="hero-kicker">真实多 JVM 分布式架构 · NIO 二进制帧 · 严格 2PL · Edge-Chasing 双轮校验</span>
        <h2>面向课程设计答辩的可视化编排与死锁验证平台</h2>
        <p>由 1 个主控 Coordinator、3 个独立 Worker 与 2 个权威 ResourceNode 子进程组成真实集群。支持逐步受控死锁推演、两轮边版本复核评分拆解、以及操作系统级进程崩溃注入与跨节点自愈演示。</p>
      </div>
      <div className="hero-banner-actions">
        <button className="primary" onClick={()=>{location.hash='demo';}}><Presentation size={15}/>进入答辩演示台</button>
        <button onClick={()=>exportDefenseReport(data,events)}><Download size={14}/>导出运行证据 (.md)</button>
      </div>
    </section>

    <div className="metrics">{metrics.map(([label,value,Icon,tone,sub])=><div key={label} className={'metric '+tone}>
      <span><Icon size={16}/>{label}</span><strong>{value}</strong><small>{sub}</small>
    </div>)}</div>

    <div className="columns overview-columns">
      <Panel title="动态进程拓扑与锁归属" side={<span className="subtle">{data.nodes.length} 个独立 JVM 节点 · 实时显示 PID、槽位与分片锁连线</span>}>
        <Topology processes={data.nodes} resources={data.resources} tasks={data.tasks} events={events} deadlocks={data.deadlocks}/>
      </Panel>
      <div className="stack">
        <Panel title="任务吞吐与协议活跃度" side={<span className="subtle">{data.completedLastMinute} 任务 / 分钟</span>}><Throughput events={events}/></Panel>
        <Panel title="典型实验一键启动" side={<a href="#demo">打开答辩演示 <span aria-hidden>↗</span></a>}>
          <ScenarioButtons scenarios={scenarios.filter(scene=>['parallel','retry','contention','failover'].includes(scene.id))} action={action}/>
        </Panel>
      </div>
    </div>
    <Panel title="最新集群审计事件" side={<a href="#events">查看全部事件日志 <span aria-hidden>↗</span></a>}>
      <EventTable events={events.filter(e=>!e.eventType.startsWith('IPC_')).slice(0,8)} />
    </Panel>
  </>;
}

function eventTone(type:string) {
  if(type.includes('DEADLOCK_DETECTED')||type.includes('FAILED')||type.includes('KILL')||type.includes('DISCONNECT')||type.includes('EXITED')) return 'ev-danger';
  if(type.includes('WAIT')||type.includes('RETRY')||type.includes('BLOCKED')||type.includes('PROBE')) return 'ev-warn';
  if(type.startsWith('IPC_')) return 'ev-info';
  return '';
}

function EventTable({events}:{events:Event[]}) {
  const [selected,setSelected]=useState<Event|null>(null);
  if(!events.length)return <div className="empty">没有匹配的事件</div>;
  return <>
    <div className="table-scroll"><table><thead><tr><th>时间</th><th>事件</th><th>来源 → 目标</th><th>任务</th><th>消息 ID</th><th></th></tr></thead>
      <tbody>{events.map(event=><tr key={event.eventId}><td className="mono">{time(event.timestamp)}</td>
        <td><span className={'event-name '+eventTone(event.eventType)}>{event.eventType}</span></td><td>{event.source||'—'} → {event.target??'—'}</td>
        <td className="mono">{event.taskId??'—'}</td><td className="mono">{short(String(payload(event)?.messageId??''))||'—'}</td>
        <td><button className="text-button" onClick={()=>setSelected(event)}>详情</button></td></tr>)}</tbody></table></div>
    {selected&&<div className="detail"><div className="toolbar"><b>{selected.eventType} · #{selected.eventId}</b><button onClick={()=>setSelected(null)}>关闭</button></div>
      <pre>{JSON.stringify(selected,null,2)}</pre></div>}
  </>;
}

function Processes({data,action}:{data:Overview;action:Action}) {
  return <Panel title="独立 JVM 进程生命周期与故障注入" side={<span className="subtle">支持优雅启停重启与强制杀死 (模拟崩溃自愈)</span>}>
    <div className="table-scroll"><table><thead><tr><th>节点</th><th>角色</th><th>PID</th><th>状态</th><th>任务槽</th><th>当前任务</th><th>运行时长</th><th>CPU 时间</th><th>操作</th></tr></thead>
      <tbody>{data.nodes.map(node=><tr key={node.id}><td><b>{node.id}</b></td><td>{node.role}</td><td className="mono">{node.pid||'—'}</td><td><Status value={node.status}/></td>
        <td>{node.capacity?node.running+' / '+node.capacity:'—'}</td>
        <td>{data.tasks.filter(task=>task.assignedWorkerId===node.id&&['DISPATCHED','RUNNING','BLOCKED'].includes(task.status))
          .map(task=>task.taskId+' #'+task.attempt).join(' · ')||'—'}</td>
        <td>{node.startedAt&&['ONLINE','CONNECTING','SUSPECTED'].includes(node.status)?Math.max(0,Math.floor((Date.now()-Date.parse(node.startedAt))/1000))+' s':'—'}</td>
        <td>{node.cpuMillis>=0?node.cpuMillis+' ms':'—'}</td>
        <td><div className="row-actions">{node.role!=='COORDINATOR'&&(<>
          <button title="启动" aria-label={'启动 '+node.id} disabled={node.status==='ONLINE'} onClick={()=>void action('/processes/start',{id:node.id})}><Play size={14}/></button>
          <button title="优雅停止" aria-label={'停止 '+node.id} disabled={node.status==='STOPPED'} onClick={()=>void action('/processes/stop',{id:node.id},'停止 '+node.id+'？')}><Square size={13}/></button>
          <button title="优雅重启" aria-label={'重启 '+node.id} onClick={()=>void action('/processes/restart',{id:node.id},'重启 '+node.id+'？')}><RotateCcw size={14}/></button>
          <button className="danger-btn" title="模拟崩溃 (强制杀死 JVM，触发自动拉起新 PID)" aria-label={'强制崩溃 '+node.id} disabled={node.status!=='ONLINE'}
            onClick={()=>void action('/processes/kill',{id:node.id},'强制杀死 '+node.id+' (PID '+node.pid+') 以验证崩溃自愈？')}><Flame size={14}/>崩溃注入</button>
        </>)}</div></td></tr>)}</tbody></table></div>
  </Panel>;
}

function Resources({data,events}:{data:Overview;events:Event[]}) {
  return <div className="stack">
    <Panel title="锁表与等待队列" side={<span className="subtle">64位 Fencing Token = (H2 进程 Epoch &lt;&lt; 32) | 分片内递增序号</span>}>
      <div className="table-scroll"><table><thead><tr><th>资源</th><th>分片</th><th>锁持有者</th><th>2PL 阶段</th><th>Fencing token (Epoch·Seq)</th><th>剩余租约</th><th>FIFO 等待者</th></tr></thead>
        <tbody>{data.resources.map(res=>{
          const tok=decodeToken(res.lock?.fencingToken);
          const phase=res.lock?(data.phases[res.lock.owner.executionId]??'GROWING'):null;
          const remain=res.lock?Math.max(0,res.lock.leaseExpireAt-Date.now()):0;
          const pct=Math.min(100,Math.round((remain/8000)*100));
          return <tr key={res.resourceId}><td className="mono"><b>{res.resourceId}</b></td><td>{res.nodeId}</td>
            <td>{res.lock?res.lock.owner.workerId+' / '+short(res.lock.owner.executionId)+' #'+res.lock.owner.attempt:'—'}</td>
            <td>{phase?<Status value={phase}/>:'—'}</td>
            <td>{res.lock&&tok?<span className="token-badge" title={String(res.lock.fencingToken)}>{tok.short} <small>({res.lock.fencingToken})</small></span>:'—'}</td>
            <td>{res.lock?<span className="lease-bar"><span className="lease-track"><i style={{width:`${pct}%`}}/></span>{remain} ms</span>:'—'}</td>
            <td>{res.waiting.map(k=>k.workerId+' / '+short(k.executionId)).join(' · ')||'—'}</td></tr>;
        })}</tbody></table>
      </div>{!data.resources.length&&<div className="empty">运行资源竞争或死锁实验可以创建分片锁状态</div>}
    </Panel>
    <Panel title="资源释放与强清理记录"><EventTable events={events.filter(e=>['RESOURCE_RELEASED','RESOURCE_CLEANUP','IPC_LOCK_RELEASE','IPC_LOCK_RELEASE_ALL'].includes(e.eventType)).slice(0,24)}/></Panel>
  </div>;
}

function Deadlocks({data,events,scenarios,action}:{data:Overview;events:Event[];scenarios:Scenario[];action:Action}) {
  const [selectedId,setSelectedId]=useState<string>('');
  const sorted=[...data.deadlocks].sort((a,b)=>b.detectedAt.localeCompare(a.detectedAt));
  const activeDeadlock=sorted.find(d=>d.id===selectedId)??sorted[0];
  const audit=findDecisionAudit(activeDeadlock?.id,data,events);
  const latest=events.find(event=>event.eventType==='PROBE_SENT');
  const path=(latest?.payload as {path?:{waiter:{workerId:string};owner:{workerId:string};resourceId:string}[]} | undefined)?.path;
  const toggle=(name:keyof Detection)=>void action('/deadlocks/config',{[name]:!data.detection[name]});

  return <div className="stack">
    <Panel title="实验场景" side={<div className="row-actions">
      <label className="toggle"><input type="checkbox" checked={data.detection.autoDetect} onChange={()=>toggle('autoDetect')}/>自动检测</label>
      <label className="toggle"><input type="checkbox" checked={data.detection.autoResolve} onChange={()=>toggle('autoResolve')}/>自动恢复</label>
      <button onClick={()=>void action('/deadlocks/detect',{})}><ScanLine size={15}/>手动探测</button>
      <button onClick={()=>void action('/scenarios/reset',{},'取消所有运行中的工作流？')}>重置实验</button>
    </div>}><ScenarioButtons scenarios={scenarios.filter(s=>s.id.startsWith('deadlock')||['contention','2pl'].includes(s.id))} action={action}/></Panel>
    <div className="columns">
      <Panel title="全局等待图"><WaitGraph resources={data.resources} deadlocks={data.deadlocks} tasks={data.tasks}/></Panel>
      <Panel title="死锁与恢复记录" side={<span className="subtle">点击记录可在下方查看两轮复核与评分细节</span>}>
        {sorted.length===0&&<div className="empty">尚未发现死锁</div>}
        {sorted.slice(0,12).map(dead=><div className="deadlock-card" key={dead.id} onClick={()=>setSelectedId(dead.id)}
          style={{cursor:'pointer',borderLeft:activeDeadlock?.id===dead.id?'4px solid #0d9488':undefined}}>
          <div className="toolbar"><b className="mono">{time(dead.detectedAt)} · {short(dead.id)}</b><Status value={dead.status}/></div>
          <p>{[...dead.path.map(edge=>edge.waiter.workerId+' ('+edge.resourceId+')'),dead.path[0]?.waiter.workerId].join(' → ')}</p>
          <p>受害任务 {dead.victim.workerId} / {short(dead.victim.executionId)} (Attempt #{dead.victim.attempt})</p>
          {dead.status==='DETECTED'&&<button className="primary" onClick={e=>{e.stopPropagation();void action('/deadlocks/'+dead.id+'/resolve',{},'取消选定的受害任务并释放资源？');}}>解除死锁</button>}
        </div>)}
      </Panel>
    </div>
    {activeDeadlock&&<DecisionInspector deadlock={activeDeadlock} audit={audit}/>}
    <Panel title="Edge-Chasing 探测与恢复审计">
      {path?.length?<div className="probe-trail" aria-label="最近探测路径">{path.map((edge,index)=>
        <span key={index}>{edge.waiter.workerId} <small>{edge.resourceId} →</small></span>)}<span>{path.at(-1)!.owner.workerId}</span></div>:null}
      <EventTable events={events.filter(e=>e.eventType==='PROBE_SENT'||e.eventType.startsWith('DEADLOCK_')).slice(0,50)}/></Panel>
  </div>;
}

function Studio({data}:{data:Overview}) {
  const [definitions,setDefinitions]=useState<Workflow[]>([]);
  const [draft,setDraft]=useState<Workflow>(emptyDraft);
  const [selected,setSelected]=useState('A');
  const [runId,setRunId]=useState('');
  const [feedback,setFeedback]=useState('');
  const [error,setError]=useState('');
  const [attempts,setAttempts]=useState<Attempt[]|null>(null);
  const [working,setWorking]=useState(false);
  const task=draft.tasks.find(item=>item.taskId===selected);
  const runs=data.runs.filter(run=>run.workflowId===draft.id).sort((a,b)=>b.startedAt.localeCompare(a.startedAt));
  const currentRun=runs.find(run=>run.id===runId)??runs[0];
  const execution=data.tasks.filter(item=>item.workflowExecutionId===(runId||currentRun?.id));
  const active=execution.find(item=>item.taskId===selected);
  const updateDraft=(patch:Partial<Workflow>)=>setDraft(current=>({...current,...patch}));
  const updateTask=(patch:Partial<Task>)=>setDraft(current=>({...current,tasks:current.tasks.map(item=>item.taskId===selected?{...item,...patch}:item)}));

  useEffect(()=>{
    let live=true;
    void api<Workflow[]>('/workflows').then(items=>{if(live)setDefinitions(items);}).catch(e=>{if(live)setError(String(e));});
    return ()=>{live=false;};
  },[data.runs.length]);

  const change=(next:Workflow)=>{
    setDraft(next);setSelected(next.tasks[0]?.taskId??'');setRunId('');setAttempts(null);setError('');setFeedback('');
  };
  const execute=async(command:()=>Promise<void>)=>{
    setWorking(true);setError('');setFeedback('');
    try{await command();}catch(e){setError((e as Error).message);}finally{setWorking(false);}
  };
  const save=async()=>{
    const saved=await api<Workflow>('/workflows',draft);
    setDraft(saved);
    setDefinitions(items=>[...items.filter(item=>item.id!==saved.id),saved]);
    return saved;
  };

  return <div className="stack">
    <Panel title="工作流设计器" side={<div className="row-actions">
      <select aria-label="载入工作流" value={draft.id??''} onChange={e=>change(definitions.find(item=>item.id===e.target.value)??emptyDraft())}>
        <option value="">新建工作流</option>{definitions.map(item=><option key={item.id} value={item.id!}>{item.name}</option>)}
      </select>
      <button onClick={()=>change(emptyDraft())}><Plus size={15}/>新建</button>
      <button disabled={working} onClick={()=>void execute(async()=>setFeedback('拓扑排序：'+(await api<string[]>('/workflows/validate',draft)).join(' → ')))}>校验 DAG</button>
      <button disabled={working} onClick={()=>void execute(async()=>{await save();setFeedback('工作流已保存');})}><Save size={15}/>保存</button>
      <button className="primary" disabled={working} onClick={()=>void execute(async()=>{
        const saved=await save();
        const run=await api<Run>('/workflows/'+saved.id+'/run',{});
        setRunId(run.id);setFeedback('工作流已启动 · '+short(run.id));
      })}><Play size={15}/>运行</button>
    </div>}>
      <div className="form-row"><label>工作流名称<input value={draft.name} onChange={e=>updateDraft({name:e.target.value})}/></label>
        <label>调度策略<select value={draft.scheduling} onChange={e=>updateDraft({scheduling:e.target.value as Workflow['scheduling']})}>
          <option value="PRIORITY">优先级</option><option value="FIFO">FIFO</option></select></label>
        <button onClick={()=>{
          let n=1;while(draft.tasks.some(item=>item.taskId==='T'+n))n++;
          const id='T'+n;updateDraft({tasks:[...draft.tasks,newTask(id)]});setSelected(id);setAttempts(null);
        }}><Plus size={15}/>添加任务</button></div>
      {feedback&&<div className="notice">{feedback}</div>}{error&&<div className="notice error" role="alert">{error}</div>}
      <DagGraph tasks={draft.tasks} execution={execution} select={id=>{setSelected(id);setAttempts(null);}}/>
    </Panel>
    {task&&<Panel title={'任务属性 · '+task.taskId} side={<button onClick={()=>{
      const next=draft.tasks.filter(item=>item.taskId!==task.taskId).map(item=>({...item,dependencies:item.dependencies.filter(id=>id!==task.taskId)}));
      updateDraft({tasks:next});setSelected(next[0]?.taskId??'');setAttempts(null);
    }}>删除任务</button>}>
      <div className="form-grid">
        <label>名称<input value={task.name} onChange={e=>updateTask({name:e.target.value})}/></label>
        <label>类型<select value={task.taskType} onChange={e=>updateTask({taskType:e.target.value})}>{kinds.map(kind=><option key={kind}>{kind}</option>)}</select></label>
        <label>优先级<input type="number" value={task.priority} onChange={e=>updateTask({priority:Number(e.target.value)})}/></label>
        <label>超时 (ms)<input min={50} type="number" value={task.timeout} onChange={e=>updateTask({timeout:Number(e.target.value)})}/></label>
        <label>最大重试次数<input min={0} max={10} type="number" value={task.maxRetries} onChange={e=>updateTask({maxRetries:Number(e.target.value)})}/></label>
        <label>重试间隔 (ms)<input min={0} type="number" value={task.retryInterval} onChange={e=>updateTask({retryInterval:Number(e.target.value)})}/></label>
        <label>执行时间 (ms)<input min={0} type="number" value={Number(task.payload.millis??500)} onChange={e=>updateTask({payload:{...task.payload,millis:Number(e.target.value)}})}/></label>
        <label>资源顺序<input key={task.taskId} defaultValue={task.requiredResources.join(', ')} placeholder="R1, R2" onBlur={e=>updateTask({requiredResources:e.target.value.split(',').map(x=>x.trim()).filter(Boolean)})}/></label>
        {task.taskType==='COMPUTE'&&<label>迭代次数<input type="number" min={0} value={Number(task.payload.iterations??100000)} onChange={e=>updateTask({payload:{...task.payload,iterations:Number(e.target.value)}})}/></label>}
      </div>
      <fieldset><legend>前置依赖</legend>{draft.tasks.filter(item=>item.taskId!==task.taskId).map(item=><label className="toggle" key={item.taskId}>
        <input type="checkbox" checked={task.dependencies.includes(item.taskId)} onChange={e=>updateTask({dependencies:e.target.checked?[...task.dependencies,item.taskId]:task.dependencies.filter(id=>id!==item.taskId)})}/>{item.taskId}</label>)}</fieldset>
    </Panel>}
    <Panel title="执行记录" side={<div className="row-actions">
      <select aria-label="执行记录" value={runId||currentRun?.id||''} onChange={e=>{setRunId(e.target.value);setAttempts(null);}}>
        {runs.length===0&&<option value={runId}>没有运行记录</option>}{runs.map(run=><option key={run.id} value={run.id}>{time(run.startedAt)} · {short(run.id)} · {run.status}</option>)}
      </select>
      {currentRun?.status==='RUNNING'&&<button onClick={()=>{if(confirm('取消这个工作流？'))void execute(async()=>{await api('/workflows/'+currentRun.id+'/cancel',{});});}}>取消工作流</button>}
    </div>}>
      <div className="table-scroll"><table><thead><tr><th>任务</th><th>状态</th><th>Worker</th><th>Attempt</th><th>开始</th><th>结束</th><th>结果 / 错误</th></tr></thead>
        <tbody>{execution.map(item=><tr key={item.executionId}><td><button className="text-button" onClick={()=>{setSelected(item.taskId);setAttempts(null);}}>{item.taskId}</button></td>
          <td><Status value={item.status}/></td><td>{item.assignedWorkerId??'—'}</td><td>{item.attempt}</td><td>{time(item.startedAt)}</td>
          <td>{time(item.finishedAt)}</td><td>{item.error??(item.result==null?'—':JSON.stringify(item.result))}</td></tr>)}</tbody></table></div>
      {!execution.length&&<div className="empty">启动工作流后可查看执行状态</div>}
      {active&&<div className="form-row">
        <button onClick={()=>void execute(async()=>setAttempts(await api<Attempt[]>('/tasks/'+active.executionId+'/attempts')))}>查看 {active.taskId} 的 Attempt</button>
        {!terminal.includes(active.status)&&<button onClick={()=>{if(confirm('取消该任务？'))void execute(async()=>{await api('/tasks/'+active.executionId+'/cancel',{});});}}>取消任务</button>}
      </div>}
      {attempts&&<pre>{JSON.stringify(attempts,null,2)}</pre>}
    </Panel>
  </div>;
}

/** Hosts the eight monitoring & presentation screens and dispatches user actions to the coordinator API. */
export function App() {
  const [page,setPage]=useState<Page>(selectedPage);
  const {overview,events,connected,error}=useLive();
  const [scenarios,setScenarios]=useState<Scenario[]>([]);
  const [filter,setFilter]=useState('');
  const [kind,setKind]=useState('');
  const [notice,setNotice]=useState<{text:string;error:boolean}|null>(null);
  const [fullscreen,setFullscreen]=useState(false);
  const [projector,setProjector]=useState(false);

  const toggleFullscreen=()=>{
    setFullscreen(prev=>{
      const next=!prev;
      if(next) document.documentElement.requestFullscreen?.().catch(()=>{});
      else if(document.fullscreenElement) document.exitFullscreen?.().catch(()=>{});
      return next;
    });
  };

  useEffect(()=>{
    const onHash=()=>{setPage(selectedPage());setFilter('');setKind('');};
    addEventListener('hashchange',onHash);
    return ()=>removeEventListener('hashchange',onHash);
  },[]);

  useEffect(()=>{
    const onKey=(e:KeyboardEvent)=>{
      const tag=(e.target as HTMLElement|null)?.tagName;
      if(tag==='INPUT'||tag==='SELECT'||tag==='TEXTAREA'||e.metaKey||e.ctrlKey||e.altKey)return;
      if(e.code==='KeyF'){ e.preventDefault(); toggleFullscreen(); }
      else if(e.code==='KeyP'){ e.preventDefault(); setProjector(v=>!v); }
    };
    window.addEventListener('keydown',onKey);
    return ()=>window.removeEventListener('keydown',onKey);
  },[]);

  useEffect(()=>{
    if(overview&&scenarios.length===0)void api<Scenario[]>('/scenarios').then(setScenarios).catch(e=>setNotice({text:String(e),error:true}));
  },[Boolean(overview),scenarios.length]);

  const action:Action=async(path,body={},question)=>{
    if(question&&!confirm(question))return;
    try{await api(path,body);setNotice({text:'操作已提交',error:false});}
    catch(e){setNotice({text:(e as Error).message,error:true});}
  };
  const entry=pages.find(item=>item[0]===page)!;
  const filtered=events.filter(e=>(!kind||e.eventType.startsWith(kind))&&(!filter||JSON.stringify(e).toLowerCase().includes(filter.toLowerCase())));
  const online=overview?.nodes.filter(n=>n.status==='ONLINE').length??0;
  const coordinatorPid=overview?.nodes.find(n=>n.role==='COORDINATOR')?.pid;

  return <div className={['shell',fullscreen?'fullscreen-mode':'',projector?'projector-scale':''].filter(Boolean).join(' ')}>
    <aside className="sidebar">
      <a className="brand" href="#overview"><span className="brand-icon"><Schematic size={22}/></span><span>Orchestrix<small>分布式编排控制台</small></span></a>
      <nav aria-label="主导航">{pages.map(([id,title,Icon])=><a key={id} href={'#'+id} aria-label={title} className={page===id?'active':''} aria-current={page===id?'page':undefined}>
        <Icon size={18}/><span>{title}</span>{id==='demo'&&<span className="nav-badge" aria-hidden="true">答辩</span>}</a>)}</nav>
      <div className="sidebar-footer"><Network size={17}/><span>{overview?online+' / '+overview.nodes.length+' 个节点在线':'等待协调器'}<small>本地多 JVM 集群</small></span></div>
    </aside>
    <div className="workspace">
      <header className="topbar">
        <div className="topbar-left">
          {fullscreen&&<button className="topbar-btn" onClick={()=>setFullscreen(false)}><Minimize2 size={13}/>显示导航</button>}
          <span>Orchestrix <b>/</b> {entry[1]}</span>
          {coordinatorPid?<span className="topbar-pill mono">Hub PID {coordinatorPid}</span>:null}
        </div>
        <div className="topbar-right">
          {overview&&<button className="topbar-btn" onClick={()=>exportDefenseReport(overview,events)} title="导出当前真实运行证据 Markdown 报告">
            <Download size={13}/>证据导出
          </button>}
          <button className={'topbar-btn '+(projector?'active':'')} onClick={()=>setProjector(v=>!v)} title="切换教室投影仪大字号模式 (快捷键 P)">
            <TypeIcon size={13}/>{projector?'标准字号':'大字号投影'}
          </button>
          <button className={'topbar-btn '+(fullscreen?'active':'')} onClick={toggleFullscreen} title="切换沉浸式全屏答辩视图 (快捷键 F)">
            {fullscreen?<Minimize2 size={13}/>:<Maximize2 size={13}/>}{fullscreen?'退出全屏':'全屏答辩'}
          </button>
          <div className={'connection '+(connected?'connected':'')}><i className={connected?'on':''}/>{connected?'WebSocket 已连接':'WebSocket 重连中'}</div>
        </div>
      </header>
      <main>
        <div className="heading"><div><h1>{entry[1]}</h1>{page==='overview'&&<p>实时查看跨进程 DAG 任务调度、分片资源锁竞争与分布式死锁检测状态。</p>}</div>
          {page==='overview'&&<Status value={overview?.nodes.find(n=>n.role==='COORDINATOR')?.status??'CONNECTING'}/>}</div>
        {error&&<div role="alert" className="notice error">{error}</div>}
        {notice&&<div role={notice.error?'alert':'status'} className={'notice '+(notice.error?'error':'')}><span>{notice.text}</span><button aria-label="关闭通知" onClick={()=>setNotice(null)}>×</button></div>}
        {overview?(<>
          {page==='demo'&&<DemoStage data={overview} events={events} fullscreen={fullscreen} onToggleFullscreen={toggleFullscreen}/>}
          {page==='overview'&&<Dashboard data={overview} events={events} scenarios={scenarios} action={action}/>}
          {page==='studio'&&<Studio data={overview}/>}
          {page==='processes'&&<Processes data={overview} action={action}/>}
          {page==='resources'&&<Resources data={overview} events={events}/>}
          {page==='deadlocks'&&<Deadlocks data={overview} events={events} scenarios={scenarios} action={action}/>}
          {page==='ipc'&&<div className="stack"><Panel title="跨进程消息时序" side={<span className="subtle">按到达顺序展示 Coordinator、Worker 与 ResourceNode 间的 NIO 帧流转</span>}><Timeline processes={overview.nodes} events={events}/></Panel>
            <Panel title="IPC 消息明细"><EventTable events={events.filter(e=>e.eventType.startsWith('IPC_')).slice(0,80)}/></Panel></div>}
          {page==='events'&&<Panel title="系统事件" side={<div className="row-actions">
            <input type="search" aria-label="搜索事件" placeholder="搜索任务、节点或消息" value={filter} onChange={e=>setFilter(e.target.value)}/>
            <select aria-label="事件类型" value={kind} onChange={e=>setKind(e.target.value)}>
              <option value="">全部类型</option>{['TASK','NODE','RESOURCE','DEADLOCK','PROBE','CHAOS','IPC','PROCESS'].map(k=><option key={k} value={k}>{k}</option>)}
            </select></div>}><EventTable events={filtered.slice(0,150)}/></Panel>}
        </>):<div className="empty panel">正在读取协调器状态…</div>}
      </main>
    </div>
  </div>;
}
