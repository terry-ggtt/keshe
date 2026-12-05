import {useEffect,useRef,useState} from 'react';
import {ArrowRight,BookOpen,Check,CircleDot,Flame,HelpCircle,LockKeyhole,Maximize2,Minimize2,Pause,Play,Radio,RotateCcw,ScanLine,ShieldCheck,SkipForward,Sparkles,Square,Zap} from 'lucide-react';
import {Background,BaseEdge,MarkerType,Position,ReactFlow,getBezierPath,type Edge as FlowEdge,type EdgeProps,type Node} from '@xyflow/react';
import {api} from './live';
import {decodeToken,type Deadlock,type Edge as WaitEdge,type Event,type Overview,type Resource,type Run,type TaskExecution} from './model';
import {DecisionInspector,DefenseQACards,findDecisionAudit} from './Inspector';
import './demo.css';

type Size=2|3;
type Mode='deadlock'|'chaos'|'autopilot';
type Session={id:string;size:Size};
type ProbeEvent={detectionId?:string;path?:WaitEdge[]};
type DemoEdge=FlowEdge<{bend:number;ink:string;weight:number}>;

const sessionKey='orchestrix.presentation.run';
const steps=[
  ['获取锁','观察任务各自拿到第一把锁',LockKeyhole],
  ['形成环路','让任务申请彼此持有的锁',RotateCcw],
  ['追踪探测','沿真实 Probe 逐跳查看闭环',Radio],
  ['取消与恢复','释放受害者的锁并观察重试',ShieldCheck]
] as const;

const eventNames:Record<string,string>={
  RESOURCE_ACQUIRED:'已授予资源锁',RESOURCE_WAITING:'任务进入等待队列',PROBE_SENT:'转发探测',
  DEMO_BARRIER_READY:'全部任务已持锁',DEMO_BARRIER_RELEASED:'允许请求第二把锁',
  DEADLOCK_VERIFIED:'完成双轮权威边复核与评分',DEADLOCK_DETECTED:'探测返回，环路已确认',
  IPC_DEADLOCK_RESOLVE:'发出取消请求',IPC_TASK_CANCELLED:'Worker 确认取消',
  RESOURCE_CLEANUP:'分片锁已清理',DEADLOCK_RESOLVED:'系统已解除死锁',
  TASK_COMPLETED:'任务执行成功',TASK_RETRY:'进入重试队列',
  CHAOS_KILL_INJECTED:'注入进程强制崩溃',PROCESS_EXITED:'子进程异常退出',
  PROCESS_RESTARTED:'拉起替代子进程 JVM',NODE_REGISTERED:'新进程完成 NIO 注册'
};

const flowEdgeTypes={demo:PresentationEdge};

function readSession():Session|null {
  try {
    const stored=JSON.parse(sessionStorage.getItem(sessionKey)??'null') as Session|null;
    return stored&&typeof stored.id==='string'&&(stored.size===2||stored.size===3)?stored:null;
  } catch { return null; }
}

function fields(event:Event) {
  return typeof event.payload==='object'&&event.payload!==null?event.payload as Record<string,unknown>:{};
}

function identity(edge:WaitEdge) { return edge.waiter.executionId+'/'+edge.resourceId+'/'+edge.generation; }

/** Renders a directional wait edge on light blueprint canvas and separates reciprocal arrows. */
function PresentationEdge(props:EdgeProps<DemoEdge>) {
  const {id,sourceX:x1,sourceY:y1,targetX:x2,targetY:y2,sourcePosition,targetPosition,data,label,markerEnd}=props;
  const bend=data?.bend??0;
  const [path,x,y]=bend?[
    'M '+x1+','+y1+' C '+(x1+(x2-x1)*.28)+','+(y1+bend)+' '+(x1+(x2-x1)*.72)+','+(y2+bend)+' '+x2+','+y2,
    (x1+x2)/2,(y1+y2)/2+bend*.75
  ]:getBezierPath({sourceX:x1,sourceY:y1,targetX:x2,targetY:y2,sourcePosition,targetPosition});
  return <BaseEdge id={id} path={path} labelX={x} labelY={y} label={label} markerEnd={markerEnd}
    style={{stroke:data?.ink,strokeWidth:data?.weight}} labelStyle={{fill:data?.ink,fontWeight:700,fontSize:11}}
    labelBgStyle={{fill:'#ffffff',stroke:data?.ink,strokeWidth:.8,fillOpacity:.97}} labelBgPadding={[7,4]} labelBgBorderRadius={5}/>;
}

/** Draws actual Worker assignments, held locks and directed wait edges in high-contrast light theme. */
function PresentationGraph({data,tasks,resources,edges,confirmed,focus,size}:{data:Overview;tasks:TaskExecution[];resources:Resource[];
  edges:WaitEdge[];confirmed:Deadlock|undefined;focus:WaitEdge|undefined;size:Size}) {
  const workers=data.nodes.filter(node=>node.role==='WORKER'&&['Worker-1','Worker-2','Worker-3'].includes(node.id)).slice(0,size);
  const width=192,height=92;
  const layout=size===2?[{x:0,y:104},{x:365,y:104}]:[{x:0,y:20},{x:370,y:20},{x:185,y:222}];
  const pair=[Position.Right,Position.Left];
  const visible=focus&&edges.length===0?confirmed?.path??[]:edges;
  const critical=new Set(confirmed?.status==='DETECTED'||confirmed?.status==='RESOLVING'?confirmed.path.map(identity):[]);
  const labels=new Map<string,number>();
  const nodes:Node[]=workers.map((worker,i)=>{
    const task=tasks.find(entry=>entry.assignedWorkerId===worker.id);
    const id=task?.executionId??worker.id;
    labels.set(id,i);
    const owned=resources.filter(resource=>resource.lock?.owner.executionId===task?.executionId&&Boolean(task));
    const waiting=edges.filter(edge=>edge.waiter.executionId===id);
    const selected=focus?.waiter.executionId===id||focus?.owner.executionId===id;
    const alert=edges.some(edge=>edge.waiter.executionId===id&&critical.has(identity(edge)));
    const status=task?.status??worker.status;
    const sourcePosition=size===2?pair[i]:i===0?Position.Right:i===1?Position.Bottom:Position.Left;
    const targetPosition=size===2?pair[i]:i===0?Position.Bottom:i===1?Position.Left:Position.Top;
    return {id,position:layout[i],sourcePosition,targetPosition,measured:{width,height},style:{width,height},
      className:['demo-worker',alert?'demo-worker--deadlock':'',selected?'demo-worker--focus':''].join(' '),
      data:{label:<><div className="demo-worker-title"><b>{task?.taskId??'—'} · {worker.id}</b><small>PID {worker.pid||'—'}</small></div>
        <div className="demo-worker-status"><i/>{status}{task&&task.attempt>0?' · Attempt '+task.attempt:''}</div>
        <div className="demo-worker-locks"><span>持有 {owned.map(resource=>resource.resourceId).join(', ')||'—'}</span>
          <span>等待 {waiting.map(edge=>edge.resourceId).join(', ')||'—'}</span></div></>}};
  });
  const arrows:DemoEdge[]=visible.filter(edge=>labels.has(edge.waiter.executionId)&&labels.has(edge.owner.executionId)).map(edge=>{
    const active=focus&&identity(edge)===identity(focus);
    const ink=active?'#0284c7':critical.has(identity(edge))?'#e11d48':'#d97706';
    const bend=size===2?(labels.get(edge.waiter.executionId)===0?-92:92):0;
    return {id:identity(edge),source:edge.waiter.executionId,target:edge.owner.executionId,type:'demo',
      label:'等待 '+edge.resourceId,animated:Boolean(active),data:{bend,ink,weight:active?3.2:2.2},
      markerEnd:{type:MarkerType.ArrowClosed,color:ink,width:16,height:16}};
  });
  return <div className="demo-flow" role="region" aria-label="本次运行的等待图">
    <ReactFlow nodes={nodes} edges={arrows} edgeTypes={flowEdgeTypes} fitView fitViewOptions={{padding:.15,maxZoom:1.25}}
      nodesDraggable={false} nodesConnectable={false} elementsSelectable={false} panOnDrag={false}
      zoomOnScroll={false} zoomOnPinch={false} zoomOnDoubleClick={false}
      proOptions={{hideAttribution:true}}>
      <Background color="#cbd5e1" gap={20}/>
    </ReactFlow>
  </div>;
}

function belongsToRun(event:Event,runId:string,taskIds:Set<string>,deadlockId:string|undefined) {
  const body=fields(event);
  const lock=body.lock as {owner?:{executionId?:string}}|undefined;
  const edge=body.edge as WaitEdge|undefined;
  const victim=body.victim as {executionId?:string}|undefined;
  if(event.eventType==='PROBE_SENT'&&deadlockId) return body.detectionId===deadlockId;
  if(event.eventType==='DEADLOCK_VERIFIED'&&deadlockId) return body.detectionId===deadlockId;
  return [body.executionId,lock?.owner?.executionId,edge?.waiter.executionId,victim?.executionId,event.taskId]
    .some(id=>typeof id==='string'&&taskIds.has(id))||body.runId===runId;
}

/** Provides synchronized oral defense talking points for each guided stage. */
function SpeakerCueCard({phase,size,hop,total,confirmed}:{phase:number;size:Size;hop:number;total:number;confirmed:Deadlock|undefined}) {
  const scripts:Record<number,{title:string;speech:string;points:string[]}>={
    [-1]:{
      title:'开场引导 · 真实多进程架构说明',
      speech:`各位老师好，现在展示的是真实运行在本机 ${size===3?'6':'5'} 个独立 JVM 进程上的分布式锁与 Edge-Chasing 死锁检测。点击「启动演示」后，Coordinator 会将任务派发到独立 Worker 子进程并向独立 ResourceNode 分片申请资源锁。`,
      points:['左侧节点卡片直接显示真实 OS PID','锁资源按一致性哈希路由至 ResourceNode-A / B','受控屏障让毫秒级竞争过程可停顿观察、逐帧核验']
    },
    0:{
      title:'第 1 步 · 严格两阶段锁 (GROWING) 与屏障同步',
      speech:`当前 ${size} 个 Worker 已通过 NIO 二进制帧各自从权威资源分片拿到第一把排他锁，并携带由 H2 Epoch 生成的 64 位 Fencing Token 停在同步屏障，此时尚未发生跨节点等待。`,
      points:['每个分片签发唯一单调令牌 E#·#Seq','2PL 处于 GROWING 扩张阶段','实时等待边数为 0，可随时触发交叉锁申请']
    },
    1:{
      title:'第 2 步 · 跨进程循环等待闭环形成',
      speech:`释放屏障后，各任务同时请求下一节点持有的资源，ResourceNode 将请求排入 FIFO 等待队列并返回 LOCK_WAIT 等待边（含权威边版本号 generation），任务状态切换为 BLOCKED。`,
      points:[`${size} 条有向等待边已跨分片建立闭环`,'因指导模式关闭了自动介入，死锁现场被完整冻结','点击「发起 Edge-Chasing 探测」触发分布式探针']
    },
    2:{
      title:`第 3 步 · Edge-Chasing 局部探针转发与两轮权威复核${hop>0?`（当前回放第 ${hop}/${total} 跳）`:''}`,
      speech:`发起节点仅凭本地等待边向锁持有者发送 DEADLOCK_PROBE，探针沿阻塞边逐跳接力返回发起节点后上报 Coordinator；主控随即对所有涉及分片执行两轮 LOCK_VALIDATE 核对 generation 未变，排除幻影死锁并按 VictimPolicy 选出最小代价受害者。`,
      points:[`确认受害者：${confirmed?.victim.workerId??'—'}（下方透明面板可看完整评分对比）`,'每跳 Probe 均对应下方真实持久化的审计事件 ID','两轮权威校验确保共同有效时间窗，零误判']
    },
    3:{
      title:'第 4 步 · 最小代价回滚、分片锁清理与自动重试收敛',
      speech:`Coordinator 向受害 Worker 发送 DEADLOCK_RESOLVE 中止当前 Attempt，并向所有资源分片广播 LOCK_RELEASE_ALL 强确认锁释放；阻塞链上的其余任务立即按 FIFO 顺序获得新 Fencing Token 顺利跑完，受害任务也在退避后通过 Attempt 2 执行成功！`,
      points:['非受害任务零进度损失，直接唤醒继续执行','受害任务自动进入 Attempt 2 重试并最终 SUCCESS','最终所有分片锁归零，无任何死锁残留或锁泄漏']
    }
  };
  const current=scripts[phase]??scripts[-1];
  return <div className="cue-card" role="note" aria-label="答辩讲解提词卡">
    <div className="cue-main">
      <h3><BookOpen size={15}/>答辩讲解提词 · {current.title}</h3>
      <p>{current.speech}</p>
    </div>
    <div className="cue-points">
      <b>评审观察要点</b>
      <ul>{current.points.map(pt=><li key={pt}>{pt}</li>)}</ul>
    </div>
  </div>;
}

/** Interactive Chaos Fault Injection Workbench for live JVM kill & self-healing demonstrations. */
function ChaosWorkbench({data,events}:{data:Overview;events:Event[]}) {
  const [killedPids,setKilledPids]=useState<Record<string,number>>({});
  const [failoverRunId,setFailoverRunId]=useState<string>('');
  const [busy,setBusy]=useState(false);
  const [msg,setMsg]=useState('');
  const [err,setErr]=useState('');

  const failoverTasks=data.tasks.filter(t=>t.workflowExecutionId===failoverRunId);
  const failoverRun=data.runs.find(r=>r.id===failoverRunId);
  const activeTask=failoverTasks.find(t=>t.taskId==='A');
  const activeWorkerNode=data.nodes.find(n=>n.id===activeTask?.assignedWorkerId);
  const childNodes=data.nodes.filter(n=>n.role!=='COORDINATOR');

  const exec=async(fn:()=>Promise<void>)=>{
    setBusy(true);setErr('');
    try{await fn();}catch(e){setErr((e as Error).message);}finally{setBusy(false);}
  };

  const startFailover=()=>void exec(async()=>{
    const run=await api<Run>('/scenarios/failover/run',{});
    setFailoverRunId(run.id);
    setMsg(`弹性计算工作流已启动（Run ${run.id.slice(0,8)}），Task A 正在执行中，请点击右侧「一键杀死运行节点」注入崩溃！`);
  });

  const killNode=(nodeId:string,currentPid:number)=>void exec(async()=>{
    if(currentPid>0) setKilledPids(prev=>({...prev,[nodeId]:currentPid}));
    await api('/processes/kill',{id:nodeId});
    setMsg(`已向 ${nodeId} (原 PID ${currentPid}) 注入强制崩溃信号！请观察状态变更、任务跨节点迁移重试与新 PID 自愈拉起。`);
  });

  const verifyEpochJump=()=>void exec(async()=>{
    const run=await api<Run>('/scenarios/contention/run',{});
    setMsg(`已启动资源竞争验证（Run ${run.id.slice(0,8)}），分片重启后已从 H2 分配更高 Epoch，签发全新单调递增 Fencing Token！`);
  });

  const chaosEvents=events.filter(e=>[
    'CHAOS_KILL_INJECTED','PROCESS_EXITED','NODE_DISCONNECTED','TASK_RETRY','PROCESS_RESTARTED','NODE_REGISTERED','TASK_COMPLETED','RESOURCE_ACQUIRED'
  ].includes(e.eventType)).slice(0,12);

  return <div className="stack">
    <div className="cue-card">
      <div className="cue-main">
        <h3><Flame size={15}/>混沌故障注入讲解 · 真实操作系统级 JVM 崩溃与容错自愈</h3>
        <p>不同于软件层面的异常模拟，本工作台直接对独立子进程调用强制销毁（<code>destroyForcibly</code>）。你将在同一屏幕内亲眼看到：TCP NIO 连接瞬时断开 → 调度器回收失效槽位并将任务迁移至存活 Worker 重试成功 → 进程管理器按退避策略拉起全新 PID 子进程，且资源分片通过 H2 序列自动跃迁 Fencing Epoch。</p>
      </div>
      <div className="cue-points">
        <b>推荐两步演示</b>
        <ul>
          <li>点击「1. 启动弹性工作流」，再点「2. 杀死运行 Worker」看任务跨节点接管</li>
          <li>杀死「ResourceNode-A」再点「验证分片 Epoch 跃迁」观察令牌高位递增</li>
        </ul>
      </div>
    </div>

    <section className="panel">
      <div className="panel-header">
        <div>
          <h2>混沌实验控制台</h2>
          <small className="subtle">{failoverRun?`当前容错运行 ${failoverRun.id.slice(0,8)} · 状态 ${failoverRun.status}`:'支持对任意独立 Worker 或 ResourceNode 子进程注入崩溃'}</small>
        </div>
        <div className="row-actions">
          <button className="primary" disabled={busy||failoverRun?.status==='RUNNING'} onClick={startFailover}>
            <Play size={14}/>1. 启动弹性工作流 (5.5s)
          </button>
          <button className="danger-btn" disabled={busy||!activeWorkerNode||activeWorkerNode.status!=='ONLINE'}
            onClick={()=>activeWorkerNode&&killNode(activeWorkerNode.id,activeWorkerNode.pid)}>
            <Zap size={14}/>2. 杀死当前运行节点 ({activeWorkerNode?.id??'等待派发'})
          </button>
          <button className="cobalt-btn" disabled={busy} onClick={verifyEpochJump}>
            <ShieldCheck size={14}/>验证分片 Epoch 跃迁
          </button>
        </div>
      </div>
      {msg&&<div className="notice" style={{margin:'12px 18px 0'}}>{msg}</div>}
      {err&&<div className="notice error" style={{margin:'12px 18px 0'}}>{err}</div>}

      <div className="chaos-grid">
        {childNodes.map(node=>{
          const prevPid=killedPids[node.id];
          const crashed=node.status!=='ONLINE';
          const respawned=Boolean(prevPid&&node.status==='ONLINE'&&node.pid>0&&node.pid!==prevPid);
          const nodeTasks=data.tasks.filter(t=>t.assignedWorkerId===node.id&&['DISPATCHED','RUNNING','BLOCKED'].includes(t.status));
          return <div key={node.id} className={`chaos-node-card ${crashed?'crashed':respawned?'respawned':''}`}>
            <div className="toolbar">
              <b>{node.id}</b>
              <span className={`status ${node.status.toLowerCase()}`}><i/>{node.status}</span>
            </div>
            <div className="chaos-pid-diff">
              {respawned?(<><s>PID {prevPid}</s> → <b>新 PID {node.pid} ✓ 自愈</b></>)
                :prevPid&&crashed?(<><s>原 PID {prevPid}</s> · 正在拉起新 JVM…</>)
                :(<>当前进程 <b>PID {node.pid||'—'}</b> · {node.role}</>)}
            </div>
            <div className="subtle">
              {node.role==='WORKER'
                ?`运行槽位 ${node.running}/${node.capacity} · 当前任务：${nodeTasks.map(t=>`${t.taskId}#${t.attempt}`).join(', ')||'空闲'}`
                :`权威资源分片 · 托管资源：${data.resources.filter(r=>r.nodeId===node.id).map(r=>r.resourceId).join(', ')||'待分配'}`}
            </div>
            <button className="danger-btn" disabled={busy||node.status!=='ONLINE'} onClick={()=>killNode(node.id,node.pid)}>
              <Flame size={13}/>强制崩溃 {node.id}
            </button>
          </div>;
        })}
      </div>
    </section>

    {failoverTasks.length>0&&<section className="panel">
      <div className="panel-header"><h2>容错迁移执行轨迹</h2><span className="subtle">展示 Worker 崩溃后 Attempt 自动递增与跨节点接管</span></div>
      <div className="demo-cards">
        {failoverTasks.map(t=><div key={t.executionId}>
          <div><b>任务 {t.taskId}</b><span className={`status ${t.status.toLowerCase()}`}>{t.status}</span></div>
          <small>当前节点：{t.assignedWorkerId??'等待调度'} · Attempt #{t.attempt}</small>
          <p>{t.status==='SUCCESS'?`执行成功（共经历 ${t.attempt} 次尝试）`:t.error??'正在执行中…'}</p>
        </div>)}
      </div>
    </section>}

    <section className="panel">
      <div className="panel-header"><h2>故障注入与自愈实时审计流</h2><span className="subtle">记录内核级崩溃、重连、新 PID 注册与重试全链路</span></div>
      {!chaosEvents.length?<div className="empty">点击上方「强制崩溃」按钮即可观察完整的故障自愈事件链</div>:(
        <div className="table-scroll">
          <table>
            <thead><tr><th>时间</th><th>事件</th><th>节点链路</th><th>说明</th></tr></thead>
            <tbody>
              {chaosEvents.map(ev=>{
                const p=fields(ev);
                const lock=(p.lock as {resourceId?:string;fencingToken?:number}|undefined);
                const tok=decodeToken(lock?.fencingToken);
                const note=ev.eventType==='CHAOS_KILL_INJECTED'?`强制终止 PID ${String(p.pid??'—')}`
                  :ev.eventType==='NODE_REGISTERED'?`新 JVM 注册上线 (PID ${String(p.pid??'—')})`
                  :ev.eventType==='RESOURCE_ACQUIRED'&&lock?`授予 ${lock.resourceId} · 令牌 ${tok?.short??lock.fencingToken}`
                  :eventNames[ev.eventType]??ev.eventType;
                return <tr key={ev.eventId}>
                  <td className="mono">{new Date(ev.timestamp).toLocaleTimeString('zh-CN',{hour12:false})}</td>
                  <td><span className={`event-name ${ev.eventType.includes('KILL')||ev.eventType.includes('EXIT')||ev.eventType.includes('DISCONNECT')?'ev-danger':ev.eventType.includes('RETRY')?'ev-warn':'ev-info'}`}>{ev.eventType}</span></td>
                  <td>{ev.source}{ev.target?` → ${ev.target}`:''}</td>
                  <td>{note}</td>
                </tr>;
              })}
            </tbody>
          </table>
        </div>
      )}
    </section>
  </div>;
}

/** Runs the paced demonstration, chaos workbench, and automated showcase tour. */
export function DemoStage({data,events,fullscreen,onToggleFullscreen}:{
  data:Overview;events:Event[];fullscreen?:boolean;onToggleFullscreen?:()=>void;
}) {
  const [mode,setMode]=useState<Mode>('deadlock');
  const [session,setSession]=useState(readSession);
  const [size,setSize]=useState<Size>(session?.size??3);
  const [pending,setPending]=useState(false);
  const [error,setError]=useState('');
  const [hop,setHop]=useState(0);
  const [playing,setPlaying]=useState(false);
  const [showCues,setShowCues]=useState(true);
  const [showQA,setShowQA]=useState(true);

  // Auto-Pilot Showcase Tour state
  const [tourActive,setTourActive]=useState(false);
  const [tourStage,setTourStage]=useState(0);
  const [tourNarration,setTourNarration]=useState('点击右侧「启动全自动路演」，系统将依次自动演示：DAG 并行汇合 → 资源竞争与单调令牌 → 三节点死锁探测与逐跳回放 → Worker 进程崩溃与跨节点容错自愈。');
  const tourAbort=useRef(false);

  const run=data.runs.find(entry=>entry.id===session?.id);
  const tasks=data.tasks.filter(task=>task.workflowExecutionId===session?.id);
  const ids=new Set(tasks.map(task=>task.executionId));
  const resources=data.resources.filter(resource=>ids.has(resource.lock?.owner.executionId??'')||
    resource.edges.some(edge=>ids.has(edge.waiter.executionId)));
  const edges=resources.flatMap(resource=>resource.edges).filter(edge=>ids.has(edge.waiter.executionId)&&ids.has(edge.owner.executionId));
  const confirmed=[...data.deadlocks].filter(item=>item.path.every(edge=>ids.has(edge.waiter.executionId)))
    .sort((a,b)=>b.detectedAt.localeCompare(a.detectedAt))[0];
  const decisionAudit=findDecisionAudit(confirmed?.id,data,events);
  const timeline=session?events.filter(event=>eventNames[event.eventType]&&belongsToRun(event,session.id,ids,confirmed?.id)):[];
  const ready=timeline.some(event=>event.eventType==='DEMO_BARRIER_READY');
  const advanced=timeline.some(event=>event.eventType==='DEMO_BARRIER_RELEASED');
  const running=Boolean(session&&(!run||run.status==='RUNNING'));
  const recovered=confirmed?.status==='RESOLVED';
  const focus=hop>0?confirmed?.path[hop-1]:undefined;
  const total=confirmed?.path.length??0;
  const probe=focus?timeline.find(event=>{
    const body=event.payload as ProbeEvent;
    return event.eventType==='PROBE_SENT'&&body.detectionId===confirmed?.id&&body.path?.length===hop;
  }):undefined;
  const phase=session?(recovered||confirmed?.status==='RESOLVING'?3:confirmed?2:advanced?1:0):-1;
  const workerCount=data.nodes.filter(node=>node.role==='WORKER'&&node.status==='ONLINE').length;
  const shards=data.nodes.filter(node=>node.role==='RESOURCE');
  const shardCount=shards.filter(node=>node.status==='ONLINE').length;
  const readyNodes=Array.from({length:size},(_,index)=>index).every(index=>
    data.nodes.some(node=>node.id==='Worker-'+(index+1)&&node.status==='ONLINE')&&shards[index%shards.length]?.status==='ONLINE');

  useEffect(()=>{
    if(!playing)return;
    const timer=window.setTimeout(()=>{
      if(hop>=total){setPlaying(false);return;}
      setHop(hop+1);
    },1250);
    return ()=>clearTimeout(timer);
  },[hop,playing,total]);

  const perform=async(action:()=>Promise<void>)=>{
    setPending(true);setError('');
    try{await action();}
    catch(exception){setError((exception as Error).message);}
    finally{setPending(false);}
  };

  const start=()=>void perform(async()=>{
    const next=await api<Run>('/scenarios/deadlock-'+size+'/run',{guided:true});
    const selection={id:next.id,size};
    setSession(selection);setHop(0);setPlaying(false);
    sessionStorage.setItem(sessionKey,JSON.stringify(selection));
  });

  const command=(endpoint:string)=>void perform(async()=>{
    await api(endpoint,endpoint.endsWith('/detect')?{runId:session?.id}:{});
  });

  const nextHop=()=>{setPlaying(false);setHop(hop===total?1:hop+1);};

  const play=()=>{
    if(playing){setPlaying(false);return;}
    if(hop===0||hop===total)setHop(1);
    setPlaying(true);
  };

  // Keyboard shortcuts for smooth classroom presentation
  useEffect(()=>{
    const onKey=(e:KeyboardEvent)=>{
      const tag=(e.target as HTMLElement|null)?.tagName;
      if(tag==='INPUT'||tag==='SELECT'||tag==='TEXTAREA')return;
      if(mode!=='deadlock'||tourActive||pending)return;
      if(e.code==='ArrowRight'&&confirmed&&total>0){
        e.preventDefault();
        setPlaying(false);
        setHop(h=>h===total?1:h+1);
      } else if(e.code==='Space'){
        e.preventDefault();
        if(!running&&readyNodes) start();
        else if(running&&!advanced&&ready) command('/scenarios/runs/'+session!.id+'/advance');
        else if(running&&advanced&&!confirmed&&edges.length===(session?.size??size)) command('/deadlocks/detect');
        else if(confirmed&&hop<total) { setPlaying(false); setHop(h=>h+1); }
        else if(confirmed?.status==='DETECTED'&&running) { setPlaying(false); setHop(0); command('/deadlocks/'+confirmed.id+'/resolve'); }
      }
    };
    window.addEventListener('keydown',onKey);
    return ()=>window.removeEventListener('keydown',onKey);
  });

  // Auto-Pilot End-to-End 4-Act Tour Runner
  const startAutoTour=async()=>{
    tourAbort.current=false;
    setTourActive(true);
    setError('');
    const pause=(ms:number)=>new Promise<void>(resolve=>setTimeout(resolve,ms));
    const waitCheck=async<T,>(fn:()=>Promise<T|false|undefined>,timeoutMs=22000):Promise<T>=>{
      const deadline=Date.now()+timeoutMs;
      while(Date.now()<deadline){
        if(tourAbort.current) throw new Error('自动路演已手动停止');
        const res=await fn();
        if(res) return res;
        await pause(280);
      }
      throw new Error('等待实验状态就绪超时');
    };
    try{
      // Act 1: DAG Parallel
      setTourStage(1);
      setTourNarration('【第 1 幕 · DAG 并行与扇入汇合】已提交 5 节点 DAG 工作流：A 完成后同时在多个 Worker 上并行执行 B 与 C，随后汇合唤醒 D → E…');
      const r1=await api<Run>('/scenarios/parallel/run',{});
      await waitCheck(async()=>{
        const found=(await api<Run[]>('/runs')).find(r=>r.id===r1.id);
        return found&&found.status==='SUCCESS'?found:false;
      });
      await pause(800);

      // Act 2: Resource Contention
      setTourStage(2);
      setTourNarration('【第 2 幕 · 跨进程锁竞争与单调令牌】两个 Worker 同时竞争分片锁 R1，FIFO 队列有序移交并签发递增 Fencing Token，零死锁误报…');
      const r2=await api<Run>('/scenarios/contention/run',{});
      await waitCheck(async()=>{
        const found=(await api<Run[]>('/runs')).find(r=>r.id===r2.id);
        return found&&found.status==='SUCCESS'?found:false;
      });
      await pause(800);

      // Act 3: 3-Node Guided Deadlock + Probe Hop Replay + Victim Resolution
      setTourStage(3);
      setSize(3);
      setMode('deadlock');
      setTourNarration('【第 3 幕 · 三节点分布式死锁精讲】正在派发 A、B、C 至三个独立 Worker，获取各自第一把排他锁…');
      const r3=await api<Run>('/scenarios/deadlock-3/run',{guided:true});
      const sel={id:r3.id,size:3 as Size};
      setSession(sel);setHop(0);setPlaying(false);
      sessionStorage.setItem(sessionKey,JSON.stringify(sel));

      await waitCheck(async()=>{
        const locks=await api<{owner:{executionId:string}}[]>('/resources/locks');
        const runTasks=await api<TaskExecution[]>('/tasks?runId='+r3.id);
        const setIds=new Set(runTasks.map(t=>t.executionId));
        return locks.filter(l=>setIds.has(l.owner.executionId)).length===3?true:false;
      });
      await pause(1200);
      setTourNarration('【第 3 幕 · 释放同步屏障】三把锁已就位，正在释放屏障，触发跨分片三向循环等待 (R1 → R2 → R3 → R1)…');
      await api('/scenarios/runs/'+r3.id+'/advance',{});

      await waitCheck(async()=>{
        const w=await api<WaitEdge[]>('/resources/waiting');
        return w.length>=3?true:false;
      });
      await pause(1200);
      setTourNarration('【第 3 幕 · 发起 Edge-Chasing 探针】正在沿局部阻塞边转发 Probe，并向权威分片发起两轮 LOCK_VALIDATE 复核…');
      await api('/deadlocks/detect',{runId:r3.id});

      const cycle=await waitCheck(async()=>{
        const runTasks=await api<TaskExecution[]>('/tasks?runId='+r3.id);
        const setIds=new Set(runTasks.map(t=>t.executionId));
        return (await api<Deadlock[]>('/deadlocks')).find(d=>d.status==='DETECTED'&&d.path.every(e=>setIds.has(e.waiter.executionId)));
      });
      for(let h=1;h<=cycle.path.length;h++){
        if(tourAbort.current) throw new Error('自动路演已手动停止');
        setHop(h);
        setTourNarration(`【第 3 幕 · 逐跳回放 (${h}/${cycle.path.length})】探针沿 ${cycle.path[h-1].waiter.workerId} → ${cycle.path[h-1].owner.workerId} (${cycle.path[h-1].resourceId}) 传播${h===cycle.path.length?'，已回到发起者确认闭环！':''}`);
        await pause(1450);
      }
      setTourNarration(`【第 3 幕 · 最小代价恢复】按 VictimPolicy 选定 ${cycle.victim.workerId} 回滚释放锁，其余任务继续推进，受害者自动重试收敛…`);
      setHop(0);
      await api('/deadlocks/'+cycle.id+'/resolve',{});
      await waitCheck(async()=>{
        const found=(await api<Run[]>('/runs')).find(r=>r.id===r3.id);
        return found&&found.status==='SUCCESS'?found:false;
      },25000);
      await pause(1100);

      // Act 4: Chaos JVM Crash & Failover
      setTourStage(4);
      setMode('chaos');
      setTourNarration('【第 4 幕 · 混沌进程崩溃与自愈】已切换至故障注入台，启动弹性计算流并对运行中的 Worker JVM 执行内核级强制杀死…');
      const r4=await api<Run>('/scenarios/failover/run',{});
      const runningTask=await waitCheck(async()=>{
        const list=await api<TaskExecution[]>('/tasks?runId='+r4.id);
        return list.find(t=>t.taskId==='A'&&t.status==='RUNNING'&&t.assignedWorkerId);
      });
      await pause(700);
      await api('/processes/kill',{id:runningTask.assignedWorkerId});
      setTourNarration(`【第 4 幕 · 跨节点接管与新 PID 自愈】已杀死 ${runningTask.assignedWorkerId}！Task A 正自动迁移至存活 Worker 执行 Attempt #2，同时新 JVM 子进程正在拉起…`);
      await waitCheck(async()=>{
        const found=(await api<Run[]>('/runs')).find(r=>r.id===r4.id);
        return found&&found.status==='SUCCESS'?found:false;
      },25000);
      setTourStage(5);
      setTourNarration('🎉 四幕全流程路演全部通过！DAG 并行、单调 Fencing Token、三节点 Edge-Chasing 死锁检测恢复、以及 JVM 崩溃容错接管均已在真实多进程集群上完整验证。');
    }catch(e){
      const text=(e as Error).message;
      if(text!=='自动路演已手动停止') setError(text);
      else setTourNarration('已暂停全自动路演，你可随时在下方手动分步操控。');
    }finally{
      setTourActive(false);
    }
  };

  const stopAutoTour=()=>{ tourAbort.current=true; setTourActive(false); };

  return <div className="demo-stage">
    <section className="demo-intro">
      <div>
        <h2>答辩路演舞台 · 真实多 JVM 死锁检测与容错推演</h2>
        <p>将转瞬即逝的跨进程锁竞争、Edge-Chasing 探针传递、两轮权威边校验及进程崩溃自愈过程完整定格，每一步均由真实子进程驱动。</p>
      </div>
      <div className="demo-intro-right">
        <div className="demo-live">
          <span><CircleDot size={14}/>{workerCount} 个 Worker 在线</span>
          <span><LockKeyhole size={13}/>{shardCount} 个资源分片</span>
        </div>
        <div className="row-actions">
          <button onClick={()=>setShowCues(v=>!v)} className={showCues?'cobalt-btn':''}><BookOpen size={14}/>{showCues?'隐藏提词卡':'显示提词卡'}</button>
          <button onClick={()=>setShowQA(v=>!v)}><HelpCircle size={14}/>{showQA?'隐藏追问卡':'高频追问卡'}</button>
          {onToggleFullscreen&&<button onClick={onToggleFullscreen}>
            {fullscreen?<Minimize2 size={14}/>:<Maximize2 size={14}/>}{fullscreen?'退出全屏':'全屏演示'}
          </button>}
        </div>
      </div>
    </section>

    <div className="demo-modes">
      <div className="demo-mode-tabs" role="tablist" aria-label="演示舞台模式">
        <button role="tab" aria-selected={mode==='deadlock'&&!tourActive} className="demo-mode-tab" onClick={()=>setMode('deadlock')}>
          <ScanLine size={15}/>死锁检测精讲
        </button>
        <button role="tab" aria-selected={mode==='chaos'&&!tourActive} className="demo-mode-tab" onClick={()=>setMode('chaos')}>
          <Flame size={15}/>混沌故障注入台
        </button>
        {!tourActive?(
          <button className="primary" onClick={()=>void startAutoTour()} disabled={pending||workerCount<3||shardCount<2}>
            <Sparkles size={15}/>一键四幕全自动路演
          </button>
        ):(
          <button className="danger-btn" onClick={stopAutoTour}>
            <Square size={13}/>停止自动路演
          </button>
        )}
      </div>
      <div className="demo-shortcuts">
        <span>快捷键：<kbd>Space</kbd> 推进下一步</span>
        <span><kbd>→</kbd> 逐跳回放</span>
        <span><kbd>F</kbd> 全屏</span>
      </div>
    </div>

    {(tourActive||tourStage===5)&&<div className="tour-banner" role="status">
      <div>
        <div className="tour-steps" style={{marginBottom:7}}>
          {['1. DAG 并行','2. 锁竞争令牌','3. 三节点死锁','4. 进程崩溃自愈'].map((label,i)=>{
            const idx=i+1;
            const cls=tourStage>idx?'done':tourStage===idx?'active':'';
            return <span key={label} className={`tour-pill ${cls}`}>{label}</span>;
          })}
        </div>
        <div style={{fontSize:13,fontWeight:600,color:'#0f172a'}}>{tourNarration}</div>
      </div>
      {tourStage===5&&!tourActive&&<button onClick={()=>setTourStage(0)}>收起路演横幅</button>}
    </div>}

    {mode==='chaos'?(
      <ChaosWorkbench data={data} events={events}/>
    ):(
      <>
        <ol className="demo-steps" aria-label="演示步骤">{steps.map(([name,description,Icon],index)=>
          <li key={name} className={index===phase?'current':index<phase?'complete':''} aria-current={index===phase?'step':undefined}>
            <span className="demo-step-icon">{index<phase?<Check size={17}/>:<Icon size={17}/>}</span>
            <span><b>{name}</b><small>{description}</small></span>
          </li>)}</ol>

        {showCues&&<SpeakerCueCard phase={phase} size={session?.size??size} hop={hop} total={total} confirmed={confirmed}/>}

        <div className="demo-grid">
          <section className="panel demo-diagram">
            <div className="panel-header">
              <div><h2>进程与资源等待图</h2><small>{session?'运行 '+session.id.slice(0,8)+' · '+(run?.status??'正在派发'):'选择参与节点，启动一次实验'}</small></div>
              <div className="demo-size" aria-label="参与节点数">
                <button aria-pressed={size===2} disabled={running||pending} onClick={()=>setSize(2)}>二节点</button>
                <button aria-pressed={size===3} disabled={running||pending} onClick={()=>setSize(3)}>三节点</button>
              </div>
            </div>
            <PresentationGraph key={String(running?session?.size:size)} data={data} tasks={tasks} resources={resources} edges={edges}
              size={session?.size??size} confirmed={confirmed} focus={focus}/>
            <div className="demo-legend">
              <span><i className="waiting"/>等待边</span><span><i className="cycle"/>确认环路</span><span><i className="probe"/>当前探测</span>
              <strong>{edges.length} 条实时等待边</strong>
            </div>
            {resources.length>0&&<div className="demo-resources" aria-label="资源分片">
              {resources.map(resource=>{
                const tok=decodeToken(resource.lock?.fencingToken);
                return <span key={resource.resourceId}><LockKeyhole size={12}/>
                  <b>{resource.resourceId}</b>{resource.nodeId}{resource.lock?' · '+resource.lock.owner.workerId:''}
                  {tok?` · ${tok.short}`:''}</span>;
              })}
            </div>}
            <div className="demo-actions">
              {!running&&<button className="primary" disabled={pending||!readyNodes} onClick={start}>
                <Play size={15}/>{session?'重新演示':'启动演示'}</button>}
              {running&&!advanced&&<button className="primary" disabled={pending||!ready}
                onClick={()=>command('/scenarios/runs/'+session!.id+'/advance')}><ArrowRight size={16}/>请求第二把锁</button>}
              {running&&advanced&&!confirmed&&<button className="primary" disabled={pending||edges.length!==(session?.size??size)}
                onClick={()=>command('/deadlocks/detect')}><ScanLine size={16}/>发起 Edge-Chasing 探测</button>}
              {confirmed?.status==='DETECTED'&&<button className="primary" disabled={pending||!running} onClick={()=>{
                setPlaying(false);setHop(0);
                command('/deadlocks/'+confirmed.id+'/resolve');
              }}><ShieldCheck size={16}/>解除死锁</button>}
              {confirmed&&<><button onClick={play}>{playing?<Pause size={14}/>:<Play size={14}/>}
                {playing?'暂停':hop>0&&hop<total?'继续播放':'播放探测路径'}</button>
                <button onClick={nextHop}><SkipForward size={14}/>下一跳</button></>}
              {running&&<button className="demo-stop" disabled={pending} onClick={()=>{
                if(confirm('停止本次演示并释放它持有的资源？'))command('/workflows/'+session!.id+'/cancel');
              }}><Square size={13}/>停止</button>}
            </div>
            {error&&<div className="notice error" role="alert">{error}</div>}
            {focus&&<div className="demo-hop" role="status"><Radio size={17}/><span><b>第 {hop} / {total} 跳</b>
              {' · '+focus.waiter.workerId+' → '+focus.owner.workerId+' · '+focus.resourceId}
              {hop===total?' · 回到发起者':''}</span>{probe&&<code>事件 #{probe.eventId}</code>}</div>}
          </section>

          <section className="panel demo-feed">
            <div className="panel-header"><h2>本次运行事件</h2><span className="subtle">按事件到达顺序</span></div>
            {!timeline.length?<p className="empty">启动演示后显示 IPC、锁和恢复事件。</p>:
              <ol>{[...timeline].reverse().slice(-14).map(event=>
                <li key={event.eventId} className={probe?.eventId===event.eventId?'selected':''}>
                  <span className="demo-event-dot"/>
                  <div><b>{eventNames[event.eventType]}</b>
                    <small>{event.source}{event.target?' → '+event.target:''}</small></div>
                  <time dateTime={event.timestamp}>{new Date(event.timestamp).toLocaleTimeString('zh-CN',{hour12:false})}</time>
                </li>)}</ol>}
          </section>
        </div>

        {tasks.length>0&&<section className="panel demo-outcome">
          <div className="panel-header"><h2>任务与锁状态</h2><span className="subtle">{recovered?'已解除死锁':confirmed?'已确认等待环路':'实时快照'}</span></div>
          <div className="demo-cards">{tasks.map(task=>{
            const owned=resources.filter(resource=>resource.lock?.owner.executionId===task.executionId);
            const victim=confirmed?.victim.executionId===task.executionId;
            const cand=decisionAudit?.candidates.find(c=>c.key.executionId===task.executionId);
            return <div key={task.executionId}><div><b>任务 {task.taskId}</b>{victim&&<span className="demo-victim">受害任务</span>}</div>
              <small>{task.assignedWorkerId??'等待调度'} · Attempt {task.attempt}{cand?` · 优先级 P${cand.priority}`:''}</small>
              <p>{task.status} · 持锁 {owned.map(resource=>resource.resourceId).join('、')||'0'}</p></div>;
          })}</div>
        </section>}

        {confirmed&&<DecisionInspector deadlock={confirmed} audit={decisionAudit}/>}
      </>
    )}

    {showQA&&<DefenseQACards/>}
  </div>;
}
