import {useEffect,useRef} from 'react';
import {ReactFlow,Background,Controls,MarkerType,Position,type Edge as FlowEdge,type Node} from '@xyflow/react';
import {init,use,type EChartsCoreOption} from 'echarts/core';
import {BarChart,LineChart} from 'echarts/charts';
import {GridComponent,TooltipComponent,LegendComponent} from 'echarts/components';
import {CanvasRenderer} from 'echarts/renderers';
import {decodeToken,type Deadlock,type Event,type NodeInfo,type Resource,type Task,type TaskExecution} from './model';

use([CanvasRenderer,BarChart,LineChart,GridComponent,TooltipComponent,LegendComponent]);

const link=(id:string,source:string,target:string,label?:string,alert=false,tone:'neutral'|'active'|'lock'|'wait'|'danger'='neutral'):FlowEdge=>{
  const palette={
    neutral:{stroke:'#94a3b8',bg:'#f8fafc',fg:'#475569',width:1.6},
    active:{stroke:'#0284c7',bg:'#eff6ff',fg:'#0369a1',width:2.2},
    lock:{stroke:'#059669',bg:'#ecfdf5',fg:'#065f46',width:2.1},
    wait:{stroke:'#d97706',bg:'#fffbeb',fg:'#92400e',width:2.2},
    danger:{stroke:'#e11d48',bg:'#fff1f2',fg:'#be123c',width:2.6}
  }[alert?'danger':tone];
  return {
    id,source,target,label,type:'smoothstep',animated:alert||tone==='active'||tone==='wait',
    markerEnd:{type:MarkerType.ArrowClosed,color:palette.stroke,width:16,height:16},
    style:{stroke:palette.stroke,strokeWidth:palette.width},
    labelStyle:{fill:palette.fg,fontSize:10,fontWeight:650},
    labelBgStyle:{fill:palette.bg,stroke:palette.stroke,strokeWidth:.6,fillOpacity:.96},
    labelBgPadding:[6,3],labelBgBorderRadius:4
  };
};

/** Renders an observed or edited graph with accessible built-in zoom controls. */
export function Graph({nodes,edges,select,height=340,nodeWidth=176,nodeHeight=56}:{
  nodes:Node[];edges:FlowEdge[];select?:(id:string)=>void;height?:number;nodeWidth?:number;nodeHeight?:number;
}) {
  const measuredNodes=nodes.map(node=>({
    ...node,
    measured:node.measured??{width:nodeWidth,height:nodeHeight},
    style:{width:nodeWidth,minHeight:nodeHeight,...node.style}
  }));
  return <div className="graph" style={{height}}>
    <ReactFlow key={nodes.map(n=>n.id).join('|')+'::'+edges.map(edge=>edge.id).join('|')}
      nodes={measuredNodes} edges={edges} fitView fitViewOptions={{padding:.18,maxZoom:1.2}} onNodeClick={(_,n)=>select?.(n.id)}
      nodesDraggable={false} nodesConnectable={false} elementsSelectable={Boolean(select)} minZoom={.2}
      proOptions={{hideAttribution:true}}>
      <Background gap={20} color="#cbd5e1" />
      <Controls showInteractive={false} />
    </ReactFlow>
  </div>;
}

/** Places coordinator, execution nodes and resource shards into lanes with live IPC pulses and lock/wait overlays. */
export function Topology({processes,resources=[],tasks=[],events=[],deadlocks=[]}:{
  processes:NodeInfo[];resources?:Resource[];tasks?:TaskExecution[];events?:Event[];deadlocks?:Deadlock[];
}) {
  const workers=processes.filter(p=>p.role==='WORKER');
  const shards=processes.filter(p=>p.role==='RESOURCE');
  const now=Date.now();
  const activeDeadlockWorkers=new Set(
    deadlocks.filter(d=>d.status==='DETECTED'||d.status==='RESOLVING').flatMap(d=>d.path.map(e=>e.waiter.workerId))
  );
  const recentPair=new Map<string,string>();
  for(const ev of events.slice(0,30)){
    if(!ev.eventType.startsWith('IPC_')||!ev.target)continue;
    if(now-Date.parse(ev.timestamp)>5000)continue;
    const key=[ev.source,ev.target].sort().join('↔');
    if(!recentPair.has(key))recentPair.set(key,ev.eventType.slice(4));
  }

  const nodes:Node[]=processes.map(p=>{
    const siblings=p.role==='WORKER'?workers:shards;
    const x=p.role==='COORDINATOR'?0:(siblings.indexOf(p)-(siblings.length-1)/2)*235;
    const y=p.role==='COORDINATOR'?0:p.role==='WORKER'?138:284;
    const workerTasks=tasks.filter(t=>t.assignedWorkerId===p.id&&['DISPATCHED','RUNNING','BLOCKED'].includes(t.status));
    const heldLocks=resources.filter(r=>r.lock?.owner.workerId===p.id);
    const waitEdges=resources.flatMap(r=>r.edges).filter(e=>e.waiter.workerId===p.id);
    const shardResources=resources.filter(r=>r.nodeId===p.id);
    const shardEpoch=shardResources.map(r=>decodeToken(r.lock?.fencingToken)?.epoch).find(v=>v!==undefined);
    const down=!['ONLINE','CONNECTING','STARTING'].includes(p.status);
    const inDeadlock=activeDeadlockWorkers.has(p.id);
    const isBlocked=waitEdges.length>0||workerTasks.some(t=>t.status==='BLOCKED');
    const isBusy=p.running>0||workerTasks.length>0;
    const stateClass=p.role==='COORDINATOR'?'topo-coordinator':down?'topo-down':inDeadlock?'topo-deadlock':isBlocked?'topo-blocked':isBusy?'topo-busy':'topo-online';
    const pct=p.capacity>0?Math.min(100,Math.round((p.running/p.capacity)*100)):0;

    return {
      id:p.id,
      position:{x,y},
      sourcePosition:p.role==='RESOURCE'?Position.Top:Position.Bottom,
      targetPosition:p.role==='COORDINATOR'?Position.Bottom:Position.Top,
      measured:{width:204,height:88},
      style:{width:204,minHeight:84},
      className:'topo-node '+stateClass,
      data:{label:<>
        <div className="topo-head">
          <b>{p.id}</b>
          <span className="topo-pid">{p.pid?`PID ${p.pid}`:'待启动'}</span>
        </div>
        <div className="topo-meta">
          <span>{p.status}</span>
          {p.role==='WORKER'&&<span>槽位 {p.running}/{p.capacity}</span>}
          {p.role==='RESOURCE'&&<span>{shardResources.length} 资源{shardEpoch!==undefined?` · Epoch #${shardEpoch}`:''}</span>}
          {p.role==='COORDINATOR'&&<span>NIO Hub{p.cpuMillis>=0?` · ${p.cpuMillis}ms`:''}</span>}
        </div>
        {p.role==='WORKER'&&<div className="topo-bar"><i style={{width:`${pct}%`}}/></div>}
        {(heldLocks.length>0||waitEdges.length>0||workerTasks.length>0)&&<div className="topo-chips">
          {workerTasks.slice(0,2).map(t=><span key={t.executionId} className="topo-chip">{t.taskId} #{t.attempt}</span>)}
          {heldLocks.map(r=><span key={r.resourceId} className="topo-chip">持锁 {r.resourceId}</span>)}
          {waitEdges.map(e=><span key={e.resourceId+e.generation} className="topo-chip wait">等 {e.resourceId}</span>)}
        </div>}
        {p.role==='RESOURCE'&&shardResources.length>0&&<div className="topo-chips">
          {shardResources.map(r=>{
            const tok=decodeToken(r.lock?.fencingToken);
            return <span key={r.resourceId} className={'topo-chip'+(r.waiting.length?' wait':'')}>
              {r.resourceId}{r.lock?` → ${r.lock.owner.workerId.replace('Worker-','W')}`:' 空闲'}{tok?` (${tok.short})`:''}
            </span>;
          })}
        </div>}
      </>}
    };
  });

  const edges:FlowEdge[]=processes.filter(p=>p.role!=='COORDINATOR').map(p=>{
    const pairKey=['Coordinator',p.id].sort().join('↔');
    const pulse=recentPair.get(pairKey);
    return link('hub-'+p.id,'Coordinator',p.id,pulse,false,pulse?'active':'neutral');
  });

  for(const res of resources){
    if(res.lock&&processes.some(p=>p.id===res.nodeId)&&processes.some(p=>p.id===res.lock!.owner.workerId)){
      const tok=decodeToken(res.lock.fencingToken);
      edges.push(link(`own-${res.resourceId}`,res.nodeId,res.lock.owner.workerId,
        `授予 ${res.resourceId}${tok?' · '+tok.short:''}`,false,'lock'));
    }
    for(const wait of res.edges){
      if(processes.some(p=>p.id===wait.waiter.workerId)&&processes.some(p=>p.id===res.nodeId)){
        const isDead=activeDeadlockWorkers.has(wait.waiter.workerId);
        edges.push(link(`wait-${res.resourceId}-${wait.waiter.executionId}`,wait.waiter.workerId,res.nodeId,
          `等待 ${res.resourceId}`,isDead,'wait'));
      }
    }
  }

  return <>
    <Graph nodes={nodes} edges={edges} height={395} nodeWidth={204} nodeHeight={88}/>
    <div className="topo-legend">
      <span><i style={{background:'#0284c7'}}/>实时 NIO IPC 脉冲</span>
      <span><i style={{background:'#059669'}}/>分片锁持有 (含 Epoch·Seq)</span>
      <span><i style={{background:'#d97706'}}/>锁等待排队</span>
      <span><i style={{background:'#e11d48'}}/>死锁闭环 / 节点离线</span>
    </div>
  </>;
}

/** Lays out draft tasks by dependency depth and overlays execution state. */
export function DagGraph({tasks,execution,select}:{tasks:Task[];execution:TaskExecution[];select:(id:string)=>void}) {
  const depth=new Map<string,number>();
  for(let i=0;i<tasks.length;i++) {
    for(const task of tasks) {
      if(task.dependencies.length===0)depth.set(task.taskId,0);
      else if(!depth.has(task.taskId)&&task.dependencies.every(id=>depth.has(id)))
        depth.set(task.taskId,1+Math.max(...task.dependencies.map(id=>depth.get(id)!)));
    }
  }
  const lanes=new Map<number,number>();
  const nodes=tasks.map(task=>{
    const x=depth.get(task.taskId)??0,y=lanes.get(x)??0;
    lanes.set(x,y+1);
    const exec=execution.find(item=>item.taskId===task.taskId);
    const state=exec?.status;
    return {
      id:task.taskId,position:{x:x*225,y:y*96},sourcePosition:Position.Right,targetPosition:Position.Left,
      measured:{width:182,height:64},style:{width:182,minHeight:64},
      className:'graph-node '+(state??'').toLowerCase(),
      data:{label:<>
        <div className="topo-head"><b>{task.name || task.taskId}</b><span className="topo-pid">P{task.priority}</span></div>
        <small>{task.taskType} · {state??'未运行'}{exec?.assignedWorkerId?` · ${exec.assignedWorkerId.replace('Worker-','W')}`:''}</small>
        {task.requiredResources.length>0&&<small style={{color:'#0f766e',fontWeight:600}}>锁: {task.requiredResources.join(' → ')}</small>}
      </>}
    } as Node;
  });
  const edges=tasks.flatMap(task=>task.dependencies.filter(id=>nodes.some(n=>n.id===id)).map(id=>{
    const fromState=execution.find(item=>item.taskId===id)?.status;
    const toState=execution.find(item=>item.taskId===task.taskId)?.status;
    const active=fromState==='SUCCESS'&&(toState==='RUNNING'||toState==='DISPATCHED');
    const done=fromState==='SUCCESS'&&toState==='SUCCESS';
    return link(id+'-'+task.taskId,id,task.taskId,undefined,false,active?'active':done?'lock':'neutral');
  }));
  return <Graph nodes={nodes} edges={edges} select={select} nodeWidth={182} nodeHeight={64}/>;
}

/** Draws live resource edges and highlights members of an active confirmed cycle. */
export function WaitGraph({resources,deadlocks,tasks}:{resources:Resource[];deadlocks:Deadlock[];tasks:TaskExecution[]}) {
  const edges=resources.flatMap(resource=>resource.edges);
  const keys=[...new Map(edges.flatMap(edge=>[edge.waiter,edge.owner]).map(key=>[key.executionId,key])).values()];
  const live=deadlocks.filter(item=>item.status==='DETECTED'||item.status==='RESOLVING').flatMap(item=>item.path);
  if (!keys.length) return <div className="empty graph-empty">当前没有跨进程资源等待关系</div>;
  const nodes=keys.map((key,index)=>{
    const angle=2*Math.PI*index/keys.length;
    const dead=live.some(edge=>edge.waiter.executionId===key.executionId);
    const held=resources.filter(r=>r.lock?.owner.executionId===key.executionId).map(r=>r.resourceId);
    return {
      id:key.executionId,
      position:{x:210*Math.cos(angle),y:135*Math.sin(angle)},
      measured:{width:176,height:62},
      style:{width:176,minHeight:62},
      className:'graph-node '+(dead?'failed':'blocked'),
      data:{label:<>
        <b>任务 {tasks.find(task=>task.executionId===key.executionId)?.taskId??key.executionId.slice(0,8)}</b>
        <small>{key.workerId} · Attempt #{key.attempt}</small>
        <small>持有: {held.join(', ')||'无'}</small>
      </>}
    };
  });
  return <Graph nodes={nodes} edges={edges.map(edge=>{
    const gen=decodeToken(edge.generation);
    const inCycle=live.some(item=>item.generation===edge.generation);
    return link(edge.resourceId+'-'+edge.waiter.executionId,edge.waiter.executionId,
      edge.owner.executionId,`${edge.resourceId}${gen?' · '+gen.short:''}`,inCycle,'wait');
  })} nodeWidth={176} nodeHeight={62}/>;
}

/** Displays successful completions and scheduling activity per minute using coordinator events. */
export function Throughput({events}:{events:Event[]}) {
  const ref=useRef<HTMLDivElement>(null);
  const chart=useRef<ReturnType<typeof init>|null>(null);
  useEffect(()=>{
    if (!ref.current) return;
    const instance=init(ref.current);
    chart.current=instance;
    const observer=new ResizeObserver(()=>instance.resize());
    observer.observe(ref.current);
    return ()=>{observer.disconnect();instance.dispose();chart.current=null;};
  },[]);
  useEffect(()=>{
    const end=Math.floor(Date.now()/60000);
    const window=Array.from({length:12},(_,i)=>end-11+i);
    const completions=events.filter(e=>e.eventType==='TASK_COMPLETED');
    const ipcEvents=events.filter(e=>e.eventType.startsWith('IPC_')||e.eventType.startsWith('RESOURCE_'));
    const options:EChartsCoreOption={
      grid:{top:28,left:34,right:14,bottom:26},
      tooltip:{trigger:'axis',backgroundColor:'#ffffff',borderColor:'#cbd5e1',textStyle:{color:'#0f172a',fontSize:12}},
      legend:{top:2,right:8,itemWidth:10,itemHeight:8,textStyle:{color:'#475569',fontSize:11}},
      xAxis:{type:'category',data:window.map(m=>new Date(m*60000).toLocaleTimeString('zh-CN',{hour:'2-digit',minute:'2-digit'})),
        axisLabel:{color:'#64748b',fontSize:11},axisLine:{lineStyle:{color:'#cbd5e1'}},axisTick:{show:false}},
      yAxis:{type:'value',minInterval:1,axisLabel:{color:'#64748b',fontSize:11},splitLine:{lineStyle:{color:'#edf2f7'}}},
      series:[
        {type:'bar',name:'完成任务',barMaxWidth:20,itemStyle:{color:'#0d9488',borderRadius:[5,5,0,0]},
          data:window.map(m=>completions.filter(e=>Math.floor(Date.parse(e.timestamp)/60000)===m).length)},
        {type:'line',name:'协议交互',smooth:true,symbolSize:5,itemStyle:{color:'#0284c7'},lineStyle:{width:2,color:'#0284c7'},
          data:window.map(m=>ipcEvents.filter(e=>Math.floor(Date.parse(e.timestamp)/60000)===m).length)}
      ]
    };
    chart.current?.setOption(options);
  },[events]);
  return <div className="chart" ref={ref}/>;
}

/** Plots real routed messages across process lanes in recent time order. */
export function Timeline({processes,events}:{processes:NodeInfo[];events:Event[]}) {
  const lanes=processes.map(process=>process.id);
  const messages=events.filter(event=>event.eventType.startsWith('IPC_')&&lanes.includes(event.source)&&lanes.includes(event.target??'')).slice(0,28);
  if(!messages.length)return <p className="empty">等待跨进程 NIO IPC 消息</p>;
  const col=(id:string)=>76+lanes.indexOf(id)*140;
  const width=Math.max(880,lanes.length*140+28),height=88+messages.length*38;
  const colorFor=(type:string)=>type.includes('DEADLOCK')||type.includes('ERROR')||type.includes('DISCONNECT')?'#e11d48'
    :type.includes('LOCK_WAIT')?'#d97706':type.includes('LOCK_')?'#059669':'#0284c7';
  return <div className="timeline-scroll"><svg role="img" aria-label="最近的 IPC 消息时序" viewBox={'0 0 '+width+' '+height} style={{minWidth:width}}>
    <defs>
      <marker id="arrow-cobalt" markerWidth="7" markerHeight="7" refX="6" refY="3" orient="auto"><path d="M0,0 L6,3 L0,6 Z" fill="#0284c7"/></marker>
      <marker id="arrow-emerald" markerWidth="7" markerHeight="7" refX="6" refY="3" orient="auto"><path d="M0,0 L6,3 L0,6 Z" fill="#059669"/></marker>
      <marker id="arrow-amber" markerWidth="7" markerHeight="7" refX="6" refY="3" orient="auto"><path d="M0,0 L6,3 L0,6 Z" fill="#d97706"/></marker>
      <marker id="arrow-crimson" markerWidth="7" markerHeight="7" refX="6" refY="3" orient="auto"><path d="M0,0 L6,3 L0,6 Z" fill="#e11d48"/></marker>
    </defs>
    {lanes.map(id=>{
      const node=processes.find(p=>p.id===id);
      const headerFill=node?.role==='COORDINATOR'?'#e0f2fe':node?.role==='RESOURCE'?'#ecfdf5':'#f1f5f9';
      const headerStroke=node?.role==='COORDINATOR'?'#7dd3fc':node?.role==='RESOURCE'?'#6ee7b7':'#cbd5e1';
      return <g key={id}>
        <rect x={col(id)-60} y={14} width={120} height={32} rx={7} fill={headerFill} stroke={headerStroke}/>
        <text x={col(id)} y={34} textAnchor="middle" fill="#0f172a" fontWeight="700">{id}</text>
        <line x1={col(id)} x2={col(id)} y1="46" y2={height-10} stroke="#cbd5e1" strokeDasharray="4 5"/>
      </g>;
    })}
    {[...messages].reverse().map((e,i)=>{
      const from=col(e.source),to=col(e.target!),y=70+i*38;
      const stroke=colorFor(e.eventType);
      const marker=stroke==='#e11d48'?'url(#arrow-crimson)':stroke==='#d97706'?'url(#arrow-amber)':stroke==='#059669'?'url(#arrow-emerald)':'url(#arrow-cobalt)';
      const mid=(from+to)/2;
      const label=e.eventType.slice(4);
      const timeText=new Date(e.timestamp).toLocaleTimeString('zh-CN',{hour12:false});
      return <g key={e.eventId}>
        <title>{e.timestamp+' '+e.source+' → '+e.target+' '+JSON.stringify(e.payload)}</title>
        <text x={8} y={y+12} fill="#94a3b8" fontSize="9.5">{timeText}</text>
        <line x1={from} x2={to} y1={y+10} y2={y+10} stroke={stroke} strokeWidth="1.7" markerEnd={marker}/>
        <rect x={mid-label.length*3.6-6} y={y-6} width={label.length*7.2+12} height={15} rx={4} fill="#ffffff" stroke={stroke} strokeOpacity=".35"/>
        <text x={mid} y={y+5} textAnchor="middle" fill={stroke} fontWeight="650" fontSize="10">{label}</text>
      </g>;
    })}
  </svg></div>;
}
