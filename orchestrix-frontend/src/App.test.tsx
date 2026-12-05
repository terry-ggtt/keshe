import {afterEach,beforeEach,describe,expect,it,vi} from 'vitest';
import {act,cleanup,fireEvent,render,screen,within} from '@testing-library/react';
import type {Overview} from './model';

const client=vi.hoisted(()=>({get:vi.fn(),post:vi.fn()}));
vi.mock('axios',()=>({default:{...client,isAxiosError:()=>false}}));
vi.mock('./Graphs',()=>({
  Topology:()=>null,Throughput:()=>null,Timeline:()=>null,WaitGraph:()=>null,
  DagGraph:({tasks,select}:{tasks:{taskId:string}[];select:(id:string)=>void})=>
    <div>{tasks.map(task=><button key={task.taskId} onClick={()=>select(task.taskId)}>{task.taskId}</button>)}</div>
}));
import {App} from './App';
import {decodeToken} from './model';

class Socket {
  static current:Socket;
  static OPEN=1;
  readyState=Socket.OPEN;
  onmessage?: (message:{data:string})=>void;
  onopen?:()=>void;
  onclose?:()=>void;
  constructor(){Socket.current=this;setTimeout(()=>this.onopen?.(),0);}
  close(){this.onclose?.();}
}

const snapshot:Overview={
  nodes:[{id:'Coordinator',role:'COORDINATOR',pid:101,status:'ONLINE',capacity:0,running:0,startedAt:null,cpuMillis:12},
    {id:'Worker-1',role:'WORKER',pid:102,status:'ONLINE',capacity:2,running:1,startedAt:null,cpuMillis:10}],
  averageMillis:180,completedLastMinute:1,resources:[],deadlocks:[],runs:[],tasks:[],phases:{},events:[],
  detection:{autoDetect:true,autoResolve:true},cursor:0,websocket:'/ws/events'
};

beforeEach(()=>{
  vi.stubGlobal('WebSocket',Socket);
  vi.stubGlobal('ResizeObserver',class{observe(){}unobserve(){}disconnect(){}});
  client.get.mockImplementation(async(path:string)=>({data:{ok:true,data:path.endsWith('/system/overview')?snapshot:
    path.endsWith('/system/config')?{websocket:'/ws/events'}:[]}}));
  client.post.mockResolvedValue({data:{ok:true,data:['A','T1']}});
});
afterEach(()=>{cleanup();vi.unstubAllGlobals();vi.clearAllMocks();});

describe('Orchestrix console',()=>{
  it('loads coordinator metrics and reports the WebSocket connection',async()=>{
    history.replaceState(null,'','#overview');
    render(<App/>);
    expect(await screen.findByText('180 ms')).toBeTruthy();
    expect(await screen.findByText('WebSocket 已连接')).toBeTruthy();
    expect(screen.getByRole('link',{name:'进程监控'})).toBeTruthy();
  });

  it('adds a task, edits a dependency and submits the DAG for validation',async()=>{
    history.replaceState(null,'','#studio');
    render(<App/>);
    fireEvent.click(await screen.findByRole('button',{name:'添加任务'}));
    const fieldset=screen.getByText('前置依赖').parentElement!;
    fireEvent.click(within(fieldset).getByRole('checkbox',{name:'A'}));
    fireEvent.click(screen.getByRole('button',{name:'校验 DAG'}));
    expect(await screen.findByText('拓扑排序：A → T1')).toBeTruthy();
    expect(client.post).toHaveBeenCalledWith('/api/v1/workflows/validate',expect.objectContaining({
      tasks:expect.arrayContaining([expect.objectContaining({taskId:'T1',dependencies:['A']})])
    }));
  });

  it('renders a real-shaped live message and deduplicates re-delivery',async()=>{
    history.replaceState(null,'','#events');
    render(<App/>);
    await screen.findByText('WebSocket 已连接');
    const event={eventId:9,eventType:'PROBE_SENT',timestamp:'2026-12-01T01:02:03Z',source:'Worker-1',
      target:'Worker-2',workflowId:null,taskId:'A',payload:{messageId:'nonce',hopsRemaining:7}};
    act(()=>{
      Socket.current.onmessage?.({data:JSON.stringify(event)});
      Socket.current.onmessage?.({data:JSON.stringify(event)});
    });
    expect(await screen.findAllByText('PROBE_SENT')).toHaveLength(1);
    fireEvent.change(screen.getByRole('searchbox'),{target:{value:'unknown'}});
    expect(await screen.findByText('没有匹配的事件')).toBeTruthy();
  });

  it('uses backend process status and PID in the monitor',async()=>{
    history.replaceState(null,'','#processes');
    render(<App/>);
    const worker=await screen.findByRole('row',{name:/Worker-1/});
    expect(within(worker).getByText('102')).toBeTruthy();
    expect(within(worker).getByText('ONLINE')).toBeTruthy();
  });

  it('decodes 64-bit fencing tokens and switches between defense presentation modes',async()=>{
    expect(decodeToken(4294967296*3+7)).toEqual({epoch:3,seq:7,short:'E3·#7'});
    history.replaceState(null,'','#demo');
    render(<App/>);
    expect(await screen.findByText(/答辩讲解提词/)).toBeTruthy();
    fireEvent.click(screen.getByRole('tab',{name:/混沌故障注入台/}));
    expect(await screen.findByText(/混沌实验控制台/)).toBeTruthy();
    fireEvent.click(screen.getByRole('button',{name:/大字号投影/}));
    expect(document.querySelector('.shell.projector-scale')).toBeTruthy();
  });
});
