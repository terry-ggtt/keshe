import axios from 'axios';
import {useEffect,useState} from 'react';
import type {Event,Overview} from './model';

/** Reads or mutates the coordinator API and unwraps the common result. */
export async function api<T>(path:string, body?:unknown):Promise<T> {
  try {
    const {data}=body===undefined?await axios.get('/api/v1'+path):await axios.post('/api/v1'+path,body);
    if (!data.ok) throw new Error(data.error);
    return data.data;
  } catch(error) {
    if(axios.isAxiosError(error)) throw new Error(error.response?.data?.error ?? error.message);
    throw error;
  }
}

/** Merges audit records across live delivery and snapshot races. */
export function mergeEvents(...batches:Event[][]):Event[] {
  return [...new Map(batches.flat().map(event=>[event.eventId,event])).values()].sort((a,b)=>b.eventId-a.eventId).slice(0,1000);
}

/** Restores a snapshot before applying buffered messages from each WebSocket connection. */
export function useLive() {
  const [overview,setOverview]=useState<Overview|null>(null);
  const [events,setEvents]=useState<Event[]>([]);
  const [connected,setConnected]=useState(false);
  const [error,setError]=useState('');
  useEffect(()=>{
    let stopped=false, busy=false, pending=false, synchronizing=false;
    let requestNumber=0, appliedNumber=0;
    let socket:WebSocket|undefined;
    let retry:ReturnType<typeof setTimeout>|undefined, debounce:ReturnType<typeof setTimeout>|undefined;

    const accept=(data:Overview, number:number, buffered:Event[]=[])=>{
      if(number>=appliedNumber){
        appliedNumber=number;
        setOverview(data);
        setError('');
      }
      setEvents(current=>mergeEvents(current,data.events,buffered));
    };
    const refresh=async()=>{
      if(synchronizing)return;
      if(busy){pending=true;return;}
      busy=true;
      const number=++requestNumber;
      try{
        const data=await api<Overview>('/system/overview');
        if(!stopped)accept(data,number);
      }catch(e){if(!stopped&&number>=appliedNumber)setError(String(e));}
      finally{busy=false;if(pending&&!stopped){pending=false;void refresh();}}
    };
    const connect=(endpoint:string)=>{
      if(stopped)return;
      const session=new WebSocket((location.protocol==='https:'?'wss://':'ws://')+location.host+endpoint);
      socket=session;
      let ready=false;
      const buffered:Event[]=[];
      session.onopen=async()=>{
        if(stopped)return;
        synchronizing=true;
        const number=++requestNumber;
        try{
          const data=await api<Overview>('/system/overview');
          if(stopped||socket!==session||session.readyState!==WebSocket.OPEN)return;
          accept(data,number,[...buffered]);
          buffered.length=0;
          ready=true;
          setConnected(true);
        }catch(e){
          if(!stopped&&socket===session){setError(String(e));session.close();}
        }finally{if(socket===session)synchronizing=false;}
      };
      session.onmessage=message=>{
        if(stopped||socket!==session)return;
        try{
          const event=JSON.parse(message.data) as Event;
          if(!Number.isSafeInteger(event.eventId))return;
          if(!ready){
            if(buffered.length>=1000){session.close();return;}
            buffered.push(event);
            return;
          }
          setEvents(current=>mergeEvents(current,[event]));
          if(!event.eventType.startsWith('IPC_')&&!debounce){
            debounce=setTimeout(()=>{debounce=undefined;void refresh();},250);
          }
        }catch{/* An invalid event is ignored. The next snapshot restores durable records. */}
      };
      session.onclose=()=>{
        if(stopped||socket!==session)return;
        synchronizing=false;
        setConnected(false);
        retry=setTimeout(()=>connect(endpoint),850);
      };
      session.onerror=()=>session.close();
    };
    void api<{websocket:string}>('/system/config').then(config=>connect(config.websocket)).catch(()=>connect('/ws/events'));
    void refresh();
    const poll=setInterval(()=>void refresh(),2200);
    return ()=>{stopped=true;socket?.close();clearTimeout(retry);clearTimeout(debounce);clearInterval(poll);};
  },[]);
  return {overview,events,connected,error};
}
