export type NodeInfo = {id:string; role:string; pid:number; status:string; capacity:number; running:number; startedAt:string|null; heartbeat?:string|null; cpuMillis:number};
export type Key = {executionId:string; attempt:number; workerId:string};
export type Edge = {waiter:Key; owner:Key; resourceId:string; generation:number};
export type Resource = {nodeId:string; resourceId:string; lock:{owner:Key; fencingToken:number; leaseExpireAt:number}|null; waiting:Key[]; edges:Edge[]};
export type Task = {taskId:string; name:string; taskType:string; dependencies:string[]; priority:number; timeout:number; maxRetries:number; retryInterval:number; requiredResources:string[]; payload:Record<string,unknown>};
export type Workflow = {id:string|null; name:string; tasks:Task[]; scheduling:'PRIORITY'|'FIFO'};
export type Run = {id:string; workflowId:string; status:string; startedAt:string; finishedAt:string|null};
export type TaskExecution = {executionId:string; workflowId:string; workflowExecutionId:string; taskId:string; status:string; attempt:number; assignedWorkerId:string|null; startedAt:string|null; finishedAt:string|null; error:string|null; result:unknown};
export type Attempt = {key:Key; startedAt:string; finishedAt:string|null; status:string; error:string|null};
export type Deadlock = {id:string; detectedAt:string; path:Edge[]; victim:Key; status:string};
export type Event = {eventId:number; eventType:string; timestamp:string; source:string; target:string|null; workflowId:string|null; taskId:string|null; payload:unknown};
export type Detection = {autoDetect:boolean; autoResolve:boolean};
export type EdgeValidation = {resourceId:string; shardId:string; waiterWorker:string; ownerWorker:string; generation:number; round1:boolean; round2:boolean; round1Micros:number; round2Micros:number};
export type CandidateAudit = {key:Key; taskId:string; priority:number; locks:number; runtimeMillis:number; retryCost:number; selected:boolean; reason:string};
export type DecisionAudit = {detectionId:string; verifiedAt:string; validations:EdgeValidation[]; candidates:CandidateAudit[]; selectedVictim:Key; verifyMicros:number};
export type Overview = {nodes:NodeInfo[]; runs:Run[]; tasks:TaskExecution[]; resources:Resource[]; deadlocks:Deadlock[]; phases:Record<string,string>; decisions?:Record<string,DecisionAudit>; events:Event[]; detection:Detection; cursor:number; averageMillis:number; completedLastMinute:number; websocket:string};
export type Scenario = {id:string; name:string; description:string; definition:Workflow};

const TWO_POW_32 = 4294967296;

/** Decodes a 64-bit fencing token or wait-edge generation into H2 persistent process epoch + local sequence. */
export function decodeToken(token:number|null|undefined):{epoch:number;seq:number;short:string}|null {
  if(token===null||token===undefined||!Number.isFinite(token)) return null;
  const epoch=Math.floor(token/TWO_POW_32);
  const seq=Math.max(0,Math.round(token-epoch*TWO_POW_32));
  return {epoch,seq,short:`E${epoch}·#${seq}`};
}
