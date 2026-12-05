package io.orchestrix.scheduler;

import io.orchestrix.common.*;
import org.junit.jupiter.api.Test;
import java.util.*;
import java.util.concurrent.*;
import static io.orchestrix.common.Models.*;
import static io.orchestrix.common.Protocol.Type;
import static org.junit.jupiter.api.Assertions.*;

class SchedulerTest {
    private final MemoryStorage store = new MemoryStorage();
    private final BlockingQueue<Dispatch> messages = new LinkedBlockingQueue<>();
    private final BlockingQueue<AttemptKey> cancelled = new LinkedBlockingQueue<>();
    private final BlockingQueue<TaskExecution> transitions = new LinkedBlockingQueue<>();
    private final List<WorkerInfo> workers = new CopyOnWriteArrayList<>(List.of(worker("Worker-1"),worker("Worker-2")));
    private final Scheduler.Port port = new Scheduler.Port() {
        @Override public List<WorkerInfo> workers() { return workers; }
        @Override public boolean dispatch(Dispatch dispatch) { return messages.add(dispatch); }
        @Override public boolean cancel(AttemptKey key, boolean deadlock) { return cancelled.add(key); }
        @Override public void disconnect(String nodeId) {}
        @Override public CompletableFuture<Void> cleanup(AttemptKey key) { return CompletableFuture.completedFuture(null); }
        @Override public void event(String name, TaskExecution task) { transitions.add(task); }
    };

    @Test void kahnRejectsCyclesMissingDependenciesAndDuplicates() {
        assertEquals(List.of("A","B","C"),Dag.parse(flow(task("A"),task("B","A"),task("C","A","B"))).order());
        assertThrows(IllegalArgumentException.class,()->Dag.parse(flow(task("A","B"),task("B","A"))));
        assertThrows(IllegalArgumentException.class,()->Dag.parse(flow(task("A","X"))));
        assertThrows(IllegalArgumentException.class,()->Dag.parse(flow(task("A"),task("A"))));
        assertThrows(IllegalArgumentException.class,()->Dag.parse(flow()));
        assertThrows(IllegalStateException.class,()->TaskStateMachine.require(TaskStatus.SUCCESS,TaskStatus.RUNNING));
    }

    @Test void twoRootsRunInParallelAndBothMustCompleteBeforeJoin() throws Exception {
        try(var scheduler=new Scheduler(store,port)) {
            scheduler.submit(flow(task("A"),task("B"),task("C","A","B")));
            var a=next(); var b=next();
            assertNotEquals(a.key().workerId(),b.key().workerId());
            send(scheduler,a,Type.TASK_STARTED);
            send(scheduler,b,Type.TASK_STARTED);
            send(scheduler,a,Type.TASK_PROGRESS);
            assertEquals(TaskStatus.BLOCKED,store.tasks().find(a.key().executionId()).orElseThrow().status());
            send(scheduler,a,Type.TASK_STARTED);
            send(scheduler,a,Type.TASK_RESULT);
            awaitState(a,TaskStatus.SUCCESS);
            assertTrue(messages.isEmpty());
            send(scheduler,b,Type.TASK_RESULT);
            var c=next();
            assertEquals("C",c.task().taskId());
        }
    }

    @Test void timeoutWaitsForCancellationRetriesAndIgnoresLateResults() throws Exception {
        try(var scheduler=new Scheduler(store,port)) {
            var retry=new TaskDefinition("A","timeout",TaskType.SLEEP,List.of(),0,450,1,50,List.of(),Json.object());
            scheduler.submit(flow(retry,task("B","A")));
            var first=next();
            send(scheduler,first,Type.TASK_STARTED);
            assertEquals(first.key(),cancelled.poll(3,TimeUnit.SECONDS));
            assertTrue(messages.isEmpty());
            send(scheduler,first,Type.TASK_CANCELLED);
            var second=next();
            assertEquals(2,second.key().attempt());
            send(scheduler,second,Type.TASK_STARTED);
            send(scheduler,first,Type.TASK_RESULT);
            assertEquals(TaskStatus.RUNNING,store.tasks().find(first.key().executionId()).orElseThrow().status());
            send(scheduler,second,Type.TASK_RESULT);
            assertEquals("B",next().task().taskId());
            var attempt=store.attempts().find(first.key().executionId()+"/1").orElseThrow();
            assertEquals("Task timeout",attempt.error());
        }
    }

    @Test void workerLossRetriesOnAnotherWorkerAndFailureCancelsDependent() throws Exception {
        try(var scheduler=new Scheduler(store,port)) {
            var retry=new TaskDefinition("A","retry",TaskType.SLEEP,List.of(),0,5000,1,50,List.of(),Json.object());
            var run=scheduler.submit(flow(retry,task("B","A")));
            var first=next();
            workers.removeIf(node->node.id().equals(first.key().workerId()));
            scheduler.workerLost(first.key().workerId(),"Worker exited");
            var second=next();
            assertNotEquals(first.key().workerId(),second.key().workerId());
            send(scheduler,second,Type.TASK_STARTED);
            send(scheduler,second,Type.TASK_FAILED);
            awaitState(second,TaskStatus.FAILED);
            var child=transitions.poll(2,TimeUnit.SECONDS);
            assertNotNull(child);
            assertEquals("B",child.taskId());
            assertEquals(TaskStatus.CANCELLED,child.status());
            assertEquals(run.id(),child.workflowExecutionId());
        }
    }

    @Test void explicitCancellationUsesWorkerAcknowledgment() throws Exception {
        try(var scheduler=new Scheduler(store,port)) {
            var run=scheduler.submit(flow(task("A")));
            var first=next();
            scheduler.cancelRun(run.id());
            assertEquals(first.key(),cancelled.poll(3,TimeUnit.SECONDS));
            send(scheduler,first,Type.TASK_CANCELLED);
            awaitState(first,TaskStatus.CANCELLED);
        }
    }

    private static WorkerInfo worker(String id) { return new WorkerInfo(id,Role.WORKER,1,ProcessStatus.ONLINE,1,0,null,null,-1); }
    private static TaskDefinition task(String id,String... deps) {
        return new TaskDefinition(id,id,TaskType.SLEEP,List.of(deps),0,5000,0,50,List.of(),Json.object());
    }
    private static WorkflowDefinition flow(TaskDefinition... tasks) { return new WorkflowDefinition("test","test",List.of(tasks),Scheduling.FIFO); }
    private Dispatch next() throws InterruptedException {
        var message=messages.poll(3,TimeUnit.SECONDS);
        assertNotNull(message);
        return message;
    }
    private void awaitState(Dispatch attempt,TaskStatus status) throws InterruptedException {
        long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(4);
        while(System.nanoTime()<deadline) {
            var pending=transitions.poll(250,TimeUnit.MILLISECONDS);
            if(pending!=null&&pending.executionId().equals(attempt.key().executionId())&&pending.status()==status)return;
        }
        fail("Missing transition "+status);
    }
    private void send(Scheduler scheduler,Dispatch attempt,Type type) {
        scheduler.signal(type,new TaskSignal(attempt.key(),Json.tree(true),type==Type.TASK_FAILED?"Test failure":null));
    }
}
