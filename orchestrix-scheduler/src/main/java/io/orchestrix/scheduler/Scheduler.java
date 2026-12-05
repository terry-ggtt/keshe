package io.orchestrix.scheduler;

import com.fasterxml.jackson.databind.JsonNode;
import io.orchestrix.common.StorageProvider;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import static io.orchestrix.common.Models.*;
import static io.orchestrix.common.Models.TaskStatus.*;
import static io.orchestrix.common.Protocol.Type;

public final class Scheduler implements AutoCloseable {
    public interface Port {
        List<WorkerInfo> workers();
        boolean dispatch(Dispatch dispatch);
        boolean cancel(AttemptKey key, boolean deadlock);
        void disconnect(String nodeId);
        CompletableFuture<Void> cleanup(AttemptKey key);
        void event(String name, TaskExecution task);
    }

    public record Active(TaskExecution task, TaskDefinition definition, AttemptKey key, boolean guided) {}
    private record End(TaskStatus status, boolean retry, String error, JsonNode result) {}
    private final StorageProvider store;
    private final Port port;
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
    private final Map<String, Run> runs = new LinkedHashMap<>();
    private final Map<String, Task> tasks = new HashMap<>();
    private final Map<String, Integer> load = new HashMap<>();
    private final PriorityQueue<Task> ready = new PriorityQueue<>(Comparator
            .comparingInt((Task task) -> task.run.definition.scheduling() == Scheduling.FIFO ? 0 : task.definition.priority()).reversed()
            .thenComparingLong(task -> task.order));
    private long order;
    private boolean closing;

    private static final class Run {
        final String id = UUID.randomUUID().toString();
        final Instant started = Instant.now();
        final WorkflowDefinition definition;
        final Dag dag;
        final boolean guided;
        final Map<String, Task> tasks = new LinkedHashMap<>();
        boolean cancelled;
        boolean complete;
        /** Creates run state. @param definition task specification @param dag validated graph @param guided whether the scenario advances manually */
        Run(WorkflowDefinition definition, Dag dag, boolean guided) {
            this.definition = definition;
            this.dag = dag;
            this.guided = guided;
        }
    }

    private static final class Task {
        final String id = UUID.randomUUID().toString();
        final Run run;
        final TaskDefinition definition;
        int remaining;
        long order;
        int attempt;
        TaskStatus status = PENDING;
        AttemptKey key;
        Instant started;
        Instant finished;
        JsonNode result;
        String error;
        End ending;
        ScheduledFuture<?> deadline;
        ScheduledFuture<?> cancelDeadline;
        boolean finalizing;
        Task(Run run, TaskDefinition definition) {
            this.run = run;
            this.definition = definition;
            this.remaining = definition.dependencies().size();
        }
        TaskExecution view() {
            return new TaskExecution(id, run.id, run.definition.id(), definition.taskId(), attempt, status,
                    key == null ? null : key.workerId(), started, finished, result, error);
        }
    }

    /** Restores audit records and starts the scheduler. @param store durable repositories @param port dispatch and cleanup adapters */
    public Scheduler(StorageProvider store, Port port) {
        this.store = store;
        this.port = port;
        store.transaction(database -> {
            for (var run : database.runs().list()) if ("RUNNING".equals(run.status()))
                database.runs().save(run.id(), new WorkflowExecution(run.id(), run.workflowId(), "INTERRUPTED", run.startedAt(), Instant.now()));
            for (var task : database.tasks().list()) if (!task.status().terminal())
                database.tasks().save(task.executionId(), new TaskExecution(task.executionId(), task.workflowExecutionId(), task.workflowId(),
                        task.taskId(), task.attempt(), CANCELLED, task.assignedWorkerId(), task.startedAt(), Instant.now(), null, "Coordinator restarted"));
            for (var attempt : database.attempts().list()) if (!attempt.status().terminal())
                database.attempts().save(attempt.key().executionId() + "/" + attempt.key().attempt(),
                        new TaskAttempt(attempt.key(), attempt.startedAt(), Instant.now(), CANCELLED, "Coordinator restarted"));
        });
    }

    /** Registers a validated workflow run and dispatches its roots. @param definition saved workflow @return persisted execution */
    public synchronized WorkflowExecution submit(WorkflowDefinition definition) {
        return submit(definition, false);
    }

    /** Starts a regular or guided experiment. @param definition workflow to dispatch @param guided pause at the experiment barrier and require targeted detection @return accepted run */
    public synchronized WorkflowExecution submit(WorkflowDefinition definition, boolean guided) {
        Run run = new Run(definition, Dag.parse(definition), guided);
        runs.put(run.id, run);
        var execution = new WorkflowExecution(run.id, definition.id(), "RUNNING", run.started, null);
        store.runs().save(run.id, execution);
        for (var entry : run.dag.tasks().entrySet()) {
            Task task = new Task(run, entry.getValue());
            run.tasks.put(entry.getKey(), task);
            tasks.put(task.id, task);
            persist(task, "TASK_CREATED");
            if (task.remaining == 0) enqueue(task);
        }
        pump();
        return execution;
    }

    /** Re-runs dispatch when a worker becomes available. */
    public synchronized void nodeReady() { pump(); }

    /** Processes an attempt-scoped worker event. @param type reported transition @param signal worker data */
    public synchronized void signal(Type type, TaskSignal signal) {
        Task task = current(signal.key());
        if (task == null || task.finalizing) return;
        switch (type) {
            case TASK_STARTED -> {
                if (task.ending == null && (task.status == DISPATCHED || task.status == BLOCKED))
                    transition(task, RUNNING, "TASK_STARTED");
            }
            case TASK_PROGRESS -> {
                if (task.ending == null && task.status == RUNNING) transition(task, BLOCKED, "TASK_BLOCKED");
            }
            case TASK_RESULT -> finish(task, new End(SUCCESS, false, null, signal.result()));
            case TASK_FAILED, TASK_CANCELLED -> finish(task, new End(FAILED, true, signal.error(), null));
            default -> {}
        }
    }

    /** Retires all active attempts on a disconnected worker. @param worker worker identity @param reason failure description */
    public synchronized void workerLost(String worker, String reason) {
        for (Task task : List.copyOf(tasks.values())) {
            if (active(task) && task.key.workerId().equals(worker)) finish(task, new End(FAILED, true, reason, null));
        }
    }

    /** Cancels active attempts that use a lost shard. @param shard lost resource process @param shards total shards */
    public synchronized void resourceLost(String shard, int shards) {
        for (Task task : List.copyOf(tasks.values())) {
            if (active(task) && task.definition.requiredResources().stream()
                    .anyMatch(resource -> io.orchestrix.common.ResourceRouting.node(resource, shards).equals(shard)))
                requestEnd(task, new End(FAILED, true, "Resource node disconnected: " + shard, null), false);
        }
    }

    /** Looks up an attempt eligible to send work or receive a recovery request. @param key full identity @return current active attempt */
    public synchronized Optional<Active> find(AttemptKey key) {
        var task = current(key);
        return task == null || task.ending != null || task.finalizing ? Optional.empty()
                : Optional.of(new Active(task.view(), task.definition, key, task.run.guided));
    }

    /** Serializes dispatch of an attempt-scoped operation against cancellation. @param key attempt @param action admitted operation @return admission result */
    public synchronized boolean admit(AttemptKey key, java.util.function.Consumer<Active> action) {
        var active = find(key);
        active.ifPresent(action);
        return active.isPresent();
    }

    /** Cancels a currently executing task to resolve a validated cycle. @param key victim identity @return whether cancellation was started */
    public synchronized boolean resolve(AttemptKey key) {
        Task task = current(key);
        if (task == null || task.status != BLOCKED || task.ending != null || task.finalizing) return false;
        requestEnd(task, new End(FAILED, true, "Deadlock victim", null), true);
        return true;
    }

    /** Cancels a task and eventually its dependents. @param id task execution ID */
    public synchronized void cancelTask(String id) {
        Task task = tasks.get(id);
        if (task == null) throw new NoSuchElementException("Task not active: " + id);
        cancel(task);
        updateRun(task.run);
    }

    /** Cancels matching active runs. @param id workflow or execution ID */
    public synchronized void cancelRun(String id) {
        var matching = runs.values().stream().filter(run -> run.id.equals(id) || run.definition.id().equals(id)).toList();
        if (matching.isEmpty()) throw new NoSuchElementException("Run not active: " + id);
        for (var run : matching) {
            run.cancelled = true;
            run.tasks.values().forEach(this::cancel);
            updateRun(run);
        }
    }

    /** Cancels all live runs while preserving audit records. */
    public synchronized void cancelAll() { List.copyOf(runs.keySet()).forEach(this::cancelRun); }

    /** Returns whether all workflow runs have settled. @return true when no runs remain */
    public synchronized boolean idle() { return runs.isEmpty(); }

    private void cancel(Task task) {
        if (task.status.terminal()) return;
        if (active(task)) requestEnd(task, new End(CANCELLED, false, "Cancelled", null), false);
        else {
            ready.remove(task);
            transition(task, CANCELLED, "TASK_CANCELLED");
            cancelDescendants(task);
        }
    }

    private void enqueue(Task task) {
        transition(task, READY, "TASK_READY");
        task.order = ++order;
        ready.add(task);
    }

    private void pump() {
        if (closing || ready.isEmpty()) return;
        List<Task> parked = new ArrayList<>();
        while (!ready.isEmpty()) {
            Task task = ready.remove();
            String affinity = task.definition.payload().path("worker").asText("");
            var worker = port.workers().stream()
                    .filter(node -> affinity.isEmpty() || affinity.equals(node.id()))
                    .filter(node -> load.getOrDefault(node.id(), 0) < node.capacity())
                    .min(Comparator.comparingInt((WorkerInfo node) -> load.getOrDefault(node.id(), 0)).thenComparing(WorkerInfo::id));
            if (worker.isEmpty()) { parked.add(task); continue; }
            String workerId = worker.get().id();
            load.merge(workerId, 1, Integer::sum);
            task.key = new AttemptKey(task.id, ++task.attempt, workerId);
            task.started = Instant.now();
            task.finished = null;
            task.error = null;
            transition(task, DISPATCHED, "TASK_DISPATCHED");
            AttemptKey key = task.key;
            task.deadline = timer.schedule(() -> timeout(key), task.definition.timeout(), TimeUnit.MILLISECONDS);
            if (!port.dispatch(new Dispatch(key, task.run.id, task.run.definition.id(), task.definition, task.run.guided)))
                finish(task, new End(FAILED, true, "Worker unavailable at dispatch", null));
        }
        ready.addAll(parked);
    }

    private synchronized void timeout(AttemptKey key) {
        Task task = current(key);
        if (task != null && task.ending == null && !task.finalizing)
            requestEnd(task, new End(FAILED, true, "Task timeout", null), false);
    }

    private void requestEnd(Task task, End end, boolean deadlock) {
        if (task.finalizing) {
            if (end.status == CANCELLED) task.ending = end;
            return;
        }
        if (task.ending != null) {
            if (end.status == CANCELLED) task.ending = end;
            return;
        }
        task.ending = end;
        if (!port.cancel(task.key, deadlock)) { port.disconnect(task.key.workerId()); finish(task, end); return; }
        AttemptKey key = task.key;
        task.cancelDeadline = timer.schedule(() -> cancelExpired(key), 2500, TimeUnit.MILLISECONDS);
    }

    private synchronized void cancelExpired(AttemptKey key) {
        Task task = current(key);
        if (task != null && !task.finalizing) {
            port.disconnect(key.workerId());
            finish(task, task.ending);
        }
    }

    private void finish(Task task, End fallback) {
        if (task.finalizing) return;
        task.finalizing = true;
        if (task.ending == null) task.ending = fallback;
        if (task.deadline != null) task.deadline.cancel(false);
        if (task.cancelDeadline != null) task.cancelDeadline.cancel(false);
        var key = task.key;
        port.cleanup(key).whenComplete((unused, failure) -> {
            if (!timer.isShutdown()) timer.execute(() -> settled(key, failure));
        });
    }

    private synchronized void settled(AttemptKey key, Throwable cleanupFailure) {
        Task task = current(key);
        if (task == null) return;
        var end = task.ending;
        if (cleanupFailure != null) {
            if (end.status == SUCCESS) end = new End(FAILED, true, "Lock cleanup failed", null);
            else if ("Deadlock victim".equals(end.error)) end = new End(end.status, end.retry, "Deadlock victim; lock cleanup unconfirmed", null);
        }
        task.error = end.error;
        task.finished = Instant.now();
        task.result = end.result;
        load.compute(key.workerId(), (id, count) -> count == null || count <= 1 ? null : count - 1);
        boolean retry = end.retry && task.attempt <= task.definition.maxRetries() && !task.run.cancelled && !closing;
        final End outcome = end;
        store.transaction(database -> {
            database.attempts().save(task.id + "/" + key.attempt(), new TaskAttempt(key, task.started, task.finished, outcome.status, outcome.error));
            transition(task, retry ? RETRY_WAIT : outcome.status, retry ? "TASK_RETRY"
                    : outcome.status == SUCCESS ? "TASK_COMPLETED" : "TASK_" + outcome.status);
        });
        task.finalizing = false;
        task.ending = null;
        if (retry) {
            long delay = Math.min(60_000L, task.definition.retryInterval() * (1L << Math.min(10, task.attempt - 1)));
            timer.schedule(() -> retry(task), delay, TimeUnit.MILLISECONDS);
        } else if (end.status == SUCCESS) {
            for (String nextId : task.run.dag.successors().get(task.definition.taskId())) {
                Task next = task.run.tasks.get(nextId);
                if (--next.remaining == 0 && next.status == PENDING) enqueue(next);
            }
        } else cancelDescendants(task);
        updateRun(task.run);
        pump();
    }

    private synchronized void retry(Task task) {
        if (task.status == RETRY_WAIT && !closing) { enqueue(task); pump(); }
    }

    private void cancelDescendants(Task source) {
        for (String id : source.run.dag.successors().get(source.definition.taskId())) {
            Task child = source.run.tasks.get(id);
            if (!child.status.terminal()) cancel(child);
        }
    }

    private void updateRun(Run run) {
        if (run.complete || run.tasks.values().stream().anyMatch(task -> !task.status.terminal())) return;
        run.complete = true;
        String status = run.cancelled ? "CANCELLED" : run.tasks.values().stream().anyMatch(task -> task.status == FAILED) ? "FAILED"
                : run.tasks.values().stream().anyMatch(task -> task.status == CANCELLED) ? "CANCELLED" : "SUCCESS";
        store.runs().save(run.id, new WorkflowExecution(run.id, run.definition.id(), status, run.started, Instant.now()));
        runs.remove(run.id);
        run.tasks.values().forEach(task -> tasks.remove(task.id));
    }

    private Task current(AttemptKey key) {
        Task task = key == null ? null : tasks.get(key.executionId());
        return task != null && key.equals(task.key) && active(task) ? task : null;
    }

    private boolean active(Task task) { return task.status == DISPATCHED || task.status == RUNNING || task.status == BLOCKED; }

    private void transition(Task task, TaskStatus state, String event) {
        TaskStateMachine.require(task.status, state);
        task.status = state;
        if (state.terminal() && task.finished == null) task.finished = Instant.now();
        persist(task, event);
    }

    private void persist(Task task, String event) {
        store.tasks().save(task.id, task.view());
        if (event.equals("TASK_DISPATCHED") || event.equals("TASK_STARTED") || event.equals("TASK_BLOCKED"))
            store.attempts().save(task.id + "/" + task.attempt, new TaskAttempt(task.key, task.started, null, task.status, null));
        port.event(event, task.view());
    }

    @Override public synchronized void close() { closing = true; timer.shutdownNow(); }
}
