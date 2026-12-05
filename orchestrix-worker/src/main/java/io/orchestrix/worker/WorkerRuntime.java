package io.orchestrix.worker;

import io.orchestrix.common.Json;
import io.orchestrix.resource.EdgeChaser;
import io.orchestrix.transport.NodeLink;
import java.net.InetSocketAddress;
import java.util.*;
import java.util.concurrent.*;
import static io.orchestrix.common.Models.*;
import static io.orchestrix.common.Protocol.*;

public final class WorkerRuntime implements NodeLink.Handler, AutoCloseable {
    private final String id;
    private final int shards;
    private final NodeLink link;
    private final ThreadPoolExecutor pool;
    private final ScheduledExecutorService leases = Executors.newSingleThreadScheduledExecutor();
    private final Map<AttemptKey, Execution> executions = new ConcurrentHashMap<>();
    private final EdgeChaser edgeChaser = new EdgeChaser();
    private final TaskHandlerRegistry handlers = new TaskHandlerRegistry();

    /** Starts a bounded Worker runtime. @param id worker identity @param address coordinator IPC @param slots parallel capacity @param shards resource count @param lease lease duration @param heartbeat heartbeat interval @param limit max frame bytes */
    public WorkerRuntime(String id, InetSocketAddress address, int slots, int shards, long lease, long heartbeat, int limit) throws Exception {
        this.id = id;
        this.shards = shards;
        pool = new ThreadPoolExecutor(slots, slots, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(slots));
        link = new NodeLink(id, address, Role.WORKER, slots, heartbeat, limit, this);
        leases.scheduleWithFixedDelay(this::renew, lease / 4, lease / 4, TimeUnit.MILLISECONDS);
    }

    private void accept(Dispatch dispatch) {
        if (!dispatch.key().workerId().equals(id)) return;
        Execution execution = new Execution(dispatch);
        if (executions.putIfAbsent(dispatch.key(), execution) != null) return;
        execution.signal(Type.TASK_ACCEPTED, null, null);
        try { pool.execute(execution::run); }
        catch (RejectedExecutionException e) {
            executions.remove(dispatch.key(), execution);
            execution.signal(Type.TASK_FAILED, null, "Worker capacity exhausted");
        }
    }

    @Override public void message(MessageEnvelope message) {
        var body = message.route().body();
        switch (message.type()) {
            case TASK_DISPATCH -> accept(Json.read(body, Dispatch.class));
            case TASK_CANCEL, DEADLOCK_RESOLVE -> {
                var key = Json.read(body, AttemptKey.class);
                Execution execution = executions.get(key);
                if (execution != null) execution.cancel("Requested by coordinator");
                else link.send(Type.TASK_CANCELLED, HUB, new TaskSignal(key, null, "Attempt already ended"));
            }
            case LOCK_WAIT, LOCK_REVOKED -> {
                var reply = Json.read(body, LockReply.class);
                if (reply.edge() != null) {
                    var execution = executions.get(reply.edge().waiter());
                    if (execution != null) execution.waitFor(reply.edge());
                } else if (reply.lock() != null) {
                    var execution = executions.get(reply.lock().owner());
                    if (execution != null && execution.owns(reply.lock())) execution.cancel("Lease revoked");
                }
            }
            case DETECT -> detect(body.path("runId").asText(null));
            case DEADLOCK_PROBE -> {
                var probe = Json.read(body, Probe.class);
                if (probe.path().isEmpty()) return;
                AttemptKey recipient = probe.path().getLast().owner();
                var execution = executions.get(recipient);
                if (execution == null) return;
                var step = edgeChaser.receive(probe, recipient, execution.waits(), System.nanoTime());
                step.outgoing().forEach(this::forward);
                if (!step.cycle().isEmpty()) link.send(Type.DEADLOCK_DETECTED, HUB, probe);
            }
            default -> {}
        }
    }

    /** Starts probe rounds for explicitly targeted attempts or regular automatic detection. @param runId target workflow run or null for unguided runs */
    private void detect(String runId) {
        for (Execution execution : executions.values()) {
            var dispatch = execution.dispatch;
            if (runId == null ? dispatch.guided() : !runId.equals(dispatch.runId())) continue;
            edgeChaser.start(execution.key(), execution.waits()).forEach(this::forward);
        }
    }

    private void forward(Probe probe) { link.send(Type.DEADLOCK_PROBE, probe.path().getLast().owner().workerId(), probe); }

    private void renew() { executions.values().forEach(Execution::renew); }

    @Override public void disconnected() { executions.values().forEach(execution -> execution.cancel("IPC session disconnected")); }
    @Override public int running() { return executions.size(); }

    /** Waits on the node shutdown signal. */
    public void awaitShutdown() throws InterruptedException { link.awaitShutdown(); }

    @Override public void close() {
        disconnected();
        leases.shutdownNow();
        pool.shutdownNow();
        link.close();
    }

    final class Execution {
        private final Dispatch dispatch;
        private final Map<String, ResourceLock> held = new ConcurrentHashMap<>();
        private final Map<String, WaitEdge> waiting = new HashMap<>();
        private final Set<String> requesting = new HashSet<>();
        private final Set<String> renewing = ConcurrentHashMap.newKeySet();
        private Phase phase = Phase.GROWING;
        private volatile String cancellation;
        private Thread runner;

        private Execution(Dispatch dispatch) { this.dispatch = dispatch; }
        AttemptKey key() { return dispatch.key(); }
        TaskDefinition task() { return dispatch.task(); }

        private void run() {
            synchronized (this) { runner = Thread.currentThread(); }
            Object result = null;
            String failure = null;
            try {
                if (cancellation != null) throw new InterruptedException(cancellation);
                signal(Type.TASK_STARTED, null, null);
                result = handlers.execute(this);
                for (ResourceLock lock : held.values())
                    ask(Type.LOCK_USE, resourceNode(lock.resourceId()), new LockRequest(key(), lock.resourceId(), lock.fencingToken()));
            } catch (Exception e) { failure = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage(); }
            synchronized (this) {
                runner = null;
                waiting.clear();
                executions.remove(key(), this);
                if (cancellation != null) signal(Type.TASK_CANCELLED, null, cancellation);
                else if (failure != null) signal(Type.TASK_FAILED, null, failure);
                else signal(Type.TASK_RESULT, result, null);
            }
        }

        private synchronized void cancel(String reason) {
            cancellation = reason;
            if (runner != null) runner.interrupt();
        }

        private synchronized void waitFor(WaitEdge edge) {
            if (!requesting.contains(edge.resourceId()) || cancellation != null) return;
            waiting.put(edge.resourceId(), edge);
            signal(Type.TASK_PROGRESS, edge, null);
        }

        private synchronized List<WaitEdge> waits() {
            return cancellation == null ? List.copyOf(waiting.values()) : List.of();
        }

        private void signal(Type type, Object result, String error) {
            link.send(type, HUB, new TaskSignal(key(), Json.tree(result), error));
        }

        /** Acquires an exclusive lease and records local wait edges while blocked. @param resource resource ID */
        void acquire(String resource) throws Exception {
            if (phase == Phase.SHRINKING) throw new IllegalStateException("2PL violation: cross-shard acquisition in SHRINKING phase");
            synchronized (this) { requesting.add(resource); }
            try {
                var body = ask(Type.LOCK_ACQUIRE, resourceNode(resource), new LockRequest(key(), resource, 0));
                held.put(resource, Json.read(body, LockReply.class).lock());
            } finally {
                synchronized (this) { waiting.remove(resource); requesting.remove(resource); }
            }
            signal(Type.TASK_STARTED, null, null);
        }

        /** Requests the entire AND wait set and resumes after every grant. @param resources declared resource IDs */
        void acquireAll(List<String> resources) throws Exception {
            if (phase == Phase.SHRINKING) throw new IllegalStateException("2PL violation: cross-shard acquisition in SHRINKING phase");
            var requests = new ArrayList<CompletableFuture<MessageEnvelope>>();
            var grants = new ArrayList<CompletableFuture<Void>>();
            for (String resource : new LinkedHashSet<>(resources)) {
                synchronized (this) { requesting.add(resource); }
                var future = link.request(Type.LOCK_ACQUIRE, resourceNode(resource), new LockRequest(key(), resource, 0), task().timeout() + 2000);
                requests.add(future);
                grants.add(future.thenAccept(response -> {
                    held.put(resource, Json.read(responseBody(response), LockReply.class).lock());
                    synchronized (this) { waiting.remove(resource); requesting.remove(resource); }
                }));
            }
            var complete = new CompletableFuture<Void>();
            CompletableFuture.allOf(grants.toArray(CompletableFuture[]::new)).whenComplete((unused, error) -> {
                if (error == null) complete.complete(null);
                else complete.completeExceptionally(error);
            });
            grants.forEach(grant -> grant.exceptionally(error -> { complete.completeExceptionally(error); return null; }));
            try { complete.get(); }
            catch (ExecutionException e) { throw new IllegalStateException(e.getCause().getMessage(), e.getCause()); }
            finally { requests.forEach(request -> request.cancel(false)); }
            signal(Type.TASK_STARTED, null, null);
        }

        /** Releases a fenced lease and starts the shrinking phase. @param resource held ID */
        void release(String resource) throws Exception {
            var lock = held.remove(resource);
            if (lock == null) throw new IllegalStateException("Attempt does not own " + resource);
            phase = Phase.SHRINKING;
            ask(Type.LOCK_RELEASE, resourceNode(resource), new LockRequest(key(), resource, lock.fencingToken()));
        }

        /** Synchronizes initial acquisitions in a deterministic lab scenario. @param participants barrier size */
        void barrier(int participants) throws Exception {
            ask(Type.BARRIER, HUB, Json.object().put("runId", dispatch.runId()).put("participants", participants)
                    .set("key", Json.tree(key())));
        }

        private com.fasterxml.jackson.databind.JsonNode ask(Type type, String destination, Object body) throws Exception {
            var pending = link.request(type, destination, body, task().timeout() + 2000);
            try {
                var response = pending.get();
                return responseBody(response);
            } catch (InterruptedException e) { pending.cancel(false); throw e; }
            catch (ExecutionException e) { throw new IllegalStateException(e.getCause().getMessage(), e.getCause()); }
        }

        private com.fasterxml.jackson.databind.JsonNode responseBody(MessageEnvelope response) {
            if (response.type() == Type.ERROR) throw new IllegalStateException(response.route().body().asText());
            return response.route().body();
        }

        private boolean owns(ResourceLock lock) {
            var local = held.get(lock.resourceId());
            return local != null && local.fencingToken() == lock.fencingToken();
        }

        private void renew() {
            if (cancellation != null) return;
            for (var lock : held.values()) {
                if (!renewing.add(lock.resourceId())) continue;
                link.request(Type.LOCK_RENEW, resourceNode(lock.resourceId()),
                        new LockRequest(key(), lock.resourceId(), lock.fencingToken()), 2500)
                        .whenComplete((response, error) -> {
                            renewing.remove(lock.resourceId());
                            if (owns(lock) && (error != null || response.type() == Type.ERROR)) cancel("Lease renewal failed");
                        });
            }
        }
    }

    private String resourceNode(String resource) {
        return io.orchestrix.common.ResourceRouting.node(resource, shards);
    }
}
