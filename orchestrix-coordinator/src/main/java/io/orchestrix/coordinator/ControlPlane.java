package io.orchestrix.coordinator;

import io.orchestrix.common.*;
import io.orchestrix.resource.VictimPolicy;
import io.orchestrix.scheduler.Scheduler;
import io.orchestrix.transport.NioReactor;
import jakarta.annotation.PreDestroy;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import static io.orchestrix.common.Models.*;
import static io.orchestrix.common.Protocol.*;

@Component
public final class ControlPlane implements NioReactor.Listener, Scheduler.Port, ProcessManager.Port {
    public record EdgeValidation(String resourceId, String shardId, String waiterWorker, String ownerWorker,
                                 long generation, boolean round1, boolean round2, long round1Micros, long round2Micros) {}
    public record CandidateAudit(AttemptKey key, String taskId, int priority, int locks, long runtimeMillis,
                                 long retryCost, boolean selected, String reason) {}
    public record DecisionAudit(String detectionId, Instant verifiedAt, List<EdgeValidation> validations,
                                List<CandidateAudit> candidates, AttemptKey selectedVictim, long verifyMicros) {}
    private record TimedCheck(boolean valid, long micros) {}
    private record VerifyOutcome(boolean valid, List<EdgeValidation> validations, long totalMicros) {}
    private record Peer(NioReactor.Connection connection, Registration registration, long heartbeat) {}
    private record Rendezvous(AttemptKey key, MessageEnvelope message) {}
    private final Map<String, Peer> peers = new ConcurrentHashMap<>();
    private final Map<NioReactor.Connection, String> identities = new ConcurrentHashMap<>();
    private final Map<String, List<ResourceInfo>> shards = new ConcurrentHashMap<>();
    private final Map<AttemptKey, Phase> phases = new ConcurrentHashMap<>();
    private final Map<String, List<Rendezvous>> barriers = new ConcurrentHashMap<>();
    private final Set<String> presentationBarriers = new HashSet<>();
    private final Set<String> completedBarriers = ConcurrentHashMap.newKeySet();
    private final Map<String, DeadlockEvent> recovering = new ConcurrentHashMap<>();
    private final Map<String, DecisionAudit> decisions = new ConcurrentHashMap<>();
    private final Set<String> seenCycles = ConcurrentHashMap.newKeySet();
    private final ScheduledExecutorService maintenance = Executors.newSingleThreadScheduledExecutor();
    private final JdbcStorage store;
    private final EventStream events;
    private final Settings config;
    private final NioReactor reactor;
    private final Scheduler scheduler;
    private final ProcessManager processes;
    private final Instant started = Instant.now();
    private final AtomicBoolean autoDetect = new AtomicBoolean(true);
    private final AtomicBoolean autoResolve = new AtomicBoolean(true);
    private volatile boolean closing;

    /** Connects the persistent control plane to independent JVM processes. @param config node settings @param store database @param events real-time event publisher */
    public ControlPlane(Settings config, JdbcStorage store, EventStream events) throws IOException {
        this.config = config;
        this.store = store;
        this.events = events;
        for (var record : store.deadlocks().list()) if (Set.of("DETECTED", "RESOLVING").contains(record.status()))
            store.deadlocks().save(record.id(), withStatus(record, "STALE"));
        for (var envelope : store.events().list()) if ("DEADLOCK_VERIFIED".equals(envelope.eventType())) {
            try { var audit = Json.read(envelope.payload(), DecisionAudit.class); decisions.put(audit.detectionId(), audit); }
            catch (RuntimeException ignored) {}
        }
        scheduler = new Scheduler(store, this);
        reactor = new NioReactor(new InetSocketAddress(config.ipcHost(), config.ipcPort()), true, config.maxPayload(), this);
        processes = new ProcessManager(config, reactor.port(), store, this);
        maintenance.scheduleWithFixedDelay(this::tick, 600, 450, TimeUnit.MILLISECONDS);
    }

    @EventListener(ApplicationReadyEvent.class) public void launch() { if (config.autostart()) processes.startAll(); }

    public Scheduler scheduler() { return scheduler; }
    public ProcessManager processes() { return processes; }
    public int ipcPort() { return reactor.port(); }

    /** Lists live process information, including the coordinator. @return actual JVM nodes */
    public List<WorkerInfo> nodes() {
        List<WorkerInfo> nodes = new ArrayList<>();
        var self = ProcessHandle.current();
        nodes.add(new WorkerInfo(HUB, Role.COORDINATOR, self.pid(), ProcessStatus.ONLINE, 0, 0, started, Instant.now(),
                self.info().totalCpuDuration().map(Duration::toMillis).orElse(-1L)));
        nodes.addAll(processes.list());
        return nodes;
    }

    /** Copies the current live snapshots. @return resources from registered shards */
    public List<ResourceInfo> resources() {
        return shards.values().stream().flatMap(Collection::stream).sorted(Comparator.comparing(ResourceInfo::resourceId)).toList();
    }

    public Map<AttemptKey, Phase> phases() { return Map.copyOf(phases); }
    public Map<String, DecisionAudit> decisions() { return Map.copyOf(decisions); }
    public Map<String, Boolean> detectionConfig() { return Map.of("autoDetect", autoDetect.get(), "autoResolve", autoResolve.get()); }

    /** Updates experiment switches. @param detect periodic detection @param resolve automatic victim cancellation */
    public void detectionConfig(Boolean detect, Boolean resolve) {
        if (detect != null) autoDetect.set(detect);
        if (resolve != null) autoResolve.set(resolve);
    }

    /** Asks Workers to originate rounds for a run or for regular blocked attempts. @param runId target run, or null for regular runs */
    public void detect(String runId) {
        if (runId != null && store.runs().find(runId).filter(run -> "RUNNING".equals(run.status())).isEmpty())
            throw new NoSuchElementException("Run is not active: " + runId);
        var body = Json.object();
        if (runId != null) body.put("runId", runId);
        workers().forEach(worker -> emit(Type.DETECT, worker.id(), body));
    }

    /** Releases a guided run's barrier after all initial acquisitions finish. @param runId active guided run */
    public void advancePresentation(String runId) {
        synchronized (barriers) {
            if (completedBarriers.contains(runId)) return;
            if (!presentationBarriers.remove(runId)) throw new IllegalArgumentException("Workers are still acquiring their initial locks");
            releaseBarrier(runId, barriers.get(runId));
            events.publish("DEMO_BARRIER_RELEASED", HUB, null, null, null, Map.of("runId", runId));
        }
    }

    /** Acknowledges each participant so it can request the second lock. @param runId workflow run @param waiting participants at the barrier */
    private void releaseBarrier(String runId, List<Rendezvous> waiting) {
        barriers.remove(runId);
        completedBarriers.add(runId);
        waiting.forEach(entry -> deliver(entry.message.reply(Type.BARRIER, true)));
    }

    @Override public void connected(NioReactor.Connection connection) {}

    @Override public void received(NioReactor.Connection connection, MessageEnvelope message) {
        if (closing && message.type() == Type.REGISTER) { connection.disconnect("Coordinator shutting down"); return; }
        var route = message.route();
        String registered = identities.get(connection);
        if (registered == null) {
            if (message.type() == Type.REGISTER) register(connection, message);
            else connection.disconnect("Registration required");
            return;
        }
        var peer = peers.get(registered);
        if (!registered.equals(route.source()) || peer == null || peer.connection != connection) {
            connection.disconnect("Invalid sender");
            return;
        }
        if (message.type() != Type.HEARTBEAT && message.type() != Type.LOCK_SNAPSHOT) trace(message);
        if (!HUB.equals(route.target())) {
            try { relay(peer.registration.role(), message); }
            catch (RuntimeException e) { error(message, e.getMessage()); }
            return;
        }
        switch (message.type()) {
            case HEARTBEAT -> {
                peers.replace(registered, peer, new Peer(connection, peer.registration, System.nanoTime()));
                processes.network(registered, ProcessStatus.ONLINE, route.body().path("running").asInt(),
                        route.body().path("cpuMillis").asLong(-1), null);
                connection.send(message.reply(Type.HEARTBEAT_ACK, true));
            }
            case TASK_ACCEPTED, TASK_STARTED, TASK_PROGRESS, TASK_RESULT, TASK_FAILED, TASK_CANCELLED -> {
                if (peer.registration.role() != Role.WORKER) return;
                var signal = Json.read(route.body(), TaskSignal.class);
                if (registered.equals(signal.key().workerId())) scheduler.signal(message.type(), signal);
            }
            case LOCK_SNAPSHOT -> {
                if (peer.registration.role() != Role.RESOURCE) return;
                List<ResourceInfo> snapshot = new ArrayList<>();
                route.body().forEach(row -> snapshot.add(Json.read(row, ResourceInfo.class)));
                var before = shards.put(registered, List.copyOf(snapshot));
                if (!snapshot.equals(before)) {
                    for (var row : snapshot) store.resources().save(row.resourceId(), row);
                    events.publish("RESOURCE_SNAPSHOT", registered, HUB, null, null, snapshot);
                }
            }
            case BARRIER -> acceptBarrier(message);
            case DEADLOCK_DETECTED -> {
                var probe = Json.read(route.body(), Probe.class);
                if (peer.registration.role() == Role.WORKER && registered.equals(probe.initiator().workerId()))
                    candidate(probe);
            }
            default -> {}
        }
    }

    private void register(NioReactor.Connection connection, MessageEnvelope message) {
        var registration = Json.read(message.route().body(), Registration.class);
        String id = message.route().source();
        if (!HUB.equals(message.route().target()) || !processes.owns(id, registration)) {
            connection.disconnect("Unmanaged node");
            return;
        }
        Peer previous = peers.get(id);
        if (previous != null && previous.connection != connection) {
            previous.connection.disconnect("Superseded connection");
            connection.disconnect("Waiting for previous session to close");
            return;
        }
        peers.put(id, new Peer(connection, registration, System.nanoTime()));
        identities.put(connection, id);
        trace(message);
        var ack = message.reply(Type.REGISTER_ACK, true);
        connection.send(ack);
        trace(ack);
        processes.network(id, ProcessStatus.ONLINE, 0, -1, "NODE_REGISTERED");
        scheduler.nodeReady();
    }

    private void relay(Role role, MessageEnvelope message) {
        var route = message.route();
        switch (message.type()) {
            case LOCK_ACQUIRE, LOCK_USE, LOCK_RELEASE, LOCK_RENEW -> {
                if (role == Role.RESOURCE && (message.flags() & RESPONSE) != 0) {
                    deliver(message);
                    if (message.type() == Type.LOCK_RELEASE)
                        events.publish("RESOURCE_RELEASED", route.source(), route.target(), null, null, route.body());
                    return;
                }
                if (role != Role.WORKER) return;
                var request = Json.read(route.body(), LockRequest.class);
                if (!route.source().equals(request.key().workerId())
                        || !route.target().equals(ResourceRouting.node(request.resourceId(), config.resourceNodes()))) return;
                boolean active = scheduler.admit(request.key(), attempt -> {
                    if (!attempt.definition().requiredResources().contains(request.resourceId()))
                        throw new IllegalStateException("Resource outside task declaration");
                    if (message.type() == Type.LOCK_ACQUIRE) {
                        if (phases.putIfAbsent(request.key(), Phase.GROWING) == Phase.SHRINKING)
                            throw new IllegalStateException("2PL violation: acquiring in SHRINKING phase");
                    } else if (message.type() == Type.LOCK_RELEASE) phases.put(request.key(), Phase.SHRINKING);
                    if (!deliver(message)) error(message, "Resource node unavailable");
                });
                if (!active) error(message, "Attempt is no longer active");
            }
            case LOCK_GRANTED, LOCK_WAIT, LOCK_REVOKED, ERROR -> {
                if (role != Role.RESOURCE) return;
                deliver(message);
                if (message.type() != Type.ERROR) {
                    LockReply reply = Json.read(route.body(), LockReply.class);
                    String name = message.type() == Type.LOCK_WAIT ? "RESOURCE_WAITING"
                            : message.type() == Type.LOCK_GRANTED ? "RESOURCE_ACQUIRED" : "RESOURCE_RELEASED";
                    var key = reply.lock() != null ? reply.lock().owner() : reply.edge().waiter();
                    events.publish(name, route.source(), route.target(), null, key.executionId(), reply);
                }
            }
            case DEADLOCK_PROBE -> {
                if (role != Role.WORKER) return;
                var probe = Json.read(route.body(), Probe.class);
                if (probe.path().isEmpty()) return;
                var last = probe.path().getLast();
                if (last.waiter().workerId().equals(route.source()) && last.owner().workerId().equals(route.target()) && deliver(message))
                    events.publish("PROBE_SENT", route.source(), route.target(), null, last.waiter().executionId(), probe);
            }
            default -> {}
        }
    }

    private void acceptBarrier(MessageEnvelope message) {
        var body = message.route().body();
        var key = Json.read(body.path("key"), AttemptKey.class);
        String run = body.path("runId").asText();
        int size = body.path("participants").asInt();
        if (!message.route().source().equals(key.workerId()) || size < 2 || size > config.workers()) {
            error(message, "Invalid barrier request");
            return;
        }
        if (!scheduler.admit(key, active -> {
            if (!run.equals(active.task().workflowExecutionId())) { error(message, "Invalid barrier run"); return; }
            synchronized (barriers) {
                if (completedBarriers.contains(run)) { deliver(message.reply(Type.BARRIER, true)); return; }
                var waiting = barriers.computeIfAbsent(run, id -> new ArrayList<>());
                if (waiting.stream().noneMatch(entry -> entry.key.equals(key))) waiting.add(new Rendezvous(key, message));
                if (waiting.size() == size) {
                    if (!active.guided()) releaseBarrier(run, waiting);
                    else if (presentationBarriers.add(run))
                        events.publish("DEMO_BARRIER_READY", HUB, null, active.task().workflowId(), null, Map.of("runId", run, "participants", size));
                }
            }
        })) error(message, "Inactive barrier attempt");
    }

    @Override public void disconnected(NioReactor.Connection connection, String reason) {
        String id = identities.remove(connection);
        if (id == null) return;
        Peer peer = peers.get(id);
        if (peer == null || peer.connection != connection || !peers.remove(id, peer)) return;
        processes.network(id, ProcessStatus.OFFLINE, 0, -1, "NODE_DISCONNECTED");
        events.publish("IPC_DISCONNECTED", id, HUB, null, null, reason);
        if (peer.registration.role() == Role.WORKER) scheduler.workerLost(id, reason);
        else {
            shards.remove(id);
            scheduler.resourceLost(id, config.resourceNodes());
        }
    }

    private void tick() {
        try {
            long now = System.nanoTime();
            peers.forEach((id, peer) -> {
                long elapsed = (now - peer.heartbeat) / 1_000_000;
                if (elapsed > config.heartbeatTimeout()) {
                    processes.network(id, ProcessStatus.SUSPECTED, 0, -1, "NODE_STATUS_CHANGED");
                    peer.connection.disconnect("Heartbeat expired");
                }
            });
            if (autoDetect.get() && resources().stream().anyMatch(resource -> !resource.edges().isEmpty())) detect(null);
        } catch (RuntimeException e) { org.slf4j.LoggerFactory.getLogger("orchestrix.coordinator").warn("Maintenance tick failed", e); }
    }

    private boolean deliver(MessageEnvelope message) {
        var peer = peers.get(message.route().target());
        return peer != null && peer.connection.send(message);
    }

    private boolean emit(Type type, String node, Object body) {
        var message = MessageEnvelope.send(type, HUB, node, body);
        boolean delivered = deliver(message);
        if (delivered) trace(message);
        return delivered;
    }

    private CompletableFuture<MessageEnvelope> request(Type type, String node, Object body) {
        var peer = peers.get(node);
        if (peer == null) return CompletableFuture.failedFuture(new IOException("Node offline: " + node));
        var message = MessageEnvelope.send(type, HUB, node, body);
        trace(message);
        return peer.connection.request(message, 1500).thenApply(reply -> {
            trace(reply);
            if (reply.type() == Type.ERROR) throw new CompletionException(new IOException(reply.route().body().asText()));
            return reply;
        });
    }

    private void trace(MessageEnvelope message) {
        var route = message.route();
        var payload = Json.object().put("messageId", message.requestId().toString()).put("sequence", message.sequence())
                .set("body", route.body());
        String task = route.body().path("key").path("executionId").asText(null);
        events.publish("IPC_" + message.type().name(), route.source(), route.target(), null, task, payload);
    }

    private void error(MessageEnvelope message, String reason) {
        var response = new MessageEnvelope(Type.ERROR, RESPONSE, message.requestId(), 0,
                new Route(HUB, message.route().source(), Json.tree(reason)));
        deliver(response);
        trace(response);
    }

    @Override public List<WorkerInfo> workers() {
        return processes.list().stream().filter(node -> node.role() == Role.WORKER && node.status() == ProcessStatus.ONLINE
                && peers.containsKey(node.id())).toList();
    }

    @Override public boolean dispatch(Dispatch dispatch) { return emit(Type.TASK_DISPATCH, dispatch.key().workerId(), dispatch); }
    @Override public boolean cancel(AttemptKey key, boolean deadlock) {
        return emit(deadlock ? Type.DEADLOCK_RESOLVE : Type.TASK_CANCEL, key.workerId(), key);
    }
    @Override public void disconnect(String nodeId) {
        var peer = peers.get(nodeId);
        if (peer != null) peer.connection.disconnect("Attempt cancellation grace expired");
    }

    @Override public CompletableFuture<Void> cleanup(AttemptKey key) {
        phases.remove(key);
        synchronized (barriers) {
            barriers.forEach((runId, waiting) -> {
                if (waiting.removeIf(entry -> entry.key.equals(key))) presentationBarriers.remove(runId);
            });
            barriers.values().removeIf(List::isEmpty);
        }
        var body = Json.object().put("worker", key.workerId()).set("key", Json.tree(key));
        var pending = peers.entrySet().stream().filter(entry -> entry.getValue().registration.role() == Role.RESOURCE)
                .map(entry -> request(Type.LOCK_RELEASE_ALL, entry.getKey(), body).whenComplete((response, failure) -> {
                    if (failure != null) entry.getValue().connection.disconnect("Lock cleanup could not be confirmed");
                })).toArray(CompletableFuture[]::new);
        return CompletableFuture.allOf(pending).thenRun(() -> {
            if (pending.length > 0) events.publish("RESOURCE_CLEANUP", HUB, null, null, key.executionId(), key);
        });
    }

    @Override public void event(String name, TaskExecution task) {
        events.publish(name, HUB, task.assignedWorkerId(), task.workflowId(), task.taskId(), task);
        if (task.status().terminal() || task.status() == TaskStatus.RETRY_WAIT) {
            var event = recovering.remove(task.executionId() + "/" + task.attempt());
            if (event != null) {
                var resolved = withStatus(event, "Deadlock victim".equals(task.error()) ? "RESOLVED" : "STALE");
                store.deadlocks().save(resolved.id(), resolved);
                events.publish("RESOLVED".equals(resolved.status()) ? "DEADLOCK_RESOLVED" : "DEADLOCK_STALE",
                        HUB, task.assignedWorkerId(), task.workflowId(), task.taskId(), resolved);
            }
        }
    }

    @Override public CompletableFuture<?> stop(String id) { return request(Type.NODE_SHUTDOWN, id, true); }

    @Override public void update(WorkerInfo info, String event) {
        store.workers().save(info.id(), info);
        events.publish(event, info.id(), HUB, null, null, info);
    }

    private void candidate(Probe probe) {
        List<WaitEdge> path = probe.path();
        if (path.size() < 2 || path.size() > 128 || !path.getFirst().waiter().equals(probe.initiator())
                || !path.getLast().owner().equals(probe.initiator())) return;
        var unique = new HashSet<AttemptKey>();
        for (int i = 0; i < path.size(); i++) {
            var edge = path.get(i);
            if (!unique.add(edge.waiter()) || !edge.owner().equals(path.get((i + 1) % path.size()).waiter())) return;
        }
        String signature = path.stream().map(edge -> edge.waiter().executionId() + "/" + edge.waiter().attempt() + "@" + edge.generation())
                .sorted().reduce((a, b) -> a + ";" + b).orElseThrow();
        if (!seenCycles.add(signature)) return;
        maintenance.schedule(() -> seenCycles.remove(signature), 20, TimeUnit.SECONDS);
        auditVerify(path).thenAcceptAsync(outcome -> {
            if (!outcome.valid()) { seenCycles.remove(signature); return; }
            var candidates = new ArrayList<VictimPolicy.Candidate>();
            var taskIds = new LinkedHashMap<AttemptKey, String>();
            boolean guided = false;
            for (var edge : path) {
                var active = scheduler.find(edge.waiter()).orElse(null);
                if (active == null || active.task().status() != TaskStatus.BLOCKED) { seenCycles.remove(signature); return; }
                guided |= active.guided();
                int held = (int) resources().stream().filter(resource -> resource.lock() != null
                        && resource.lock().owner().equals(edge.waiter())).count();
                taskIds.put(edge.waiter(), active.task().taskId());
                candidates.add(new VictimPolicy.Candidate(edge.waiter(), active.definition().priority(), held,
                        Duration.between(active.task().startedAt(), Instant.now()).toMillis(),
                        active.definition().retryInterval() * (1L << Math.min(10, active.key().attempt() - 1))));
            }
            var chosen = new VictimPolicy().choose(candidates);
            var id = probe.detectionId().toString();
            var audit = buildDecisionAudit(id, outcome, candidates, taskIds, chosen);
            decisions.put(id, audit);
            var event = new DeadlockEvent(id, Instant.now(), path, chosen, "DETECTED");
            store.deadlocks().save(event.id(), event);
            events.publish("DEADLOCK_VERIFIED", HUB, chosen.workerId(), null, chosen.executionId(), audit);
            events.publish("DEADLOCK_DETECTED", HUB, event.victim().workerId(), null, event.victim().executionId(), event);
            if (!guided && autoResolve.get()) resolve(event.id());
        }, maintenance);
    }

    private DecisionAudit buildDecisionAudit(String id, VerifyOutcome outcome, List<VictimPolicy.Candidate> candidates,
                                             Map<AttemptKey, String> taskIds, AttemptKey chosen) {
        var order = Comparator.comparingInt(VictimPolicy.Candidate::priority).thenComparingInt(VictimPolicy.Candidate::locks)
                .thenComparingLong(VictimPolicy.Candidate::runtimeMillis).thenComparingLong(VictimPolicy.Candidate::retryCost)
                .thenComparing(candidate -> candidate.key().executionId());
        var sorted = candidates.stream().sorted(order).toList();
        var winner = sorted.getFirst();
        var runnerUp = sorted.size() > 1 ? sorted.get(1) : winner;
        var audits = sorted.stream().map(c -> {
            boolean selected = c.key().equals(chosen);
            String reason = selected ? explainSelected(c, runnerUp) : explainProtected(c, winner);
            return new CandidateAudit(c.key(), taskIds.getOrDefault(c.key(), c.key().executionId()),
                    c.priority(), c.locks(), c.runtimeMillis(), c.retryCost(), selected, reason);
        }).toList();
        return new DecisionAudit(id, Instant.now(), outcome.validations(), audits, chosen, outcome.totalMicros());
    }

    private String explainSelected(VictimPolicy.Candidate c, VictimPolicy.Candidate next) {
        if (c == next) return "唯一阻塞候选";
        if (c.priority() < next.priority()) return "优先级最低 (" + c.priority() + " < " + next.priority() + ")，优先回滚";
        if (c.locks() < next.locks()) return "同优先级下持锁最少 (" + c.locks() + " < " + next.locks() + ")，释放代价最小";
        if (c.runtimeMillis() < next.runtimeMillis()) return "已运行时间最短 (" + c.runtimeMillis() + " ms < " + next.runtimeMillis() + " ms)，损失进度最少";
        if (c.retryCost() < next.retryCost()) return "退避重试开销最小 (" + c.retryCost() + " ms)";
        return "各项代价打平，按 ExecutionId 字典序确定性裁决";
    }

    private String explainProtected(VictimPolicy.Candidate c, VictimPolicy.Candidate winner) {
        if (c.priority() > winner.priority()) return "优先级更高 (" + c.priority() + " > " + winner.priority() + ")，予以保留";
        if (c.locks() > winner.locks()) return "持锁更多 (" + c.locks() + " > " + winner.locks() + ")，避免大范围回滚";
        if (c.runtimeMillis() > winner.runtimeMillis()) return "已投入执行更久 (" + c.runtimeMillis() + " ms)，保留已有进度";
        return "综合回滚代价高于受害任务，予以保留";
    }

    private CompletableFuture<Boolean> verify(List<WaitEdge> path) {
        return auditVerify(path).thenApply(VerifyOutcome::valid);
    }

    private CompletableFuture<VerifyOutcome> auditVerify(List<WaitEdge> path) {
        long start = System.nanoTime();
        return collectTimed(path).thenCompose(round1 -> {
            if (!round1.stream().allMatch(TimedCheck::valid))
                return CompletableFuture.completedFuture(new VerifyOutcome(false, List.of(), (System.nanoTime() - start) / 1_000));
            return collectTimed(path).thenApply(round2 -> {
                boolean ok = round2.stream().allMatch(TimedCheck::valid);
                List<EdgeValidation> rows = new ArrayList<>(path.size());
                for (int i = 0; i < path.size(); i++) {
                    var edge = path.get(i);
                    var r1 = round1.get(i);
                    var r2 = round2.get(i);
                    rows.add(new EdgeValidation(edge.resourceId(), ResourceRouting.node(edge.resourceId(), config.resourceNodes()),
                            edge.waiter().workerId(), edge.owner().workerId(), edge.generation(),
                            r1.valid(), r2.valid(), r1.micros(), r2.micros()));
                }
                return new VerifyOutcome(ok, List.copyOf(rows), (System.nanoTime() - start) / 1_000);
            });
        }).exceptionally(error -> new VerifyOutcome(false, List.of(), (System.nanoTime() - start) / 1_000));
    }

    private CompletableFuture<List<TimedCheck>> collectTimed(List<WaitEdge> path) {
        var checks = path.stream().map(edge -> {
            long edgeStart = System.nanoTime();
            return request(Type.LOCK_VALIDATE, ResourceRouting.node(edge.resourceId(), config.resourceNodes()), edge)
                    .thenApply(reply -> new TimedCheck(reply.route().body().asBoolean(), Math.max(1L, (System.nanoTime() - edgeStart) / 1_000)));
        }).toList();
        return CompletableFuture.allOf(checks.toArray(CompletableFuture[]::new))
                .thenApply(unused -> checks.stream().map(CompletableFuture::join).toList());
    }

    /** Revalidates a recorded cycle before scheduling victim cancellation. @param id persisted detection identity */
    public void resolve(String id) {
        var event = store.deadlocks().find(id).orElseThrow(() -> new NoSuchElementException("Unknown deadlock " + id));
        if (!"DETECTED".equals(event.status())) return;
        verify(event.path()).thenAcceptAsync(valid -> {
            var current = store.deadlocks().find(id).orElseThrow();
            if (!"DETECTED".equals(current.status())) return;
            var victim = event.victim();
            String key = victim.executionId() + "/" + victim.attempt();
            if (valid && recovering.putIfAbsent(key, event) == null) {
                store.deadlocks().save(id, withStatus(event, "RESOLVING"));
                if (scheduler.resolve(victim)) return;
                recovering.remove(key, event);
            }
            var stale = withStatus(event, "STALE");
            store.deadlocks().save(id, stale);
            events.publish("DEADLOCK_STALE", HUB, victim.workerId(), null, victim.executionId(), stale);
        }, maintenance);
    }

    private DeadlockEvent withStatus(DeadlockEvent event, String status) {
        return new DeadlockEvent(event.id(), event.detectedAt(), event.path(), event.victim(), status);
    }

    @PreDestroy public void shutdown() {
        closing = true;
        maintenance.shutdownNow();
        scheduler.cancelAll();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
        try {
            while (!scheduler.idle() && System.nanoTime() < deadline) Thread.sleep(30);
        } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        processes.close();
        reactor.close();
        scheduler.close();
    }
}
