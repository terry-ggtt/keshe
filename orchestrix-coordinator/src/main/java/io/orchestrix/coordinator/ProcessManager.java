package io.orchestrix.coordinator;

import io.orchestrix.common.Models.*;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;

public final class ProcessManager implements AutoCloseable {
    public interface Port {
        CompletableFuture<?> stop(String id);
        void update(WorkerInfo info, String event);
    }

    private final Settings config;
    private final int ipcPort;
    private final JdbcStorage store;
    private final Port port;
    private final ScheduledExecutorService operations = Executors.newSingleThreadScheduledExecutor();
    private final Map<String, Child> children = new TreeMap<>();
    private volatile boolean closing;

    private static final class Child {
        final String id;
        final Role role;
        volatile Process process;
        volatile WorkerInfo info;
        boolean desired;
        int restarts;
        Child(String id, Role role) {
            this.id = id;
            this.role = role;
            info = new WorkerInfo(id, role, 0, ProcessStatus.CREATED, 0, 0, null, null, -1);
        }
    }

    /** Owns only child JVM handles created by this instance. @param config launch settings @param ipcPort actual listening port @param store persistent epoch allocator @param port callback adapter */
    public ProcessManager(Settings config, int ipcPort, JdbcStorage store, Port port) {
        this.config = config;
        this.ipcPort = ipcPort;
        this.store = store;
        this.port = port;
        for (int i = 0; i < config.resourceNodes(); i++) add("ResourceNode-" + (char) ('A' + i), Role.RESOURCE);
        for (int i = 1; i <= config.workers(); i++) add("Worker-" + i, Role.WORKER);
    }

    private void add(String id, Role role) { children.put(id, new Child(id, role)); }

    /** Launches the configured pool asynchronously. */
    public void startAll() { children.keySet().forEach(id -> action(id, "start")); }

    /** Returns current runtime process metadata. @return node views */
    public List<WorkerInfo> list() { return children.values().stream().map(child -> child.info).toList(); }

    /** Queues a lifecycle action. @param id configured node @param operation start, stop, restart or kill */
    public void action(String id, String operation) {
        Child child = children.get(id);
        if (child == null) throw new NoSuchElementException("Unknown node " + id);
        operations.execute(() -> {
            if (closing) return;
            switch (operation) {
                case "start" -> { child.desired = true; child.restarts = 0; launch(child); }
                case "stop" -> { child.desired = false; terminate(child); }
                case "restart" -> { child.desired = false; terminate(child); child.desired = true; child.restarts = 0; launch(child); }
                case "kill" -> {
                    var process = child.process;
                    if (process == null || !process.isAlive()) return;
                    child.desired = true;
                    child.restarts = 0;
                    synchronized (child) {
                        port.update(child.info, "CHAOS_KILL_INJECTED");
                    }
                    process.destroyForcibly();
                }
                default -> throw new IllegalArgumentException(operation);
            }
        });
    }

    /** Verifies a registration against this instance's child ownership. @param id reported identity @param registration process metadata @return true if PID and role match */
    public boolean owns(String id, Registration registration) {
        Child child = children.get(id);
        Process process = child == null ? null : child.process;
        return process != null && process.isAlive() && child.role == registration.role() && process.pid() == registration.pid()
                && registration.capacity() == (child.role == Role.WORKER ? config.slots() : 0);
    }

    /** Publishes connection and capacity information. @param id node ID @param status connect state @param running active tasks @param cpu CPU runtime @param event audit kind */
    public void network(String id, ProcessStatus status, int running, long cpu, String event) {
        Child child = children.get(id);
        if (child == null) return;
        synchronized (child) {
            var old = child.info;
            if (old.status() == ProcessStatus.STOPPING || old.status() == ProcessStatus.STOPPED || old.status() == ProcessStatus.FAILED) return;
            Instant heartbeat = status == ProcessStatus.ONLINE ? Instant.now() : old.heartbeat();
            child.info = new WorkerInfo(id, old.role(), old.pid(), status, old.capacity(), running, old.startedAt(), heartbeat, cpu);
            if (event != null) port.update(child.info, event);
        }
    }

    private void launch(Child child) {
        if (closing || !child.desired || child.process != null && child.process.isAlive()) return;
        state(child, ProcessStatus.STARTING, 0, null, "NODE_STATUS_CHANGED");
        try {
            Path jar = Path.of(config.workerJar()).toAbsolutePath();
            if (!Files.isRegularFile(jar)) throw new IllegalStateException("Worker JAR missing: " + jar);
            Path logs = Files.createDirectories(Path.of(config.logs()).toAbsolutePath());
            String java = config.javaExecutable().isBlank() ? Path.of(System.getProperty("java.home"), "bin", "java.exe").toString()
                    : config.javaExecutable();
            long epoch = child.role == Role.RESOURCE ? store.nextEpoch() : 0;
            var command = List.of(java, "-jar", jar.toString(), child.role.name(), child.id,
                    config.ipcHost(), Integer.toString(ipcPort), Integer.toString(config.slots()),
                    Integer.toString(config.resourceNodes()), Long.toString(epoch), Long.toString(config.lease()),
                    Long.toString(config.heartbeat()), Integer.toString(config.maxPayload()));
            var process = new ProcessBuilder(command).redirectErrorStream(true)
                    .redirectOutput(ProcessBuilder.Redirect.appendTo(logs.resolve(child.id + ".log").toFile())).start();
            synchronized (child) {
                child.process = process;
                state(child, ProcessStatus.CONNECTING, process.pid(), Instant.now(), child.restarts > 0 ? "PROCESS_RESTARTED" : "NODE_STATUS_CHANGED");
            }
            process.onExit().thenAccept(exited -> {
                if (!operations.isShutdown()) operations.execute(() -> exited(child, exited));
            });
        } catch (Exception e) {
            org.slf4j.LoggerFactory.getLogger("orchestrix.coordinator").error("Could not start {}", child.id, e);
            state(child, ProcessStatus.FAILED, 0, null, "NODE_STATUS_CHANGED");
            retry(child);
        }
    }

    private void exited(Child child, Process process) {
        if (child.process != process) return;
        child.process = null;
        state(child, child.desired ? ProcessStatus.FAILED : ProcessStatus.STOPPED, process.pid(), child.info.startedAt(), "PROCESS_EXITED");
        retry(child);
    }

    private void retry(Child child) {
        if (closing || !child.desired || child.restarts >= config.maxRestarts()) return;
        long delay = Math.min(30_000, config.restartDelay() * (1L << Math.min(10, child.restarts++)));
        operations.schedule(() -> launch(child), delay, TimeUnit.MILLISECONDS);
    }

    private void terminate(Child child) {
        var process = child.process;
        if (process != null && process.isAlive()) {
            state(child, ProcessStatus.STOPPING, process.pid(), child.info.startedAt(), "NODE_STATUS_CHANGED");
            try { port.stop(child.id).get(2, TimeUnit.SECONDS); } catch (Exception ignored) {}
            try {
                if (!process.waitFor(2, TimeUnit.SECONDS)) {
                    process.destroy();
                    if (!process.waitFor(1, TimeUnit.SECONDS)) {
                        process.destroyForcibly();
                        process.waitFor(2, TimeUnit.SECONDS);
                    }
                }
            } catch (InterruptedException e) { process.destroyForcibly(); Thread.currentThread().interrupt(); }
            if (process.isAlive()) {
                state(child, ProcessStatus.FAILED, process.pid(), child.info.startedAt(), "NODE_STATUS_CHANGED");
                return;
            }
        }
        child.process = null;
        state(child, ProcessStatus.STOPPED, child.info.pid(), child.info.startedAt(), "NODE_STATUS_CHANGED");
    }

    private void state(Child child, ProcessStatus state, long pid, Instant started, String event) {
        synchronized (child) {
            child.info = new WorkerInfo(child.id, child.role, pid, state, child.role == Role.WORKER ? config.slots() : 0, 0, started, null, -1);
            port.update(child.info, event);
        }
    }

    @Override public void close() {
        closing = true;
        operations.shutdownNow();
        try { operations.awaitTermination(3, TimeUnit.SECONDS); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        try (var stops = Executors.newVirtualThreadPerTaskExecutor()) {
            for (var child : children.values()) stops.submit(() -> { child.desired = false; terminate(child); });
        }
    }
}
