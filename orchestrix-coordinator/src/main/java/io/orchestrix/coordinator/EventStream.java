package io.orchestrix.coordinator;

import io.orchestrix.common.Json;
import java.time.Instant;
import java.util.Set;
import java.util.concurrent.*;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.*;
import org.springframework.web.socket.*;
import org.springframework.web.socket.handler.TextWebSocketHandler;
import org.springframework.web.socket.handler.ConcurrentWebSocketSessionDecorator;
import jakarta.annotation.PreDestroy;
import static io.orchestrix.common.Models.EventEnvelope;

@Component
public final class EventStream extends TextWebSocketHandler {
    private final JdbcStorage store;
    private final Set<WebSocketSession> sessions = ConcurrentHashMap.newKeySet();
    private final ExecutorService outbound = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(2048), Thread.ofPlatform().daemon().name("websocket-events").factory());

    /** Creates the persistent event publisher. @param store event storage */
    public EventStream(JdbcStorage store) { this.store = store; }

    /** Persists an event and sends it after commit. @param name event kind @param source origin @param target destination @param workflow related workflow @param task related task @param body event details */
    public synchronized void publish(String name, String source, String target, String workflow, String task, Object body) {
        long id = store.nextEvent();
        var event = new EventEnvelope(id, name, Instant.now(), source, target, workflow, task, Json.tree(body));
        store.events().save(Long.toString(id), event);
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override public void afterCommit() { broadcast(event); }
            });
        } else broadcast(event);
        logEvent(name, source, target, task);
    }

    /** Routes audit lines to module loggers. @param name event kind @param source origin @param target destination @param task related task */
    private void logEvent(String name, String source, String target, String task) {
        String module;
        if (name.startsWith("IPC_")) module = "transport";
        else if (name.startsWith("PROBE") || name.startsWith("DEADLOCK_")) module = "deadlock";
        else if (name.startsWith("TASK_")) module = "scheduler";
        else if (name.startsWith("RESOURCE_") || source != null && source.startsWith("ResourceNode-")) module = "resource";
        else if (source != null && source.startsWith("Worker-")) module = "worker";
        else module = "coordinator";
        var logger = org.slf4j.LoggerFactory.getLogger("orchestrix." + module);
        if (name.equals("RESOURCE_SNAPSHOT") || name.equals("PROBE_SENT") || name.equals("IPC_DETECT")
                || name.equals("IPC_LOCK_RENEW") || name.equals("IPC_LOCK_VALIDATE")) logger.debug("{} {} → {} {}", name, source, target, task);
        else logger.info("{} {} → {} {}", name, source, target, task);
    }

    private void broadcast(EventEnvelope event) {
        try {
            outbound.execute(() -> {
                var message = new TextMessage(Json.encode(event));
                for (var session : sessions) {
                    try { session.sendMessage(message); }
                    catch (Exception e) { close(session); }
                }
            });
        } catch (RejectedExecutionException e) { sessions.forEach(this::close); }
    }

    private void close(WebSocketSession session) {
        sessions.remove(session);
        try { session.close(); } catch (Exception ignored) {}
    }

    @Override public void afterConnectionEstablished(WebSocketSession session) {
        sessions.add(new ConcurrentWebSocketSessionDecorator(session, 3000, 256 * 1024));
    }
    @Override public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        sessions.removeIf(candidate -> candidate.getId().equals(session.getId()));
    }
    @PreDestroy public void shutdown() { outbound.shutdownNow(); sessions.forEach(this::close); }
}
