package io.orchestrix.common;

import java.util.*;
import java.util.function.Consumer;
import static io.orchestrix.common.Models.*;

/** Deterministic storage adapter for algorithm tests without a database. */
public final class MemoryStorage implements StorageProvider {
    private final Map<String, Map<String, Object>> tables = new HashMap<>();

    private class Table<T> implements Repository<T> {
        private final String kind;
        private final Class<T> type;
        Table(String kind, Class<T> type) { this.kind = kind; this.type = type; }
        private Map<String, Object> rows() { return tables.computeIfAbsent(kind, key -> new LinkedHashMap<>()); }
        @Override public void save(String id, T value) { synchronized (MemoryStorage.this) { rows().put(id, value); } }
        @Override public Optional<T> find(String id) { synchronized (MemoryStorage.this) { return Optional.ofNullable(type.cast(rows().get(id))); } }
        @Override public List<T> list() { synchronized (MemoryStorage.this) { return rows().values().stream().map(type::cast).toList(); } }
    }

    private final class Definitions extends Table<WorkflowDefinition> implements WorkflowRepository { Definitions() { super("workflow", WorkflowDefinition.class); } }
    private final class Runs extends Table<WorkflowExecution> implements WorkflowExecutionRepository { Runs() { super("run", WorkflowExecution.class); } }
    private final class Tasks extends Table<TaskExecution> implements TaskExecutionRepository { Tasks() { super("task", TaskExecution.class); } }
    private final class Workers extends Table<WorkerInfo> implements WorkerRepository { Workers() { super("worker", WorkerInfo.class); } }
    private final class Resources extends Table<ResourceInfo> implements ResourceSnapshotRepository { Resources() { super("resource", ResourceInfo.class); } }
    private final class Events extends Table<EventEnvelope> implements EventRepository {
        Events() { super("event", EventEnvelope.class); }
        @Override public List<EventEnvelope> after(long cursor, int limit) {
            return list().stream().filter(event -> event.eventId() > cursor).sorted(Comparator.comparingLong(EventEnvelope::eventId)).limit(limit).toList();
        }
    }

    @Override public WorkflowRepository workflows() { return new Definitions(); }
    @Override public WorkflowExecutionRepository runs() { return new Runs(); }
    @Override public TaskExecutionRepository tasks() { return new Tasks(); }
    @Override public Repository<TaskAttempt> attempts() { return new Table<>("attempt", TaskAttempt.class); }
    @Override public WorkerRepository workers() { return new Workers(); }
    @Override public EventRepository events() { return new Events(); }
    @Override public ResourceSnapshotRepository resources() { return new Resources(); }
    @Override public Repository<DeadlockEvent> deadlocks() { return new Table<>("deadlock", DeadlockEvent.class); }

    @Override public synchronized void transaction(Consumer<StorageProvider> operations) {
        Map<String, Map<String, Object>> previous = new HashMap<>();
        tables.forEach((kind, rows) -> previous.put(kind, new LinkedHashMap<>(rows)));
        try { operations.accept(this); }
        catch (RuntimeException e) { tables.clear(); tables.putAll(previous); throw e; }
    }
}
