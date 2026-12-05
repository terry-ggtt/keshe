package io.orchestrix.coordinator;

import io.orchestrix.common.Json;
import io.orchestrix.common.StorageProvider;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import java.util.*;
import java.util.function.Consumer;
import static io.orchestrix.common.Models.*;

@Component
public final class JdbcStorage implements StorageProvider {
    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;

    /** Binds repositories to the application database. @param jdbc SQL client @param tx transaction manager */
    public JdbcStorage(JdbcTemplate jdbc, TransactionTemplate tx) { this.jdbc = jdbc; this.tx = tx; }

    long nextEpoch() { return jdbc.queryForObject("SELECT NEXT VALUE FOR node_epoch", Long.class); }
    long nextEvent() { return jdbc.queryForObject("SELECT NEXT VALUE FOR event_seq", Long.class); }

    private class Table<T> implements Repository<T> {
        private final String name;
        private final Class<T> type;
        Table(String name, Class<T> type) { this.name = name; this.type = type; }
        @Override public void save(String id, T value) {
            jdbc.update("MERGE INTO records (kind,id,body) KEY(kind,id) VALUES (?,?,?)", name, id, Json.encode(value));
        }
        @Override public Optional<T> find(String id) {
            return jdbc.query("SELECT body FROM records WHERE kind=? AND id=?",
                    (row, index) -> Json.decode(row.getString(1), type), name, id).stream().findFirst();
        }
        @Override public List<T> list() {
            return jdbc.query("SELECT body FROM records WHERE kind=? ORDER BY id",
                    (row, index) -> Json.decode(row.getString(1), type), name);
        }
    }

    private final class Workflows extends Table<WorkflowDefinition> implements WorkflowRepository {
        Workflows() { super("workflow", WorkflowDefinition.class); }
    }
    private final class Runs extends Table<WorkflowExecution> implements WorkflowExecutionRepository {
        Runs() { super("workflow_run", WorkflowExecution.class); }
    }
    private final class Tasks extends Table<TaskExecution> implements TaskExecutionRepository {
        Tasks() { super("task_execution", TaskExecution.class); }
    }
    private final class Workers extends Table<WorkerInfo> implements WorkerRepository {
        Workers() { super("worker", WorkerInfo.class); }
    }
    private final class Resources extends Table<ResourceInfo> implements ResourceSnapshotRepository {
        Resources() { super("resource_snapshot", ResourceInfo.class); }
    }

    private final class Events implements EventRepository {
        @Override public void save(String id, EventEnvelope value) {
            jdbc.update("INSERT INTO events (event_id,body) VALUES (?,?)", value.eventId(), Json.encode(value));
        }
        @Override public Optional<EventEnvelope> find(String id) {
            return jdbc.query("SELECT body FROM events WHERE event_id=?",
                    (row, index) -> Json.decode(row.getString(1), EventEnvelope.class), Long.parseLong(id)).stream().findFirst();
        }
        @Override public List<EventEnvelope> list() {
            List<EventEnvelope> latest = new ArrayList<>(jdbc.query("SELECT body FROM events ORDER BY event_id DESC LIMIT 1000",
                    (row, index) -> Json.decode(row.getString(1), EventEnvelope.class)));
            Collections.reverse(latest);
            return latest;
        }
        @Override public List<EventEnvelope> after(long cursor, int limit) {
            return jdbc.query("SELECT body FROM events WHERE event_id>? ORDER BY event_id LIMIT ?",
                    (row, index) -> Json.decode(row.getString(1), EventEnvelope.class), cursor, limit);
        }
    }

    @Override public WorkflowRepository workflows() { return new Workflows(); }
    @Override public WorkflowExecutionRepository runs() { return new Runs(); }
    @Override public TaskExecutionRepository tasks() { return new Tasks(); }
    @Override public WorkerRepository workers() { return new Workers(); }
    @Override public ResourceSnapshotRepository resources() { return new Resources(); }
    @Override public EventRepository events() { return new Events(); }
    @Override public Repository<TaskAttempt> attempts() { return new Table<>("attempt", TaskAttempt.class); }
    @Override public Repository<DeadlockEvent> deadlocks() { return new Table<>("deadlock", DeadlockEvent.class); }
    @Override public void transaction(Consumer<StorageProvider> operations) { tx.executeWithoutResult(status -> operations.accept(this)); }
}
