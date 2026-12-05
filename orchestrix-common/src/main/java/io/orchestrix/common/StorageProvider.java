package io.orchestrix.common;

import java.util.*;
import java.util.function.Consumer;
import static io.orchestrix.common.Models.*;

public interface StorageProvider {
    interface Repository<T> {
        void save(String id, T value);
        Optional<T> find(String id);
        List<T> list();
    }
    interface WorkflowRepository extends Repository<WorkflowDefinition> {}
    interface WorkflowExecutionRepository extends Repository<WorkflowExecution> {}
    interface TaskExecutionRepository extends Repository<TaskExecution> {}
    interface WorkerRepository extends Repository<WorkerInfo> {}
    interface EventRepository extends Repository<EventEnvelope> {
        List<EventEnvelope> after(long cursor, int limit);
    }
    interface ResourceSnapshotRepository extends Repository<ResourceInfo> {}

    WorkflowRepository workflows();
    WorkflowExecutionRepository runs();
    TaskExecutionRepository tasks();
    Repository<TaskAttempt> attempts();
    WorkerRepository workers();
    EventRepository events();
    ResourceSnapshotRepository resources();
    Repository<DeadlockEvent> deadlocks();
    void transaction(Consumer<StorageProvider> operations);
}
