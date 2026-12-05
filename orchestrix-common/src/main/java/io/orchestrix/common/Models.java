package io.orchestrix.common;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;
import java.util.*;

public final class Models {
    public enum TaskType { SLEEP, COMPUTE, RANDOM_DELAY, FAIL_ONCE, LOCK_SEQUENCE, RESOURCE_WAIT }
    public enum TaskStatus {
        PENDING, READY, DISPATCHED, RUNNING, BLOCKED, RETRY_WAIT, SUCCESS, FAILED, CANCELLED;
        /** Reports whether the attempt can no longer change state. @return true for terminal states */
        public boolean terminal() { return this == SUCCESS || this == FAILED || this == CANCELLED; }
    }
    public enum ProcessStatus { CREATED, STARTING, CONNECTING, ONLINE, SUSPECTED, OFFLINE, STOPPING, STOPPED, FAILED }
    public enum Role { WORKER, RESOURCE, COORDINATOR }
    public enum Phase { GROWING, SHRINKING }
    public enum Scheduling { FIFO, PRIORITY }

    public record TaskDefinition(String taskId, String name, TaskType taskType, List<String> dependencies,
                                 int priority, long timeout, int maxRetries, long retryInterval,
                                 List<String> requiredResources, JsonNode payload) {
        public TaskDefinition {
            dependencies = dependencies == null ? List.of() : List.copyOf(dependencies);
            requiredResources = requiredResources == null ? List.of() : List.copyOf(requiredResources);
            payload = payload == null || payload.isNull() ? Json.object() : payload.deepCopy();
            name = name == null ? taskId : name;
            timeout = timeout == 0 ? 30_000 : timeout;
            retryInterval = retryInterval == 0 ? 350 : retryInterval;
        }
    }
    public record WorkflowDefinition(String id, String name, List<TaskDefinition> tasks, Scheduling scheduling) {
        public WorkflowDefinition {
            tasks = tasks == null ? List.of() : List.copyOf(tasks);
            scheduling = scheduling == null ? Scheduling.PRIORITY : scheduling;
        }
    }
    public record WorkflowExecution(String id, String workflowId, String status, Instant startedAt, Instant finishedAt) {}
    public record TaskDependency(String predecessor, String successor) {}
    public record AttemptKey(String executionId, int attempt, String workerId) {}
    public record TaskExecution(String executionId, String workflowExecutionId, String workflowId, String taskId,
                                int attempt, TaskStatus status, String assignedWorkerId, Instant startedAt,
                                Instant finishedAt, JsonNode result, String error) {}
    public record TaskAttempt(AttemptKey key, Instant startedAt, Instant finishedAt, TaskStatus status, String error) {}
    public record Dispatch(AttemptKey key, String runId, String workflowId, TaskDefinition task, boolean guided) {}
    public record TaskSignal(AttemptKey key, JsonNode result, String error) {}
    public record WorkerInfo(String id, Role role, long pid, ProcessStatus status, int capacity, int running,
                             Instant startedAt, Instant heartbeat, long cpuMillis) {}
    public record Registration(Role role, long pid, int capacity) {}
    public record ResourceLock(String resourceId, AttemptKey owner, long fencingToken, long leaseExpireAt) {}
    public record LockRequest(AttemptKey key, String resourceId, long token) {}
    public record WaitEdge(AttemptKey waiter, AttemptKey owner, String resourceId, long generation) {}
    public record LockReply(ResourceLock lock, WaitEdge edge) {}
    public record ResourceInfo(String nodeId, String resourceId, ResourceLock lock, List<AttemptKey> waiting,
                               List<WaitEdge> edges) {}
    public record Probe(UUID detectionId, AttemptKey initiator, List<WaitEdge> path, int hopsRemaining) {}
    public record DeadlockEvent(String id, Instant detectedAt, List<WaitEdge> path, AttemptKey victim, String status) {}
    public record EventEnvelope(long eventId, String eventType, Instant timestamp, String source, String target,
                                String workflowId, String taskId, JsonNode payload) {}
    public record ApiResult<T>(boolean ok, T data, String error) {}
}
