package io.orchestrix.scheduler;

import java.util.*;
import static io.orchestrix.common.Models.TaskStatus;
import static io.orchestrix.common.Models.TaskStatus.*;

public final class TaskStateMachine {
    private static final Map<TaskStatus, Set<TaskStatus>> NEXT = Map.of(
            PENDING, Set.of(READY, CANCELLED), READY, Set.of(DISPATCHED, CANCELLED),
            DISPATCHED, Set.of(RUNNING, RETRY_WAIT, FAILED, CANCELLED),
            RUNNING, Set.of(BLOCKED, SUCCESS, FAILED, RETRY_WAIT, CANCELLED),
            BLOCKED, Set.of(RUNNING, SUCCESS, FAILED, RETRY_WAIT, CANCELLED),
            RETRY_WAIT, Set.of(READY, CANCELLED));

    /** Enforces legal attempt and task transitions. @param from current state @param to requested state */
    public static void require(TaskStatus from, TaskStatus to) {
        if (from != to && !NEXT.getOrDefault(from, Set.of()).contains(to))
            throw new IllegalStateException("Illegal task transition " + from + " → " + to);
    }
}
