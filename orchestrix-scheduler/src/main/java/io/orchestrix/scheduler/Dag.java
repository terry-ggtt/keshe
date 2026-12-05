package io.orchestrix.scheduler;

import java.util.*;
import static io.orchestrix.common.Models.*;

public record Dag(Map<String, TaskDefinition> tasks, Map<String, List<String>> successors, List<String> order) {
    /** Builds adjacency and Kahn order. @param definition submitted workflow @return validated graph @throws IllegalArgumentException invalid task or cycle */
    public static Dag parse(WorkflowDefinition definition) {
        if (definition.tasks().isEmpty() || definition.tasks().size() > 500)
            throw new IllegalArgumentException("Workflow must contain 1–500 tasks");
        Map<String, TaskDefinition> tasks = new LinkedHashMap<>();
        Map<String, List<String>> successors = new HashMap<>();
        Map<String, Integer> degrees = new LinkedHashMap<>();
        for (var task : definition.tasks()) {
            validate(task);
            if (tasks.putIfAbsent(task.taskId(), task) != null) throw new IllegalArgumentException("Duplicate task " + task.taskId());
            successors.put(task.taskId(), new ArrayList<>());
            degrees.put(task.taskId(), task.dependencies().size());
        }
        for (var task : tasks.values()) {
            for (String previous : task.dependencies()) {
                if (!tasks.containsKey(previous) || previous.equals(task.taskId()))
                    throw new IllegalArgumentException("Invalid dependency " + previous + " → " + task.taskId());
                successors.get(previous).add(task.taskId());
            }
        }
        var ready = new ArrayDeque<String>();
        degrees.forEach((id, count) -> { if (count == 0) ready.add(id); });
        List<String> order = new ArrayList<>();
        while (!ready.isEmpty()) {
            String id = ready.removeFirst();
            order.add(id);
            for (String next : successors.get(id)) if (degrees.compute(next, (key, count) -> count - 1) == 0) ready.add(next);
        }
        if (order.size() != tasks.size()) throw new IllegalArgumentException("Circular dependency");
        successors.replaceAll((id, list) -> List.copyOf(list));
        return new Dag(Collections.unmodifiableMap(tasks), Map.copyOf(successors), List.copyOf(order));
    }

    private static void validate(TaskDefinition task) {
        if (task.taskId() == null || !task.taskId().matches("[A-Za-z0-9_.-]{1,64}") || task.taskType() == null
                || task.timeout() < 50 || task.timeout() > 600_000 || task.retryInterval() < 0 || task.retryInterval() > 60_000
                || task.maxRetries() < 0 || task.maxRetries() > 10 || !task.payload().isObject()
                || new HashSet<>(task.dependencies()).size() != task.dependencies().size()
                || task.requiredResources().size() > 32
                || task.requiredResources().stream().anyMatch(resource -> !resource.matches("[A-Za-z0-9_.-]{1,64}"))
                || !validNumber(task, "millis", 0, 600_000) || !validNumber(task, "firstMillis", 0, 600_000)
                || !validNumber(task, "iterations", 0, 100_000_000) || !validNumber(task, "barrier", 2, 32))
            throw new IllegalArgumentException("Invalid task parameters for " + task.taskId());
    }

    private static boolean validNumber(TaskDefinition task, String name, long min, long max) {
        var value = task.payload().get(name);
        return value == null || value.isIntegralNumber() && value.canConvertToLong() && value.longValue() >= min && value.longValue() <= max;
    }
}
