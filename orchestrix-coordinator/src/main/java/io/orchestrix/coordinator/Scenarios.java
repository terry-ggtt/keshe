package io.orchestrix.coordinator;

import io.orchestrix.common.Json;
import java.util.*;
import static io.orchestrix.common.Models.*;

public final class Scenarios {
    public record Scenario(String id, String name, String description, WorkflowDefinition definition) {}

    /** Returns the six runnable lab definitions. @return immutable catalog */
    public static List<Scenario> list() {
        return List.of(
                scenario("parallel", "DAG 并行调度", "A 完成后并行执行 B 与 C，汇合后执行 D 和 E。",
                        sleep("A", 600), sleep("B", 2000, "A"), sleep("C", 1600, "A"),
                        sleep("D", 650, "B", "C"), sleep("E", 450, "D")),
                scenario("retry", "超时重试", "首次执行超过 700 ms，第二次执行成功，并唤醒后继任务。",
                        new TaskDefinition("A", "超时后重试", TaskType.FAIL_ONCE, List.of(), 0, 700, 1, 650,
                                List.of(), Json.object().put("firstMillis", 3000).put("millis", 200)),
                        sleep("B", 350, "A")),
                scenario("contention", "正常资源竞争", "两个 Worker 竞争 R1，持有者释放后唤醒等待者。",
                        lock("A", 1, 0, "R1", null), lock("B", 2, 0, "R1", null)),
                scenario("deadlock-2", "二节点死锁", "双方持有第一把锁并到达屏障，随后互相等待。",
                        lock("A", 1, 2, "R1", "R2"), lock("B", 2, 2, "R2", "R1")),
                scenario("deadlock-3", "三节点分布式死锁", "三个 JVM 的探测沿 R1、R2、R3 等待关系闭环。",
                        lock("A", 1, 3, "R1", "R2"), lock("B", 2, 3, "R2", "R3"), lock("C", 3, 3, "R3", "R1")),
                scenario("2pl", "两阶段锁违规", "先释放 R1，再申请另一分片的 R2，执行在收缩阶段被拒绝。",
                        new TaskDefinition("A", "释放后尝试加锁", TaskType.LOCK_SEQUENCE, List.of(), 0, 5000, 0, 0,
                                List.of("R1", "R2"), Json.object().put("releaseFirst", true))),
                scenario("failover", "节点崩溃与容错接管", "执行期间可强制杀死运行 Worker JVM，验证异常感知、跨节点重试与子进程自愈。",
                        new TaskDefinition("A", "长耗时弹性计算", TaskType.SLEEP, List.of(), 2, 20_000, 3, 450,
                                List.of(), Json.object().put("millis", 5500)),
                        sleep("B", 800, "A")));
    }

    /** Gives presenters time to inspect the real barrier and cycle. @param scenario requested catalog entry @return extended definition for the guided run */
    public static WorkflowDefinition forPresentation(Scenario scenario) {
        if (!Set.of("deadlock-2", "deadlock-3").contains(scenario.id()))
            throw new IllegalArgumentException("Guided mode requires a deadlock experiment");
        var definition = scenario.definition();
        var tasks = definition.tasks().stream().map(task ->
                new TaskDefinition(task.taskId(), task.name(), task.taskType(), task.dependencies(),
                        task.priority(), 180_000, task.maxRetries(), task.retryInterval(),
                        task.requiredResources(), task.payload())).toList();
        return new WorkflowDefinition(definition.id(), definition.name(), tasks, definition.scheduling());
    }

    private static Scenario scenario(String id, String name, String description, TaskDefinition... tasks) {
        return new Scenario(id, name, description, new WorkflowDefinition("lab-" + id, name, List.of(tasks), Scheduling.PRIORITY));
    }

    private static TaskDefinition sleep(String id, long millis, String... dependencies) {
        return new TaskDefinition(id, "Task " + id, TaskType.SLEEP, List.of(dependencies), 0, 15_000, 0, 0,
                List.of(), Json.object().put("millis", millis));
    }

    private static TaskDefinition lock(String id, int worker, int barrier, String first, String second) {
        var payload = Json.object().put("worker", "Worker-" + worker).put("millis", barrier == 0 ? 2400 : 1200);
        if (barrier > 0) payload.put("barrier", barrier);
        else payload.put("barrier", 2).put("barrierBefore", true);
        return new TaskDefinition(id, "Task " + id, TaskType.LOCK_SEQUENCE, List.of(), worker, 45_000, barrier == 0 ? 0 : 2,
                900, second == null ? List.of(first) : List.of(first, second), payload);
    }
}
