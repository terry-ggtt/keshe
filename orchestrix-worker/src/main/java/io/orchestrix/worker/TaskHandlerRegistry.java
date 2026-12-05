package io.orchestrix.worker;

import java.util.concurrent.ThreadLocalRandom;

final class TaskHandlerRegistry {
    /** Runs a cancellable task using its dispatched configuration. @param execution attempt and lock client @return computed task output */
    Object execute(WorkerRuntime.Execution execution) throws Exception {
        var task = execution.task();
        var payload = task.payload();
        long millis = payload.path("millis").asLong(500);
        return switch (task.taskType()) {
            case SLEEP -> sleep(millis);
            case RANDOM_DELAY -> sleep(ThreadLocalRandom.current().nextLong(1, Math.max(2, millis + 1)));
            case FAIL_ONCE -> {
                if (execution.key().attempt() == 1) {
                    if (payload.has("firstMillis")) sleep(payload.path("firstMillis").asLong());
                    throw new IllegalStateException("First attempt failed");
                }
                yield sleep(millis);
            }
            case COMPUTE -> compute(payload.path("iterations").asInt(100_000));
            case RESOURCE_WAIT -> {
                execution.acquireAll(task.requiredResources());
                yield sleep(millis);
            }
            case LOCK_SEQUENCE -> {
                int barrier = payload.path("barrier").asInt();
                boolean before = payload.path("barrierBefore").asBoolean();
                boolean synchronize = barrier > 1 && execution.key().attempt() == 1;
                if (before && synchronize) execution.barrier(barrier);
                int index = 0;
                for (String resource : task.requiredResources()) {
                    execution.acquire(resource);
                    if (++index == 1) {
                        if (payload.path("releaseFirst").asBoolean()) execution.release(resource);
                        if (!before && synchronize) execution.barrier(barrier);
                    }
                }
                yield sleep(millis);
            }
        };
    }

    private long sleep(long millis) throws InterruptedException { Thread.sleep(millis); return millis; }

    private long compute(int iterations) throws InterruptedException {
        long result = 0;
        for (int i = 1; i <= iterations; i++) {
            if ((i & 1023) == 0 && Thread.interrupted()) throw new InterruptedException();
            result += (long) i * i % 97;
        }
        return result;
    }
}
