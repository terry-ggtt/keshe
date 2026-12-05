# DAG 调度与至少一次语义

静态拓扑序可以保证先后顺序，但逐个执行会浪费独立分支的并发性。调度开始前用 Kahn 检查 DAG，运行期在任务成功后递减后继任务的入度。入度清零就可以派发，失败会沿后继关系取消依赖它的任务。

```text
校验节点和依赖，构建 successors 与 indegree
将所有 indegree == 0 的任务入队
弹出就绪任务，检查在线 Worker 槽位，分配新 AttemptKey
任务成功且资源清理结束后，对每个后继递减剩余依赖数
剩余依赖为零时，将后继任务放回就绪队列
```

```mermaid
flowchart TD
    A[提交工作流] --> B[Kahn 校验]
    B --> C[就绪队列]
    C --> D[选择有容量的 Worker]
    D --> E[运行一个 Attempt]
    E -->|成功且清理完成| F[递减后继入度]
    F -->|入度为零| C
    E -->|超时或进程故障| G[取消与清理]
    G -->|还有重试额度| C
    G -->|额度耗尽| H[取消依赖分支]
```

```mermaid
stateDiagram-v2
    PENDING --> READY
    READY --> DISPATCHED
    DISPATCHED --> RUNNING
    RUNNING --> BLOCKED
    BLOCKED --> RUNNING
    RUNNING --> SUCCESS
    READY --> CANCELLED
    RUNNING --> FAILED
    RUNNING --> CANCELLED
    BLOCKED --> RETRY_WAIT
    DISPATCHED --> RETRY_WAIT
    RUNNING --> RETRY_WAIT
    RETRY_WAIT --> READY
```

`Scheduler.current` 使用完整的 attempt 身份检查晚到报告。核心判断为 `key.equals(task.key) && active(task)`。超时由 `ScheduledExecutorService` 触发。Scheduler 先请求 Worker 停止，再清理已发出的锁请求，最后以指数退避启动新 attempt。外部系统如需去重，应在工作流设计中采用业务幂等键。Worker 退出后重派意味着执行可能发生多次。

FIFO 保留同类就绪顺序。优先级队列在同优先级下按就绪先后派发。每个 Worker 由 Coordinator 预留执行槽位，心跳上报运行量供监控使用。实验中的 Worker 亲和性用 `payload.worker` 设置，确保死锁环路跨独立 JVM。

