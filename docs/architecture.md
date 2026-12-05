# 总体架构

从本机的线程调度演进到跨进程调度时，首要问题变成如何在消息丢失或进程退出后确定谁还拥有任务。Coordinator 记录当前 attempt，Worker 在本进程执行处理器，ResourceNode 对本分片维护锁所有权。传输层只解释帧和关联 ID，业务状态由各自的所有者维护。

```mermaid
flowchart LR
    UI[React 控制台] -->|REST| C[Spring Boot Coordinator]
    C --> S[DAG Scheduler]
    C --> H[(H2 文件库)]
    C -->|WebSocket 事件| UI
    S --> B[Java NIO 路由]
    B <-->|任务与探测| W1[Worker-1 JVM]
    B <-->|任务与探测| W2[Worker-2 JVM]
    B <-->|任务与探测| W3[Worker-3 JVM]
    B <-->|申请与释放| R1[ResourceNode-A JVM]
    B <-->|申请与释放| R2[ResourceNode-B JVM]
```

```mermaid
flowchart TD
    coordinator --> scheduler
    coordinator --> resource
    coordinator --> transport
    coordinator --> common
    worker --> resource
    worker --> transport
    worker --> common
    scheduler --> transport
    scheduler --> common
    resource --> transport
    resource --> common
    transport --> common
```

Worker JAR 同时包含 ResourceNode 入口。两种角色各自启动独立 JVM，由启动参数决定执行分支。Coordinator 通过消息访问资源表，Java 对象留在各自的进程内。

```mermaid
flowchart LR
    A[IPC 或领域状态变化] --> B[EventStream]
    B --> C[H2 事件表]
    C --> D[提交后广播]
    D --> E[WebSocket 客户端]
    E --> F[合并事件 ID]
    G[REST 最新快照] --> F
    F --> UI[刷新视图]
```

单线程业务队列保证单个 Reactor 上的接收顺序，减少重连、等待边和终态消息的竞态。吞吐量受单 Coordinator、数据库写入和队列容量约束。规模扩大后可以按工作流或资源分片划分执行所有权，并独立扩展高频审计和 WebSocket 广播。

