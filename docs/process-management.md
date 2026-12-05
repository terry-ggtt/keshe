# 进程生命周期

线程池能提供任务并发，进程隔离则允许真实演示 Worker 崩溃、锁清理和运行实例替换。Coordinator 用 `ProcessBuilder` 创建各个 JVM，由 `ProcessManager` 保存被管理的进程句柄、角色和 PID。注册时，Coordinator 验证身份、角色、槽位和当前进程 PID。

```mermaid
stateDiagram-v2
    [*] --> CREATED
    CREATED --> STARTING
    STARTING --> CONNECTING
    CONNECTING --> ONLINE: 注册成功
    ONLINE --> SUSPECTED: 心跳过期
    SUSPECTED --> OFFLINE: 断开会话
    ONLINE --> OFFLINE: 连接关闭
    OFFLINE --> ONLINE: 同一进程重连
    STARTING --> FAILED: 启动错误
    ONLINE --> FAILED: JVM 异常退出
    FAILED --> STARTING: 退避后重启
    ONLINE --> STOPPING: 关闭请求
    STOPPING --> STOPPED: JVM 退出
    STOPPED --> STARTING: 手动启动
```

正常停止先发送 `NODE_SHUTDOWN`，等待 `NODE_STOPPED` 和 JVM 退出。超时后仅对保存的子进程句柄强制终止。子进程同时监听拥有它的 Coordinator 进程退出。Worker 断开会话时撤销本地执行，Scheduler 清理旧 attempt 并按重试策略重派。ResourceNode 断开后丢弃运行时锁，新的 ResourceNode JVM 领到更大的持久化 epoch。

`Settings` 管理 Worker 数量、ResourceNode 数量、槽位、心跳、退避和日志目录。进程页显示 PID、槽位、运行时长及系统能采集到的 CPU 时间。每个子进程的标准输出与错误重定向到独立日志文件。

