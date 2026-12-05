# 分片锁与两阶段协议

内存互斥只能协调同一个 JVM 中的线程。每个 ResourceNode 对自己的资源 ID 维护排他锁表和 FIFO 等待队列，Worker 通过 IPC 请求状态变更。Coordinator 按资源 ID 稳定路由。根据默认两分片映射，R1、R3 由 A 管理，R2、R4 由 B 管理。

```mermaid
flowchart TD
    A[Worker 请求资源] --> B{Attempt 处于 Growing?}
    B -->|否| C[拒绝]
    B -->|是| D{本分片资源空闲?}
    D -->|是| E[分配带 token 的租约]
    D -->|否| F[FIFO 等待并通知当前持有者]
    E --> G[续租或校验 fenced 操作]
    E --> H[首次主动释放]
    H --> I[进入 Shrinking]
    I --> J[唤醒队首并更新其余等待边]
```

`LockTable.use` 的核心条件是当前资源所有者、attempt 和 fencing token 相等，且分片的单调时钟未达到租约截止时间。分片只在第一次授予所有权时分配新 token，续租保持 token，JVM 重启则使用 H2 分配的新 epoch。达到租约截止时间后，分片撤销持有者并向队首发出授权。跨分片阶段由 Worker 的执行上下文和 Coordinator 的路由入口同时执行。

```text
acquire(key, resource)
  检查 Growing
  资源空闲时授予租约
  资源繁忙时登记请求并返回等待边
release(key, resource, token)
  验证所有权与租约
  标记 Shrinking
  释放资源并按 FIFO 授权
```

2PL 控制申请和释放的顺序，因此仍可能形成循环等待。租约在进程退出时限制锁存活时间，但也会让停顿较久的 Worker 丧失租约。Fencing 的实际约束点是资源处理方。系统内部的 `LOCK_USE` 会验证 token，接入外部服务时需要该服务也核验 token 和业务幂等键。

