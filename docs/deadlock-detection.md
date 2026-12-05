# Edge-Chasing 与死锁恢复

集中轮询完整等待图需要把所有资源边搬到一个节点，而且快速变化的不同分片视图可能拼出曾经不存在的环路。Orchestrix 用 Chandy–Misra–Haas 资源模型的边追逐思路，让 Worker 从本地阻塞 attempt 的 `WaitEdge` 出发传播 Probe，Coordinator 转发消息并复核回到发起者的候选路径。[Chandy、Misra、Haas 原始论文](https://www.cs.utexas.edu/~misra/scannedPdf.dir/DistrDeadlockDetection.pdf)

```text
initiate(i):
  为 i 的当前等待集合分配 detectionId
  沿每条等待边发出 PROBE(i, i, j)

receive(probe, j):
  如果 j 已结束或不再等待，停止当前分支
  如果 j == i，检查发起轮次和第一条边，返回候选路径
  否则遍历 j 的每条未访问等待边 j → k
  为每条有效边发出 PROBE(i, j, k)
```

```mermaid
sequenceDiagram
    participant W1 as Worker-1
    participant H as Coordinator 路由
    participant W2 as Worker-2
    participant W3 as Worker-3
    W1->>H: PROBE(W1,W1,W2)
    H->>W2: 等待边 R2
    W2->>H: PROBE(W1,W2,W3)
    H->>W3: 等待边 R3
    W3->>H: PROBE(W1,W3,W1)
    H->>W1: 等待边 R1
    W1->>H: 上报候选闭环
```

`EdgeChaser.receive` 按 detectionId、接收 attempt 与等待版本去重。每次授予导致队列持有者变化时，ResourceNode 分配新的等待版本。发起者用本地单调时钟检查轮次过期，探测包含跳数上限。Coordinator 对路径中各条边进行两轮有序的权威分片复核。版本不重用，使得两轮均有效的边在两轮之间有共同有效区间。复核后的下一次状态变化仍可能先于取消。借助 attempt 状态与取消前重复复核，可以缩小该竞态窗口。若业务要求恢复决策和所有分片变化严格原子化，需要为相关分片引入额外的联合仲裁。

```mermaid
flowchart LR
    P[候选闭环] --> V[复核尝试和分片等待版本]
    V --> S[按优先级 持锁数 时长 重试成本选择]
    S --> C[向受害 Worker 发送取消]
    C --> K[收到取消确认或隔离断线 Worker]
    K --> R[清理所有分片的持有和等待]
    R --> W[队首获锁并继续执行]
    R --> T[记录恢复并按策略安排重试]
```

`RESOURCE_WAIT` 可并行发出多个申请，收齐全部授权才继续执行。AND 条件下，等到全部资源才可继续，所以等待环表示互相依赖。OR 模型需要判断所有可选择的通路，不能只根据一条环路裁决。

