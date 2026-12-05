# Java NIO 与二进制协议

TCP 接收的是字节流。一次 `read` 可能只读到半个头，也可能读到连续数帧。每个连接用独立的 `FrameDecoder` 保存 40 字节头和当前消息体进度，先校验长度再分配消息体缓冲区。

| 字段 | 字节 | 说明 |
| --- | ---: | --- |
| Magic | 4 | ORTX，0x4F525458 |
| Version | 1 | 当前版本 1 |
| Type | 2 | `Protocol.Type` 的固定数值 |
| Flags | 1 | 位 0 表示关联响应 |
| RequestId | 16 | UUID，由两个 64 位整数构成 |
| Sequence | 8 | 单连接单方向递增序号，从 1 开始 |
| PayloadLength | 4 | UTF-8 JSON 字节数，默认上限 8 MiB |
| CRC32 | 4 | 仅覆盖消息体 |

字节序为 Big Endian。消息体包含 `source`、`target` 和 `body`。非法版本、消息类型、长度、校验值、UTF-8 或 JSON 会关闭该连接。响应必须匹配 RequestId 和预期响应方。Coordinator 以已注册的连接身份核对消息来源。

```text
填充消息头 → 校验 Magic、版本、类型与长度
填充消息体 → 校验 CRC32 → 解码 UTF-8 JSON → 投递给业务队列
```

```mermaid
sequenceDiagram
    participant W as Worker
    participant I as Selector
    participant C as Coordinator 业务队列
    participant R as ResourceNode
    W->>I: LOCK_ACQUIRE / UUID
    I->>I: 增量解码与序号校验
    I->>C: 完整 MessageEnvelope
    C->>R: 从 Worker 转发申请
    R-->>C: LOCK_WAIT 或 LOCK_GRANTED
    C-->>W: 关联 UUID 的事件或响应
```

`NioReactor.Connection.write` 在队列排空后移除 `OP_WRITE`。各连接限制为 512 帧及 16 MiB 排队字节。Selector 命令队列和有序业务队列各限制 4096 条。读写队列溢出时断开该连接，依靠心跳、重连和 attempt 恢复。UTF-8 JSON 保留可读性，同时带来序列化开销。CRC32 检测字节损坏，部署约束保留为本地回环。

