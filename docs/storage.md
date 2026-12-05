# 运行状态与 H2 持久化

直接使用内存保存工作流会导致进程重启后丢失复盘证据。核心调度器依赖 `StorageProvider` 及其类型化仓储。应用层用 Spring JDBC 与 HikariCP 实现 `JdbcStorage`，Flyway 负责 schema 版本迁移。

| 持久化对象 | 存储方式 |
| --- | --- |
| 工作流、运行、任务与 attempt | `records` 表，按 kind 和 id 分区 |
| Worker 基本信息、资源快照、死锁记录 | `records` 表 |
| 系统、IPC 和恢复事件 | `events` 表，有序事件 ID |
| 资源节点 fencing epoch | 数据库序列 |

任务完成和 attempt 汇总在数据库事务中提交，事务事件提交后才推给 WebSocket。H2 对日志表支持游标读取。事件详情和模型按 JSON 存放，便于按类型扩展。若要优化跨工作流聚合或增加高数据量部署，可以将查询字段拆为索引列，或者重写 PostgreSQL 存储适配器及迁移脚本。

Coordinator 重启将遗留 RUNNING 工作流标为 INTERRUPTED，将遗留活动 attempt 标为 CANCELLED。资源快照保留审计价值，活跃锁表由登记成功的 ResourceNode 重新上报。文件数据库默认位于运行目录下的 `data/orchestrix.mv.db`。单元测试使用内存适配器或独立 H2 内存库。端到端测试会重启同一分发目录验证历史数据。

